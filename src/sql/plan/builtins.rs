use super::*;

/// Validate one function definition against the current catalog
/// (body plans, return-type casts, default expressions).
/// Built-in scalar/window function names a user function may not
/// take (review F4): extracted from the `plan_scalar_function` and
/// window-planner match arms. Aggregate names are refused
/// separately via `AggFunc::from_name`. A quoted mixed-case name
/// such as `"Abs"` is a distinct identifier in PostgreSQL and does
/// not shadow the builtin, so only the exact (folded) spelling is
/// refused.
/// The engine's scalar/window builtin function registry (review
/// N3): every name dispatched by `plan_scalar_function`, the
/// window planner, and the scalar evaluators in `expr.rs` /
/// `scalar_extra.rs`, plus the `*_is_visible` wildcard family
/// handled in [`is_builtin_function_name`]. Aggregate names come
/// from `AggFunc::all_names`. Kept beside the dispatch so a new
/// builtin arm lands here too; the registry-enumeration test in
/// this module's tests refuses CREATE for every name.
pub(crate) const BUILTIN_FUNCTION_NAMES: &[&str] = &[
    "__array_append_op",
    "__array_cat_op",
    "__array_elem",
    "__array_prepend_op",
    "__esuyo_win_exclude_current_row",
    "__esuyo_win_exclude_group",
    "__esuyo_win_exclude_ties",
    "__expandarray_record",
    "__json_contains",
    "__json_exists",
    "__json_exists_all",
    "__json_exists_any",
    "__json_get",
    "__json_get_path",
    "__json_get_path_text",
    "__json_get_text",
    "abs",
    "acos",
    "acldefault",
    "array_append",
    "array_cat",
    "array_length",
    "array_position",
    "array_prepend",
    "array_remove",
    "array_to_string",
    "array_upper",
    "ascii",
    "asin",
    "atan",
    "atan2",
    "bar",
    "btrim",
    "cardinality",
    "cbrt",
    "ceil",
    "ceiling",
    "chr",
    "clock_timestamp",
    "coalesce",
    "col_description",
    "concat",
    "concat_ws",
    "cos",
    "cume_dist",
    "currval",
    "current_database",
    "current_date",
    "current_schema",
    "current_setting",
    "current_role",
    "current_timestamp",
    "current_user",
    "date",
    "date_bin",
    "date_part",
    "date_trunc",
    "datediff",
    "day",
    "decode",
    "deltas",
    "dense_rank",
    "differ",
    "div",
    "ema",
    "encode",
    "exp",
    "extract",
    "fills",
    "first_value",
    "floor",
    "format",
    "format_type",
    "generate_series",
    "gen_random_guid",
    "gen_random_text",
    "gen_random_uuid",
    "getdatabaseencoding",
    "greatest",
    "grouping",
    "grouping_id",
    "has_any_column_privilege",
    "has_column_privilege",
    "has_database_privilege",
    "has_schema_privilege",
    "has_sequence_privilege",
    "has_table_privilege",
    "has_type_privilege",
    "hour",
    "ifnull",
    "iif",
    "ilike_escape",
    "justify_days",
    "justify_hours",
    "justify_interval",
    "justify_minutes",
    "json_build_object",
    "json_extract_path",
    "json_extract_path_text",
    "jsonb_build_object",
    "jsonb_extract_path",
    "jsonb_extract_path_text",
    "lag",
    "last_value",
    "lastval",
    "lead",
    "least",
    "left",
    "length",
    "like_escape",
    "ln",
    "log",
    "log10",
    "lower",
    "lpad",
    "ltrim",
    "make_date",
    "make_time",
    "make_timestamp",
    "make_timestamptz",
    "mavg",
    "mcount",
    "md5",
    "mdev",
    "mmax",
    "mmed",
    "mmin",
    "msum",
    "minute",
    "mod",
    "month",
    "nextval",
    "not_similar_to",
    "now",
    "nth_value",
    "ntile",
    "nullif",
    "obj_description",
    "overlay",
    "percent_rank",
    "pg_any_array_eq",
    "pg_any_all_array",
    "pg_backend_pid",
    "pg_cancel_backend",
    "pg_char_to_encoding",
    "pg_collation_is_visible",
    "pg_conversion_is_visible",
    "pg_current_xact_id",
    "pg_database_size",
    "pg_database_size_pretty",
    "pg_describe_object",
    "pg_encoding_to_char",
    "pg_function_is_visible",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_function_arguments",
    "pg_get_function_identity_arguments",
    "pg_get_function_result",
    "pg_get_functiondef",
    "pg_get_indexdef",
    "pg_get_keywords",
    "pg_get_partition_constraintdef",
    "pg_get_partkeydef",
    "pg_get_publicationdef",
    "pg_get_ruledef",
    "pg_get_serial_sequence",
    "pg_get_statisticsobjdef",
    "pg_get_statisticsobjdef_columns",
    "pg_get_triggerdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_has_role",
    "pg_is_in_recovery",
    "pg_opclass_is_visible",
    "pg_operator_is_visible",
    "pg_opfamily_is_visible",
    "pg_options_to_table",
    "pg_partition_ancestors",
    "pg_partition_tree",
    "pg_postmaster_start_time",
    "pg_relation_is_publishable",
    "pg_relation_size",
    "pg_size_pretty",
    "pg_sleep",
    "pg_statistics_obj_is_visible",
    "pg_table_is_visible",
    "pg_table_size",
    "pg_tablespace_location",
    "pg_tablespace_size",
    "pg_terminate_backend",
    "pg_total_relation_size",
    "pg_ts_config_is_visible",
    "pg_ts_dict_is_visible",
    "pg_ts_parser_is_visible",
    "pg_ts_template_is_visible",
    "pg_type_is_visible",
    "pg_typeof",
    "pi",
    "power",
    "prds",
    "quote_ident",
    "quote_literal",
    "random",
    "rank",
    "ratios",
    "regex_match",
    "regex_match_ci",
    "regex_not_match",
    "regex_not_match_ci",
    "regexp_match",
    "regexp_replace",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "row_number",
    "rpad",
    "rtrim",
    "second",
    "seconds",
    "session_user",
    "set_config",
    "setval",
    "shobj_description",
    "sign",
    "signum",
    "similar_to",
    "sin",
    "split_part",
    "sqrt",
    "starts_with",
    "statement_timestamp",
    "string_to_array",
    "strpos",
    "substr",
    "substring",
    "tableoid",
    "tan",
    "time_bucket",
    "timestamp_floor",
    "timeofday",
    "timezone",
    "to_char",
    "to_date",
    "to_hex",
    "to_json",
    "to_jsonb",
    "to_timestamp",
    "translate",
    "trim",
    "trunc",
    "ts_token_type",
    "txid_current",
    "unnest",
    "upper",
    "user",
    "uuid",
    "version",
    "width_bucket",
    "xbar",
    "year",
];

/// Every builtin function name a user function may not take:
/// the scalar/window registry above plus every aggregate name
/// (canonical and alias spellings) from `AggFunc::all_names`.
#[allow(dead_code)] // registry enumeration (review N3); exercised by tests
pub(crate) fn builtin_function_names() -> Vec<String> {
    let mut out: Vec<String> = BUILTIN_FUNCTION_NAMES
        .iter()
        .map(|s| s.to_string())
        .collect();
    out.extend(AggFunc::all_names().into_iter().map(|s| s.to_string()));
    out
}

pub(super) fn is_builtin_function_name(name: &str) -> bool {
    if name != name.to_ascii_lowercase() {
        return false;
    }
    // The planner's `*_is_visible` wildcard arm dispatches any
    // such name to a builtin stub, so the whole family is refused.
    if BUILTIN_FUNCTION_NAMES.contains(&name) || name.ends_with("_is_visible") {
        return true;
    }
    matches!(
        name,
        "abs"
            | "acldefault"
            | "acos"
| "__array_elem"
            | "__expandarray_record"
            | "array_length"
            | "array_to_string"
            | "array_upper"
            | "ascii"
            | "asin"
            | "atan"
            | "atan2"
            | "bar"
            | "btrim"
            | "cbrt"
            | "ceil"
            | "ceiling"
            | "chr"
            | "clock_timestamp"
            | "coalesce"
            | "col_description"
            | "concat"
            | "concat_ws"
            | "cos"
            | "cume_dist"
            | "currval"
            | "current_database"
            | "current_date"
            | "current_schema"
            | "current_setting"
            | "current_role"
            | "current_timestamp"
            | "current_user"
            | "date"
            | "date_bin"
            | "date_part"
            | "date_trunc"
            | "datediff"
            | "day"
            | "dense_rank"
            | "deltas"
            | "differ"
            | "div"
            | "ema"
            | "exp"
            | "extract"
            | "fills"
            | "first_value"
            | "floor"
            | "format"
            | "format_type"
            | "generate_series"
            | "gen_random_guid"
            | "gen_random_text"
            | "gen_random_uuid"
            | "getdatabaseencoding"
            | "greatest"
            | "grouping"
            | "grouping_id"
            | "has_any_column_privilege"
            | "has_column_privilege"
            | "has_database_privilege"
            | "has_schema_privilege"
            | "has_sequence_privilege"
            | "has_table_privilege"
            | "has_type_privilege"
            | "hour"
            | "ifnull"
            | "iif"
            | "lag"
            | "last_value"
            | "lead"
            | "least"
            | "left"
            | "length"
            | "ln"
            | "log"
            | "log10"
            | "lower"
            | "lpad"
            | "ltrim"
            | "make_date"
            | "make_time"
            | "make_timestamp"
            | "make_timestamptz"
            | "mavg"
            | "mcount"
            | "mdev"
            | "mmax"
            | "mmed"
            | "mmin"
            | "msum"
            | "minute"
            | "mod"
            | "month"
            | "nextval"
            | "now"
            | "nth_value"
            | "ntile"
            | "nullif"
            | "obj_description"
            | "percent_rank"
            | "pg_backend_pid"
            | "pg_cancel_backend"
            | "pg_listening_channels"
            | "pg_notification_queue_usage"
            | "pg_notify"
            | "pg_char_to_encoding"
            | "pg_collation_is_visible"
            | "pg_conversion_is_visible"
            | "pg_current_xact_id"
            | "pg_database_size"
            | "pg_database_size_pretty"
            | "pg_describe_object"
            | "pg_encoding_to_char"
            | "pg_function_is_visible"
            | "pg_get_constraintdef"
            | "pg_get_expr"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_function_result"
            | "pg_get_functiondef"
            | "pg_get_indexdef"
            | "pg_get_keywords"
            | "pg_get_partition_constraintdef"
            | "pg_get_partkeydef"
            | "pg_get_publicationdef"
            | "pg_get_ruledef"
            | "pg_get_serial_sequence"
            | "pg_get_statisticsobjdef"
            | "pg_get_statisticsobjdef_columns"
            | "pg_get_triggerdef"
            | "pg_get_userbyid"
            | "pg_get_viewdef"
            | "pg_has_role"
            | "pg_is_in_recovery"
            | "pg_opclass_is_visible"
            | "pg_operator_is_visible"
            | "pg_opfamily_is_visible"
            | "pg_options_to_table"
            | "pg_partition_ancestors"
            | "pg_partition_tree"
            | "pg_postmaster_start_time"
            | "pg_relation_is_publishable"
            | "pg_relation_size"
            | "pg_indexes_size"
            | "pg_size_pretty"
            | "pg_sleep"
            | "pg_statistics_obj_is_visible"
            | "pg_table_is_visible"
            | "pg_table_size"
            | "pg_tablespace_location"
            | "pg_tablespace_size"
            | "pg_terminate_backend"
            | "pg_total_relation_size"
            | "pg_ts_config_is_visible"
            | "pg_ts_dict_is_visible"
            | "pg_ts_parser_is_visible"
            | "pg_ts_template_is_visible"
            | "pg_type_is_visible"
            | "pg_typeof"
            | "pi"
            | "power"
            | "prds"
            | "quote_ident"
            | "quote_literal"
            | "random"
            | "rank"
            | "ratios"
            | "regex_match"
            | "regex_match_ci"
            | "regex_not_match"
            | "regex_not_match_ci"
            | "regexp_match"
            | "regexp_replace"
            | "repeat"
            | "replace"
            | "reverse"
            | "right"
            | "round"
            | "row_number"
            | "rpad"
            | "rtrim"
            | "second"
            | "seconds"
            | "session_user"
            | "set_config"
            | "setval"
            | "shobj_description"
            | "sign"
            | "signum"
            | "sin"
            | "split_part"
            | "sqrt"
            | "starts_with"
            | "statement_timestamp"
            | "strpos"
            | "substr"
            | "substring"
            | "tableoid"
            | "tan"
            | "time_bucket"
            | "timestamp_floor"
            | "timeofday"
            | "to_char"
            | "to_date"
            | "to_timestamp"
            | "trim"
            | "trunc"
            | "ts_token_type"
            | "txid_current"
            | "unnest"
            | "upper"
            | "user"
            | "uuid"
            | "version"
            | "width_bucket"
            | "xbar"
            | "year"
            // Review N3 additions: names dispatched by
            // `plan_scalar_function` / the scalar evaluators that
            // the original hand-written list missed.
            | "__esuyo_win_exclude_current_row"
            | "__esuyo_win_exclude_group"
            | "__esuyo_win_exclude_ties"
            | "__array_append_op"
            | "__array_cat_op"
            | "__array_prepend_op"
            | "__json_contains"
            | "__json_exists"
            | "__json_exists_all"
            | "__json_exists_any"
            | "__json_get"
            | "__json_get_path"
            | "__json_get_path_text"
            | "__json_get_text"
            | "array_append"
            | "array_cat"
            | "array_position"
            | "array_prepend"
            | "array_remove"
            | "cardinality"
            | "decode"
            | "encode"
            | "ilike_escape"
            | "justify_days"
            | "justify_hours"
            | "justify_interval"
            | "justify_minutes"
            | "json_build_object"
            | "json_extract_path"
            | "json_extract_path_text"
            | "jsonb_build_object"
            | "jsonb_extract_path"
            | "jsonb_extract_path_text"
            | "lastval"
            | "like_escape"
            | "md5"
            | "not_similar_to"
            | "overlay"
            | "pg_any_array_eq"
            | "pg_any_all_array"
            | "similar_to"
            | "string_to_array"
            | "timezone"
            | "to_hex"
            | "to_json"
            | "to_jsonb"
            | "translate"
    )
}

/// Check a planned table-function body against the declared
/// output columns: same count, every output castable. With
/// `create_time` the check for non-`SELECT` plan shapes requires
/// exact types (casts cannot be wrapped around a UNION output).
pub(super) fn check_table_function_outputs(
    plan: &QueryPlan,
    declared: &[(String, SqlType)],
    signature: &str,
    create_time: bool,
) -> Result<()> {
    let tys = plan.output_types();
    if tys.len() != declared.len() {
        return Err(Error::TypeError(format!(
            "function {signature} body returns {} column(s) but the declared return type has {}",
            tys.len(),
            declared.len()
        )));
    }
    let is_select = matches!(plan, QueryPlan::Select(_));
    for ((_, declared_ty), got) in declared.iter().zip(tys.iter()) {
        if !super::super::udf::castable(*got, *declared_ty) {
            return Err(Error::TypeError(format!(
                "function {signature} body returns {got} but the declared return type is {declared_ty}"
            )));
        }
        if create_time && !is_select && *got != *declared_ty {
            return Err(Error::Unsupported(format!(
                "function {signature}: RETURNS TABLE/SETOF with a UNION/SET-operation body requires exact output types"
            )));
        }
    }
    Ok(())
}

/// Rename a planned table-function body's outputs to the declared
/// column names and wrap per-column casts where the body type
/// differs from the declared type. Only `SELECT` shapes carry
/// projections that can be wrapped; UNION/SET shapes were
/// already required to match exactly at CREATE.
pub(super) fn fixup_table_function_outputs(
    plan: &mut QueryPlan,
    declared: &[(String, SqlType)],
    signature: &str,
) -> Result<()> {
    if !matches!(plan, QueryPlan::Select(_)) {
        // Names flow from the left arm; rename there.
        match plan {
            QueryPlan::Union(u) => fixup_table_function_outputs(&mut u.left, declared, signature),
            QueryPlan::SetOp(s) => fixup_table_function_outputs(&mut s.left, declared, signature),
            QueryPlan::Values(v) => {
                v.output_names = declared.iter().map(|(n, _)| n.clone()).collect();
                Ok(())
            }
            QueryPlan::Select(_) => unreachable!(),
        }?;
        return Ok(());
    }
    let QueryPlan::Select(sel) = plan else {
        unreachable!()
    };
    if sel.projection.len() != declared.len() {
        return Err(Error::TypeError(format!(
            "function {signature} body returns {} column(s) but the declared return type has {}",
            sel.projection.len(),
            declared.len()
        )));
    }
    for (item, (declared_name, declared_ty)) in sel.projection.iter_mut().zip(declared.iter()) {
        if item.expr.ty() != *declared_ty {
            if !super::super::udf::castable(item.expr.ty(), *declared_ty) {
                return Err(Error::TypeError(format!(
                    "function {signature} body returns {} but the declared return type is {declared_ty}",
                    item.expr.ty()
                )));
            }
            let inner = std::mem::replace(&mut item.expr, Expr::Literal(Value::Null));
            item.expr = Expr::Cast {
                expr: Box::new(inner),
                target: *declared_ty,
            };
        }
        item.name = declared_name.clone();
    }
    Ok(())
}
