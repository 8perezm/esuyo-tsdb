use super::*;

/// PostgreSQL epoch (2000-01-01) in microseconds since the Unix epoch.
pub(super) const PG_EPOCH_US: i64 = 946_684_800_000_000;

pub(super) fn invalid_input(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, msg.to_string())
}

/// Round 6: the connection's `max_connections` permit, stored in the
/// client extensions so the startup handler can release it before
/// parking a verified failure (a parked failure holds no permit).
pub(super) struct PermitSlot(
    pub(super) Arc<std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>,
);

impl PermitSlot {
    pub(super) fn new(permit: Option<tokio::sync::OwnedSemaphorePermit>) -> Self {
        PermitSlot(Arc::new(std::sync::Mutex::new(permit)))
    }

    pub(super) fn release(&self) {
        if let Ok(mut g) = self.0.lock() {
            let _ = g.take();
        }
    }
}

/// A named SQL cursor declared with `DECLARE ... CURSOR FOR <query>`.
/// The query is retained verbatim; each FETCH re-executes it under a bounded
/// LIMIT/OFFSET window so the full result is never materialised at once.
#[derive(Clone)]
pub(super) struct CursorState {
    pub(super) query: String,
    pub(super) hold: bool,
    /// Next row ordinal to fetch (0-based).
    pub(super) pos: usize,
    /// Parameters bound by the DECLARE (extended protocol); FETCH reuses them.
    pub(super) params: Option<(Vec<Value>, Vec<Option<u32>>)>,
}

/// FETCH/MOVE direction and count. Scroll-back forms are rejected with
/// SQLSTATE 0A000 (feature not supported) instead of being silently
/// misinterpreted as forward motion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchAmount {
    Next,
    Count(usize),
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchDir {
    Forward,
    /// PRIOR / FIRST / LAST / BACKWARD / RELATIVE / ABSOLUTE.
    Scroll,
}

/// A savepoint name token: a plain identifier, or a double-quoted
/// identifier (case preserved; the engine normalises folding).
pub(super) fn savepoint_name_token(s: &str) -> String {
    let t = s.trim_start();
    if let Some(rest) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            if c == '"' {
                if chars.clone().next() == Some('"') {
                    chars.next();
                    out.push('"');
                } else {
                    break;
                }
            } else {
                out.push(c);
            }
        }
        format!("\"{out}\"")
    } else {
        let (name, _) = next_token(t);
        name.trim_end_matches(';').to_string()
    }
}

pub(super) fn unquote_value(raw: &str) -> String {
    let value = raw.trim().trim_end_matches(';').trim();
    if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else {
        value.to_string()
    }
}

/// Parse `FETCH`/`MOVE` tails: optional direction, optional count, optional
/// FROM/IN, then the cursor name. Scroll forms are flagged for a 0A000 error.
/// Cursor name token: a plain identifier or a double-quoted identifier
/// (with doubled-quote escapes), matching how `parse_declare` stores it.
pub(super) fn cursor_name_token(s: &str) -> String {
    let t = s.trim_start();
    if let Some(rest) = t.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            if c == '"' {
                if chars.clone().next() == Some('"') {
                    chars.next();
                    out.push('"');
                } else {
                    break;
                }
            } else {
                out.push(c);
            }
        }
        out
    } else {
        let (name, _) = next_token(t);
        name.trim_end_matches(';').to_string()
    }
}

// ---------------------------------------------------------------------------
// Type codecs
// ---------------------------------------------------------------------------

/// PostgreSQL `TIME` (1083), `TIMESTAMPTZ` (1184) and `INTERVAL`
/// (1186) wire types (postgres-types consts).
pub(super) const TYPE_TIME: Type = Type::TIME;
pub(super) const TYPE_TIMESTAMPTZ: Type = Type::TIMESTAMPTZ;
pub(super) const TYPE_INTERVAL: Type = Type::INTERVAL;

/// Element-OID map for the older text-value binary encoder
/// (`encode_binary_text_value`): covers the types that
/// encoder's `encode_binary_elem` understands, including ones the
/// nested array encoder refuses (so they fail cleanly to NULL
/// instead of emitting malformed bytes).
pub(super) fn array_elem_oid(array_oid: u32) -> Option<u32> {
    Some(match array_oid {
        1000 => 16,
        1005 => 21,
        1007 => 23,
        1016 => 20,
        1021 => 700,
        1022 => 701,
        1009 => 25,
        1014 => 1042,
        1015 => 1043,
        1003 => 19,
        1002 => 18,
        1028 => 26,
        1006 => 22,
        1013 => 30,
        2951 => 2950,
        199 => 114,
        3807 => 3802,
        1231 => 1700,
        1182 => 1082,
        1183 => 1083,
        1115 => 1114,
        1185 => 1184,
        1187 => 1186,
        1270 => 1266,
        1041 => 869,
        2210 => 2205,
        _ => return None,
    })
}
/// Framed write-buffer backpressure boundary pushed out from
/// tokio-util's 8 KiB default: a row is ~100 bytes, so 8 KiB meant a
/// socket write roughly every 85 rows. Terminal flushes (ReadyForQuery,
/// PortalSuspended, Flush/Sync) still push everything out immediately.
const WRITE_BACKPRESSURE_BYTES: usize = 128 * 1024;

pub(super) struct DataRowOwned {
    pub(super) data: BytesMut,
}

pub(super) async fn send_notice<C>(client: &mut C, code: &str, message: &str)
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let notice = NoticeResponse::new(vec![
        (b'S', SEVERITY_WARNING.to_string()),
        (b'V', SEVERITY_WARNING.to_string()),
        (b'C', code.to_string()),
        (b'M', message.to_string()),
    ]);
    let _ = client
        .feed(PgWireBackendMessage::NoticeResponse(notice))
        .await;
}

/// The integer-ms timeout GUCs (#318/#345, round 2 F1):
/// canonicalised on the way into the session store (PostgreSQL
/// integer-ms form) and rejected at SET time when unparseable,
/// unlike other accepted-but-stored GUCs. The list lives in
/// `sql::session_guc` so `set_config` and `ALTER ROLE` share it.
pub(super) const TIMEOUT_GUCS: [&str; 7] = crate::sql::session_guc::TIMEOUT_GUCS;

fn is_timeout_guc(name: &str) -> bool {
    crate::sql::session_guc::is_timeout_guc(name)
}

/// PostgreSQL's rejection for a bad timeout value (all shapes are
/// SQLSTATE `22023`): `invalid value for parameter "x": "y"`, or
/// the range error for below-range numbers.
fn timeout_value_error(
    name: &str,
    value: &str,
    e: &crate::sql::session_guc::IdleTimeoutValueError,
) -> ErrorInfo {
    err_info("22023", e.message(name, value))
}

/// Canonicalise timeout pairs in place at SET / SET LOCAL time
/// (#345, round 2 F1: `statement_timeout`/`lock_timeout` join the
/// idle GUCs); `Err` is the PostgreSQL `22023` rejection.
/// `DEFAULT` passes through (it resets to the server default).
pub(super) fn canonicalise_timeout_pairs(pairs: &mut [(String, String)]) -> Result<(), ErrorInfo> {
    for (name, value) in pairs.iter_mut() {
        if is_timeout_guc(name) && !value.eq_ignore_ascii_case("DEFAULT") {
            match crate::sql::session_guc::canonical_timeout_guc_value(name, value) {
                Ok(c) => *value = c,
                Err(e) => return Err(timeout_value_error(name, value, &e)),
            }
        }
    }
    Ok(())
}

/// Reject unparseable esuyo limit values at SET / SET LOCAL time
/// (round 2 audit): `esuyo_query_memory_limit` /
/// `esuyo_result_memory_limit` must parse as a byte limit and
/// `esuyo_timestamp_precision` must be `6` or `9` — anything else
/// was stored and then silently fallen back from by the resolvers,
/// the same accept-then-ignore gap as F1. `DEFAULT` passes through.
pub(super) fn validate_esuyo_limit_pairs(pairs: &[(String, String)]) -> Result<(), ErrorInfo> {
    for (name, value) in pairs {
        if value.eq_ignore_ascii_case("DEFAULT") {
            continue;
        }
        let bad = match name.as_str() {
            "esuyo_query_memory_limit" | "esuyo_result_memory_limit" => {
                crate::sql::mem_budget::parse_limit(value).is_none()
            }
            "esuyo_timestamp_precision" => !matches!(value.trim().trim_matches('\''), "6" | "9"),
            _ => false,
        };
        if bad {
            return Err(err_info(
                "22023",
                format!("invalid value for parameter \"{name}\": \"{value}\""),
            ));
        }
    }
    Ok(())
}

/// SHOW form of a timeout value (#345, round 2 F1): canonicalise
/// whatever the store holds (covers `set_config` raw values too);
/// values that no longer parse pass through untouched.
pub(super) fn canonical_show_value(_inner: &ServerInner, name: &str, value: String) -> String {
    if is_timeout_guc(name) {
        crate::sql::session_guc::canonical_timeout_guc_value(name, &value).unwrap_or(value)
    } else {
        value
    }
}

/// Rows scanned per chunk by the streaming SELECT path. Bounded and
/// independent of `copy_chunk_rows`; a batch of encoded DataRows is at
/// most this many entries, so the bounded channel holds a few MiB.
const SELECT_STREAM_CHUNK_ROWS: usize = 4096;

/// PostgreSQL 18.7 GUC names settable at session level by a user or
/// superuser, generated 2026-12-17 from `pg_settings WHERE context IN
/// ('user','superuser') on the PG 18.7 oracle (bench-host pgserver
/// (scripts/review_limits7/pg_settings_dump.py), lower-cased and sorted;
/// the same names (original case) are in tests/pg_user_settable.txt.
/// fix: the round-1 hand list missed 38
/// of these (work_mem, jit, enable_*,...) — a compatibility regression
/// vs main/PG. Accepted-but-unimplemented names are stored for SHOW
/// with no effect, exactly as on main.
pub(super) const PG_USER_SETTABLE_NAMES: &[&str] = &[
    "allow_in_place_tablespaces",
    "allow_system_table_mods",
    "application_name",
    "array_nulls",
    "backend_flush_after",
    "backslash_quote",
    "backtrace_functions",
    "bytea_output",
    "check_function_bodies",
    "client_connection_check_interval",
    "client_encoding",
    "client_min_messages",
    "commit_delay",
    "commit_siblings",
    "composite_type_mismatch",
    "compute_query_id",
    "constraint_exclusion",
    "cpu_index_tuple_cost",
    "cpu_operator_cost",
    "cpu_tuple_cost",
    "createrole_self_grant",
    "cursor_tuple_fraction",
    "datestyle",
    "deadlock_timeout",
    "debug_discard_caches",
    "debug_logical_replication_streaming",
    "debug_parallel_query",
    "debug_pretty_print",
    "debug_print_parse",
    "debug_print_plan",
    "debug_print_rewritten",
    "default_statistics_target",
    "default_table_access_method",
    "default_tablespace",
    "default_text_search_config",
    "default_toast_compression",
    "default_transaction_deferrable",
    "default_transaction_isolation",
    "default_transaction_read_only",
    "dynamic_library_path",
    "effective_cache_size",
    "effective_io_concurrency",
    "enable_async_append",
    "enable_bitmapscan",
    "enable_distinct_reordering",
    "enable_gathermerge",
    "enable_group_by_reordering",
    "enable_hashagg",
    "enable_hashjoin",
    "enable_incremental_sort",
    "enable_indexonlyscan",
    "enable_indexscan",
    "enable_material",
    "enable_memoize",
    "enable_mergejoin",
    "enable_nestloop",
    "enable_parallel_append",
    "enable_parallel_hash",
    "enable_partition_pruning",
    "enable_partitionwise_aggregate",
    "enable_partitionwise_join",
    "enable_presorted_aggregate",
    "enable_self_join_elimination",
    "enable_seqscan",
    "enable_sort",
    "enable_tidscan",
    "escape_string_warning",
    "event_triggers",
    "exit_on_error",
    "extension_control_path",
    "extra_float_digits",
    "file_copy_method",
    "from_collapse_limit",
    "geqo",
    "geqo_effort",
    "geqo_generations",
    "geqo_pool_size",
    "geqo_seed",
    "geqo_selection_bias",
    "geqo_threshold",
    "gin_fuzzy_search_limit",
    "gin_pending_list_limit",
    "hash_mem_multiplier",
    "icu_validation_level",
    "idle_in_transaction_session_timeout",
    "idle_session_timeout",
    "ignore_checksum_failure",
    "intervalstyle",
    "io_combine_limit",
    "jit",
    "jit_above_cost",
    "jit_dump_bitcode",
    "jit_expressions",
    "jit_inline_above_cost",
    "jit_optimize_above_cost",
    "jit_tuple_deforming",
    "join_collapse_limit",
    "lc_messages",
    "lc_monetary",
    "lc_numeric",
    "lc_time",
    "lo_compat_privileges",
    "local_preload_libraries",
    "lock_timeout",
    "log_duration",
    "log_error_verbosity",
    "log_executor_stats",
    "log_lock_failures",
    "log_lock_waits",
    "log_min_duration_sample",
    "log_min_duration_statement",
    "log_min_error_statement",
    "log_min_messages",
    "log_parameter_max_length",
    "log_parameter_max_length_on_error",
    "log_parser_stats",
    "log_planner_stats",
    "log_replication_commands",
    "log_statement",
    "log_statement_sample_rate",
    "log_statement_stats",
    "log_temp_files",
    "log_transaction_sample_rate",
    "logical_decoding_work_mem",
    "maintenance_io_concurrency",
    "maintenance_work_mem",
    "max_parallel_maintenance_workers",
    "max_parallel_workers",
    "max_parallel_workers_per_gather",
    "max_stack_depth",
    "md5_password_warnings",
    "min_parallel_index_scan_size",
    "min_parallel_table_scan_size",
    "output_plugin_libraries",
    "parallel_leader_participation",
    "parallel_setup_cost",
    "parallel_tuple_cost",
    "password_encryption",
    "plan_cache_mode",
    "quote_all_identifiers",
    "random_page_cost",
    "recursive_worktable_factor",
    "restrict_nonsystem_relation_kind",
    "row_security",
    "scram_iterations",
    "search_path",
    "seq_page_cost",
    "session_preload_libraries",
    "session_replication_role",
    "standard_conforming_strings",
    "statement_timeout",
    "stats_fetch_consistency",
    "synchronize_seqscans",
    "synchronous_commit",
    "tcp_keepalives_count",
    "tcp_keepalives_idle",
    "tcp_keepalives_interval",
    "tcp_user_timeout",
    "temp_buffers",
    "temp_file_limit",
    "temp_tablespaces",
    "timezone",
    "timezone_abbreviations",
    "trace_notify",
    "trace_sort",
    "track_activities",
    "track_cost_delay_timing",
    "track_counts",
    "track_functions",
    "track_io_timing",
    "track_wal_io_timing",
    "transaction_deferrable",
    "transaction_isolation",
    "transaction_read_only",
    "transaction_timeout",
    "transform_null_equals",
    "update_process_title",
    "vacuum_buffer_usage_limit",
    "vacuum_cost_delay",
    "vacuum_cost_limit",
    "vacuum_cost_page_dirty",
    "vacuum_cost_page_hit",
    "vacuum_cost_page_miss",
    "vacuum_failsafe_age",
    "vacuum_freeze_min_age",
    "vacuum_freeze_table_age",
    "vacuum_max_eager_freeze_failure_rate",
    "vacuum_multixact_failsafe_age",
    "vacuum_multixact_freeze_min_age",
    "vacuum_multixact_freeze_table_age",
    "vacuum_truncate",
    "wal_compression",
    "wal_consistency_checking",
    "wal_init_zero",
    "wal_recycle",
    "wal_sender_timeout",
    "wal_skip_threshold",
    "work_mem",
    "xmlbinary",
    "xmloption",
    "zero_damaged_pages",
];

/// Operator-set safety limits (per-statement materialisation budget
/// and result-memory guard): an operator-set positive value is a
/// safety ceiling. A non-superuser session may lower it (a smaller
/// positive value) or reset it to the operator value, but may not
/// raise it or disable it with `0`; superusers are unrestricted.
/// When the operator value is `0` (no limit set) there is no ceiling
/// and any session value is allowed. The superuser test uses the
/// session's effective current user (live identity), so
/// `SET ROLE plain` from a superuser login is gated exactly like a
/// plain login, matching PostgreSQL's SUSET handling.
fn safety_limit_operator(inner: &ServerInner, name: &str) -> Option<u64> {
    match name {
        "esuyo_query_memory_limit" => Some(inner.config.query_memory_limit_bytes),
        "esuyo_result_memory_limit" => Some(inner.config.result_memory_limit_bytes),
        _ => None,
    }
}

fn safety_limit_raises(operator: u64, value: &str) -> bool {
    if operator == 0 || value.eq_ignore_ascii_case("DEFAULT") {
        return false;
    }
    match crate::sql::mem_budget::parse_limit(value) {
        Some(0) => true,
        Some(v) => v > operator,
        None => false,
    }
}

/// Reject a session `SET`/`SET LOCAL` that would raise or disable an
/// operator-set safety limit from a non-superuser session, with
/// PostgreSQL's SUSET error (42501, `permission denied to set
/// parameter "..."`).
pub(super) fn validate_safety_limit_sets(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
    pairs: &[(String, String)],
) -> std::result::Result<(), ErrorInfo> {
    if !pairs
        .iter()
        .any(|(name, _)| safety_limit_operator(inner, name).is_some())
    {
        return Ok(());
    }
    if session_is_superuser_live(inner, session) {
        return Ok(());
    }
    for (name, value) in pairs {
        if let Some(operator) = safety_limit_operator(inner, name) {
            if safety_limit_raises(operator, value) {
                return Err(err_info(
                    "42501",
                    format!("permission denied to set parameter \"{name}\""),
                ));
            }
        }
    }
    Ok(())
}

/// Drop stored session overrides that would raise/disable a safety
/// limit for a non-superuser session. Covers values seeded from the
/// startup packet (`options=-c ...`), installed by
/// `set_config('esuyo_result_memory_limit', …)` (which, unlike the
/// query-limit twin, has no SET-time ceiling check), and values
/// stored while the session identity was still a superuser (e.g. a
/// gateway backend connection later re-authenticated to a plain
/// role). The resolve functions below clamp as a backstop.
///
/// #518: a scrubbed raising value falls back to the session login
/// owner's stored role value (its boot value, as RESET/`TO DEFAULT`
/// restore) when one exists, else to the operator default — never
/// straight to the operator ceiling. Before this, a direct login
/// fell back to the role value only because login seeding had
/// copied it into wire `params`, while a gateway backend session
/// (login = backend user, role value seeded into the GUC store
/// only, by the FLOOR rebase) fell back to the operator ceiling:
/// `set_config(…,'999999999',false)` then SHOWed the operator
/// 200000 through the gateway but the role's 60000 directly, so a
/// role could exceed its own limit through the gateway.
pub(super) fn scrub_safety_limit_params(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) {
    let sid = {
        let guard = lock_session(session);
        if !guard.params.contains_key("esuyo_query_memory_limit")
            && !guard.params.contains_key("esuyo_result_memory_limit")
            // #513: role-login seeding also mirrors into the GUC
            // store, which SHOW/resolvers consult after params.
            && inner
                .engine
                .session_guc_get(guard.seq_session_id, "esuyo_query_memory_limit")
                .is_none()
            && inner
                .engine
                .session_guc_get(guard.seq_session_id, "esuyo_result_memory_limit")
                .is_none()
        {
            return;
        }
        guard.seq_session_id
    };
    if inner.engine.session_is_superuser(sid) {
        return;
    }
    // The login owner whose stored value is this session's boot
    // value (rebased to the client role by a gateway FLOOR).
    let owner = inner.engine.identity_for_session(sid).login_user;
    let mut guard = lock_session(session);
    for name in ["esuyo_query_memory_limit", "esuyo_result_memory_limit"] {
        let Some(operator) = safety_limit_operator(inner, name) else {
            continue;
        };
        let raises = guard
            .params
            .get(name)
            .is_some_and(|v| safety_limit_raises(operator, v));
        // Keep the store mirror in step so SHOW/current_setting do
        // not keep advertising a scrubbed raising value.
        let store_raises = inner
            .engine
            .session_guc_get(sid, name)
            .is_some_and(|v| safety_limit_raises(operator, &v));
        if raises || store_raises {
            match inner.engine.role_guc_get(&owner, name) {
                Some(boot) => {
                    guard.params.insert(name.to_string(), boot.clone());
                    inner.engine.session_guc_set(sid, name, &boot, false);
                }
                None => {
                    guard.params.remove(name);
                    inner.engine.session_guc_reset(sid, Some(name));
                }
            }
        }
    }
}

/// Approximate retained bytes of a materialised `ResultSet`. Symbol
/// columns are dictionary-encoded: their arena is shared with the
/// statement's snapshot, so only the per-row ids count here. Used by
/// the `53200` guard for shapes that cannot be streamed. The guard
/// runs *after* `ResultSet` construction: it rejects oversized results
/// but does not bound the memory spent building them.
pub(super) fn estimate_result_set_bytes(rs: &ResultSet) -> u64 {
    use crate::ResultColumn as RC;
    let mut bytes = 0u64;
    for col in &rs.columns {
        let n = col.len() as u64;
        bytes += match col {
            RC::Bool(_) => n * std::mem::size_of::<Option<bool>>() as u64,
            RC::Short(_) => n * std::mem::size_of::<Option<i16>>() as u64,
            RC::Int(_) => n * std::mem::size_of::<Option<i32>>() as u64,
            RC::Long(_) => n * std::mem::size_of::<Option<i64>>() as u64,
            RC::Real(_) => n * std::mem::size_of::<Option<f32>>() as u64,
            RC::Float(_) => n * std::mem::size_of::<Option<f64>>() as u64,
            RC::Timestamp(_) | RC::Date(_) | RC::Time(_) | RC::TimestampTz(_) => {
                n * std::mem::size_of::<Option<i64>>() as u64
            }
            RC::Interval(_) => n * std::mem::size_of::<Option<crate::sql::tz::PgInterval>>() as u64,
            RC::Numeric(_) => n * (std::mem::size_of::<Option<crate::Decimal>>() as u64 + 16),
            RC::Text(v) => v
                .iter()
                .map(|s| {
                    std::mem::size_of::<Option<String>>() as u64
                        + s.as_ref().map_or(0, |s| s.len() as u64)
                })
                .sum(),
            RC::Symbol { ids, .. } => ids.len() as u64 * std::mem::size_of::<Option<u32>>() as u64,
            RC::Uuid(_) => n * std::mem::size_of::<Option<crate::uuid::Uuid>>() as u64,
        };
    }
    bytes
}

/// Cheap text-only pre-filter for the streaming attempt. Avoids
/// parse+plan work for statements that clearly need full
/// materialisation, keeping their latency unchanged. Conservative:
/// a false positive only means an unnecessary parse+plan, never a
/// wrong answer. Quoted strings, delimited identifiers and comments
/// are skipped so keywords inside them are not mistaken for clauses.
fn text_can_stream_select(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0usize;
    let mut selects = 0usize;
    let word = |s: &[u8], at: usize, w: &[u8]| -> bool {
        s.get(at..at + w.len())
            .is_some_and(|c| c.eq_ignore_ascii_case(w))
            && s.get(at + w.len())
                .is_none_or(|c| !c.is_ascii_alphanumeric() && *c != b'_')
            && (at == 0 || !s[at - 1].is_ascii_alphanumeric() && s[at - 1] != b'_')
    };
    let blockers: &[&[u8]] = &[
        b"order",
        b"group",
        b"having",
        b"distinct",
        b"union",
        b"intersect",
        b"except",
        b"join",
        b"over",
        b"sample",
        b"latest",
    ];
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            c if c.is_ascii_alphabetic() => {
                if word(b, i, b"select") {
                    selects += 1;
                    if selects > 1 {
                        return false;
                    }
                    i += 6;
                    continue;
                }
                if blockers.iter().any(|w| word(b, i, w)) {
                    return false;
                }
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    selects == 1
}

/// Run the read preflight shared with the materialised SELECT path.
/// A failure (e.g. the Raft linearizable-read gate refusing a stale or
/// deposed leader) makes the streaming arm decline, so the normal path
/// reports the exact same error instead of serving the query.
pub(super) fn select_preflight(gate: impl FnOnce() -> Result<(), crate::Error>) -> bool {
    gate().is_ok()
}

/// Try to answer a SELECT by streaming from partition snapshots.
/// Returns `None` for every non-SELECT statement, every shape that
/// needs full materialisation, every parse/plan error (so the normal
/// path produces the canonical error), and every in-memory table.
pub(super) async fn try_stream_select_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    session: &Arc<std::sync::Mutex<SessionState>>,
    sql: &str,
    params: Option<&(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
    started: std::time::Instant,
) -> Option<Response>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if !text_can_stream_select(sql) {
        return None;
    }
    let engine = &inner.engine;
    {
        let zone_name = resolve_session_zone_name(session);
        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
        engine.maybe_matview_auto_refresh(sql);
    }
    let (stmt, extras) = match params {
        Some((values, hints)) => {
            match crate::sql::pg_compat::parse_one_with_params(engine, sql, values, hints) {
                Ok(v) => v,
                Err(_) => return None,
            }
        }
        None => match engine.parse_one(sql) {
            Ok(v) => v,
            Err(_) => return None,
        },
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(_) => return None,
    };
    if crate::sql::ts_syntax::lock_cursor(&ts_cursor)
        .finish()
        .is_err()
    {
        return None;
    }
    let sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::SelectStreamScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                sel.as_ref().clone()
            }
            _ => return None,
        },
        _ => return None,
    };
    {
        let sid = lock_session(session).seq_session_id;
        let tables: Vec<String> = sel.table.iter().cloned().collect();
        if !engine.session_may_select(sid, &tables) {
            return None;
        }
        // Full plan-privilege check (column-level included): decline
        // to the materialised path, which produces the canonical
        // 42501 error.
        if engine
            .check_plan_privileges_for_session(sid, &plan)
            .is_err()
        {
            return None;
        }
    }

    // The streaming arm must not bypass the preflight the normal SELECT
    // path runs before it touches any table. Currently that is the Raft
    // linearizable-leader-read gate (`ensure_leader_read_blocking`,
    // including the failed-stop refusal). Declining on failure lets the
    // ordinary path emit the exact canonical error, so a streamed query
    // can never be served when the materialised one would be refused.
    // Statement timeout/cancel are handled by the armed token below
    // (checked by the scanner between chunks and by the producer while
    // it waits for a slow client), and the failed-transaction guard runs
    // in `handle_sql_inner` before this function is ever called.
    let preflight_engine = engine.clone();
    let preflight = tokio::task::spawn_blocking(move || {
        select_preflight(|| {
            #[cfg(feature = "server")]
            if let Some(rt) = preflight_engine.raft_runtime() {
                return rt.ensure_leader_read_blocking();
            }
            Ok(())
        })
    })
    .await;
    if !matches!(preflight, Ok(true)) {
        return None;
    }

    let permit = select_out::try_producer_permit()?;
    let fields = fields_from_select_plan(&sel, result_format);
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();
    // Arm only once a streamable shape has been confirmed, so a
    // fallback statement is cancelled exactly as before.
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let scanner_sid = lock_session(session).seq_session_id;
    let scanner_zone = resolve_session_zone_name(session);
    let scanner_iv = resolve_session_interval_style(session);
    let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
        engine,
        scanner_sid,
        Some(&scanner_zone),
        Some(scanner_iv),
        || {
            crate::sql::exec::SelectStreamScanner::new(
                engine.clone(),
                sel,
                dict,
                now_ns,
                Some(token),
                SELECT_STREAM_CHUNK_ROWS,
            )
        },
    ) {
        Ok(s) => s,
        Err(_) => {
            arming.abort();
            return None;
        }
    };
    let schema = Arc::new(fields.clone());
    // Owned by the stream: one SELECT statement is recorded when the
    // stream finishes (success), or when it surfaces an error/cancel.
    let metrics = StreamStatementRecorder::new(
        inner.engine.metrics_registry(),
        crate::ops::StatementKind::Select,
        started,
    );
    let digits = resolve_timestamp_precision(inner, session);
    let stream = select_out::start_select_stream(
        scanner,
        fields,
        arming,
        permit,
        metrics,
        digits,
        scanner_iv,
        Some(session.clone()),
    );
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Some(Response::Query(resp))
}

pub(super) async fn await_blocking_with_grace<T>(
    mut handle: tokio::task::JoinHandle<T>,
    token: &CancelToken,
    may_write: bool,
) -> Result<T, ErrorInfo> {
    let mut cancelled_since: Option<std::time::Instant> = None;
    loop {
        tokio::select! {
            r = &mut handle => {
                return r.map_err(|_| {
                    // A panicked engine task may have committed part
                    // of a write before dying (#688): report an
                    // unknown outcome, never a retryable code.
                    if may_write {
                        err_info(
                            "40003",
                            "internal engine error; outcome unknown — check whether \
                             the write applied before retrying"
                                .to_string(),
                        )
                    } else {
                        err_info("XX000", "internal engine error".to_string())
                    }
                });
            }
            _ = tokio::time::sleep(Duration::from_millis(25)) => {
                if token.is_cancelled() {
                    let since = *cancelled_since.get_or_insert_with(std::time::Instant::now);
                    if since.elapsed() >= CANCEL_GRACE {
                        // The engine task is still running past the
                        // grace bound and may yet commit (#688): a
                        // write gets 40003, never the retryable
                        // 57014 a cooperatively cancelled statement
                        // (which returns its own Cancelled error
                        // through the handle) safely carries.
                        if may_write {
                            let why = match token.check() {
                                Err(e) => e.to_string(),
                                Ok(()) => {
                                    "canceling statement due to statement timeout".to_string()
                                }
                            };
                            return Err(err_info(
                                "40003",
                                format!(
                                    "{why}; outcome unknown — the statement is still \
                                     running and may commit; check whether the write \
                                     applied before retrying"
                                ),
                            ));
                        }
                        return Err(match token.check() {
                            Err(e) => map_engine_error(&e),
                            Ok(()) => err_info(
                                "57014",
                                "canceling statement due to statement timeout".to_string(),
                            ),
                        });
                    }
                }
            }
        }
    }
}

/// How many times a statement that failed with a typed
/// `Error::SchemaChanged` is retried inside the server (review
/// fix 2). SchemaChanged is raised only BEFORE anything is
/// written (fresh-handle rechecks / retired-handle check), so
/// re-running the statement — which re-looks-up the table and
/// re-plans — is safe; the client never sees the 40001. The bound
/// keeps a pathological schema-churn loop finite.
pub(super) const SCHEMA_CHANGED_RETRIES: u32 = 16;

/// Only INSERT statements are safely retried on `SchemaChanged`
/// inside the server (review fix 2: live INSERT storms during ALTER).
/// UPDATE/DELETE racing ALTER/DROP/RENAME/TRUNCATE must surface the
/// documented retryable `40001` to the client instead of silently
/// re-running against the new handle (review N2).
pub(super) fn schema_changed_retry_allowed(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let word_end = s
        .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
        .unwrap_or(s.len());
    s[..word_end].eq_ignore_ascii_case("insert")
}

/// Typed failure of one blocking engine run: either the engine's
/// own error (variant preserved, so callers can distinguish the
/// retryable `SchemaChanged` (40001) from `OutcomeUnknown`
/// (40003)) or a pg-layer failure (join error / cancel grace
/// expiry).
pub(super) enum EngineRunError {
    Engine(EngineError),
    Info(Box<ErrorInfo>),
}

impl EngineRunError {
    pub(super) fn into_info(self) -> ErrorInfo {
        match self {
            EngineRunError::Engine(e) => map_engine_error(&e),
            EngineRunError::Info(info) => *info,
        }
    }

    pub(super) fn is_schema_changed(&self) -> bool {
        matches!(self, EngineRunError::Engine(EngineError::SchemaChanged(_)))
    }
}

/// Focused lane for write statements (#45): INSERT/COPY/COMMIT work
/// runs on a small dedicated runtime (`esuyo-writer` threads)
/// instead of the shared runtime's blocking pool, so the
/// append + WAL ack path never queues behind reader `spawn_blocking`
/// tasks.  CPU reservation against the scans themselves is the
/// other half of the step — the capped, niced scan pool in
/// `sql::exec` — while this lane guarantees the writer thread is
/// never waiting for a *thread* behind reader work, and makes the
/// writer thread identifiable in thread-state profiles.
/// `ESUYO_WRITER_LANE=0` disables the whole step (A/B knob);
/// failure to build the lane falls back to the shared pool.
pub(super) fn build_writer_lane() -> Option<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("esuyo-writer")
        .thread_stack_size(64 * 1024 * 1024)
        .max_blocking_threads(32)
        .enable_all()
        .build()
        .ok()
}

fn writer_lane_handle() -> Option<tokio::runtime::Handle> {
    static LANE: std::sync::OnceLock<Option<tokio::runtime::Runtime>> = std::sync::OnceLock::new();
    LANE.get_or_init(build_writer_lane)
        .as_ref()
        .map(|rt| rt.handle().clone())
}

/// Spawn `f` on the writer lane when `write` and the lane is
/// enabled and built; otherwise on the shared runtime's blocking
/// pool (the historical path).
/// Test-only (#689): arm one panic for the next engine task spawned
/// through [`spawn_engine_blocking`], fired *before* the task body
/// runs, so nothing it would have done happens. Exists because the
/// thread-local `set_statement_panic_once` hook cannot reach the
/// pooled writer/blocking threads a pgwire statement runs on.
/// Compiled only with `fault-inject`; no release-build cost.
#[cfg(feature = "fault-inject")]
static ENGINE_TASK_PANIC_BEFORE_ONCE: AtomicBool = AtomicBool::new(false);

/// Test-only (#689): arm one panic for the next engine task spawned
/// through [`spawn_engine_blocking`], fired *after* the task body
/// returns successfully — the write may already have committed when
/// the client is told the task failed (the unknown-outcome shape).
#[cfg(feature = "fault-inject")]
static ENGINE_TASK_PANIC_AFTER_ONCE: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot panic before the next engine task body runs (#689).
#[cfg(feature = "fault-inject")]
pub fn set_engine_task_panic_before_once() {
    ENGINE_TASK_PANIC_BEFORE_ONCE.store(true, Ordering::SeqCst);
}

/// Arm a one-shot panic after the next engine task body returns (#689).
#[cfg(feature = "fault-inject")]
pub fn set_engine_task_panic_after_once() {
    ENGINE_TASK_PANIC_AFTER_ONCE.store(true, Ordering::SeqCst);
}

#[cfg(feature = "fault-inject")]
fn panic_before_if_armed() {
    if ENGINE_TASK_PANIC_BEFORE_ONCE.swap(false, Ordering::SeqCst) {
        panic!("injected engine task panic before body (#689)");
    }
}

#[cfg(not(feature = "fault-inject"))]
fn panic_before_if_armed() {}

#[cfg(feature = "fault-inject")]
fn panic_after_if_armed() {
    if ENGINE_TASK_PANIC_AFTER_ONCE.swap(false, Ordering::SeqCst) {
        panic!("injected engine task panic after body (#689)");
    }
}

#[cfg(not(feature = "fault-inject"))]
fn panic_after_if_armed() {}

/// Test-only (#689 round 2): arm a panic fired after the implicit
/// COMMIT publish body returns, inside `implicit_tx_commit` only —
/// the generic task-panic hook cannot be aimed at that one spawn
/// from black-box tests because segment pieces spawn first.
#[cfg(feature = "fault-inject")]
static IMPLICIT_COMMIT_PANIC_AFTER_ONCE: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot panic after the next implicit COMMIT publish (#689).
#[cfg(feature = "fault-inject")]
pub fn arm_implicit_commit_panic_after_once() {
    IMPLICIT_COMMIT_PANIC_AFTER_ONCE.store(true, Ordering::SeqCst);
}

#[cfg(feature = "fault-inject")]
fn implicit_commit_panic_after_if_armed() {
    if IMPLICIT_COMMIT_PANIC_AFTER_ONCE.swap(false, Ordering::SeqCst) {
        panic!("injected implicit COMMIT panic after publish (#689)");
    }
}

#[cfg(not(feature = "fault-inject"))]
fn implicit_commit_panic_after_if_armed() {}

pub(super) fn spawn_engine_blocking<F, T>(write: bool, f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    // Blocking threads are pooled: reset the executing-session pid
    // so an unscoped job (COMMIT, COPY finish, coalesced batch)
    // can never inherit a previous statement's pid from the
    // thread-local and misattribute its publish (#499 round 3).
    // `run_engine_blocking_typed_lane` sets the session pid inside
    // its closure, after this reset.
    let wrapped = move || {
        panic_before_if_armed();
        let out = f();
        panic_after_if_armed();
        out
    };
    if write && crate::delete_sched::writer_lane_enabled() {
        if let Some(handle) = writer_lane_handle() {
            return handle.spawn_blocking(move || {
                crate::sql::sessions::set_current_pid(0);
                wrapped()
            });
        }
    }
    tokio::task::spawn_blocking(move || {
        crate::sql::sessions::set_current_pid(0);
        wrapped()
    })
}

/// True for statements whose execution is the write path the #45
/// lane protects (append + WAL ack): first keyword INSERT, UPDATE,
/// DELETE, MERGE, COPY or TRUNCATE (after leading comments).
/// Misclassification is scheduling-only — a WITH…INSERT that reads
/// as "WITH" runs on the shared pool as today, never incorrectly.
pub(super) fn is_write_statement(sql: &str) -> bool {
    let (word, _) = first_word(strip_leading_comments(sql));
    matches!(
        word.as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY" | "TRUNCATE"
    )
}

/// Whether `sql` could change stored data when it completes (#688):
/// the conservative complement of the plainly read-only heads, used
/// only to decide the code reported when a cancelled engine task
/// outlives its grace bound (or panics) — COMMIT, DDL, WITH-headed
/// data-modifying statements and EXPLAIN ANALYZE all count as
/// writes here even though they never take the writer lane above.
pub(super) fn statement_may_write(sql: &str) -> bool {
    let (word, _) = first_word(strip_leading_comments(sql));
    !matches!(word.as_str(), "SELECT" | "SHOW" | "VALUES" | "TABLE")
}

/// #688 round 4 (speed): allocation-free first-word tests for the
/// per-execute success path. `classify()` + session locks per
/// execute measured +2.9% on autocommit INSERT; these scan only
/// the leading word (after comment stripping, which is a no-op
/// scan when no comment leads).
pub(super) fn first_word_is_write_head(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let end = s
        .bytes()
        .take_while(|b| b.is_ascii_alphabetic() || *b == b'_')
        .count();
    let word = &s.as_bytes()[..end];
    [
        b"INSERT".as_slice(),
        b"UPDATE",
        b"DELETE",
        b"MERGE",
        b"COPY",
        b"CREATE",
        b"DROP",
        b"ALTER",
        b"TRUNCATE",
        b"GRANT",
        b"REVOKE",
        b"COMMENT",
        b"REFRESH",
        b"CALL",
        b"DO",
        b"VACUUM",
        b"CHECKPOINT",
        b"CLUSTER",
        b"REINDEX",
        b"WITH",
    ]
    .iter()
    .any(|w| word.eq_ignore_ascii_case(w))
}

/// Whether `sql` is headed by COMMIT or its alias END (plain or
/// AND CHAIN — both publish; see `stmt_and_chain`).
pub(super) fn first_word_is_commit_end(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let end = s
        .bytes()
        .take_while(|b| b.is_ascii_alphabetic() || *b == b'_')
        .count();
    let word = &s.as_bytes()[..end];
    word.eq_ignore_ascii_case(b"COMMIT") || word.eq_ignore_ascii_case(b"END")
}

/// #688 round 3: SQLSTATEs whose documented promise is "retry
/// safely — nothing was applied" (error-codes.mdx "Can you
/// retry?"). `08006` is deliberately absent: it already means
/// check first.
pub(super) fn retry_safe_sqlstate(code: &str) -> bool {
    matches!(
        code,
        "40001" | "25006" | "40P01" | "55P03" | "53300" | "57014" | "57P03"
    )
}

/// #688 round 3: when `committed` executes of the current request
/// (Sync cycle, or simple-Query string up to a committing piece)
/// already landed, a retry-safe code on a later failure must not
/// invite resending the request — report 40003 naming the count.
/// Hard errors keep their code (their data/statement fix is still
/// the actionable signal, and the committed executes already
/// reported their CommandCompletes).
pub(super) fn rewrite_retry_safe(info: &ErrorInfo, committed: usize) -> Option<ErrorInfo> {
    if committed > 0 && retry_safe_sqlstate(&info.code) {
        Some(err_info(
            "40003",
            format!(
                "{}; {} execute(s) committed before the failure — check \
                 whether the write applied before retrying",
                info.message, committed
            ),
        ))
    } else {
        None
    }
}

async fn run_engine_blocking_typed<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
) -> Result<QueryResult, EngineRunError>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    run_engine_blocking_typed_lane(engine, token, f, false, false).await
}

pub(super) async fn run_engine_blocking_typed_lane<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
    write: bool,
    may_write: bool,
) -> Result<QueryResult, EngineRunError>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    let pid = BACKEND_PID.try_get().unwrap_or(0);
    let handle = spawn_engine_blocking(write, move || {
        // `pg_backend_pid()` is evaluated inside `f` on this thread.
        crate::sql::sessions::set_current_pid(pid);
        f(engine)
    });
    match await_blocking_with_grace(handle, &token, may_write).await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(e)) => Err(EngineRunError::Engine(e)),
        Err(info) => Err(EngineRunError::Info(Box::new(info))),
    }
}

pub(super) async fn run_engine_blocking<F>(
    engine: Arc<Engine>,
    token: Arc<CancelToken>,
    f: F,
) -> Result<QueryResult, ErrorInfo>
where
    F: FnOnce(Arc<Engine>) -> crate::Result<QueryResult> + Send + 'static,
{
    run_engine_blocking_typed(engine, token, f)
        .await
        .map_err(EngineRunError::into_info)
}

/// ROLLBACK TO [SAVEPOINT] is the one statement PostgreSQL accepts in
/// the aborted state that recovers back to in-transaction. pgwire's
/// `_on_query`/`_on_execute` snapshot the transaction status before
/// `do_query` runs and map `TransactionStart` from the Error state
/// back to Error, so a rollback-to handled there can never clear the
/// aborted state on the wire. Clear it on the client *before* pgwire
/// snapshots it; the statement itself then answers as a plain
/// Execution("ROLLBACK") in the Transaction state and the
/// ReadyForQuery byte ('T') is correct on both protocol paths.
pub(super) fn clear_aborted_for_rollback_to<C>(client: &mut C, sql: &str)
where
    C: ClientInfo,
{
    // #596: an `AND CHAIN` ending of an aborted block also starts
    // a fresh block, so it needs the same pre-clear (pgwire would
    // otherwise map its TransactionStart from the Error snapshot
    // back to Error). #623: END AND CHAIN chains exactly like
    // COMMIT AND CHAIN in PostgreSQL, so it pre-clears too.
    if (matches!(classify(sql), SessionCmd::RollbackToSavepoint(_))
        || stmt_and_chain(sql)
        || stmt_end_and_chain(sql))
        && client.transaction_status() == TransactionStatus::Error
    {
        client.set_transaction_status(TransactionStatus::Transaction);
    }
}

/// Execute one statement (simple or extended) and produce a single
/// `Response`. Session statements are answered here.
/// Build a bounded LIMIT/OFFSET window over a DECLARE'd query. One FETCH
/// materialises at most `count` rows, so a named cursor never holds the
/// whole result set in memory.
pub(super) fn cursor_window_sql(query: &str, pos: usize, amount: FetchAmount) -> String {
    let inner = query.trim().trim_end_matches(';').trim();
    let upper = inner.to_ascii_uppercase();
    let has_window =
        upper.contains(" LIMIT ") || upper.contains(" OFFSET ") || upper.contains("FETCH FIRST");
    // Keep placeholders at the top level: parameter substitution inside a
    // derived table can lose the bound Value's type. Append LIMIT/OFFSET to
    // the original query whenever it has none of its own.
    if !has_window {
        let mut out = inner.to_string();
        match amount {
            FetchAmount::All => {}
            FetchAmount::Next => out.push_str(" LIMIT 1"),
            FetchAmount::Count(n) => out.push_str(&format!(" LIMIT {n}")),
        }
        if pos > 0 {
            out.push_str(&format!(" OFFSET {pos}"));
        }
        return out;
    }
    let offset = if pos > 0 {
        format!(" OFFSET {pos}")
    } else {
        String::new()
    };
    match amount {
        FetchAmount::All => format!("SELECT * FROM ({inner}) AS esuyo_cursor{offset}"),
        FetchAmount::Next => {
            format!("SELECT * FROM ({inner}) AS esuyo_cursor LIMIT 1{offset}")
        }
        FetchAmount::Count(n) => {
            format!("SELECT * FROM ({inner}) AS esuyo_cursor LIMIT {n}{offset}")
        }
    }
}

/// Non-HOLD cursors die at COMMIT; ROLLBACK closes even WITH HOLD cursors.
pub(super) fn drop_cursors_at_commit(session: &std::sync::Mutex<SessionState>) {
    lock_session(session).cursors.retain(|_, c| c.hold);
}

pub(super) fn drop_all_cursors(session: &std::sync::Mutex<SessionState>) {
    lock_session(session).cursors.clear();
}

/// The epoch that owns objects created right now: the innermost
/// live savepoint's id, or 0 for the top-level block (#633).
fn current_epoch(guard: &SessionState) -> u64 {
    guard.savepoint_epochs.last().copied().unwrap_or(0)
}

/// Record (or retag) one portal/cursor as owned by the current
/// epoch. Upsert-shaped: creating the same name again inside a
/// later subtransaction moves its ownership there — the object
/// now in the store is the new creation (the #633 Close+rebind
/// shape), and ROLLBACK TO that subtransaction must destroy it.
fn journal_note(guard: &mut SessionState, kind: TxOwnedKind, name: &str, epoch: u64) {
    if let Some(e) = guard
        .tx_journal
        .iter_mut()
        .find(|e| e.kind == kind && e.name == name)
    {
        e.epoch = epoch;
        return;
    }
    guard.tx_journal.push(TxOwnedEntry {
        kind,
        name: name.to_string(),
        epoch,
    });
}

/// #622/#633: remember a parsed statement's name for DISCARD ALL /
/// DEALLOCATE tracking. Prepared statements are session-owned
/// (see the lifetime rule in `session.rs`): they are NEVER
/// journalled and never destroyed by a transaction ending.
pub(super) fn note_statement_name(session: &std::sync::Mutex<SessionState>, name: String) {
    lock_session(session).prepared_names.insert(name);
}

/// #622/#633: record a freshly bound portal name. Tracked for
/// transaction-end cleanup always (autocommit portals die at the
/// cycle's Sync); journalled under the current epoch while a
/// block is open so ROLLBACK TO destroys it.
pub(super) fn note_portal_created(
    session: &std::sync::Mutex<SessionState>,
    engine: &Engine,
    name: &str,
) {
    let mut guard = lock_session(session);
    if !guard.portal_names.iter().any(|n| n == name) {
        guard.portal_names.push(name.to_string());
    }
    if engine.explicit_tx_is_active(guard.seq_session_id) {
        let epoch = current_epoch(&guard);
        journal_note(&mut guard, TxOwnedKind::Portal, name, epoch);
    }
}

/// #633: record a DECLAREd cursor under the current epoch, so
/// ROLLBACK TO the creating subtransaction destroys it (the
/// cursor and its portal) exactly as PostgreSQL does.
pub(super) fn note_cursor_declared(
    session: &std::sync::Mutex<SessionState>,
    engine: &Engine,
    name: &str,
) {
    let mut guard = lock_session(session);
    if engine.explicit_tx_is_active(guard.seq_session_id) {
        let epoch = current_epoch(&guard);
        journal_note(&mut guard, TxOwnedKind::Cursor, name, epoch);
    }
}

/// #633: forget one journalled object (Close / SQL CLOSE CURSOR).
/// Epoch-tagged entries make this safe at any point: removing an
/// entry never shifts another object's ownership.
pub(super) fn journal_forget(
    session: &std::sync::Mutex<SessionState>,
    kind: TxOwnedKind,
    name: &str,
) {
    lock_session(session)
        .tx_journal
        .retain(|e| !(e.kind == kind && e.name == name));
}

/// Retag every journal entry owned by one of `from_epochs` to
/// `to_epoch`: RELEASE / same-name-savepoint replacement merges
/// a subtransaction upward, so its objects become the parent's —
/// a later ROLLBACK TO an outer savepoint still destroys them.
pub(super) fn journal_retag_epochs(guard: &mut SessionState, from_epochs: &[u64], to_epoch: u64) {
    if from_epochs.is_empty() {
        return;
    }
    for e in guard.tx_journal.iter_mut() {
        if from_epochs.contains(&e.epoch) {
            e.epoch = to_epoch;
        }
    }
}

/// Drain (remove and return) every journal entry owned by one
/// of `epochs`: the objects a ROLLBACK TO destroys. Side
/// effects on the session maps (cursor registrations, portal
/// name tracking) happen here, under the same lock; the caller
/// removes the drained portals from the wire store.
pub(super) fn journal_drain_epochs(guard: &mut SessionState, epochs: &[u64]) -> Vec<TxOwnedEntry> {
    let mut drained = Vec::new();
    guard.tx_journal.retain(|e| {
        if epochs.contains(&e.epoch) {
            drained.push(e.clone());
            false
        } else {
            true
        }
    });
    for e in &drained {
        match e.kind {
            TxOwnedKind::Cursor => {
                guard.cursors.remove(&e.name);
            }
            TxOwnedKind::Portal => {
                guard.portal_names.retain(|n| n != &e.name);
            }
        }
    }
    drained
}

/// Allocate the epoch id for a newly established savepoint.
pub(super) fn journal_new_savepoint_epoch(guard: &mut SessionState) -> u64 {
    guard.next_subxact += 1;
    guard.next_subxact
}

/// #622/#632: transaction-end cleanup of wire-layer cached state
/// — the ONE place every ending path goes through. Portals die
/// at every transaction end, however it ends (WITH HOLD cursor
/// portals survive a successful COMMIT / idle Sync when
/// `keep_hold_cursors`, re-owned by the session); cursors follow
/// the same rule in `session.cursors`. Prepared statements are
/// session-owned and are deliberately NOT touched here.
pub(super) fn cleanup_after_tx_end<C>(
    client: &mut C,
    session: &std::sync::Mutex<SessionState>,
    keep_hold_cursors: bool,
) where
    C: ClientInfo + ClientPortalStore,
    C::PortalStore: PortalStore,
{
    let portal_names = {
        let mut guard = lock_session(session);
        let hold_names: Vec<String> = if keep_hold_cursors {
            guard
                .cursors
                .iter()
                .filter(|(_, c)| c.hold)
                .map(|(n, _)| n.clone())
                .collect()
        } else {
            Vec::new()
        };
        // Cursors follow their portals: non-HOLD die at every
        // ending, HOLD die at rollback endings (callers also
        // drop them; this keeps the map honest on every path).
        if keep_hold_cursors {
            guard.cursors.retain(|n, _| hold_names.contains(n));
        } else {
            guard.cursors.clear();
        }
        let portal_names: Vec<String> = guard
            .portal_names
            .iter()
            .filter(|n| !hold_names.contains(n))
            .cloned()
            .collect();
        guard.portal_names.retain(|n| hold_names.contains(n));
        guard.tx_journal.clear();
        guard.savepoint_epochs.clear();
        portal_names
    };
    let store = client.portal_store();
    for name in &portal_names {
        store.rm_portal(name);
    }
}

// ---------------------------------------------------------------------------
// Server-side COPY FROM / TO a file (COPY-FILE)
// ---------------------------------------------------------------------------

/// Turn a `copy_file::FileError` into a wire error response.
pub(super) fn file_error_response(e: copy_file::FileError) -> Response {
    Response::Error(Box::new(err_info(e.code, e.message)))
}

/// How one piece of a multi-statement simple Query participates in
/// the implicit-transaction segmentation (issue #378): a string with
/// two or more statements runs as one implicit transaction block, as
/// in PostgreSQL, divided by explicit BEGIN/COMMIT/ROLLBACK pieces.
/// `Boundary` pieces are the statements the explicit-transaction
/// machinery cannot hold, by explicit first-word list (DDL, COPY TO,
/// EXPLAIN, SET ROLE, tier statements, …): inside an *implicit*
/// segment they commit the segment first and then run in autocommit
/// exactly as before this change (a documented deviation from
/// PostgreSQL's transactional DDL — see <https://tsdb.esuyo.com/docs/write/transactions/>); inside
/// an *explicit* block they keep today's publish-first behaviour
/// and no boundary is applied. Every other piece — including ones
/// whose first word is not recognized at all — is `Normal` and runs
/// inside the segment, so an execution error rolls the segment back
/// (#385); syntax errors are caught earlier still, by the
/// whole-string pre-parse in `do_query`.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum SimplePieceKind {
    Normal,
    Boundary,
    Vacuum,
    Begin,
    Commit,
    Rollback,
    Savepoint,
}

/// The transaction segment a multi-statement simple Query is
/// currently inside: nothing (autocommit), an implicit segment we
/// opened for this string (committed at the string's end or at a
/// dividing piece, rolled back on error), or an explicit block
/// (opened by a BEGIN piece in this string, converted from an
/// implicit segment by BEGIN, or already open when the string
/// arrived — left open/aborted for the client to end, as in
/// PostgreSQL).
#[derive(Clone, Copy, PartialEq)]
pub(super) enum SimpleSeg {
    None,
    Implicit,
    Explicit,
}

pub(super) fn simple_piece_kind(sql: &str) -> SimplePieceKind {
    match classify(sql) {
        SessionCmd::Begin => SimplePieceKind::Begin,
        SessionCmd::Commit => SimplePieceKind::Commit,
        SessionCmd::Rollback => SimplePieceKind::Rollback,
        SessionCmd::Savepoint(_)
        | SessionCmd::ReleaseSavepoint(_)
        | SessionCmd::RollbackToSavepoint(_) => SimplePieceKind::Savepoint,
        SessionCmd::CopyOut(_) | SessionCmd::RoleSet(_) => SimplePieceKind::Boundary,
        // COPY FROM in a multi-statement string is rejected before
        // the loop (existing wire limitation); Boundary is defensive.
        SessionCmd::CopyIn(_) => SimplePieceKind::Boundary,
        SessionCmd::Set(_)
        | SessionCmd::SetLocal(_)
        | SessionCmd::Reset(_)
        | SessionCmd::Show(_)
        | SessionCmd::ShowAll
        | SessionCmd::LockTable { .. }
        | SessionCmd::DiscardAll
        | SessionCmd::DiscardOther(_)
        | SessionCmd::Deallocate(_)
        | SessionCmd::Declare { .. }
        | SessionCmd::Fetch { .. }
        | SessionCmd::Move { .. }
        | SessionCmd::Close(_)
        | SessionCmd::Listen(_)
        | SessionCmd::Unlisten(_)
        | SessionCmd::Notify { .. }
        | SessionCmd::ListenBad(_)
        | SessionCmd::CopyBad(..)
        | SessionCmd::Unsupported(_) => SimplePieceKind::Normal,
        SessionCmd::Other => {
            let (word, _) = first_word(strip_leading_comments(sql));
            match word.as_str() {
                "VACUUM" => SimplePieceKind::Vacuum,
                // The explicit boundary list: statements the
                // explicit-transaction machinery cannot hold (the
                // DDL/layout plan kinds plus EXPLAIN and the
                // tier/verify admin forms the engine intercepts
                // before its parser). `SET`/`SHOW` reach this arm
                // only as SET TIER / SHOW TIERS. Everything else —
                // known DML and unrecognized first words alike — is
                // Normal: it runs inside the segment and any error
                // (unsupported statement, plan failure) rolls the
                // segment back instead of committing its prefix
                // (#385). Syntax errors never reach here: the
                // whole-string pre-parse in `do_query` rejects them
                // before anything executes.
                "CREATE" | "DROP" | "ALTER" | "REFRESH" | "SEAL" | "COMPRESS" | "BACKUP"
                | "EXPLAIN" | "ANALYZE" | "CLUSTER" | "REINDEX" | "GRANT" | "REVOKE"
                | "COMMENT" | "CALL" | "DO" | "CHECKPOINT" | "VERIFY" | "MOVE" | "SET" | "SHOW" => {
                    SimplePieceKind::Boundary
                }
                _ => SimplePieceKind::Normal,
            }
        }
    }
}

/// Open an implicit segment for this simple Query string: the same
/// session bookkeeping as the BEGIN arm (parameter snapshot for
/// transactional SET, savepoint/local state cleared), then the
/// engine staging buffer. No wire response is produced for the
/// implicit open itself.
pub(super) fn implicit_tx_begin(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
) {
    let sid = {
        let mut guard = lock_session(session);
        guard.tx_params_snapshot = Some(guard.params.clone());
        guard.savepoint_params.clear();
        guard.savepoint_epochs.clear();
        guard.tx_journal.clear();
        guard.tx_local_params.clear();
        guard.tx_local_saved.clear();
        guard.wrote_in_tx = false;
        guard.seq_session_id
    };
    inner.engine.explicit_tx_begin(sid);
}

/// Report an exact publish seq to the client as
/// `esuyo_last_write_seq` (#499 round 3). The seq comes from the
/// engine's per-session publish marker — the record THIS
/// statement published — never from the node-global counter and
/// never from classifying SQL text or command tags.
pub(super) async fn feed_write_seq<C>(client: &mut C, seq: u64)
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let _ = client
        .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
            "esuyo_last_write_seq".to_string(),
            seq.to_string(),
        )))
        .await;
}

/// Report this node's current write seq to the client as
/// `esuyo_last_write_seq` (#499). Callers invoke this ONLY at a
/// publish point for writes THIS session made (explicit COMMIT
/// of a non-empty staged buffer, implicit-segment commit): a
/// session that wrote nothing must never adopt a concurrent
/// writer's seq as its read-your-writes barrier, so no caller
/// may infer attribution from the global counter merely moving
/// during a statement. Autocommit statements use
/// [`feed_write_seq`] with the engine-attributed seq instead.
pub(super) async fn feed_last_write_seq<C>(inner: &Arc<ServerInner>, client: &mut C)
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if let Some(state) = inner.replication_state() {
        let _ = client
            .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                "esuyo_last_write_seq".to_string(),
                state.last_write_seq().to_string(),
            )))
            .await;
    }
}

/// Commit an implicit segment through the same atomic publish as
/// COMMIT, with the COMMIT arm's session cleanup. On failure the
/// staged rows are already discarded by the failed publish (the
/// engine ends the block either way), so the session parameters
/// restore to the segment snapshot exactly as a rollback would.
pub(super) async fn implicit_tx_commit<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
) -> Result<(), ErrorInfo>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    drop_cursors_at_commit(session);
    let sid = lock_session(session).seq_session_id;
    // This session's own staged writes, captured before the commit
    // drains the buffer: attribution for the barrier report below
    // (#499 round 2, review B2).
    let had_staged_writes = inner.engine.explicit_tx_buffer_nonempty(sid);
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let tok = arming.token.clone();
    let engine = inner.engine.clone();
    let outcome = spawn_engine_blocking(true, move || {
        let r = engine.explicit_tx_commit(sid, Some(tok.as_ref()));
        implicit_commit_panic_after_if_armed();
        r
    })
    .await;
    arming.abort();
    lock_session(session).wrote_in_tx = false;
    match outcome {
        Ok(Ok(rows)) => {
            // Publish point for this session's staged writes:
            // report the seq the publish reached.
            if rows > 0 || had_staged_writes {
                feed_last_write_seq(inner, client).await;
            }
            end_tx_params(session, false);
            // #622: the segment's portals die with it (hold
            // cursors survive, as at COMMIT).
            cleanup_after_tx_end(client, session, true);
            Ok(())
        }
        Ok(Err(e)) => {
            drop_all_cursors(session);
            end_tx_params(session, true);
            cleanup_after_tx_end(client, session, false);
            Err(map_engine_error(&e))
        }
        Err(_) => {
            drop_all_cursors(session);
            end_tx_params(session, true);
            cleanup_after_tx_end(client, session, false);
            // Twin of the explicit COMMIT arm (query.rs): a panicked
            // publish task may have committed (#688 F1).
            Err(err_info(
                "40003",
                "internal error during COMMIT; outcome unknown — check \
                 whether the transaction committed before retrying"
                    .to_string(),
            ))
        }
    }
}

/// Roll back an implicit segment (statement error or a piece that
/// cannot run inside the implicit block): staged rows are discarded
/// invisibly, session parameters restore, cursors die, and any
/// publish-first effects a piece inside the segment nevertheless
/// applied are reported in a WARNING exactly as the ROLLBACK arm
/// reports them for an explicit block.
pub(super) async fn implicit_tx_rollback<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
) where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    drop_all_cursors(session);
    let sid = lock_session(session).seq_session_id;
    let effects = inner.engine.explicit_tx_rollback(sid);
    lock_session(session).wrote_in_tx = false;
    end_tx_params(session, true);
    // #622: portals (and any in-segment statements) die with the
    // segment, exactly as at an explicit ROLLBACK.
    cleanup_after_tx_end(client, session, false);
    if !effects.is_empty() {
        send_notice(
            client,
            "01000",
            &format!(
                "ROLLBACK discarded all staged changes. The following \
                 changes remain applied and were NOT rolled back: {}",
                effects.join("; ")
            ),
        )
        .await;
    }
}

/// Remove and count pending NoData markers for execute `seq`.
/// Markers arrive in nondecreasing seq order and flushes emit in
/// seq order, so matching markers are always at the front.
pub(super) fn take_no_data_markers(session: &std::sync::Mutex<SessionState>, seq: usize) -> usize {
    let mut g = lock_session(session);
    let mut n = 0;
    while g.deferred_no_data.front() == Some(&seq) {
        g.deferred_no_data.pop_front();
        n += 1;
    }
    n
}

/// pgwire's unnamed portal may arrive as a missing name, an empty
/// string (what real clients send), or the internal default constant.
pub(super) fn is_unnamed_portal(name: Option<&str>) -> bool {
    match name {
        None | Some("") => true,
        Some(n) => n == pgwire::api::DEFAULT_NAME,
    }
}

/// Upper bound for a single Execute's row limit. pgwire pre-allocates a
/// `Vec` with `max_rows as usize` capacity when fetching a portal, so a
/// hostile negative value (cast to `usize::MAX`) panics with "capacity
/// overflow" and a huge positive value reserves gigabytes. PostgreSQL
/// treats `max_rows <= 0` as "unlimited"; normalize anything past this
/// cap to 0 (unlimited) before delegating to pgwire.
pub(super) const MAX_EXECUTE_ROWS: i32 = 1_000_000;

/// Small-packet bound pgwire applies to message types other than
/// Query/Parse/Bind/CopyData (and to the startup packet itself).
pub(super) const SMALL_PACKET_LIMIT: usize = 10_000;

/// Drain this client's pending `LISTEN` notifications onto its
/// sink as `NotificationResponse` (`'A'`) messages (review N4).
/// Called inside the message handlers at the exact points
/// PostgreSQL delivers them: after the statement's responses
/// (CommandComplete) and *before* ReadyForQuery, in both the
/// simple-query and extended (Sync) paths — so the wire order is
/// `C, A, Z`. The idle/off-cycle pump
/// ([`pump_pending_notifications`]) keeps working between
/// messages for clients that send nothing.
pub(super) async fn pump_notifications_for_client<C>(
    client: &mut C,
    inner: &ServerInner,
) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let session = session_state(client, &inner.engine);
    let sid = lock_session(&session).seq_session_id;
    for n in inner.engine.notify_drain(sid) {
        client
            .send(PgWireBackendMessage::NotificationResponse(
                NotificationResponse::new(n.pid, n.channel, n.payload),
            ))
            .await?;
    }
    Ok(())
}

/// Set PostgreSQL's aborted-transaction status and release the failed
/// statement's locks/notifications immediately on an extended-protocol
/// error path (review N1). Handlers that return `PgWireError`
/// directly bypass `handle_sql`'s cleanup, so every such path calls this.
pub(super) fn mark_extended_error<C>(client: &mut C, inner: &Arc<ServerInner>)
where
    C: ClientInfo,
{
    let session = session_state(client, &inner.engine);
    let sid = lock_session(&session).seq_session_id;
    if client.transaction_status() == TransactionStatus::Transaction {
        client.set_transaction_status(TransactionStatus::Error);
    }
    inner.engine.explicit_tx_mark_aborted(sid);
}

/// #596: reconcile the wire transaction status with the engine
/// at an extended-protocol Sync after an error. pgwire maps every
/// extended `Response::Error` from a Transaction snapshot to the
/// aborted state ('E'), but a COMMIT (or END) whose publish fails
/// has already ENDED the engine block (`explicit_tx_commit`
/// removes it before publishing, whatever the error — 40001
/// schema change, a constraint, outcome-unknown, a read-only
/// node, …), so PostgreSQL and the simple protocol (whose
/// replicated `_on_query` derives the same byte from
/// `explicit_tx_is_active`) report idle ('I') there and the next
/// BEGIN works. This is that same engine check for the extended
/// protocol. It runs only when the status is Error — the success
/// path never pays for it (and `explicit_tx_is_active` itself is
/// one relaxed atomic load when no block is open anywhere).
pub(super) fn reconcile_tx_status_after_error<C>(client: &mut C, inner: &Arc<ServerInner>)
where
    C: ClientInfo,
{
    if client.transaction_status() != TransactionStatus::Error {
        return;
    }
    let session = session_state(client, &inner.engine);
    let sid = lock_session(&session).seq_session_id;
    if !inner.engine.explicit_tx_is_active(sid) {
        client.set_transaction_status(TransactionStatus::Idle);
    }
}

/// Send every pending `LISTEN` notification for this connection's
/// session as `NotificationResponse` (`'A'`) messages. Called only
/// at points where no other backend output is outstanding: after
/// a simple Query or extended Sync completes, and while the
/// client is idle between frontend messages. Returns false when
/// the socket write fails (the connection is then closed).
async fn pump_pending_notifications(
    socket: &mut Framed<LimitedFrameStream, PgWireMessageServerCodec<PgStatement>>,
    inner: &ServerInner,
) -> bool {
    let session = {
        let client = &socket.codec().client_info;
        client
            .session_extensions()
            .get::<std::sync::Mutex<SessionState>>()
    };
    let Some(session) = session else {
        return true; // no session state yet: nothing can be pending
    };
    let sid = lock_session(&session).seq_session_id;
    for n in inner.engine.notify_drain(sid) {
        let msg = PgWireBackendMessage::NotificationResponse(NotificationResponse::new(
            n.pid, n.channel, n.payload,
        ));
        if socket.send(msg).await.is_err() {
            return false;
        }
    }
    true
}

pub(super) async fn handle_connection(
    tcp: TcpStream,
    inner: Arc<ServerInner>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) {
    let _ = tcp.set_nodelay(true);
    let peer_addr = match tcp.peer_addr() {
        Ok(addr) => addr,
        Err(_) => return,
    };
    // No TLS is offered (see module docs): wrap the socket in the
    // transport frame limiter and run the plaintext negotiation loop
    // ourselves (refuse SSL/GSS requests with 'N', then await Startup).
    let limited = LimitedFrameStream::with_budget_and_timeout(
        tcp,
        inner.config.max_message_bytes,
        Arc::clone(&inner.frame_budget),
        Duration::from_secs(inner.config.frame_read_timeout_secs),
    );
    let mut socket = Framed::new(
        limited,
        PgWireMessageServerCodec::new(DefaultClient::new(peer_addr, false)),
    );
    socket
        .codec()
        .client_info
        .session_extensions()
        .insert::<PermitSlot>(PermitSlot::new(permit));
    // Push the write backpressure boundary out from tokio-util's
    // 8 KiB default (see WRITE_BACKPRESSURE_BYTES): large results
    // would otherwise flush the socket every ~85 rows. The buffer
    // only grows to the boundary as data is actually fed.
    socket.set_backpressure_boundary(WRITE_BACKPRESSURE_BYTES);
    // One deadline for the whole negotiation: repeating SSL/GSS
    // requests must not extend it.
    let negotiation_deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let msg = match tokio::time::timeout_at(negotiation_deadline, socket.next()).await {
            Ok(m) => m,
            Err(_) => return,
        };
        match msg {
            Some(Ok(PgWireFrontendMessage::SslNegotiation(
                SslNegotiationMetaMessage::PostgresSsl(_),
            ))) => {
                if socket
                    .send(PgWireBackendMessage::SslResponse(SslResponse::Refuse))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Some(Ok(PgWireFrontendMessage::SslNegotiation(
                SslNegotiationMetaMessage::PostgresGss(_),
            ))) => {
                if socket
                    .send(PgWireBackendMessage::GssEncResponse(GssEncResponse::Refuse))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            // `None` meta-message: the buffered bytes are the Startup
            // (or Cancel) packet itself, left unconsumed by the codec.
            Some(Ok(PgWireFrontendMessage::SslNegotiation(SslNegotiationMetaMessage::None))) => {
                break
            }
            _ => return,
        }
    }
    socket.set_state(pgwire::api::PgWireConnectionState::AwaitingStartup);
    let backend = Arc::new(Backend {
        inner: inner.clone(),
    });
    let startup_handler = Arc::new(EnumStartupHandler {
        inner: inner.clone(),
    });
    let copy_handler = Arc::new(EsuyoCopyHandler {
        inner: inner.clone(),
    });
    let cancel_handler = Arc::new(DefaultCancelHandler::new(inner.manager.clone()));
    // True when the last frontend message ended at a sync point
    // (simple Query or extended Sync): only then may pending
    // LISTEN notifications be inserted between messages.
    let mut notify_pump_ok = false;
    // True between the first extended-protocol message of a cycle
    // (Parse/Bind/Describe/Execute/Close/FunctionCall) and its Sync
    // (#344): the idle timers measure time *between* statements, so
    // they stay disarmed while a cycle is in progress — exactly as
    // NOTIFY delivery is suppressed mid-cycle (`notify_pump_ok`).
    let mut ext_in_progress = false;
    // Cached session-state Arc and resolved idle timeouts (#344
    // speed follow-up): resolving per wait re-locks the session and
    // GUC stores on every CopyData frame, which measurably taxed
    // COPY FROM STDIN. The cache is invalidated at every sync point
    // (simple Query / Sync), the only messages that can carry a
    // SET/RESET/set_config; CopyData/Parse/Bind/Execute frames
    // between sync points cannot change the values.
    let mut idle_session_arc: Option<Arc<std::sync::Mutex<SessionState>>> = None;
    let mut idle_resolved: Option<(u64, u64)> = None;
    // Startup-packet user for authentication error messages: pgwire's
    // SCRAM failure path names the client-first `n=` user, which stock
    // clients (psycopg/tokio-postgres) leave empty.
    let mut auth_startup_user: Option<String> = None;
    loop {
        let awaiting_startup = matches!(
            socket.codec().client_info.state,
            pgwire::api::PgWireConnectionState::AwaitingStartup
                | pgwire::api::PgWireConnectionState::AuthenticationInProgress
        );
        // Until the handshake finishes, the transport frame scanner keeps
        // every message type at the small-packet bound. Once the state
        // leaves AwaitingStartup/AuthenticationInProgress, lift that bound
        // for Bind/CopyData bulk data (the handshake itself never needs a
        // large frame).
        if !awaiting_startup {
            socket.get_mut().scanner.authenticated();
        }
        let idle = inner.config.idle_timeout_secs;
        // Set when an idle timeout expires during the wait below: the
        // (SQLSTATE, message) of the FATAL error to send before
        // closing. Closing drops the socket (and with it the session
        // state), which rolls the transaction back and releases every
        // lock/staged write exactly as a disconnect does.
        let mut idle_kill: Option<(&'static str, &'static str)> = None;
        let msg = if awaiting_startup {
            match tokio::time::timeout(STARTUP_TIMEOUT, socket.next()).await {
                Ok(m) => m,
                Err(_) => break,
            }
        } else {
            // Post-authentication wait with a 10ms tick: while
            // the client waits for its next command (nothing
            // outstanding), drain pending LISTEN notifications
            // onto the wire — the asynchronous delivery point.
            // Delivery is suppressed mid-extended-cycle (only
            // after a simple Query or a Sync, see `notify_pump_ok`).
            //
            // The same tick enforces `idle_in_transaction_session_timeout`
            // (25P03, while idle in a transaction block incl. the
            // failed-transaction state) and `idle_session_timeout`
            // (57P05, while idle outside one). The timers measure
            // idle time between statements only (#344): they never
            // fire during a query (processed before this wait),
            // while a COPY FROM STDIN is streaming, or mid
            // extended-protocol cycle (`ext_in_progress`); the
            // deadline re-arms after CopyDone/Sync. No timer task is
            // spawned: when both values are 0 (the default) the
            // checks below are inert per tick on a tick that already
            // exists for notifications.
            let wait_start = tokio::time::Instant::now();
            let idle_deadline =
                (idle > 0).then(|| tokio::time::Instant::now() + Duration::from_secs(idle));
            let session = match &idle_session_arc {
                Some(s) => s.clone(),
                None => {
                    let s = session_state(&socket.codec().client_info, &inner.engine);
                    idle_session_arc = Some(s.clone());
                    s
                }
            };
            let (idle_in_tx_ms, idle_session_ms) = match idle_resolved {
                Some(v) => v,
                None => {
                    let v = (
                        resolve_session_timeout_ms(
                            &inner,
                            &session,
                            "idle_in_transaction_session_timeout",
                            inner.config.idle_in_transaction_timeout_ms,
                        ),
                        resolve_session_timeout_ms(
                            &inner,
                            &session,
                            "idle_session_timeout",
                            inner.config.idle_session_timeout_ms,
                        ),
                    );
                    idle_resolved = Some(v);
                    v
                }
            };
            let idle_in_tx_deadline = (idle_in_tx_ms > 0)
                .then(|| wait_start.checked_add(Duration::from_millis(idle_in_tx_ms)))
                .flatten();
            let idle_session_deadline = (idle_session_ms > 0)
                .then(|| wait_start.checked_add(Duration::from_millis(idle_session_ms)))
                .flatten();
            loop {
                match tokio::time::timeout(Duration::from_millis(10), socket.next()).await {
                    Ok(m) => break m,
                    Err(_) => {
                        let now = tokio::time::Instant::now();
                        if idle_deadline.is_some_and(|d| now >= d) {
                            break None;
                        }
                        // #344: the timers measure idle time between
                        // statements only. While a COPY FROM STDIN is
                        // streaming (CopyData gaps are not idleness)
                        // or an extended-protocol cycle is in
                        // progress (Parse…Sync), stay disarmed; the
                        // deadline re-arms at the next wait after
                        // CopyDone/Sync because `wait_start` resets
                        // per message.
                        let timers_armed = !ext_in_progress
                            && !matches!(
                                socket.codec().client_info.state,
                                pgwire::api::PgWireConnectionState::CopyInProgress(_)
                            );
                        if timers_armed
                            && idle_in_tx_deadline.is_some_and(|d| now >= d)
                            && matches!(
                                socket.transaction_status(),
                                TransactionStatus::Transaction | TransactionStatus::Error
                            )
                        {
                            idle_kill = Some((
                                "25P03",
                                "terminating connection due to idle-in-transaction timeout",
                            ));
                            break None;
                        }
                        if timers_armed
                            && idle_session_deadline.is_some_and(|d| now >= d)
                            && socket.transaction_status() == TransactionStatus::Idle
                        {
                            idle_kill = Some((
                                "57P05",
                                "terminating connection due to idle session timeout",
                            ));
                            break None;
                        }
                        if notify_pump_ok && !pump_pending_notifications(&mut socket, &inner).await
                        {
                            return;
                        }
                    }
                }
            }
        };
        if let Some((code, message)) = idle_kill {
            let info = ErrorInfo::new(
                SEVERITY_FATAL.to_string(),
                code.to_string(),
                message.to_string(),
            );
            let _ = socket
                .send(PgWireBackendMessage::ErrorResponse(info.into()))
                .await;
            break;
        }
        let msg = match msg {
            Some(Ok(m)) => m,
            Some(Err(e)) if format!("{e}").contains("exceeds the maximum message size") => {
                // Transport-level oversize rejection: report the same
                // SQLSTATE the handler-level check uses, then close
                // (the stream is desynchronized by the skipped frame).
                let info = err_info(
                    "54000",
                    "statement exceeds the maximum message size".to_string(),
                );
                let _ = socket
                    .send(PgWireBackendMessage::ErrorResponse(info.into()))
                    .await;
                let tx_status = socket.transaction_status();
                let _ = socket
                    .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                        tx_status,
                    )))
                    .await;
                break;
            }
            Some(Err(_)) => {
                // Malformed length field / truncated or undecodable
                // body (e.g. a negative Query length, or an element
                // count larger than the frame): report a protocol
                // violation instead of closing silently. pgwire has
                // consumed the whole frame on a decode error, but we
                // still close afterwards: a client that got framing
                // wrong cannot be trusted to resynchronize.
                let info = err_info("08P01", "invalid frontend message".to_string());
                let _ = socket
                    .send(PgWireBackendMessage::ErrorResponse(info.into()))
                    .await;
                break;
            }
            _ => break,
        };
        if matches!(msg, PgWireFrontendMessage::Terminate(_)) {
            break;
        }
        if let PgWireFrontendMessage::Startup(ref startup) = msg {
            if let Some(user) = startup.parameters.get("user") {
                auth_startup_user = Some(user.clone());
            }
        }
        let is_cancel = matches!(msg, PgWireFrontendMessage::CancelRequest(_));
        let is_extended = match socket.codec().client_info.state {
            pgwire::api::PgWireConnectionState::CopyInProgress(b) => b,
            _ => msg.is_extended_query(),
        };
        let at_sync_point = matches!(
            msg,
            PgWireFrontendMessage::Query(_) | PgWireFrontendMessage::Sync(_)
        );
        let msg_is_extended = msg.is_extended_query();
        let result = process_message(
            msg,
            &mut socket,
            startup_handler.clone(),
            backend.clone(),
            backend.clone(),
            copy_handler.clone(),
            cancel_handler.clone(),
        )
        .await;
        if let Err(e) = result {
            if socket
                .codec()
                .client_info
                .session_extensions()
                .get::<SilentAuthDrop>()
                .is_some()
            {
                // Parked-budget-full verified failure: close with no
                // answer after the horizon hold.
                break;
            }
            let e = match e {
                PgWireError::InvalidPassword(who) => {
                    // Match PostgreSQL's message (lowercase, startup user)
                    // instead of pgwire's Display text + empty SCRAM user.
                    let name = match auth_startup_user.as_deref() {
                        Some(u) if !u.is_empty() => u.to_string(),
                        _ => who,
                    };
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        "FATAL".to_string(),
                        "28P01".to_string(),
                        format!("password authentication failed for user \"{name}\""),
                    )))
                }
                other => other,
            };
            let fatal = e.is_fatal();
            if process_error(&mut socket, e, is_extended).await.is_err() {
                break;
            }
            if fatal {
                break;
            }
        }
        if at_sync_point {
            ext_in_progress = false;
            idle_resolved = None;
        } else if msg_is_extended {
            ext_in_progress = true;
        }
        notify_pump_ok = at_sync_point
            && !matches!(
                socket.codec().client_info.state,
                pgwire::api::PgWireConnectionState::CopyInProgress(_)
            );
        if notify_pump_ok && !pump_pending_notifications(&mut socket, &inner).await {
            break;
        }
        if is_cancel {
            break;
        }
    }
}
