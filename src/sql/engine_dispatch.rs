use super::*;

/// Case-insensitive ASCII prefix strip without allocating (#238):
/// the statement-dispatch gates used to lowercase the WHOLE SQL
/// text (`sql.to_ascii_lowercase()`) just to test a keyword prefix,
/// copying e.g. a ~79 KB batch INSERT six times per statement.
/// Slicing the original text and comparing only the keyword bytes
/// (`eq_ignore_ascii_case`) decides the same prefixes: for ASCII
/// keywords this matches exactly what lowercasing-then-`strip_prefix`
/// matched (including bug-compatible non-word-boundary matches such
/// as `TABLEX`), and string literals / quoted identifiers later in
/// the statement are never inspected by these prefix tests.
pub(super) fn strip_prefix_ci<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let head = s.get(..kw.len())?;
    if head.eq_ignore_ascii_case(kw) {
        Some(&s[kw.len()..])
    } else {
        None
    }
}

/// Case-insensitive ASCII suffix strip without allocating (#238);
/// see [`strip_prefix_ci`].
pub(super) fn strip_suffix_ci<'a>(s: &'a str, suffix: &str) -> Option<&'a str> {
    let start = s.len().checked_sub(suffix.len())?;
    let tail = s.get(start..)?;
    if tail.eq_ignore_ascii_case(suffix) {
        Some(&s[..start])
    } else {
        None
    }
}

/// First byte index of `needle` (ASCII, case-insensitive) in
/// `haystack`, without allocating (#238). Semantically the
/// allocation-free equivalent of
/// `haystack.to_ascii_lowercase().find(needle)`: ASCII needle bytes
/// cannot match inside a multi-byte UTF-8 sequence, so byte indices
/// align with the original text. Candidates for the first needle
/// byte come from `memchr` (the crate is already a direct
/// dependency for the COPY parser).
pub(super) fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    let needle_bytes = needle.as_bytes();
    if needle_bytes.is_empty() {
        return Some(0);
    }
    if needle_bytes.len() > haystack.len() {
        return None;
    }
    let bytes = haystack.as_bytes();
    let first = needle_bytes[0];
    let lo = first.to_ascii_lowercase();
    let hi = first.to_ascii_uppercase();
    let matches_at = |pos: usize| -> bool {
        bytes
            .get(pos..pos + needle_bytes.len())
            .is_some_and(|w| w.eq_ignore_ascii_case(needle_bytes))
    };
    if lo == hi {
        for pos in memchr::memchr_iter(first, bytes) {
            if matches_at(pos) {
                return Some(pos);
            }
        }
    } else {
        for pos in memchr::memchr2_iter(lo, hi, bytes) {
            if matches_at(pos) {
                return Some(pos);
            }
        }
    }
    None
}

/// Whether `haystack` contains `needle` under ASCII
/// case-insensitive matching, without allocating (#238); see
/// [`find_ascii_ci`]. Callers that historically lowercased the
/// whole text only to run `contains` keep the identical matching
/// semantics (including matches inside string literals).
pub(super) fn contains_ascii_ci(haystack: &str, needle: &str) -> bool {
    find_ascii_ci(haystack, needle).is_some()
}

impl Engine {
    /// `SET [SESSION|LOCAL] TIME ZONE …`, `SET timezone …`,
    /// `RESET TIME ZONE|timezone`, `SHOW TIME ZONE|timezone` for the
    /// embedded API: the session zone lives in `tz`'s thread-local
    /// (the pgwire server enters its per-connection zone around each
    /// blocking call instead). Anything else falls through.
    pub(super) fn try_tz_statement(&self, sql: &str) -> Result<Option<QueryResult>> {
        fn first(s: &str) -> (&str, &str) {
            let s = s.trim_start();
            match s.find(|c: char| c.is_whitespace()) {
                Some(p) => (&s[..p], s[p..].trim_start()),
                None => (s, ""),
            }
        }
        fn strip_value_prefix(mut rest: &str) -> &str {
            if let Some(r) = rest.strip_prefix('=') {
                return r.trim_start();
            }
            let (w, after) = first(rest);
            if w.eq_ignore_ascii_case("to") {
                rest = after;
            }
            rest
        }
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let (word, mut rest) = first(trimmed);
        let tag = |t: &str| {
            Ok(Some(QueryResult::Command {
                tag: t.to_string(),
                rows_affected: 0,
            }))
        };
        if word.eq_ignore_ascii_case("set") {
            // Comments between tokens are whitespace (#582).
            let (w, after) = first(session_guc::skip_ws_and_comments(rest));
            let mut is_local = false;
            if w.eq_ignore_ascii_case("session") || w.eq_ignore_ascii_case("local") {
                is_local = w.eq_ignore_ascii_case("local");
                rest = after;
            }
            let (w1, after1) = first(session_guc::skip_ws_and_comments(rest));
            // Quoted identifier spellings fold to the same name
            // (#559): `SET "port"` tokenizes here as `"port"`.
            let w1_name = session_guc::guc_name_token(w1).0;
            if let Some(msg) = session_guc::immutable_setting_message(&w1_name) {
                // Embedded SET of a start-only GUC (55P02, #550).
                return Err(crate::error::Error::ParameterCannotBeChanged(msg));
            }
            // Round 2 (F1): embedded `SET` of an integer-ms timeout
            // GUC validates/canonicalises with the shared PG grammar
            // (22023 on bad values) into the session store, instead
            // of falling through to be acked and ignored.
            {
                let lname = w1.to_ascii_lowercase();
                if session_guc::is_timeout_guc(&lname) {
                    let value = strip_value_prefix(after1);
                    let name = value.trim().trim_matches(|c| c == '\'' || c == '"');
                    if name.eq_ignore_ascii_case("default") {
                        session_guc::current_reset(Some(&lname));
                    } else {
                        let canon = session_guc::canonical_timeout_guc_value(&lname, name)
                            .map_err(|e| {
                                crate::error::Error::InvalidParameterValue(e.message(&lname, name))
                            })?;
                        session_guc::current_set(&lname, &canon, is_local);
                    }
                    return tag("SET");
                }
            }
            // SET intervalstyle / datestyle: validate
            // eagerly (22023-style error) instead of accepting bogus
            // values silently.
            if w1.eq_ignore_ascii_case("intervalstyle") || w1.eq_ignore_ascii_case("datestyle") {
                let value = strip_value_prefix(after1);
                let name = value.trim().trim_matches(|c| c == '\'' || c == '"');
                if name.eq_ignore_ascii_case("default") {
                    if w1.eq_ignore_ascii_case("intervalstyle") {
                        tz::set_current_interval_style(tz::IntervalStyle::Postgres);
                    } else {
                        tz::set_current_datestyle("ISO, MDY");
                    }
                } else if w1.eq_ignore_ascii_case("intervalstyle") {
                    match tz::canonical_intervalstyle(name) {
                        Some(c) => {
                            tz::set_current_interval_style(
                                tz::IntervalStyle::parse(&c).unwrap_or(tz::IntervalStyle::Postgres),
                            );
                        }
                        None => {
                            return Err(crate::error::Error::TypeError(format!(
                                "invalid value for parameter \"intervalstyle\": \"{name}\""
                            )))
                        }
                    }
                } else {
                    match tz::canonical_datestyle(name) {
                        Some(c) => tz::set_current_datestyle(&c),
                        None => {
                            return Err(crate::error::Error::TypeError(format!(
                                "invalid value for parameter \"datestyle\": \"{name}\""
                            )))
                        }
                    }
                }
                return tag("SET");
            }
            let zone_value: Option<&str> = if w1.eq_ignore_ascii_case("time") {
                let (w2, after2) = first(after1);
                if w2.eq_ignore_ascii_case("zone") {
                    Some(strip_value_prefix(after2))
                } else {
                    None
                }
            } else if w1.eq_ignore_ascii_case("timezone") {
                Some(strip_value_prefix(after1))
            } else {
                None
            };
            let Some(value) = zone_value else {
                return Ok(None);
            };
            let name = value.trim().trim_matches(|c| c == '\'' || c == '"');
            if name.eq_ignore_ascii_case("default") {
                tz::set_current_zone("UTC")?;
            } else if let Some(offset_name) = tz::zone_name_from_interval_text(value) {
                // `SET TIME ZONE INTERVAL '5 hours'` (PostgreSQL form).
                tz::set_current_zone(&offset_name)?;
            } else {
                tz::set_current_zone(name)?;
            }
            return tag("SET");
        }
        if word.eq_ignore_ascii_case("reset") {
            let (w, after) = first(session_guc::skip_ws_and_comments(rest));
            if w.eq_ignore_ascii_case("session") || w.eq_ignore_ascii_case("local") {
                rest = after;
            }
            let (w1, after1) = first(session_guc::skip_ws_and_comments(rest));
            let w1_name = session_guc::guc_name_token(w1).0;
            if let Some(msg) = session_guc::immutable_setting_message(&w1_name) {
                // Embedded single-name RESET of a start-only GUC
                // refuses like SET (55P02); RESET ALL below is
                // unaffected (`all` is not an immutable name).
                return Err(crate::error::Error::ParameterCannotBeChanged(msg));
            }
            let is_tz = w1.eq_ignore_ascii_case("timezone")
                || (w1.eq_ignore_ascii_case("time")
                    && first(after1).0.eq_ignore_ascii_case("zone"));
            if w1.eq_ignore_ascii_case("intervalstyle") {
                tz::set_current_interval_style(tz::IntervalStyle::Postgres);
                session_guc::current_reset(Some("intervalstyle"));
                return tag("RESET");
            }
            if w1.eq_ignore_ascii_case("datestyle") {
                tz::set_current_datestyle("ISO, MDY");
                session_guc::current_reset(Some("datestyle"));
                return tag("RESET");
            }
            if w1.eq_ignore_ascii_case("all") && after1.trim().is_empty() {
                // Embedded `RESET ALL`: forget this session's
                // set_config values too (#176 store), then round 2:
                // re-resolve the login owner's role limits through
                // the one resolver (PG boot-value restore).
                session_guc::current_reset(None);
                let sid = super::sequences::current_session_id();
                let owner = self.identity_for_session(sid).login_user;
                self.resolve_role_limits_store(sid, &owner, &super::session_guc::ROLE_LIMIT_GUCS);
                return tag("RESET");
            }
            if !is_tz {
                // `RESET ROLE` / `RESET SESSION AUTHORIZATION` are
                // engine-owned identity statements: fall through to
                // `try_role_statement` instead of resetting a GUC
                // named "role"/"authorization".
                if w1.eq_ignore_ascii_case("role") || w1.eq_ignore_ascii_case("authorization") {
                    return Ok(None);
                }
                // Embedded generic `RESET <name>` for values installed
                // by set_config in this session (#176 store).
                let name = w1.trim().trim_matches('"').to_ascii_lowercase();
                if !name.is_empty() && after1.trim().is_empty() {
                    session_guc::current_reset(Some(&name));
                    // Round 2: resetting a limit name re-resolves
                    // the login owner's stored value for it.
                    if let Some(&guc) = super::session_guc::ROLE_LIMIT_GUCS
                        .iter()
                        .find(|g| **g == name.as_str())
                    {
                        let sid = super::sequences::current_session_id();
                        let owner = self.identity_for_session(sid).login_user;
                        self.resolve_role_limits_store(sid, &owner, &[guc]);
                    }
                    return tag("RESET");
                }
                return Ok(None);
            }
            tz::set_current_zone("UTC")?;
            session_guc::current_reset(Some("timezone"));
            return tag("RESET");
        }
        if word.eq_ignore_ascii_case("show") {
            let (w1, after1) = first(rest);
            let is_tz = w1.eq_ignore_ascii_case("timezone")
                || (w1.eq_ignore_ascii_case("time")
                    && first(after1).0.eq_ignore_ascii_case("zone"));
            if w1.eq_ignore_ascii_case("intervalstyle") || w1.eq_ignore_ascii_case("datestyle") {
                let (label, value) = if w1.eq_ignore_ascii_case("intervalstyle") {
                    (
                        "intervalstyle",
                        tz::current_interval_style().canonical().to_string(),
                    )
                } else {
                    ("datestyle", tz::current_datestyle())
                };
                let rs = ResultSet::from_rows(
                    vec![label.to_string()],
                    &[SqlType::Text],
                    vec![vec![Value::Text(value)]],
                )?;
                return Ok(Some(QueryResult::Rows(rs)));
            }
            if !is_tz {
                // Embedded `SHOW <name>` for a value installed by
                // set_config in this session (#176 store).
                let name = w1.trim().trim_matches('"').to_ascii_lowercase();
                if !name.is_empty() {
                    if let Some(value) = session_guc::current_value(&name) {
                        let rs = ResultSet::from_rows(
                            vec![name],
                            &[SqlType::Text],
                            vec![vec![Value::Text(value)]],
                        )?;
                        return Ok(Some(QueryResult::Rows(rs)));
                    }
                }
                return Ok(None);
            }
            let rs = ResultSet::from_rows(
                vec!["Time Zone".to_string()],
                &[SqlType::Text],
                vec![vec![Value::Text(tz::current_zone_name())]],
            )?;
            return Ok(Some(QueryResult::Rows(rs)));
        }
        Ok(None)
    }

    /// `SELECT pg_get_serial_sequence('table', 'column')` interception.
    ///
    /// The planner types this function as `Text`; the old evaluator returned
    /// NULL. For a serial column we now return the derived conventional name
    /// `<table>_<column>_seq` (design §10.6, task N4). Only the exact
    /// two-string-literal call is intercepted; every other shape falls
    /// through to the planner stub. A non-serial column returns NULL, as in
    /// PostgreSQL.
    pub(super) fn try_pg_get_serial_sequence(&self, sql: &str) -> Result<Option<QueryResult>> {
        // #238: slice the original text and compare keywords
        // case-insensitively instead of lowercasing the whole
        // statement. Only the (small) literal arguments below are
        // lowercased, exactly as the old whole-text version did.
        let text = sql.trim().trim_end_matches(';').trim();
        let Some(rest) = strip_prefix_ci(text, "select") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = strip_prefix_ci(rest.trim_start(), "pg_get_serial_sequence") else {
            return Ok(None);
        };
        let Some(inner_and_after) = rest.trim_start().strip_prefix('(') else {
            return Ok(None);
        };
        let Some(close) = inner_and_after.find(')') else {
            return Ok(None);
        };
        let tail = inner_and_after[close + 1..].trim();
        // Optional alias only (`AS x` or bare `x`); anything else falls
        // through to the normal planner.
        let alias_ok = if tail.is_empty() {
            true
        } else {
            let alias = match strip_prefix_ci(tail, "as") {
                Some(a) if a.starts_with(char::is_whitespace) => a.trim(),
                _ => tail,
            };
            !alias.is_empty()
                && alias
                    .trim_matches('"')
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
        };
        if !alias_ok {
            return Ok(None);
        }
        let args = &inner_and_after[..close];
        let mut parts = args.split(',').map(str::trim);
        let (Some(table_arg), Some(col_arg)) = (parts.next(), parts.next()) else {
            return Ok(None);
        };
        if parts.next().is_some() {
            return Ok(None);
        }
        let unquote = |s: &str| -> Option<String> {
            let s = s.trim();
            let s = s.strip_prefix('\'')?.strip_suffix('\'')?;
            Some(s.replace("''", "'").to_ascii_lowercase())
        };
        let (Some(table), Some(column)) = (unquote(table_arg), unquote(col_arg)) else {
            return Ok(None);
        };
        let value = match self.lookup_table(&table) {
            Ok(handle) => {
                let serial = handle
                    .schema()
                    .iter()
                    .find(|c| c.name == column)
                    .and_then(|c| {
                        if matches!(c.default, Some(crate::types::ColumnDefault::NextVal(_))) {
                            Some(format!("{}_{}_seq", handle.name(), c.name))
                        } else {
                            None
                        }
                    });
                match serial {
                    Some(name) => Value::Text(name),
                    None => Value::Null,
                }
            }
            Err(_) => Value::Null,
        };
        let rs = ResultSet::from_rows(
            vec!["pg_get_serial_sequence".to_string()],
            &[SqlType::Text],
            vec![vec![value]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// `SELECT esuyo_wait_for_seq(seq, timeout_ms)` interception.
    ///
    /// Only the exact sole-projection shape is intercepted
    /// (optional `::<cast>` and/or alias, optional trailing `;`):
    /// the statement must be that single call and nothing else.
    /// Any other shape — mixed select lists, `FROM`/`WHERE` clauses,
    /// a string literal mentioning the name — falls through to the
    /// normal planner (which rejects the unknown function) instead
    /// of silently swallowing the other columns. Returns BOOLEAN:
    /// `true` when `applied_seq >= seq` was reached within the
    /// timeout, `false` on timeout (see <https://tsdb.esuyo.com/docs/run/replication/>).
    /// On a Raft node whose core has stopped (shut down or
    /// failed-stop, #539) it instead returns a `NotLeader` error
    /// naming the stopped core at once, unless the seq was already
    /// reached. Standalone behaviour is unchanged (`seq == 0`).
    ///
    /// The wait polls `applied_seq` so a cancellation token (wire
    /// CancelRequest / statement deadline) aborts it promptly with
    /// [`Error::Cancelled`] instead of sleeping through the full
    /// timeout — the blocking wait must not outlive a cancel.
    pub(super) fn try_wait_for_seq_text(
        &self,
        sql: &str,
        token: Option<&CancelToken>,
    ) -> Result<Option<QueryResult>> {
        // #238: slice the original text and compare keywords
        // case-insensitively instead of lowercasing the whole
        // statement (byte indices are unchanged either way). The
        // returned alias column name is lowercased below, exactly
        // as the old whole-text version produced it.
        let text = sql.trim().trim_end_matches(';').trim();
        let Some(rest) = strip_prefix_ci(text, "select") else {
            return Ok(None);
        };
        // `select` must be a whole word, then the function name.
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = strip_prefix_ci(rest.trim_start(), "esuyo_wait_for_seq") else {
            return Ok(None);
        };
        let Some(inner_and_after) = rest.trim_start().strip_prefix('(') else {
            return Ok(None);
        };
        let Some(close) = inner_and_after.find(')') else {
            return Ok(None);
        };
        let inner = &inner_and_after[..close];
        let mut tail = inner_and_after[close + 1..].trim();
        // Optional result cast: `::<type>`.
        if let Some(after_cast) = tail.strip_prefix("::") {
            let ty_len = after_cast
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(after_cast.len());
            if ty_len == 0 {
                return Ok(None);
            }
            tail = after_cast[ty_len..].trim();
        }
        // Optional alias: `AS <ident>` or a bare `<ident>`, then end.
        let column = match tail {
            "" => "esuyo_wait_for_seq".to_string(),
            _ => {
                // `AS <ident>` (only when `as` is a whole word, so a
                // bare alias like `asw` keeps its full name).
                let alias = match strip_prefix_ci(tail, "as") {
                    Some(a) if a.starts_with(|c: char| c.is_whitespace()) => a.trim(),
                    _ => tail,
                };
                // The alias must be exactly one identifier token
                // (quoted identifiers keep their quotes stripped).
                if alias.is_empty()
                    || alias.contains(|c: char| c.is_whitespace())
                    || !alias
                        .trim_matches('"')
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
                {
                    return Ok(None);
                }
                alias.trim_matches('"').to_ascii_lowercase()
            }
        };
        let mut parts = inner.split(',').map(|p| p.trim());
        let Some(seq_s) = parts.next() else {
            return Ok(None);
        };
        if parts.clone().count() > 1 {
            return Ok(None);
        }
        let seq: u64 = match seq_s.split("::").next().unwrap_or("").trim().parse() {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        let timeout_ms: u64 = match parts.next() {
            Some(t) => match t.split("::").next().unwrap_or("").trim().parse() {
                Ok(v) => v,
                Err(_) => return Ok(None),
            },
            None => 0,
        };
        // Fault-inject pause (#244b): `esuyo_wait_for_seq` is
        // intercepted before `execute_query`, so the gateway
        // cancel-forwarding test parks here instead — the wait is
        // provably in flight (and cannot time out) before the
        // forwarded CancelRequest lands. No-op without the feature.
        exec::query_pause_at_select_start(token, self as *const Self as usize);
        exec::query_pause_at_wait_for_seq(seq, token);
        // #539: fetch the Raft runtime once (it is attached before
        // this engine serves and never detached) so the poll below
        // can end at once on a stopped core.
        #[cfg(feature = "server")]
        let raft_rt = self.raft_runtime();
        let reached = match self.replication() {
            Some(s) => {
                let deadline =
                    std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
                loop {
                    cancel::check_token(token)?;
                    let applied = s.applied_seq();
                    if applied >= seq {
                        break true;
                    }
                    // #539: a stopped Raft core will never apply
                    // the seq, so fail at once with a clear error
                    // instead of looking like slow replication
                    // until the caller's timeout. An already-
                    // reached seq still returns true above (the
                    // applied check wins), and a genuine timeout
                    // on a running core still returns false below.
                    #[cfg(feature = "server")]
                    if let Some(rt) = &raft_rt {
                        if let Some(reason) = rt.core_stop_reason() {
                            return Err(Error::NotLeader(format!(
                                "{reason}; esuyo_wait_for_seq({seq}) not reached on this node \
                                 (applied_seq={applied})"
                            )));
                        }
                    }
                    if std::time::Instant::now() >= deadline {
                        break false;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            }
            None => seq == 0,
        };
        let rs = ResultSet::from_rows(
            vec![column],
            &[SqlType::Bool],
            vec![vec![Value::Bool(reached)]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }

    /// Pre-parse (time-series clauses) and parse exactly one statement.
    pub(crate) fn parse_one(
        &self,
        sql: &str,
    ) -> Result<(sqlparser::ast::Statement, ts_syntax::TsExtras)> {
        // Reject over-deep statements from the raw text first
        // (review2, Finding 2): a flat 100k-term AND chain would
        // otherwise be built into a deep AST whose recursive
        // drop/clone aborts the process before validation runs.
        let mut ast_estimate = pg_compat::validate_sql_text_shape_estimate(sql)?;
        let preparsed = ts_syntax::preparse(sql)?;
        ast_estimate =
            ast_estimate.max(pg_compat::validate_sql_text_shape_estimate(&preparsed.sql)?);
        // (B2): refuse BEFORE building the parser AST when
        // the estimated AST cost alone exceeds the effective
        // per-query memory limit. A 1M-row VALUES list estimated
        // ~3.6 GB at a 1 MiB budget previously allocated the full
        // ~3.3 GB AST and only then failed the ~96 MB planning
        // charge with 53200. The estimate is then reserved against
        // the process-wide total for the rest of this parse, so a
        // second concurrent oversized parse is refused before its
        // AST is built instead of coexisting with the first (~6.6 GB
        // for two 1M lists); planning re-charges the real cost
        // against the per-query/total budgets under the statement
        // guard. A limit of 0 disables both checks, as elsewhere.
        let effective_limit = mem_budget::effective_limit(self.options.query_memory_limit_bytes);
        if effective_limit > 0 && ast_estimate > effective_limit {
            return Err(Error::ResultTooLarge(format!(
                "query requires at least {ast_estimate} bytes of memory for its VALUES lists, exceeding the per-query limit of {effective_limit} bytes"
            )));
        }
        let _ast_reservation = mem_budget::GlobalReservation::try_reserve(ast_estimate)?;
        // Widen `FOR NO KEY UPDATE` / `FOR KEY SHARE` to the
        // UPDATE/SHARE spellings sqlparser carries (the strength
        // distinction is documented as collapsed in USER-GUIDE).
        let lock_sql = pg_compat::rewrite_lock_clause_strengths(&preparsed.sql);
        // FROM-less locking clauses (`SELECT 1 FOR UPDATE`) are
        // accepted by PostgreSQL but misparsed by sqlparser
        // (it eats FOR as a column alias): give them a dummy
        // FROM source first (see the rewrite's docs).
        let lock_sql = pg_compat::rewrite_fromless_locking_clause(&lock_sql);
        // jsonb existence operators (`?`/`?|`/`?&`) do not tokenise in
        // sqlparser; rewrite them to OPERATOR(pg_catalog.?) first (M7).
        let lock_sql = pg_compat::rewrite_json_existence_ops(&lock_sql);
        let lock_sql = pg_compat::rewrite_qualified_operators(&lock_sql);
        let lock_sql = pg_compat::rewrite_window_exclude(&lock_sql);
        let statements = Parser::parse_sql(&GenericDialect {}, &lock_sql)
            .map_err(|e| Error::Parse(e.to_string()))?;
        if statements.len() != 1 {
            return Err(Error::Parse(format!(
                "expected exactly one SQL statement, got {}",
                statements.len()
            )));
        }
        let mut stmt = statements
            .into_iter()
            .next()
            .ok_or_else(|| Error::Parse("expected exactly one SQL statement".into()))?;
        pg_compat::rewrite_listening_channels(self, &mut stmt)?;
        pg_compat::validate_expr_depth(&stmt)?;
        Ok((stmt, preparsed.extras))
    }

    /// Plan a parsed statement without executing it (describe path).
    pub(crate) fn plan_parsed(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
    ) -> Result<plan::LogicalPlan> {
        let mut extras = extras;
        if let Some(seal) = extras.seal.take() {
            return Ok(plan::LogicalPlan::Seal {
                table: seal.table,
                date: seal.date,
            });
        }
        if let Some(compress) = extras.compress.take() {
            return Ok(plan::LogicalPlan::Compress {
                table: compress.table,
                date: compress.date,
            });
        }
        if let Some(vacuum) = extras.vacuum.take() {
            return Ok(plan::LogicalPlan::Vacuum {
                tables: vacuum.tables,
                date: vacuum.date,
                full: vacuum.full,
            });
        }
        if let Some(backup) = extras.backup.take() {
            return Ok(plan::LogicalPlan::Backup {
                dest: backup.dest,
                incremental_from: backup.incremental_from,
                rate_limit_mb_s: backup.rate_limit_mb_s,
                allow_corrupt: backup.allow_corrupt,
            });
        }
        if let Some(alter) = extras.alter.take() {
            return plan::plan_alter_spec(self, alter);
        }
        let ts_cursor =
            std::sync::Arc::new(std::sync::Mutex::new(ts_syntax::TsCursor::new(extras)));
        let planned = plan::plan_statement(self, stmt, std::sync::Arc::clone(&ts_cursor))?;
        ts_syntax::lock_cursor(&ts_cursor).finish()?;
        Ok(planned)
    }

    /// Execute an already-parsed (and possibly rewritten/substituted)
    /// statement under this engine's per-query memory budget.
    ///
    /// The guard is installed for the whole statement (RAII) so every
    /// executor checkpoint can charge retained bytes via
    /// [`mem_budget::charge`] without threading a parameter through
    /// dozens of internal signatures. Writes never charge, so they are
    /// unaffected by the budget.
    pub(crate) fn execute_parsed(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
        token: Option<Arc<CancelToken>>,
        dict_override: Option<Arc<SymSnapshot>>,
    ) -> Result<(QueryResult, ExecStats)> {
        let _budget = mem_budget::QueryGuard::enter(self.options.query_memory_limit_bytes);
        let prev_identity = self.begin_statement_identity()?;
        // Per-session GUC state for this statement (#176); nested
        // entry from `execute_with_stats_inner` reuses the outer one.
        let (prev_guc, op_ceiling) = self.enter_statement_guc();
        // Scalar evaluation (`pg_notify(...)`) has no engine
        // handle; install this engine's notify hub for the
        // statement (see `notify::enter_hub`).
        let _hub = notify::enter_hub(&self.notify_hub);
        let outcome = self.execute_parsed_inner(stmt, extras, token, dict_override);
        Self::leave_statement_guc(prev_guc, op_ceiling);
        roles::clear_identity_snapshot(prev_identity);
        outcome
    }

    fn execute_parsed_inner(
        &self,
        stmt: &sqlparser::ast::Statement,
        extras: ts_syntax::TsExtras,
        token: Option<Arc<CancelToken>>,
        dict_override: Option<Arc<SymSnapshot>>,
    ) -> Result<(QueryResult, ExecStats)> {
        // Install the calling session's explicit-transaction shadow
        // table view (no-op outside a block; cheap thread-local swap).
        let sid = sequences::current_session_id();
        let _tx_view = self.explicit_tx_enter_view(sid);
        // Parameter-substituted path (PG extended protocol) reaches here
        // directly; intercept esuyo_wait_for_seq. Detect it by scanning
        // the AST instead of rendering the whole statement: `Display`
        // recurses over a deep expression tree (e.g. a long AND chain)
        // and can overflow the stack (Finding 8). Only the (short)
        // wait-for-seq form itself is ever rendered below.
        if pg_compat::stmt_mentions_wait_for_seq(stmt) {
            let rendered = stmt.to_string();
            if let Some(r) = self.try_wait_for_seq_text(&rendered, token.as_deref())? {
                return Ok((r, ExecStats::default()));
            }
        }
        // Read-your-own-writes: this session's staged symbol strings
        // must resolve in the dict snapshot (partition pruning and
        // attribute selection must not short-circuit a scan whose
        // only matching rows are staged). Standalone nodes intern
        // them into the live dictionary (append-only; see
        // explicit_tx.rs). Replicated nodes must NOT: interning at
        // execution time assigns live ids ahead of the commit
        // record's log position while followers intern at apply in
        // log order, permanently diverging the dictionaries (and
        // failing the CompressPartition layout fence after the next
        // seal). Replicated nodes instead take a detached-overlay
        // snapshot (`explicit_tx_staged_snapshot`).
        // A catalog-refreshing caller passes its merged snapshot
        // (database + virtual-catalog overlay) so literals and
        // virtual-table ids resolve in one id space; everyone else
        // takes a fresh database snapshot.
        let dict = if let Some(d) = dict_override {
            d
        } else if self.explicit_tx_is_active_current() {
            let sid = sequences::current_session_id();
            if self.replication().is_some() {
                self.explicit_tx_staged_snapshot(sid)
                    .unwrap_or_else(|| self.symbol_snapshot())
            } else {
                self.explicit_tx_preintern_staged(sid);
                self.symbol_snapshot()
            }
        } else {
            self.symbol_snapshot()
        };
        let now_ns = value::now_ns();
        let mut stats = ExecStats {
            cancel_token: token.clone(),
            ..ExecStats::default()
        };
        stats.check_cancel()?;
        let mut extras = extras;
        // Explicit transaction blocks (the transactions design notes): the
        // pre-parser extras below (SEAL/COMPRESS/VACUUM/ALTER) are
        // DDL/layout statements that cannot stage — they run
        // immediately as in autocommit, after publishing any staged
        // rows first (order preserved), with a WARNING queued and
        // the effect recorded for a later ROLLBACK recap.
        if self.explicit_tx_is_active_current() {
            let extras_what = if extras.seal.is_some() {
                Some("SEAL TABLE")
            } else if extras.compress.is_some() {
                Some("COMPRESS")
            } else if extras.vacuum.is_some() {
                Some("VACUUM")
            } else if extras.alter.is_some() {
                Some("ALTER TABLE")
            } else {
                None
            };
            if let Some(what) = extras_what {
                let sid = sequences::current_session_id();
                self.explicit_tx_non_tx_statement(sid, what, token.as_deref())?;
            }
            // HIGH-4: BACKUP inside an explicit transaction block
            // is refused (SQLSTATE 25001, like PostgreSQL's BACKUP/
            // VACUUM-class non-transactional commands) BEFORE any
            // publish-first staging flush: a backup must never ship
            // staged rows a later ROLLBACK would erase.
            if extras.backup.is_some() {
                return Err(crate::Error::InExplicitTransaction(
                    "BACKUP cannot run inside a transaction block".to_string(),
                ));
            }
        }
        // Phase 7a: SEAL TABLE was rewritten to a dummy SELECT by the
        // pre-parser; dispatch it as its own plan kind here.
        if let Some(seal) = extras.seal.take() {
            let plan = plan::LogicalPlan::Seal {
                table: seal.table,
                date: seal.date,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(compress) = extras.compress.take() {
            let plan = plan::LogicalPlan::Compress {
                table: compress.table,
                date: compress.date,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(vacuum) = extras.vacuum.take() {
            let plan = plan::LogicalPlan::Vacuum {
                tables: vacuum.tables,
                date: vacuum.date,
                full: vacuum.full,
            };
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        if let Some(backup) = extras.backup.take() {
            let plan = plan::LogicalPlan::Backup {
                dest: backup.dest,
                incremental_from: backup.incremental_from,
                rate_limit_mb_s: backup.rate_limit_mb_s,
                allow_corrupt: backup.allow_corrupt,
            };
            // #620: BACKUP writes a full database copy to a
            // client-chosen server path, so it takes the same
            // authority rule as server-side COPY files, on top of
            // the plan privilege check every sibling branch above
            // already runs. The server-path check keys on the
            // executing session's live identity (current role after
            // SET ROLE / SET SESSION AUTHORIZATION FLOOR), so a
            // gateway client forwarded over the bootstrap backend
            // login cannot borrow that login's superuser status.
            self.check_plan_privileges(&plan)?;
            let sid = sequences::current_session_id();
            self.check_server_path_privilege(sid, "run BACKUP")?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        // Task B3: custom ALTER TABLE forms were rewritten to a dummy
        // SELECT by the pre-parser; plan via plan_alter_spec and
        // dispatch to execute_plan (which returns Unsupported until
        // ALTER execution lands in task B5).
        if let Some(alter) = extras.alter.take() {
            let plan = plan::plan_alter_spec(self, alter)?;
            self.check_plan_privileges(&plan)?;
            let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
            return Ok((result, stats));
        }
        let ts_cursor =
            std::sync::Arc::new(std::sync::Mutex::new(ts_syntax::TsCursor::new(extras)));
        let plan = plan::plan_statement(self, stmt, std::sync::Arc::clone(&ts_cursor))?;
        ts_syntax::lock_cursor(&ts_cursor).finish()?;
        self.check_plan_privileges(&plan)?;
        // Explicit transaction blocks (see the TRANSACTIONS design notes):
        // when the calling session is inside BEGIN, INSERT stages
        // invisibly instead of appending (INSERT ... SELECT stages
        // its result too, sourcing through the read-your-own
        // overlay), SELECTs read staged rows back through the scan
        // overlay, and every other statement kind runs immediately
        // after a publish-first + WARNING (never silently out of
        // order, never refused). Autocommit never enters here: the
        // atomic is false and this block is skipped.
        let mut shadow_stmt_table: Option<String> = None;
        if self.explicit_tx_is_active_current() {
            // UPDATE/DELETE/INSERT on an in-memory table run against a
            // private session shadow copy (transactional DML).
            let mem_target = match &plan {
                plan::LogicalPlan::Insert(insert) => Some(insert.table.as_str()),
                plan::LogicalPlan::Update { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::Delete { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::UpdateFrom { table, .. } => Some(table.as_str()),
                plan::LogicalPlan::DeleteUsing { table, .. } => Some(table.as_str()),
                _ => None,
            };
            if let Some(t) = mem_target {
                if self.explicit_tx_ensure_shadow(sid, t)? {
                    shadow_stmt_table = Some(t.to_ascii_lowercase());
                }
            }
            match &plan {
                plan::LogicalPlan::Select(_) => {}
                // Matview DDL/REFRESH cannot join the transaction: the
                // refresh path publishes durably outside the staging
                // buffer, so silently running it mid-block would break
                // ROLLBACK durability for every earlier staged statement.
                plan::LogicalPlan::CreateMatView { .. }
                | plan::LogicalPlan::RefreshMatView { .. }
                | plan::LogicalPlan::DropMatView { .. }
                | plan::LogicalPlan::RenameMatView { .. } => {
                    return Err(Error::ActiveTransaction(
                        "CREATE/REFRESH/DROP/ALTER MATERIALIZED VIEW cannot run inside an \
                         explicit transaction block; COMMIT or ROLLBACK first"
                            .to_string(),
                    ));
                }
                plan::LogicalPlan::RenameTable { old, .. } if self.matview_exists(old) => {
                    return Err(Error::ActiveTransaction(
                        "ALTER MATERIALIZED VIEW ... RENAME cannot run inside an explicit \
                         transaction block; COMMIT or ROLLBACK first"
                            .to_string(),
                    ));
                }
                // Keyed tables (PRIMARY KEY) enforce uniqueness at the
                // append seam, which a staged block cannot do before
                // COMMIT: INSERT into a keyed table runs immediately
                // (publish-first + WARNING, like UPDATE/DELETE).
                // In-memory tables write into the session shadow: execute
                // the statement normally (it resolves the shadow).
                plan::LogicalPlan::Insert(insert)
                    if self
                        .lookup_table(&insert.table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Update { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Delete { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::UpdateFrom { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::DeleteUsing { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| h.is_in_memory())
                        .unwrap_or(false) => {}
                // Disk UPDATE/DELETE stage into the session's disk
                // overlay inside execute_update/execute_delete; run
                // them normally so scans see the overlaid snapshots.
                plan::LogicalPlan::Update { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::Delete { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::UpdateFrom { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                plan::LogicalPlan::DeleteUsing { table, .. }
                    if self
                        .lookup_table(table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) => {}
                // Disk INSERT stages in memory (read-your-own-writes),
                // including keyed tables: uniqueness is enforced at
                // COMMIT before the single atomic publish.
                plan::LogicalPlan::Insert(insert)
                    if self
                        .lookup_table(&insert.table)
                        .map(|h| !h.is_in_memory())
                        .unwrap_or(false) =>
                {
                    // ON CONFLICT on a keyed table (or one with a
                    // UNIQUE secondary index) runs the conflict-aware
                    // executor, which stages BOTH halves inside the
                    // block: updates land in the disk overlay and
                    // accepted inserts land in the staged buffer
                    // (`execute_insert_on_conflict`, issue #125). It
                    // must NOT take the publish-first non-tx path:
                    // that applied the insert half immediately, so
                    // rolled-back rows survived ROLLBACK.
                    let upsert_mode = insert.on_conflict.is_some()
                        && self.lookup_table(&insert.table).is_ok_and(|h| {
                            h.is_keyed()
                                || self
                                    .indexes_for_table(h.name())
                                    .iter()
                                    .any(|i| i.def.unique)
                        });
                    if upsert_mode {
                        let result = exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?;
                        return Ok((result, stats));
                    }
                    let built = exec::build_insert_partitions(
                        self, insert, &dict, now_ns, &mut stats, true,
                    )?;
                    let table_name = built.handle.name().to_string();
                    self.explicit_tx_stage(sid, &table_name, built.partitions)?;
                    let result = if built.capture_returning {
                        // Replicated staged RETURNING resolves through
                        // the detached-overlay snapshot built by
                        // `build_insert_partitions` (live dictionary
                        // untouched until the commit applies).
                        let rs = match &built.returning_snapshot {
                            Some(snapshot) => exec::returning_result_in(
                                self,
                                &built.schema,
                                &insert.returning,
                                &built.returning_cols,
                                built.total as usize,
                                now_ns,
                                snapshot,
                            )?,
                            None => exec::returning_result(
                                self,
                                &built.schema,
                                &insert.returning,
                                &built.returning_cols,
                                built.total as usize,
                                now_ns,
                            )?,
                        };
                        QueryResult::Rows(rs)
                    } else {
                        QueryResult::Command {
                            tag: "INSERT".to_string(),
                            rows_affected: built.total,
                        }
                    };
                    return Ok((result, stats));
                }
                // Disk-table TRUNCATE runs through the ordinary
                // whole-table DELETE staging path, so it commits and
                // rolls back with the transaction. (In-memory tables
                // keep the publish-first compatibility fallback.)
                plan::LogicalPlan::Truncate { tables, .. }
                    if !tables.is_empty()
                        && tables.iter().all(|t| {
                            self.lookup_table(t)
                                .map(|h| !h.is_in_memory())
                                .unwrap_or(false)
                        }) => {}
                plan::LogicalPlan::Backup { .. } => {
                    // HIGH-4 (planned-form defence in depth; the
                    // extras path above is the live route).
                    return Err(crate::Error::InExplicitTransaction(
                        "BACKUP cannot run inside a transaction block".to_string(),
                    ));
                }
                other => {
                    let what = match other {
                        plan::LogicalPlan::Create { .. } => "CREATE TABLE",
                        plan::LogicalPlan::Drop { .. } => "DROP TABLE",
                        plan::LogicalPlan::Delete { .. } => "DELETE",
                        plan::LogicalPlan::Update { .. } => "UPDATE",
                        plan::LogicalPlan::Seal { .. } => "SEAL TABLE",
                        plan::LogicalPlan::Compress { .. } => "COMPRESS",
                        plan::LogicalPlan::Vacuum { .. } => "VACUUM",
                        plan::LogicalPlan::Backup { .. } => "BACKUP",
                        plan::LogicalPlan::Alter(_) => "ALTER TABLE",
                        plan::LogicalPlan::RenameTable { .. } => "RENAME TABLE",
                        plan::LogicalPlan::Insert(_) => "INSERT into a keyed table",
                        _ => "this statement",
                    };
                    self.explicit_tx_non_tx_statement(sid, what, token.as_deref())?;
                }
            }
        }
        let shadow_snap = shadow_stmt_table
            .as_deref()
            .and_then(|t| self.explicit_tx_shadow_stmt_begin(sid, t));
        let result = (|| -> Result<QueryResult> {
            let result = match &plan {
                plan::LogicalPlan::Select(select) => {
                    stats.check_cancel()?;
                    #[cfg(feature = "server")]
                    if !raft_read_gate_skip_active() {
                        if let Some(rt) = self.raft_runtime() {
                            // Raft mode leader reads must be linearizable: a
                            // deposed leader that does not know it was deposed
                            // must not serve stale data (ReadIndex / lease per
                            // --raft-read-mode; `none` skips the check).
                            rt.ensure_leader_read_blocking()?;
                        }
                    }
                    // Locking clauses (`SELECT ... FOR UPDATE/SHARE/
                    // ...`): acquire before reading (NOWAIT fails
                    // here with 55P03, SKIP LOCKED yields an empty
                    // result at table granularity — see
                    // `sql::locks`). Inside an explicit block the
                    // locks are held to block end; in autocommit they
                    // release with the statement.
                    let lock_guard = self.acquire_select_locks(select, token.as_deref())?;
                    let rs = match lock_guard {
                        locks::SelectLockOutcome::SkipLocked => {
                            let names = select.output_names();
                            let types = select.output_types();
                            ResultSet::from_rows(names, &types, Vec::new())?
                        }
                        locks::SelectLockOutcome::Proceed(guard) => {
                            // Release on BOTH paths (review N1): an
                            // execution error (cancel/timeout, runtime
                            // failure) must not leak this statement's
                            // autocommit locks until block end.
                            let rs = exec::execute_query(self, select, &dict, now_ns, &mut stats);
                            self.release_select_locks(*guard);
                            rs?
                        }
                    };
                    // Contract backstop for every SELECT family: never
                    // report success after the deadline/cancel fired,
                    // even if some internal exit (typed-aggregate merge,
                    // finalize/symbol materialisation, a fast path)
                    // last checked before expiry. Writes do not pass
                    // through here: past their point of no return they
                    // complete despite a later cancel by design.
                    stats.check_cancel()?;
                    QueryResult::Rows(rs)
                }
                plan::LogicalPlan::Explain { inner, analyze, .. }
                    if *analyze && matches!(**inner, plan::LogicalPlan::Select(_)) =>
                {
                    // EXPLAIN ANALYZE of a SELECT reads data: apply the
                    // same raft leader-read gate as a plain SELECT.
                    #[cfg(feature = "server")]
                    if let Some(rt) = self.raft_runtime() {
                        rt.ensure_leader_read_blocking()?;
                    }
                    exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?
                }
                _ => exec::execute_plan(self, &plan, &dict, now_ns, &mut stats)?,
            };
            Ok(result)
        })();
        let result = match result {
            Ok(r) => {
                if let Some(snap) = shadow_snap {
                    self.explicit_tx_shadow_stmt_finish(sid, snap)?;
                }
                r
            }
            Err(e) => {
                if let Some(snap) = shadow_snap {
                    self.explicit_tx_shadow_stmt_abort(snap);
                }
                return Err(e);
            }
        };
        Ok((result, stats))
    }
}
