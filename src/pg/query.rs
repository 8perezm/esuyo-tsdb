use super::*;

// ---------------------------------------------------------------------------
// Backend handlers
// ---------------------------------------------------------------------------

pub(super) struct Backend {
    pub(super) inner: Arc<ServerInner>,
}

/// Metrics wrapper around [`handle_sql_inner`]: session-level
/// statements (SET/SHOW/BEGIN/…) are answered in the pg layer and
/// never reach the engine, so they are recorded here; engine
/// statements (`SessionCmd::Other`) are recorded by
/// `Engine::execute*` instead. COPY FROM is recorded at CopyDone
/// (rows committed + latency). Streamed SELECT and streamed COPY TO
/// are recorded by [`StreamStatementRecorder`], which the response
/// stream owns and completes on drop; non-streamable COPY TO still
/// goes through an engine SELECT and is recorded there.
pub(super) async fn handle_sql<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    sql: &str,
    params: Option<(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let started = std::time::Instant::now();
    let backend_pid = client.pid_and_secret_key().0;
    // Single source of truth for backend identity: the BackendKeyData
    // pid from `pid_and_secret_key()` is also what `pg_backend_pid()`
    // reports, what CancelRequest uses, and what we register here for
    // pg_stat_activity / pg_cancel_backend / pg_terminate_backend.
    // (SCRAM assigns the pid after startup, so registration must be
    // lazy.)
    register_pg_session(client);
    let sessions = crate::sql::sessions::registry();
    if sessions.is_terminated(backend_pid) {
        return Response::Error(Box::new(err_info(
            "57014",
            "terminating connection due to administrator command".into(),
        )));
    }
    sessions.set_query(backend_pid, sql);
    let session_kind = match classify(sql) {
        SessionCmd::Set(_) | SessionCmd::SetLocal(_) | SessionCmd::RoleSet(_) => {
            Some(crate::ops::StatementKind::Set)
        }
        SessionCmd::Reset(_) => Some(crate::ops::StatementKind::Reset),
        SessionCmd::Show(_) | SessionCmd::ShowAll => Some(crate::ops::StatementKind::Show),
        SessionCmd::Begin | SessionCmd::LockTable { .. } | SessionCmd::Savepoint(_) => {
            Some(crate::ops::StatementKind::Begin)
        }
        SessionCmd::Commit | SessionCmd::ReleaseSavepoint(_) => {
            Some(crate::ops::StatementKind::Commit)
        }
        SessionCmd::Rollback | SessionCmd::RollbackToSavepoint(_) => {
            Some(crate::ops::StatementKind::Rollback)
        }
        SessionCmd::DiscardAll
        | SessionCmd::DiscardOther(_)
        | SessionCmd::Deallocate(_)
        | SessionCmd::Declare { .. }
        | SessionCmd::Fetch { .. }
        | SessionCmd::Move { .. }
        | SessionCmd::Close(_)
        | SessionCmd::Listen(_)
        | SessionCmd::Unlisten(_)
        | SessionCmd::Notify { .. }
        | SessionCmd::ListenBad(_) => Some(crate::ops::StatementKind::Other),
        SessionCmd::CopyBad(..) | SessionCmd::Unsupported(_) => {
            Some(crate::ops::StatementKind::Other)
        }
        SessionCmd::CopyIn(_) | SessionCmd::CopyOut(_) | SessionCmd::Other => None,
    };
    let resp = BACKEND_PID
        .scope(
            backend_pid,
            handle_sql_inner(inner, client, sql, params, result_format, started),
        )
        .await;
    // Drain WARNINGs queued engine-side during the statement
    // (non-transactional statements inside a block) and send them
    // before the caller feeds the response, so clients see the
    // notice ahead of the command-complete for the statement that
    // caused it.
    let is_error = matches!(resp, Response::Error(_));
    let mut idle_state = "idle";
    {
        let session = session_state(client, &inner.engine);
        let sid = lock_session(&session).seq_session_id;
        for notice in inner.engine.explicit_tx_drain_notices(sid) {
            send_notice(client, "01000", &notice).await;
        }
        if inner.engine.explicit_tx_is_active(sid) {
            if is_error {
                inner.engine.explicit_tx_mark_aborted(sid);
            }
            // PostgreSQL stays in the aborted state for every later
            // statement until COMMIT/ROLLBACK, not just the failed one.
            idle_state = if inner.engine.explicit_tx_is_aborted(sid) {
                "idle in transaction (aborted)"
            } else {
                "idle in transaction"
            };
        }
    }
    if let Some(kind) = session_kind {
        inner
            .engine
            .metrics_registry()
            .record_statement(kind, is_error, started.elapsed(), 0);
    }
    sessions.set_idle_state(backend_pid, idle_state);
    resp
}

/// One streamed statement's metrics, owned by the response stream and
/// completed when that stream is dropped. Streamed SELECT and COPY TO
/// never reach `Engine::execute*`, so without this their statement
/// count, error counter and latency histogram entries are lost.
///
/// `fail()` marks the stream as having surfaced an error (including a
/// cancel/timeout reported as SQLSTATE 57014); otherwise the statement
/// is recorded as a success. Dropping records exactly one statement
/// over the full stream lifetime, matching the engine paths that time
/// a statement from entry to completion. `dismiss()` is used by COPY
/// TO shapes that fall back to the engine SELECT, which already
/// records the statement itself.
pub(crate) struct StreamStatementRecorder {
    registry: Arc<crate::ops::MetricsRegistry>,
    pub(super) kind: crate::ops::StatementKind,
    started: std::time::Instant,
    failed: std::cell::Cell<bool>,
    dismissed: std::cell::Cell<bool>,
}

impl StreamStatementRecorder {
    pub(crate) fn new(
        registry: Arc<crate::ops::MetricsRegistry>,
        kind: crate::ops::StatementKind,
        started: std::time::Instant,
    ) -> Self {
        Self {
            registry,
            kind,
            started,
            failed: std::cell::Cell::new(false),
            dismissed: std::cell::Cell::new(false),
        }
    }

    /// Mark this statement as failed (an error was surfaced to the
    /// client, including a cancel or statement timeout).
    pub(crate) fn fail(&self) {
        self.failed.set(true);
    }

    /// Do not record on drop: the engine path records this statement.
    pub(crate) fn dismiss(&self) {
        self.dismissed.set(true);
    }
}

impl Drop for StreamStatementRecorder {
    fn drop(&mut self) {
        if !self.dismissed.get() {
            self.registry
                .record_statement(self.kind, self.failed.get(), self.started.elapsed(), 0);
        }
    }
}

/// Log preview for one statement: first 500 chars, but truncated at
/// the first standalone `PASSWORD` keyword so `CREATE/ALTER ROLE...
/// PASSWORD '<pw>'` literals never reach the log in plaintext.
/// (A false positive — e.g. the word inside a string literal — only
/// shortens the log line.)
pub(super) fn sql_preview_for_log(sql: &str) -> String {
    let preview: String = sql.chars().take(500).collect();
    let lower = preview.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = lower[search_from..].find("password") {
        let start = search_from + rel;
        let end = start + "password".len();
        let before_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let after_ok =
            end >= bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if before_ok && after_ok {
            return format!("{}<redacted>", &preview[..start]);
        }
        search_from = end;
    }
    preview
}

/// Whether `sql` is a `BACKUP TO '<dir>' …` statement (leading
/// comments/whitespace ignored). BACKUP is a server-side directory
/// operation, so the pg layer restricts it to the configured admin
/// user before it ever reaches the engine.
fn sql_is_backup(sql: &str) -> bool {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("--") {
            s = match rest.find('\n') {
                Some(pos) => rest[pos + 1..].trim_start(),
                None => return false,
            };
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(pos) => s = rest[pos + 2..].trim_start(),
                None => return false,
            }
        } else {
            break;
        }
    }
    let word: String = s
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .collect();
    word.eq_ignore_ascii_case("BACKUP")
}

async fn handle_sql_inner<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    sql: &str,
    params: Option<(Vec<Value>, Vec<Option<u32>>)>,
    result_format: Option<&Format>,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if inner.config.log_queries {
        let preview = sql_preview_for_log(sql);
        crate::log_line!(
            "[esuyo-pg] user={} db={} sql={preview}",
            client
                .metadata()
                .get(pgwire::api::METADATA_USER)
                .map_or("(unknown)", String::as_str),
            client
                .metadata()
                .get(pgwire::api::METADATA_DATABASE)
                .map_or("(unknown)", String::as_str)
        );
    }
    if sql.len() > inner.config.max_message_bytes {
        return Response::Error(Box::new(err_info(
            "54000",
            "statement exceeds the maximum message size".to_string(),
        )));
    }
    // BACKUP TO is superuser/admin-only: this single funnel serves
    // both the simple and the extended protocol, so checking here
    // authorizes every wire path. The library path remains available
    // to embedders who own the process. The check keys on the
    // executing session's live identity (current role after any
    // SET ROLE / SET SESSION AUTHORIZATION), NOT the startup login
    // name (#620): through esuyo-gateway the backend connection
    // logs in as the bootstrap superuser for every client and the
    // real client identity arrives via a later FLOOR rebase, so a
    // startup-user comparison would pass every gateway client.
    // The engine re-checks the same rule in its BACKUP branch.
    if sql_is_backup(sql) {
        let backup_session = session_state(client, &inner.engine);
        let sid = lock_session(&backup_session).seq_session_id;
        if inner
            .engine
            .check_server_path_privilege(sid, "run BACKUP")
            .is_err()
        {
            return Response::Error(Box::new(err_info(
                "42501",
                "permission denied: BACKUP requires the admin (superuser) account".to_string(),
            )));
        }
    }
    let cmd = classify(sql);
    let is_cursor_move = matches!(&cmd, SessionCmd::Move { .. });
    let tx_status = client.transaction_status();
    let session = session_state(client, &inner.engine);
    // Startup-seeded or pre-identity-switch safety overrides a
    // non-superuser session may not keep (see scrub helper).
    scrub_safety_limit_params(inner, &session);

    if tx_status == TransactionStatus::Error
        && !matches!(
            cmd,
            SessionCmd::Commit | SessionCmd::Rollback | SessionCmd::RollbackToSavepoint(_)
        )
    {
        return Response::Error(Box::new(err_info(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block"
                .to_string(),
        )));
    }

    match cmd {
        SessionCmd::Unsupported(word) => {
            return Response::Error(Box::new(err_info(
                "0A000",
                format!("{word} is not supported by esuyo-tsdb"),
            )));
        }
        SessionCmd::Declare { name, query, hold } => {
            // PostgreSQL refuses DECLARE outside an explicit transaction:
            // `no_active_sql_transaction` (25P01).
            if tx_status != TransactionStatus::Transaction {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "DECLARE CURSOR can only be used in transaction blocks".to_string(),
                )));
            }
            if let Err(e) = inner.engine.parse_one(&query) {
                return Response::Error(Box::new(map_engine_error(&e)));
            }
            // PostgreSQL authorizes the cursor query at DECLARE
            // time; plan it and run the same privilege gate the
            // FETCH path applies. A query that cannot be planned
            // standalone (bound parameters) falls through and is
            // checked again at FETCH.
            {
                let sid = lock_session(&session).seq_session_id;
                if let Ok((stmt, extras)) = inner.engine.parse_one(&query) {
                    let ts_cursor = Arc::new(std::sync::Mutex::new(
                        crate::sql::ts_syntax::TsCursor::new(extras),
                    ));
                    if let Ok(plan) =
                        crate::sql::plan::plan_statement(&inner.engine, &stmt, ts_cursor.clone())
                    {
                        if crate::sql::ts_syntax::lock_cursor(&ts_cursor)
                            .finish()
                            .is_ok()
                        {
                            if let Err(e) =
                                inner.engine.check_plan_privileges_for_session(sid, &plan)
                            {
                                return Response::Error(Box::new(map_engine_error(&e)));
                            }
                        }
                    }
                }
            }
            // PostgreSQL refuses to redeclare a live cursor name
            // (42P03), exactly like its named-portal Bind rule.
            if lock_session(&session).cursors.contains_key(&name) {
                return Response::Error(Box::new(err_info(
                    "42P03",
                    format!("cursor \"{name}\" already exists"),
                )));
            }
            lock_session(&session).cursors.insert(
                name.clone(),
                CursorState {
                    query,
                    hold,
                    pos: 0,
                    params: params.clone(),
                },
            );
            // #633: the cursor is owned by the current
            // (sub)transaction — ROLLBACK TO its savepoint
            // destroys it (and its portal, via the journal).
            note_cursor_declared(&session, &inner.engine, &name);
            return Response::Execution(Tag::new("DECLARE CURSOR"));
        }
        SessionCmd::Fetch { name, amount, dir } | SessionCmd::Move { name, amount, dir } => {
            let is_move = is_cursor_move;
            if matches!(dir, FetchDir::Scroll) {
                return Response::Error(Box::new(err_info(
                    "0A000",
                    "scrollable cursors (PRIOR/FIRST/LAST/BACKWARD/RELATIVE/ABSOLUTE) \
                     are not supported by esuyo-tsdb"
                        .to_string(),
                )));
            }
            let (window_sql, cparams) = {
                let guard = lock_session(&session);
                let Some(c) = guard.cursors.get(&name) else {
                    return Response::Error(Box::new(err_info(
                        "34000",
                        format!("cursor \"{name}\" does not exist"),
                    )));
                };
                (cursor_window_sql(&c.query, c.pos, amount), c.params.clone())
            };
            // Reuse the normal SELECT execution path (streaming, cancel,
            // Describe/field formats) on a bounded LIMIT/OFFSET window.
            let mut resp = Box::pin(handle_sql_inner(
                inner,
                client,
                &window_sql,
                cparams,
                result_format,
                started,
            ))
            .await;
            if let Response::Query(q) = &mut resp {
                if is_move {
                    // MOVE discards the rows but advances by the number that
                    // were actually available (not past the end).
                    let mut rows =
                        std::mem::replace(&mut q.data_rows, Box::pin(futures::stream::empty()));
                    let mut moved = 0usize;
                    while let Some(item) = rows.next().await {
                        if item.is_ok() {
                            moved += 1;
                        }
                    }
                    if let Some(c) = lock_session(&session).cursors.get_mut(&name) {
                        c.pos = c.pos.saturating_add(moved);
                    }
                    return Response::Execution(Tag::new("MOVE").with_rows(moved));
                }
                // FETCH advances the cursor lazily as the client consumes the
                // bounded row stream, so position tracks rows actually sent.
                let sess = session.clone();
                let rows = std::mem::replace(&mut q.data_rows, Box::pin(futures::stream::empty()));
                let counted = rows.map(move |item| {
                    if item.is_ok() {
                        if let Some(c) = lock_session(&sess).cursors.get_mut(&name) {
                            c.pos = c.pos.saturating_add(1);
                        }
                    }
                    item
                });
                q.data_rows = Box::pin(counted);
                q.set_command_tag("FETCH");
            }
            return resp;
        }
        SessionCmd::Close(name) => {
            // Closing a cursor destroys its registration, its
            // journal ownership and its portal together (#633),
            // so the name can be redeclared/rebound afterwards.
            let closed: Vec<String> = if name.is_empty() || name.eq_ignore_ascii_case("ALL") {
                let names: Vec<String> = lock_session(&session).cursors.keys().cloned().collect();
                drop_all_cursors(&session);
                names
            } else if lock_session(&session).cursors.remove(&name).is_none() {
                return Response::Error(Box::new(err_info(
                    "34000",
                    format!("cursor \"{name}\" does not exist"),
                )));
            } else {
                vec![name.clone()]
            };
            for n in &closed {
                journal_forget(&session, TxOwnedKind::Cursor, n);
                journal_forget(&session, TxOwnedKind::Portal, n);
                lock_session(&session).portal_names.retain(|p| p != n);
                client.portal_store().rm_portal(n);
            }
            return Response::Execution(Tag::new("CLOSE CURSOR"));
        }
        SessionCmd::Set(mut pairs) => {
            // Reject unknown parameter names (42704), as PostgreSQL
            // does (limits-batch, L2-3); custom dotted names pass.
            if let Err(e) = validate_set_names(&pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_safety_limit_sets(inner, &session, &pairs) {
                return Response::Error(Box::new(e));
            }
            // Validate the time zone eagerly (PostgreSQL rejects an
            // unknown zone at SET time with 22023). Accept the
            // `INTERVAL '5 hours'` form as a fixed offset, and store
            // the canonical zone name so SHOW echoes PG spelling
            // (`asia/kolkata` -> `Asia/Kolkata`).
            for (name, value) in &mut pairs {
                if name == "timezone" && !value.eq_ignore_ascii_case("DEFAULT") {
                    if let Some(offset_name) = crate::sql::tz::zone_name_from_interval_text(value) {
                        *value = offset_name;
                    }
                    match crate::sql::tz::parse_zone(value) {
                        Ok(zone) => {
                            *value = crate::sql::tz::canonical_zone_name(zone);
                        }
                        Err(_) => {
                            return Response::Error(Box::new(err_info(
                                "22023",
                                crate::sql::tz::zone_error(value).to_string(),
                            )));
                        }
                    }
                }
            }
            // #345/round-2 F1: integer-ms timeout GUCs canonicalise
            // (and reject bad values with 22023) at SET time, as
            // PostgreSQL does; esuyo limit values are validated the
            // same way instead of being stored and ignored.
            if let Err(e) = canonicalise_timeout_pairs(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_esuyo_limit_pairs(&pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_style_params(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            let report_pairs = pairs.clone();
            {
                let mut guard = lock_session(&session);
                for (name, value) in pairs {
                    let is_default = value.eq_ignore_ascii_case("DEFAULT");
                    if is_default {
                        guard.params.remove(&name);
                    } else {
                        guard.params.insert(name.clone(), value.clone());
                    }
                    // A plain SET inside the transaction becomes the
                    // session value at COMMIT even if SET LOCAL also ran
                    // Retarget the saved restore value.
                    for entry in guard.tx_local_saved.iter_mut() {
                        if entry.0 == name {
                            entry.1 = if is_default {
                                None
                            } else {
                                Some(value.clone())
                            };
                        }
                    }
                }
            }
            // Mirror into the session GUC store (#176) so SHOW /
            // current_setting / resolvers see one latest value.
            {
                let sid = lock_session(&session).seq_session_id;
                for (name, value) in &report_pairs {
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        inner.engine.session_guc_reset(sid, Some(name));
                    } else {
                        inner.engine.session_guc_set(sid, name, value, false);
                    }
                }
                // Round 2: SET <limit> TO DEFAULT restores the
                // login owner's role value (PG boot value), through
                // the one resolver — params were just cleared above.
                let defaulted: Vec<&str> = report_pairs
                    .iter()
                    .filter(|(n, v)| {
                        v.eq_ignore_ascii_case("DEFAULT")
                            && crate::sql::session_guc::ROLE_LIMIT_GUCS.contains(&n.as_str())
                    })
                    .map(|(n, _)| {
                        crate::sql::session_guc::ROLE_LIMIT_GUCS
                            .iter()
                            .find(|g| **g == n.as_str())
                            .copied()
                            .unwrap_or("")
                    })
                    .filter(|n| !n.is_empty())
                    .collect();
                if !defaulted.is_empty() {
                    let owner = inner.engine.identity_for_session(sid).login_user;
                    let mut guard = lock_session(&session);
                    resolve_role_limits(&mut guard.params, &inner.engine, sid, &owner, &defaulted);
                }
            }
            feed_reported_params(client, &report_pairs).await;
            return Response::Execution(Tag::new("SET"));
        }
        SessionCmd::SetLocal(mut pairs) => {
            // Unknown names are rejected (42704) even outside a
            // transaction block, as PostgreSQL does (limits-batch).
            if let Err(e) = validate_set_names(&pairs) {
                return Response::Error(Box::new(e));
            }
            // PostgreSQL checks the SUSET permission before the
            // outside-transaction warning below.
            if let Err(e) = validate_safety_limit_sets(inner, &session, &pairs) {
                return Response::Error(Box::new(e));
            }
            // #345/round-2 F1: integer-ms timeout GUCs canonicalise
            // (and reject bad values with 22023) at SET LOCAL time
            // too, before the outside-transaction warning below.
            if let Err(e) = canonicalise_timeout_pairs(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            if let Err(e) = validate_esuyo_limit_pairs(&pairs) {
                return Response::Error(Box::new(e));
            }
            // PostgreSQL SET LOCAL outside a transaction block is a
            // no-op with a 25P01 warning (#670, PG 18.7 measured);
            // inside one it applies for
            // the block only and reverts at COMMIT/ROLLBACK alike
            // (review N21).
            let sid = lock_session(&session).seq_session_id;
            if !inner.engine.explicit_tx_is_active(sid) {
                // #182: outside a transaction block the VALUE does
                // not apply, but a custom (dotted) placeholder
                // becomes defined at its boot value "" in the
                // session GUC store, so current_setting(x, true)
                // reads '' (PG 18.7), not NULL. Mirroring here runs
                // the store's own outside-transaction local rules,
                // which are a no-op for non-custom names.
                for (name, value) in &pairs {
                    inner.engine.session_guc_set(sid, name, value, true);
                }
                send_notice(
                    client,
                    "25P01",
                    "SET LOCAL can only be used in transaction blocks",
                )
                .await;
                return Response::Execution(Tag::new("SET"));
            }
            for (name, value) in &mut pairs {
                if name == "timezone" && !value.eq_ignore_ascii_case("DEFAULT") {
                    if let Some(offset_name) = crate::sql::tz::zone_name_from_interval_text(value) {
                        *value = offset_name;
                    }
                    match crate::sql::tz::parse_zone(value) {
                        Ok(zone) => {
                            *value = crate::sql::tz::canonical_zone_name(zone);
                        }
                        Err(_) => {
                            return Response::Error(Box::new(err_info(
                                "22023",
                                crate::sql::tz::zone_error(value).to_string(),
                            )));
                        }
                    }
                }
            }
            if let Err(e) = validate_style_params(&mut pairs) {
                return Response::Error(Box::new(e));
            }
            let report_pairs = pairs.clone();
            {
                let mut guard = lock_session(&session);
                for (name, value) in pairs {
                    // First SET LOCAL on this name: the restore target
                    // is the value in effect right now (which includes
                    // any earlier plain SET in this transaction), not
                    // necessarily the BEGIN value.
                    if !guard.tx_local_params.contains(&name) {
                        let cur = guard.params.get(&name).cloned();
                        guard.tx_local_saved.push((name.clone(), cur));
                    }
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        guard.params.remove(&name);
                    } else {
                        guard.params.insert(name.clone(), value);
                    }
                    if !guard.tx_local_params.contains(&name) {
                        guard.tx_local_params.push(name);
                    }
                }
            }
            // Mirror into the session GUC store as transaction-local
            // values (#176; the store's tx hooks revert them).
            {
                let sid = lock_session(&session).seq_session_id;
                for (name, value) in &report_pairs {
                    if value.eq_ignore_ascii_case("DEFAULT") {
                        inner.engine.session_guc_reset(sid, Some(name));
                    } else {
                        inner.engine.session_guc_set(sid, name, value, true);
                    }
                }
            }
            feed_reported_params(client, &report_pairs).await;
            return Response::Execution(Tag::new("SET"));
        }
        SessionCmd::Reset(name) => {
            if let Some(msg) = name
                .as_deref()
                .and_then(crate::sql::session_guc::immutable_setting_message)
            {
                // Single-name RESET of a start-only GUC refuses in
                // PostgreSQL exactly like SET on it (55P02);
                // RESET ALL (no name) stays legal and leaves
                // postmaster settings at their bound values (#550).
                return Response::Error(Box::new(err_info("55P02", msg)));
            }
            let sid0 = lock_session(&session).seq_session_id;
            let owner = inner.engine.identity_for_session(sid0).login_user;
            let mut guard = lock_session(&session);
            let sid = guard.seq_session_id;
            match &name {
                None => guard.params.clear(),
                Some(n) => {
                    guard.params.remove(n);
                }
            }
            // Mirror into the session GUC store (#176).
            inner.engine.session_guc_reset(sid, name.as_deref());
            // Round 2: RESET (one limit, or ALL) restores the login
            // owner's stored role value through the one resolver —
            // PostgreSQL boot-value semantics, not the server
            // default (review F2).
            let names: Vec<&'static str> = match &name {
                None => crate::sql::session_guc::ROLE_LIMIT_GUCS.to_vec(),
                Some(n) => crate::sql::session_guc::ROLE_LIMIT_GUCS
                    .iter()
                    .copied()
                    .filter(|g| *g == n.as_str())
                    .collect(),
            };
            if !names.is_empty() {
                resolve_role_limits(&mut guard.params, &inner.engine, sid, &owner, &names);
            }
            return Response::Execution(Tag::new("RESET"));
        }
        SessionCmd::Show(name) => {
            if name == "is_superuser" {
                // Read-only GUC maintained from the session role
                // identity (frozen at identity switches, as in
                // PostgreSQL); never a stored SET/startup value.
                let sid = lock_session(&session).seq_session_id;
                let v = if inner.engine.session_is_superuser_guc(sid) {
                    "on"
                } else {
                    "off"
                };
                return text_query_response(vec![name], vec![vec![v.to_string()]], result_format);
            }
            let session_value = {
                let (sid, param) = {
                    let guard = lock_session(&session);
                    (guard.seq_session_id, guard.params.get(&name).cloned())
                };
                // `set_config(...)` values live in the session GUC
                // store (#176) and win over the params mirror.
                inner.engine.session_guc_get(sid, &name).or(param)
            };
            let value = session_value
                .or_else(|| {
                    if name == "application_name" {
                        client
                            .metadata()
                            .get(pgwire::api::METADATA_APPLICATION_NAME)
                            .cloned()
                    } else {
                        None
                    }
                })
                .or_else(|| inner.default_setting(&name));
            return match value {
                Some(v) => {
                    let v = canonical_show_value(inner, &name, v);
                    text_query_response(vec![name], vec![vec![v]], result_format)
                }
                None => Response::Error(Box::new(err_info(
                    "42704",
                    format!("unrecognized configuration parameter \"{name}\""),
                ))),
            };
        }
        SessionCmd::ShowAll => {
            let mut overrides = {
                let guard = lock_session(&session);
                guard.params.clone()
            };
            // Overlay the session GUC store (#176; set_config wins).
            {
                let sid = lock_session(&session).seq_session_id;
                for (k, v) in inner.engine.session_guc_all(sid) {
                    overrides.insert(k, v);
                }
            }
            let mut rows: Vec<Vec<String>> = Vec::new();
            // No is_superuser row: PostgreSQL's SHOW ALL omits it
            // (#165) even though SHOW is_superuser reports it.
            for name in inner.all_setting_names() {
                let value = canonical_show_value(
                    inner,
                    name,
                    overrides
                        .get(name)
                        .cloned()
                        .or_else(|| inner.default_setting(name))
                        .unwrap_or_default(),
                );
                rows.push(vec![name.to_string(), value, String::new()]);
            }
            // Custom (dotted) session values also appear, as in
            // PostgreSQL's SHOW ALL (#176 store + params mirror).
            {
                let known = inner.all_setting_names();
                let mut extras: Vec<(&String, &String)> = overrides
                    .iter()
                    .filter(|(k, _)| !known.contains(&k.as_str()) && k.as_str() != "is_superuser")
                    .collect();
                extras.sort();
                for (name, value) in extras {
                    rows.push(vec![name.clone(), value.clone(), String::new()]);
                }
            }
            return text_query_response(
                vec![
                    "name".to_string(),
                    "setting".to_string(),
                    "description".to_string(),
                ],
                rows,
                result_format,
            );
        }
        SessionCmd::Begin => {
            // Engine-side check too: in a multi-statement simple
            // Query the wire status lags one batch behind (see the
            // COMMIT arm), so a second BEGIN in the same batch must
            // still warn instead of re-opening the block.
            if tx_status == TransactionStatus::Transaction
                || inner
                    .engine
                    .explicit_tx_is_active(lock_session(&session).seq_session_id)
            {
                send_notice(
                    client,
                    "25001",
                    "there is already a transaction in progress",
                )
                .await;
            } else {
                // Open the engine-side staging buffer for this
                // session (the transactions design notes). Writes now stage
                // invisibly until COMMIT.
                let mut guard = lock_session(&session);
                let sid = guard.seq_session_id;
                guard.tx_params_snapshot = Some(guard.params.clone());
                guard.savepoint_params.clear();
                guard.savepoint_epochs.clear();
                guard.tx_journal.clear();
                guard.tx_local_params.clear();
                guard.tx_local_saved.clear();
                drop(guard);
                inner.engine.explicit_tx_begin(sid);
            }
            return Response::TransactionStart(Tag::new("BEGIN"));
        }
        SessionCmd::Commit => {
            // #596 AND CHAIN: a successful ending (including the
            // aborted-block rollback ending) immediately starts a
            // fresh block at the same session settings; a failed
            // publish starts none. PostgreSQL refuses the chained
            // form outside a block (25P01, handled below).
            // #623: PostgreSQL 18.7 (measured) gives END the same
            // `[WORK|TRANSACTION] [AND CHAIN|AND NO CHAIN]`
            // grammar as COMMIT, so a chained END chains here too
            // (25P01 outside a block, handled by the COMMIT arms
            // below). Any other trailing token after END is a
            // 42601 syntax error at that token.
            let (chained, end_err) = if first_word(strip_leading_comments(sql)).0 == "END" {
                end_stmt_chain_and_error(sql)
            } else {
                (stmt_and_chain(sql), None)
            };
            if let Some(msg) = end_err {
                return Response::Error(Box::new(err_info("42601", msg)));
            }
            drop_cursors_at_commit(&session);
            let sid = lock_session(&session).seq_session_id;
            // In a multi-statement simple Query the wire status is
            // still Idle when COMMIT is reached (pgwire applies the
            // BEGIN's status change only when the collected
            // responses are sent), so an engine-side open block for
            // this session also counts as in-transaction here.
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                if chained {
                    return Response::Error(Box::new(err_info(
                        "25P01",
                        "COMMIT AND CHAIN can only be used in transaction blocks".to_string(),
                    )));
                }
                // #670: PG 18.7 warns 25P01 (no_active_sql_transaction)
                // for COMMIT/END with no block, not 25001.
                send_notice(client, "25P01", "there is no transaction in progress").await;
                lock_session(&session).wrote_in_tx = false;
                end_tx_params(&session, false);
                return Response::TransactionEnd(Tag::new("COMMIT"));
            }
            // The engine aborted flag counts too (#596): the
            // AND CHAIN pre-clear (`clear_aborted_for_rollback_to`)
            // has already presented this statement as in-transaction
            // to pgwire, so the wire status alone no longer shows
            // the aborted block whose COMMIT must tag ROLLBACK.
            if tx_status == TransactionStatus::Error || inner.engine.explicit_tx_is_aborted(sid) {
                // COMMIT of a failed block: discard EVERYTHING
                // staged (PostgreSQL semantics — never a silent
                // partial publish), warn about any non-transactional
                // statements that remain applied, and answer with
                // the ROLLBACK command tag.
                let effects = inner.engine.explicit_tx_rollback(sid);
                lock_session(&session).wrote_in_tx = false;
                // COMMIT of a failed block rolled everything back,
                // transactional SETs (and WITH HOLD cursors, as for
                // ROLLBACK) included.
                drop_all_cursors(&session);
                end_tx_params(&session, true);
                if !effects.is_empty() {
                    send_notice(
                        client,
                        "01000",
                        &format!(
                            "COMMIT of a failed transaction rolled back all staged \
                             changes. The following changes remain applied and were \
                             NOT rolled back: {}",
                            effects.join("; ")
                        ),
                    )
                    .await;
                }
                // #622/#632: portals die with the discarded
                // block (prepared statements are session-owned
                // and survive), before any chained block starts
                // a fresh journal.
                cleanup_after_tx_end(client, &session, false);
                if chained {
                    // PostgreSQL: `COMMIT AND CHAIN` of an aborted
                    // block starts a fresh block (tag ROLLBACK).
                    implicit_tx_begin(inner, &session);
                    return Response::TransactionStart(Tag::new("ROLLBACK"));
                }
                return Response::TransactionEnd(Tag::new("ROLLBACK"));
            }
            // Publish the whole staged buffer atomically through
            // the atomic-COPY substrate (one durable commit
            // marker). Runs on the blocking pool like any engine
            // write; cancellable until the marker lands.
            // This session's own staged writes, captured before
            // the commit drains the buffer: attribution for the
            // barrier report at this publish point (#499 round 2,
            // review B1).
            let had_staged_writes = inner.engine.explicit_tx_buffer_nonempty(sid);
            let timeout_ms = resolve_statement_timeout(inner, &session);
            let arming = arm_query_cancel(client, timeout_ms).await;
            let tok = arming.token.clone();
            let engine = inner.engine.clone();
            let outcome = spawn_engine_blocking(true, move || {
                engine.explicit_tx_commit(sid, Some(tok.as_ref()))
            })
            .await;
            arming.abort();
            lock_session(&session).wrote_in_tx = false;
            if matches!(outcome, Ok(Ok(_))) {
                end_tx_params(&session, false);
            }
            return match outcome {
                Ok(Ok(rows)) => {
                    // Publish point for this session's staged
                    // writes: report the seq the commit reached.
                    // A write-free COMMIT reports nothing.
                    if rows > 0 || had_staged_writes {
                        feed_last_write_seq(inner, client).await;
                    }
                    // #622/#632: portals die at COMMIT (hold
                    // cursors survive); prepared statements are
                    // session-owned and always survive.
                    cleanup_after_tx_end(client, &session, true);
                    if chained {
                        implicit_tx_begin(inner, &session);
                        Response::TransactionStart(Tag::new("COMMIT"))
                    } else {
                        Response::TransactionEnd(Tag::new("COMMIT"))
                    }
                }
                Ok(Err(e)) => {
                    // #596: a failed publish has ENDED the block
                    // (`explicit_tx_commit` removes it before
                    // publishing, whatever the error — schema
                    // change, constraint, outcome-unknown,
                    // read-only node, …): nothing is published and
                    // there is no aborted block left to ROLLBACK.
                    // Roll the session back like a ROLLBACK ending
                    // (params restore, cursors die) and answer the
                    // error; both protocols derive the
                    // ReadyForQuery byte from the engine block's
                    // existence (simple in `on_query`, extended at
                    // Sync), so the session reports idle and is
                    // immediately usable — never aborted.
                    drop_all_cursors(&session);
                    end_tx_params(&session, true);
                    // #622: no portal may outlive the discarded
                    // transaction (statements are session-owned).
                    cleanup_after_tx_end(client, &session, false);
                    Response::Error(Box::new(map_engine_error(&e)))
                }
                Err(_) => {
                    drop_all_cursors(&session);
                    end_tx_params(&session, true);
                    cleanup_after_tx_end(client, &session, false);
                    // A panicked publish task may have committed
                    // (#688): never report a retryable code.
                    Response::Error(Box::new(err_info(
                        "40003",
                        "internal error during COMMIT; outcome unknown — check \
                         whether the transaction committed before retrying"
                            .to_string(),
                    )))
                }
            };
        }
        SessionCmd::Rollback => {
            // #596 AND CHAIN: after the rollback a fresh block
            // starts (PostgreSQL refuses it outside a block).
            let chained = stmt_and_chain(sql);
            // A ROLLBACK closes all cursors, including WITH HOLD ones.
            drop_all_cursors(&session);
            // Discard every staged row. Nothing staged was ever
            // landed, so this cannot fail and needs no log record;
            // statements that ran immediately inside the block stay
            // applied and are listed in a WARNING.
            let sid = lock_session(&session).seq_session_id;
            let was_active = inner.engine.explicit_tx_is_active(sid);
            let effects = inner.engine.explicit_tx_rollback(sid);
            lock_session(&session).wrote_in_tx = false;
            // Transactional SET: revert params to the BEGIN snapshot.
            end_tx_params(&session, true);
            if chained && tx_status == TransactionStatus::Idle && !was_active {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "ROLLBACK AND CHAIN can only be used in transaction blocks".to_string(),
                )));
            }
            if tx_status == TransactionStatus::Idle && !was_active {
                // #670: PG 18.7 warns 25P01 for ROLLBACK with no block.
                send_notice(client, "25P01", "there is no transaction in progress").await;
            } else if !effects.is_empty() {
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
            // #622: a block that existed dies with its portals
            // (a no-tx ROLLBACK ends no block, touches neither).
            if was_active || tx_status == TransactionStatus::Error {
                cleanup_after_tx_end(client, &session, false);
            }
            if chained {
                implicit_tx_begin(inner, &session);
                return Response::TransactionStart(Tag::new("ROLLBACK"));
            }
            return Response::TransactionEnd(Tag::new("ROLLBACK"));
        }
        // Savepoints snapshot the staged buffer's row lengths in the
        // engine (the transactions design notes); ROLLBACK TO truncates back to
        // the snapshot, RELEASE forgets it. Unknown names are
        // SQLSTATE 3B001, as in PostgreSQL.
        SessionCmd::Savepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            return match inner.engine.explicit_tx_savepoint(sid, &name) {
                Ok(()) => {
                    let mut guard = lock_session(&session);
                    // Replacing a same-name savepoint merges the
                    // old subtransaction upward (#633): its
                    // journal entries retag to the parent epoch,
                    // keeping the params/epochs vecs parallel.
                    while let Some(pos) = guard
                        .savepoint_params
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        let parent = if pos == 0 {
                            0
                        } else {
                            guard.savepoint_epochs.get(pos - 1).copied().unwrap_or(0)
                        };
                        let old_epoch = guard.savepoint_epochs.remove(pos);
                        guard.savepoint_params.remove(pos);
                        journal_retag_epochs(&mut guard, &[old_epoch], parent);
                    }
                    let snap = guard.params.clone();
                    let epoch = journal_new_savepoint_epoch(&mut guard);
                    guard.savepoint_params.push((name, snap));
                    guard.savepoint_epochs.push(epoch);
                    Response::Execution(Tag::new("SAVEPOINT"))
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::ReleaseSavepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "RELEASE SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            return match inner.engine.explicit_tx_release_savepoint(sid, &name) {
                Ok(()) => {
                    let mut guard = lock_session(&session);
                    if let Some(pos) = guard
                        .savepoint_params
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        // RELEASE merges the released
                        // subtransactions upward (#633): their
                        // journal entries retag to the parent
                        // epoch, so ROLLBACK TO an outer
                        // savepoint still destroys them.
                        let parent = if pos == 0 {
                            0
                        } else {
                            guard.savepoint_epochs.get(pos - 1).copied().unwrap_or(0)
                        };
                        let released: Vec<u64> = guard.savepoint_epochs.drain(pos..).collect();
                        journal_retag_epochs(&mut guard, &released, parent);
                        guard.savepoint_params.truncate(pos);
                    }
                    Response::Execution(Tag::new("RELEASE"))
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::RollbackToSavepoint(name) => {
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Idle && !inner.engine.explicit_tx_is_active(sid) {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "ROLLBACK TO SAVEPOINT can only be used in transaction blocks".to_string(),
                )));
            }
            let was_error = tx_status == TransactionStatus::Error;
            return match inner.engine.explicit_tx_rollback_to_savepoint(sid, &name) {
                Ok(()) => {
                    // Transactional SETs after the savepoint revert too.
                    // #633: portals/cursors owned by this
                    // subtransaction (its epoch and every epoch
                    // established after it) die with it, by epoch
                    // membership — Close/rebind churn between the
                    // SAVEPOINT and here cannot desync the drain.
                    // Prepared statements are session-owned and
                    // survive (PG 18.7, round-3 oracle).
                    let drained: Vec<TxOwnedEntry> = {
                        let mut guard = lock_session(&session);
                        let mut drained = Vec::new();
                        if let Some(pos) = guard
                            .savepoint_params
                            .iter()
                            .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                        {
                            let snap = guard.savepoint_params[pos].1.clone();
                            guard.params = snap;
                            guard.savepoint_params.truncate(pos + 1);
                            let dead_epochs: Vec<u64> =
                                guard.savepoint_epochs.drain(pos + 1..).collect();
                            let target = guard.savepoint_epochs.get(pos).copied().unwrap_or(0);
                            let mut all = vec![target];
                            all.extend(dead_epochs);
                            drained = journal_drain_epochs(&mut guard, &all);
                        }
                        drained
                    };
                    for e in &drained {
                        if e.kind == TxOwnedKind::Portal {
                            client.portal_store().rm_portal(&e.name);
                        }
                    }
                    if was_error {
                        // As in PostgreSQL, rolling back to a
                        // savepoint clears the aborted state (back
                        // to in-transaction). (The wrapper-level
                        // pre-clear normally handles the wire
                        // status; this keeps mid-loop pieces correct.)
                        client.set_transaction_status(TransactionStatus::Transaction);
                        Response::TransactionStart(Tag::new("ROLLBACK"))
                    } else {
                        Response::Execution(Tag::new("ROLLBACK"))
                    }
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::LockTable { tables, mode } => {
            // PostgreSQL: LOCK TABLE only inside a transaction block
            // (25P01), and the mode needs its table privilege. The
            // lock itself is a no-op: pg_dump issues it (inside
            // BEGIN) to get a consistent snapshot, and DML here is
            // serialised by the engine.
            let sid = lock_session(&session).seq_session_id;
            let in_block = tx_status == TransactionStatus::Transaction
                || inner.engine.explicit_tx_is_active(sid);
            if !in_block {
                return Response::Error(Box::new(err_info(
                    "25P01",
                    "LOCK TABLE can only be used in transaction blocks".to_string(),
                )));
            }
            if let Err(e) = inner
                .engine
                .check_lock_table_privileges(sid, &tables, &mode)
            {
                return Response::Error(Box::new(map_engine_error(&e)));
            }
            return Response::Execution(Tag::new("LOCK TABLE"));
        }
        SessionCmd::DiscardAll => {
            // DISCARD ALL cannot run inside a transaction block:
            // silently dropping the staged buffer under a live
            // 'Transaction' wire status would turn later writes
            // back into autocommit appends. Refuse, as PostgreSQL
            // does, instead — before touching any session state.
            let sid = lock_session(&session).seq_session_id;
            if tx_status == TransactionStatus::Transaction
                || inner.engine.explicit_tx_is_active(sid)
            {
                return Response::Error(Box::new(err_info(
                    "25001",
                    "DISCARD ALL cannot run inside a transaction block; \
                     COMMIT or ROLLBACK first"
                        .to_string(),
                )));
            }
            drop_all_cursors(&session);
            let prepared_names = {
                let mut guard = lock_session(&session);
                guard.params.clear();
                guard.tx_params_snapshot = None;
                guard.savepoint_params.clear();
                guard.savepoint_epochs.clear();
                guard.tx_journal.clear();
                guard.portal_names.clear();
                guard.tx_local_params.clear();
                guard.tx_local_saved.clear();
                guard.wrote_in_tx = false;
                std::mem::take(&mut guard.prepared_names)
            };
            // Identity component of DISCARD ALL (PostgreSQL's
            // `SET SESSION AUTHORIZATION DEFAULT`): restore the
            // login user so a pooled backend cannot carry the
            // previous client's SET ROLE / session authorization
            // — current_user, session_user and, via the invalidated
            // cache, effective privileges and the superuser flag.
            inner.engine.reset_session_identity_to_login(sid);
            // Round 2: DISCARD ALL re-resolves the (restored) login
            // owner's role limits into params through the one
            // resolver (the store side happens inside
            // `reset_session_identity_to_login`).
            {
                let owner = inner.engine.identity_for_session(sid).login_user;
                let mut guard = lock_session(&session);
                resolve_role_limits(
                    &mut guard.params,
                    &inner.engine,
                    sid,
                    &owner,
                    &crate::sql::session_guc::ROLE_LIMIT_GUCS,
                );
            }
            // Sequence component (#167): currval/lastval of this
            // session become undefined again, as in PostgreSQL.
            inner.engine.sequences().clear_session_state(sid);
            // DISCARD ALL also drops LISTEN subscriptions (and
            // pending notifications), as in PostgreSQL.
            inner.engine.notify_unlisten(sid, None);
            // Prepared-statement component (#167): deallocate every
            // named (and the unnamed) statement parsed on this
            // connection and drop all portals, so a pooled backend
            // cannot hand the previous client's statements to the
            // next client. A later Bind of an old name fails 26000.
            if let Some(mem) = client
                .portal_store()
                .as_any()
                .downcast_ref::<MemPortalStore<PgStatement>>()
            {
                for name in &prepared_names {
                    mem.rm_statement(name);
                }
                mem.rm_statement(pgwire::api::DEFAULT_NAME);
                mem.clear_portals();
            }
            return Response::Execution(Tag::new("DISCARD ALL"));
        }
        SessionCmd::DiscardOther(keyword) => {
            // DISCARD TEMP|PLANS: no temp objects or cached plans are
            // modelled; identity and prepared statements unchanged,
            // as in PostgreSQL. DISCARD SEQUENCES clears only the
            // session's currval/lastval state (the sequences' values
            // themselves are not reset, measured against PG 18.7).
            if keyword == "SEQUENCES" {
                let sid = lock_session(&session).seq_session_id;
                inner.engine.sequences().clear_session_state(sid);
            }
            return Response::Execution(Tag::new(&format!("DISCARD {keyword}")));
        }
        SessionCmd::Listen(channel) => {
            let sid = lock_session(&session).seq_session_id;
            inner.engine.notify_listen(sid, &channel);
            return Response::Execution(Tag::new("LISTEN"));
        }
        SessionCmd::Unlisten(channel) => {
            let sid = lock_session(&session).seq_session_id;
            inner.engine.notify_unlisten(sid, channel.as_deref());
            return Response::Execution(Tag::new("UNLISTEN"));
        }
        SessionCmd::Notify { channel, payload } => {
            if payload.len() > crate::sql::notify::MAX_PAYLOAD_BYTES {
                return Response::Error(Box::new(err_info(
                    "54000",
                    "payload string too long".to_string(),
                )));
            }
            let sid = lock_session(&session).seq_session_id;
            return match inner.engine.publish_notification_for(
                sid,
                client.pid_and_secret_key().0,
                &channel,
                &payload,
            ) {
                Ok(()) => Response::Execution(Tag::new("NOTIFY")),
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            };
        }
        SessionCmd::ListenBad(msg) => {
            return Response::Error(Box::new(err_info("42601", msg)));
        }
        SessionCmd::Deallocate(name) => {
            let mem = client
                .portal_store()
                .as_any()
                .downcast_ref::<MemPortalStore<PgStatement>>();
            let deallocate_all = name.is_none();
            match name {
                None => {
                    // DEALLOCATE ALL: every named statement parsed on
                    // this connection (and the unnamed one) (#167;
                    // previously only the unnamed statement was
                    // removed). Portals already bound to those
                    // statements SURVIVE (#655, PostgreSQL 18.7): a
                    // suspended portal keeps streaming its bound
                    // result for the rest of its transaction, so
                    // neither the portal store nor the portal-name
                    // tracking (transaction-end cleanup) is touched.
                    let prepared_names = {
                        let mut guard = lock_session(&session);
                        std::mem::take(&mut guard.prepared_names)
                    };
                    if let Some(mem) = mem {
                        for stmt_name in &prepared_names {
                            mem.rm_statement(stmt_name);
                        }
                        mem.rm_statement(pgwire::api::DEFAULT_NAME);
                    }
                }
                Some(n) => {
                    // PostgreSQL: DEALLOCATE of a name that does not
                    // exist is error 26000, not a silent no-op.
                    let known = mem.is_some_and(|m| m.get_statement(&n).is_some())
                        || lock_session(&session).prepared_names.contains(&n);
                    if !known {
                        return Response::Error(Box::new(err_info(
                            "26000",
                            format!("prepared statement \"{n}\" does not exist"),
                        )));
                    }
                    if let Some(mem) = mem {
                        mem.rm_statement(&n);
                    }
                    {
                        // Statements are session-owned and never
                        // journalled (#632); nothing else to forget.
                        lock_session(&session).prepared_names.remove(&n);
                    }
                }
            }
            let tag = if deallocate_all {
                "DEALLOCATE ALL"
            } else {
                "DEALLOCATE"
            };
            return Response::Execution(Tag::new(tag));
        }
        SessionCmd::CopyBad(code, msg) => {
            return Response::Error(Box::new(err_info(code, msg)));
        }
        SessionCmd::CopyIn(spec) => {
            {
                let sid = lock_session(&session).seq_session_id;
                if let Err(e) = inner.engine.check_copy_privilege(
                    sid,
                    &spec.table,
                    spec.columns.as_deref(),
                    true,
                ) {
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            }
            if spec.file_path.is_some() {
                return copy_from_file_response(inner, &session, client, spec, started).await;
            }
            let timeout_ms = resolve_statement_timeout(inner, &session);
            let arming = arm_query_cancel(client, timeout_ms).await;
            let resp = start_copy_in(inner, &session, spec, arming.token.clone());
            if matches!(resp, Response::CopyIn(_)) {
                // Keep the COPY token registered as current until
                // CopyDone/CopyFail clears it.
                lock_session(&session).copy_shared = arming.shared.clone();
            } else {
                arming.abort();
            }
            return resp;
        }
        SessionCmd::CopyOut(spec) => {
            if spec.query.is_none() {
                let sid = lock_session(&session).seq_session_id;
                if let Err(e) = inner.engine.check_copy_privilege(
                    sid,
                    &spec.table,
                    spec.columns.as_deref(),
                    false,
                ) {
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            }
            if spec.file_path.is_some() {
                return copy_to_file_response(inner, client, &session, spec, started).await;
            }
            return copy_out_response(inner, client, spec, started).await;
        }
        // SET/RESET ROLE: engine-owned (try_role_statement).
        SessionCmd::RoleSet(_) => {}
        SessionCmd::Other => {}
    }

    // Session time zone: entered around each blocking engine call
    // below and threaded into text encoding, so `TIMESTAMPTZ` values
    // render in the connection's zone and zone-relative expressions
    // (`AT TIME ZONE` without an argument, `date_trunc` on tstz,
    // casts) evaluate against it.
    let session_zone_name = resolve_session_zone_name(&session);
    let session_iv_style = resolve_session_interval_style(&session);
    let session_zone = match crate::sql::tz::parse_zone(&session_zone_name) {
        Ok(z) => z,
        Err(e) => {
            return Response::Error(Box::new(err_info("22023", e.to_string())));
        }
    };

    // Bounded-memory streaming for simple single-table SELECTs over
    // on-disk tables. Both the simple and extended protocols (including
    // portals with max_rows) funnel through here. Shapes that must
    // materialise, parse/plan errors, and in-memory tables fall through
    // to the unchanged engine path below, so results and errors stay
    // byte-identical and small-query latency keeps its existing route.
    // The streaming encoder renders TIMESTAMPTZ in UTC, so a non-UTC
    // session zone falls through to the materialising path.
    // (Intervalstyle no longer gates streaming: `encode_chunk`
    // carries it by value, #262.)
    // While this session holds staged rows, never stream: the
    // streaming scanner reads committed state only and would
    // silently omit the pending rows. Falling through to the engine
    // path makes SELECT read its own writes through the scan
    // overlay and INSERT stage, both correctly (the transactions design notes).
    let tx_sid = lock_session(&session).seq_session_id;
    if session_zone == crate::sql::tz::Zone::utc()
        && !inner.engine.explicit_tx_buffer_nonempty(tx_sid)
    {
        if let Some(resp) = try_stream_select_response(
            inner,
            client,
            &session,
            sql,
            params.as_ref(),
            result_format,
            started,
        )
        .await
        {
            return resp;
        }
    }

    // Engine execution under a per-statement cancellation token: a
    // CancelRequest (watcher task) or the statement deadline aborts
    // the blocking engine call at its next chunk checkpoint.
    let timeout_ms = resolve_statement_timeout(inner, &session);
    // Per-session override of the engine's materialisation budget; the
    // engine call runs on a spawn_blocking thread, so the override is
    // installed inside the closure (thread-local) and dropped with it.
    let query_limit = resolve_query_memory_limit(inner, &session);
    // Operator ceiling for set_config's SUSET check (#171).
    let operator_limit = inner.config.query_memory_limit_bytes;
    // N4b: one currval namespace per pgwire connection (design §10.6).
    let seq_session_id = lock_session(&session).seq_session_id;
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let engine = inner.engine.clone();
    // Server-side SchemaChanged retry (review fix 2): a statement
    // that planned against a handle an ALTER/RENAME swap has since
    // retired fails with the typed `Error::SchemaChanged` BEFORE
    // writing anything. Re-running the whole execute re-looks-up
    // the table and re-plans against the fresh handle, so live
    // INSERTs keep flowing instead of surfacing SQLSTATE 40001 to
    // the client. Both protocols funnel through here (simple
    // `do_query` and extended `do_query` both call `handle_sql`).
    // Only the typed variant retries — `OutcomeUnknown` (40003) may
    // have written, so it never retries here.
    // #499 round 3: attribution comes from the engine, not from
    // SQL text or tags. The executing thread's publish marker
    // (keyed by backend pid) records the exact seq THIS statement
    // published at the replicated-log choke points; it is cleared
    // before each attempt and taken after, so a statement that
    // published nothing (plain SELECT — including one whose
    // literal mentions `nextval` — VACUUM and other no-ops)
    // reports no barrier (round 2 B4/B5), a read-only session
    // cannot adopt a concurrent writer's seq (B3), and staged
    // writes inside an explicit/implicit transaction publish
    // nothing here — their publish point is the COMMIT arm
    // (B1/B2), which keeps its own guarded report.
    let backend_pid = client.pid_and_secret_key().0;
    crate::sql::sessions::clear_statement_published(backend_pid);
    let mut attempt: u32 = 0;
    let result: Result<QueryResult, ErrorInfo> = loop {
        attempt += 1;
        crate::sql::sessions::clear_statement_published(backend_pid);
        let sql_owned = sql.to_string();
        let run = match &params {
            Some((values, hints)) => {
                let values = values.clone();
                let hints = hints.clone();
                let tok = token.clone();
                let zone_name = session_zone_name.clone();
                let iv_style = session_iv_style;
                run_engine_blocking_typed_lane(
                    engine.clone(),
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_params_typed_cancel_in_session(
                            &sql_owned,
                            &values,
                            &hints,
                            tok,
                            seq_session_id,
                        )
                    },
                    is_write_statement(sql),
                    statement_may_write(sql),
                )
                .await
            }
            None => {
                let tok = token.clone();
                let zone_name = session_zone_name.clone();
                let iv_style = session_iv_style;
                run_engine_blocking_typed_lane(
                    engine.clone(),
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_with_cancel_in_session(&sql_owned, tok, seq_session_id)
                    },
                    is_write_statement(sql),
                    statement_may_write(sql),
                )
                .await
            }
        };
        match run {
            Ok(qr) => break Ok(qr),
            Err(e)
                if e.is_schema_changed()
                    && schema_changed_retry_allowed(sql)
                    && attempt < SCHEMA_CHANGED_RETRIES =>
            {
                tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                continue;
            }
            Err(e) => break Err(e.into_info()),
        }
    };
    arming.abort();
    // The exact seq this statement published, per the engine
    // marker; `None` = published nothing. Taken (and thereby
    // discarded) on the error arm too: a failed statement
    // reports no barrier even if a record landed before the
    // failure (recovery/next read-your-writes owns that path).
    let published_seq = crate::sql::sessions::take_statement_published(backend_pid);
    match result {
        Ok(QueryResult::Rows(rs)) => {
            // Report only what THIS statement published (DML …
            // RETURNING, `nextval`/`setval` allocations, …),
            // exactly as the engine attributed it. Before any
            // early return below.
            if let Some(seq) = published_seq {
                feed_write_seq(client, seq).await;
            }
            // Per-query result memory guard for shapes that must
            // materialise. Streamable SELECTs never reach this arm.
            let budget = resolve_result_memory_limit(inner, &session);
            if budget > 0 {
                let estimated = estimate_result_set_bytes(&rs);
                if estimated > budget {
                    return Response::Error(Box::new(err_info(
                        "53200",
                        format!(
                            "result requires {estimated} bytes of memory, exceeding the per-query limit of {budget} bytes"
                        ),
                    )));
                }
            }
            // `INSERT... RETURNING` (pgjdbc generated keys) and
            // `DELETE... RETURNING` both produce rows, but keep their
            // DML command tags (`INSERT 0 n` / `DELETE n`) instead of
            // SELECT's. Both the simple and extended protocol reach this
            // arm through `handle_sql_inner`.
            let digits = resolve_timestamp_precision(inner, &session);
            let _style_guard = enter_session_interval_style(&session);
            let Some(tag) = returning_command_tag(sql) else {
                return query_response(
                    rs,
                    result_format,
                    digits,
                    session_zone,
                    session_iv_style,
                    Some(session.clone()),
                );
            };
            if tag.starts_with("INSERT") && tx_status == TransactionStatus::Transaction {
                lock_session(&session).wrote_in_tx = true;
            }
            let mut resp = query_response(
                rs,
                result_format,
                digits,
                session_zone,
                session_iv_style,
                Some(session.clone()),
            );
            if let Response::Query(q) = &mut resp {
                // pgwire appends the DataRow count when it renders the
                // CommandComplete, so `tag` is the bare prefix only.
                q.set_command_tag(tag);
            }
            resp
        }
        Ok(QueryResult::Command { tag, rows_affected }) => {
            if tx_status == TransactionStatus::Transaction
                && matches!(tag.as_str(), "INSERT" | "CREATE TABLE" | "DROP TABLE")
            {
                lock_session(&session).wrote_in_tx = true;
            }
            // Report the seq iff THIS command actually published
            // a replication record (matview DDL, ALTER,
            // UPDATE/DELETE, … included). No-op commands —
            // VACUUM, CREATE TABLE IF NOT EXISTS on an existing
            // table, DROP TABLE IF EXISTS on a missing one —
            // publish nothing and report nothing, as do
            // transaction/session-control commands (their
            // publish point is the COMMIT arm).
            if let Some(seq) = published_seq {
                feed_write_seq(client, seq).await;
            }
            Response::Execution(command_tag(&tag, rows_affected))
        }
        Err(info) => Response::Error(Box::new(info)),
    }
}

pub(super) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[async_trait]
impl SimpleQueryHandler for Backend {
    /// Replicate pgwire's `_on_query` (which runs `do_query` and
    /// sends ReadyForQuery) with cancel-cycle bookkeeping and —
    /// review N4 — delivery of pending `LISTEN` notifications
    /// between the statement's responses and ReadyForQuery, so
    /// the wire order is CommandComplete, NotificationResponse,
    /// ReadyForQuery (`C, A, Z`) exactly as in PostgreSQL.
    /// pgwire's `_on_query` offers no hook between the responses
    /// and its ReadyForQuery, hence the replication; every other
    /// behaviour (empty-query handling, the dummy-handle cancel
    /// race from [`install_cancel_routing`], transaction-status
    /// transitions, COPY IN suppressing ReadyForQuery) mirrors
    /// pgwire 0.43 exactly. The cycle is in flight from here
    /// until ReadyForQuery is sent, so a cancel in the gap
    /// before `do_query` arms its token latches for this query,
    /// while a cancel after ReadyForQuery is idle-time and
    /// ignored. The end marker runs on every path, including
    /// errors (pgwire then sends ReadyForQuery itself). For
    /// COPY IN, we return before CopyData arrives; the token
    /// stays registered as `current` and CopyDone/CopyFail end
    /// the cycle there.
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        clear_aborted_for_rollback_to(client, &query.query);
        let result = async {
            if !matches!(
                client.state(),
                pgwire::api::PgWireConnectionState::ReadyForQuery
            ) {
                return Err(PgWireError::NotReadyForQuery);
            }
            let mut transaction_status = client.transaction_status();
            client.set_state(pgwire::api::PgWireConnectionState::QueryInProgress);
            // Review N4: notifications queued before this
            // simple query precede its first response in PostgreSQL
            // (A, T, D, C, E/Z); self-NOTIFYs generated by this query
            // are still delivered after CommandComplete below.
            pump_notifications_for_client(client, &self.inner).await?;
            let query_string = query.query;
            let is_empty = query_string.chars().all(|c| c == ';' || c.is_whitespace());
            if is_empty {
                client
                    .feed(PgWireBackendMessage::EmptyQueryResponse(
                        pgwire::messages::response::EmptyQueryResponse::new(),
                    ))
                    .await?;
            } else {
                // pgwire's `get_cancel_receiver`: the session
                // extension holds our never-registered dummy
                // handle (see `install_cancel_routing`), so this
                // receiver can never fire Ok — replication keeps
                // the race shape identical to `_on_query`.
                let cancel_rx = match client.session_extensions().get::<Arc<ConnectionHandle>>() {
                    Some(handle) => Some(handle.start_query().await),
                    None => None,
                };
                let resp = if let Some(cancel_rx) = cancel_rx {
                    use futures::future::{select, Either};
                    match select(
                        SimpleQueryHandler::do_query(self, client, &query_string),
                        cancel_rx,
                    )
                    .await
                    {
                        Either::Left((result, _)) => result,
                        Either::Right(_) => Err(PgWireError::QueryCanceled),
                    }
                } else {
                    SimpleQueryHandler::do_query(self, client, &query_string).await
                }?;
                for r in resp {
                    match r {
                        Response::EmptyQuery => {
                            client
                                .feed(PgWireBackendMessage::EmptyQueryResponse(
                                    pgwire::messages::response::EmptyQueryResponse::new(),
                                ))
                                .await?;
                        }
                        Response::Query(results) => {
                            pgwire::api::query::send_query_response(client, results, true).await?;
                        }
                        Response::Execution(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                        }
                        Response::TransactionStart(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                            transaction_status = transaction_status.to_in_transaction_state();
                        }
                        Response::TransactionEnd(tag) => {
                            pgwire::api::query::send_execution_response(client, tag).await?;
                            transaction_status = transaction_status.to_idle_state();
                        }
                        Response::Error(e) => {
                            client
                                .feed(PgWireBackendMessage::ErrorResponse((*e).into()))
                                .await?;
                            // PostgreSQL reports the aborted state
                            // ('E') only while a transaction block is
                            // open; an error that ended an autocommit
                            // statement or an implicit simple-Query
                            // segment (rolled back inside `do_query`)
                            // reports idle ('I') — the engine state at
                            // response time decides (issue #378).
                            let session = session_state(client, &self.inner.engine);
                            let sid = lock_session(&session).seq_session_id;
                            transaction_status = if self.inner.engine.explicit_tx_is_active(sid) {
                                transaction_status.to_error_state()
                            } else {
                                transaction_status.to_idle_state()
                            };
                        }
                        Response::CopyIn(result) => {
                            pgwire::api::copy::send_copy_in_response(client, result).await?;
                            client.set_state(pgwire::api::PgWireConnectionState::CopyInProgress(
                                false,
                            ));
                        }
                        Response::CopyOut(result) => {
                            pgwire::api::copy::send_copy_out_response(client, result).await?;
                        }
                        Response::CopyBoth(result) => {
                            pgwire::api::copy::send_copy_both_response(client, result).await?;
                            client.set_state(pgwire::api::PgWireConnectionState::CopyInProgress(
                                false,
                            ));
                        }
                    }
                }
            }
            if !matches!(
                client.state(),
                pgwire::api::PgWireConnectionState::CopyInProgress(_)
            ) {
                // Review N4: notifications queued for this
                // session (its own NOTIFYs included) go out
                // after CommandComplete and before
                // ReadyForQuery, as in PostgreSQL. COPY IN
                // (above) never reaches here.
                pump_notifications_for_client(client, &self.inner).await?;
                // End the cancel cycle BEFORE ReadyForQuery goes on
                // the wire (#244b): once the client sees Z the
                // connection is idle from its point of view, so a
                // CancelRequest arriving after Z must be ignored,
                // not latched against a not-yet-ended cycle. (The
                // post-block `cancel_cycle_end` below still covers
                // early-error exits; ending twice is idempotent.
                // Extended Sync already ends its cycle before Z.)
                cancel_cycle_end(client);
                // #622: a simple Query is a sync point — when no
                // block is open afterwards, its implicit
                // transaction ended and leftover portals die
                // with it (hold cursors survive, as at COMMIT).
                {
                    let session = session_state(client, &self.inner.engine);
                    let (sid, has_portals) = {
                        let guard = lock_session(&session);
                        (guard.seq_session_id, !guard.portal_names.is_empty())
                    };
                    if has_portals && !self.inner.engine.explicit_tx_is_active(sid) {
                        cleanup_after_tx_end(client, &session, true);
                    }
                }
                client.set_state(pgwire::api::PgWireConnectionState::ReadyForQuery);
                client.set_transaction_status(transaction_status);
                pgwire::api::query::send_ready_for_query(client, transaction_status).await?;
            }
            Ok::<(), PgWireError>(())
        }
        .await;
        cancel_cycle_end(client);
        result
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A simple Query is a sync point: pending deferred extended
        // executes (if a client interleaved them) flush first.
        flush_deferred(&self.inner, client).await?;
        // #688 rounds 3/4: a simple Query is its own request; the
        // extended cycle the flush above belonged to ends here
        // (the string's own accounting is local, below).
        cycle_committed_counter(client).store(0, std::sync::atomic::Ordering::Relaxed);
        {
            let session = session_state(client, &self.inner.engine);
            let mut g = lock_session(&session);
            g.skip_until_sync = false;
            g.deferred_binds_credit = 0;
            g.deferred_execute_seq = 0;
            g.deferred_no_data.clear();
            g.deferred_parse_complete_after.clear();
            g.ext_notify_pumped = false;
        }
        let pieces = split_top_level(query);
        // COPY FROM STDIN in a multi-statement simple query cannot be
        // interleaved with following statements over this protocol
        // path (pgwire sends all responses before CopyData arrives).
        if pieces.len() > 1
            && pieces
                .iter()
                .any(|p| matches!(classify(p), SessionCmd::CopyIn(_) | SessionCmd::CopyBad(..)))
        {
            return Ok(vec![Response::Error(Box::new(err_info(
                "42601",
                "COPY FROM STDIN cannot be combined with other statements in one simple query"
                    .to_string(),
            )))]);
        }
        // A string holding two or more statements runs as one
        // implicit transaction block, as in PostgreSQL (issue #378):
        // an implicit segment commits at the end of the string or at
        // a dividing COMMIT/ROLLBACK piece, is rolled back whole on
        // any error inside it, and a BEGIN piece converts it into an
        // explicit block (rows staged before that BEGIN belong to the
        // block). A single-statement string takes exactly the
        // autocommit path below, untouched. Measured against
        // PostgreSQL 18.7 (`sq378.py` cases C1-C22): the segment
        // rules, the SAVEPOINT refusal inside an implicit segment
        // (25P01) and the VACUUM refusal (25001) all match; the only
        // divergence kept is implicit segments ending at a `Boundary`
        // piece (see `SimplePieceKind`).
        let multi = pieces.len() > 1;
        let session = session_state(client, &self.inner.engine);
        let mut seg = if multi
            && self
                .inner
                .engine
                .explicit_tx_is_active(lock_session(&session).seq_session_id)
        {
            SimpleSeg::Explicit
        } else {
            SimpleSeg::None
        };
        // PostgreSQL parses the whole Query string before executing
        // any of it (#385): a syntax error anywhere in the string
        // runs nothing. Pre-parse every engine (`Other`) piece with
        // the same parser execution will use (`Engine::parse_one`)
        // and reject the string up front on the first parse failure.
        // Session pieces (SET/BEGIN/…) are classified and validated
        // in this layer; the tier/verify admin forms the engine
        // intercepts before its parser are validated with the tier
        // parser instead. Inside an already-open explicit block the
        // refusal also marks the block aborted, as a statement
        // error there does in PostgreSQL.
        if multi {
            for piece in &pieces {
                if !matches!(classify(piece), SessionCmd::Other) {
                    continue;
                }
                let (word, rest) = first_word(strip_leading_comments(piece));
                let (word2, _) = first_word(rest.trim_start());
                // Forms the engine intercepts before its parser
                // (`try_role_statement` on the raw SQL: CREATE/ALTER/
                // DROP ROLE|USER|SEQUENCE, ALTER DEFAULT PRIVILEGES,
                // GRANT/REVOKE, ALTER … OWNER TO) are validated by
                // their own lexer at execution; `parse_one` would
                // reject spellings execution accepts (CREATE ROLE …
                // LOGIN), breaking batches that work today.
                let intercepted = matches!(
                    (word.as_str(), word2.as_str()),
                    ("CREATE" | "ALTER" | "DROP", "ROLE" | "USER" | "SEQUENCE")
                        | ("ALTER", "DEFAULT")
                        | ("GRANT" | "REVOKE", _)
                ) || (word == "ALTER"
                    && matches!(word2.as_str(), "TABLE" | "VIEW" | "SEQUENCE" | "FUNCTION")
                    && piece
                        .to_ascii_uppercase()
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .windows(2)
                        .any(|w| w[0] == "OWNER" && w[1] == "TO"));
                if intercepted {
                    continue;
                }
                let parse_err = match word.as_str() {
                    // Intercepted before the parser at execution
                    // (`try_tier_statement`): validate with the
                    // tier parser, whose errors are the execution
                    // errors for these forms.
                    "MOVE" | "SET" | "SHOW" => match crate::tiering::parse_tier_statement(piece) {
                        Some(Err(e)) => Some(e),
                        _ => None,
                    },
                    // `VERIFY TABLE <name>` is intercepted whole by
                    // the engine before its parser; its only syntax
                    // is the name token, checked at execution.
                    "VERIFY" => None,
                    _ => self.inner.engine.parse_one(piece).err(),
                };
                if let Some(e) = parse_err {
                    let sid = lock_session(&session).seq_session_id;
                    if self.inner.engine.explicit_tx_is_active(sid) {
                        self.inner.engine.explicit_tx_mark_aborted(sid);
                    }
                    return Ok(vec![Response::Error(Box::new(map_engine_error(&e)))]);
                }
            }
        }
        let mut responses = Vec::new();
        // #688 round 3 (simple protocol): committed writes of this
        // string, counted only when a segment actually publishes —
        // a single statement autocommits at once; an implicit
        // segment publishes at its end / a Boundary / an
        // over-limit flush / a COMMIT piece; an explicit block at
        // COMMIT. Writes in a segment that rolls back never count.
        // A retry-safe error later in the string is rewritten to
        // 40003 (post-loop) when this is non-zero.
        let mut committed_in_request: usize = 0;
        let mut segment_writes: usize = 0;
        // Round 4 (speed): first-word scan instead of a full
        // `classify()` per piece on the success path.
        let piece_is_write = |piece: &str| first_word_is_write_head(piece);
        for piece in &pieces {
            clear_aborted_for_rollback_to(client, piece);
            if !multi {
                let resp = handle_sql(&self.inner, client, piece, None, None).await;
                let is_error = matches!(resp, Response::Error(_));
                responses.push(resp);
                if is_error {
                    break;
                }
                continue;
            }
            match simple_piece_kind(piece) {
                SimplePieceKind::Begin => {
                    if seg == SimpleSeg::Implicit {
                        // PostgreSQL: BEGIN inside the implicit block
                        // converts it into the explicit block instead
                        // of committing the rows staged so far (they
                        // roll back with the block if it later
                        // aborts). The session snapshot, engine
                        // staging buffer and GUC/role captures are
                        // already in place from the implicit open.
                        seg = SimpleSeg::Explicit;
                        responses.push(Response::TransactionStart(Tag::new("BEGIN")));
                        continue;
                    }
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                    seg = SimpleSeg::Explicit;
                }
                SimplePieceKind::Commit => {
                    let was_implicit = seg == SimpleSeg::Implicit;
                    // For an implicit segment the COMMIT arm finds the
                    // engine block open (ours) and publishes it; for
                    // explicit/None it keeps its existing behaviour
                    // (publish, or the no-transaction notice).
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    // #596 AND CHAIN: a TransactionStart answer
                    // opened the chained block, which stays open
                    // (explicit) past this piece.
                    let chained_start = matches!(resp, Response::TransactionStart(_));
                    responses.push(resp);
                    if chained_start {
                        // Round 4 (A1): COMMIT/END AND CHAIN publishes
                        // the segment exactly like a plain COMMIT,
                        // then opens the next block — the staged
                        // writes are committed-in-request from here.
                        committed_in_request += segment_writes;
                        segment_writes = 0;
                        seg = SimpleSeg::Explicit;
                    } else if was_implicit {
                        seg = SimpleSeg::None;
                        if !is_error {
                            committed_in_request += segment_writes;
                            segment_writes = 0;
                        }
                        if is_error {
                            // The failed publish already discarded the
                            // staged rows and ended the block; restore
                            // the session snapshot now (an implicit
                            // segment has no later ROLLBACK piece to
                            // do it, unlike an explicit block).
                            end_tx_params(&session, true);
                            lock_session(&session).wrote_in_tx = false;
                        }
                    } else if seg == SimpleSeg::Explicit {
                        seg = SimpleSeg::None;
                        if !is_error {
                            committed_in_request += segment_writes;
                            segment_writes = 0;
                        }
                    }
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Rollback => {
                    // Discards an implicit segment's staged rows (or
                    // ends an explicit block) through the existing
                    // arm; the next piece starts a fresh segment.
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    let chained_start = matches!(resp, Response::TransactionStart(_));
                    responses.push(resp);
                    seg = if chained_start {
                        SimpleSeg::Explicit
                    } else {
                        SimpleSeg::None
                    };
                    if !is_error {
                        // The rolled-back segment's writes never landed.
                        segment_writes = 0;
                    }
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Savepoint => {
                    if seg == SimpleSeg::Implicit {
                        // PostgreSQL refuses savepoints inside the
                        // implicit block (25P01) and the refusal
                        // aborts the whole implicit segment.
                        implicit_tx_rollback(&self.inner, &session, client).await;
                        seg = SimpleSeg::None;
                        let what = match classify(piece) {
                            SessionCmd::ReleaseSavepoint(_) => "RELEASE SAVEPOINT",
                            SessionCmd::RollbackToSavepoint(_) => "ROLLBACK TO SAVEPOINT",
                            _ => "SAVEPOINT",
                        };
                        responses.push(Response::Error(Box::new(err_info(
                            "25P01",
                            format!("{what} can only be used in transaction blocks"),
                        ))));
                        break;
                    }
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                }
                SimplePieceKind::Boundary => {
                    if seg == SimpleSeg::Implicit {
                        seg = SimpleSeg::None;
                        if let Err(info) = implicit_tx_commit(&self.inner, &session, client).await {
                            responses.push(Response::Error(Box::new(info)));
                            break;
                        }
                        committed_in_request += segment_writes;
                        segment_writes = 0;
                    }
                    // Explicit segments keep today's behaviour (the
                    // engine publish-firsts inside the block); no
                    // segment is open after an implicit commit.
                    let resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        break;
                    }
                    if piece_is_write(piece) {
                        if seg == SimpleSeg::Explicit {
                            segment_writes += 1;
                        } else {
                            committed_in_request += 1;
                        }
                    }
                }
                SimplePieceKind::Vacuum => {
                    if seg == SimpleSeg::Explicit {
                        // Inside an explicit block VACUUM keeps the
                        // existing publish-first + WARNING behaviour.
                        let resp = handle_sql(&self.inner, client, piece, None, None).await;
                        let is_error = matches!(resp, Response::Error(_));
                        responses.push(resp);
                        if is_error {
                            break;
                        }
                        if piece_is_write(piece) {
                            segment_writes += 1;
                        }
                    } else {
                        // PostgreSQL: VACUUM cannot run inside a
                        // transaction block — an implicit segment is
                        // one, so the refusal aborts the segment.
                        if seg == SimpleSeg::Implicit {
                            implicit_tx_rollback(&self.inner, &session, client).await;
                            seg = SimpleSeg::None;
                        }
                        responses.push(Response::Error(Box::new(err_info(
                            "25001",
                            "VACUUM cannot run inside a transaction block".to_string(),
                        ))));
                        break;
                    }
                }
                SimplePieceKind::Normal => {
                    if seg == SimpleSeg::None {
                        implicit_tx_begin(&self.inner, &session);
                        seg = SimpleSeg::Implicit;
                    }
                    // Staged bytes already in this implicit segment:
                    // a `53200` from this piece against a non-empty
                    // segment is the cumulative staged-bytes bound
                    // (#386), which autocommit never had (it bound
                    // each statement individually). Flush the chunk
                    // staged so far as its own commit and retry the
                    // piece once in a fresh segment, so a batch that
                    // succeeded statement-by-statement on main still
                    // succeeds here; only a later failure then leaves
                    // the flushed chunk committed (documented
                    // deviation for over-limit implicit batches).
                    let was_implicit = seg == SimpleSeg::Implicit;
                    let bytes_before = if was_implicit {
                        self.inner
                            .engine
                            .explicit_tx_buffer_bytes(lock_session(&session).seq_session_id)
                    } else {
                        0
                    };
                    let mut resp = handle_sql(&self.inner, client, piece, None, None).await;
                    let over_limit = bytes_before > 0
                        && matches!(&resp, Response::Error(e) if e.code == "53200");
                    if over_limit {
                        seg = SimpleSeg::None;
                        match implicit_tx_commit(&self.inner, &session, client).await {
                            Ok(()) => {
                                committed_in_request += segment_writes;
                                segment_writes = 0;
                                implicit_tx_begin(&self.inner, &session);
                                seg = SimpleSeg::Implicit;
                                resp = handle_sql(&self.inner, client, piece, None, None).await;
                            }
                            Err(info) => {
                                responses.push(Response::Error(Box::new(info)));
                                break;
                            }
                        }
                    }
                    let is_error = matches!(resp, Response::Error(_));
                    responses.push(resp);
                    if is_error {
                        if seg == SimpleSeg::Implicit {
                            implicit_tx_rollback(&self.inner, &session, client).await;
                            seg = SimpleSeg::None;
                            // segment_writes dies with the loop's break.
                        }
                        // An explicit segment stays open and aborted
                        // for the client's COMMIT/ROLLBACK, as today.
                        break;
                    }
                    if piece_is_write(piece) {
                        segment_writes += 1;
                    }
                }
            }
        }
        if multi && seg == SimpleSeg::Implicit {
            // End of the string commits the implicit segment. A
            // failed publish (e.g. a deferred key conflict) surfaces
            // as the string's error after the statement responses,
            // exactly like a failed COMMIT piece.
            if let Err(info) = implicit_tx_commit(&self.inner, &session, client).await {
                responses.push(Response::Error(Box::new(info)));
            }
        }
        // #688 round 3: the string's error must not invite resending
        // the string when an earlier segment already published.
        // (The loop breaks on the first error and the end-of-string
        // commit error is last, so `committed_in_request` is exactly
        // the count published before that error; a failed segment
        // publish itself adds nothing.)
        if committed_in_request > 0 {
            for resp in &mut responses {
                if let Response::Error(info) = resp {
                    if let Some(rewritten) = rewrite_retry_safe(info, committed_in_request) {
                        **info = rewritten;
                    }
                    break;
                }
            }
        }
        if responses.is_empty() {
            responses.push(Response::EmptyQuery);
        }
        Ok(responses)
    }
}

impl PgWireServerHandlers for Backend {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(Backend {
            inner: self.inner.clone(),
        })
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::new(Backend {
            inner: self.inner.clone(),
        })
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(EnumStartupHandler {
            inner: self.inner.clone(),
        })
    }

    fn copy_handler(&self) -> Arc<impl pgwire::api::copy::CopyHandler> {
        Arc::new(EsuyoCopyHandler {
            inner: self.inner.clone(),
        })
    }

    fn cancel_handler(&self) -> Arc<impl pgwire::api::cancel::CancelHandler> {
        Arc::new(DefaultCancelHandler::new(self.inner.manager.clone()))
    }
}
