use super::*;

// ---------------------------------------------------------------------------
// Deferred executemany coalescing (Phase 7b, extended protocol only)
// ---------------------------------------------------------------------------
//
// A pipelined client (psycopg3 `executemany`, pgjdbc batch) sends
// many Bind/Execute pairs for one INSERT statement before Sync.
// Executing each one separately costs a full engine append (and, in
// Raft mode, a proposal round trip) per row. Instead, eligible
// executes are queued in the session (`DeferredExecutes`) with NO
// response sent, and flushed as one coalesced
// `try_execute_insert_many` at Sync/Flush/(before any message whose
// response must not overtake the pending CommandCompletes).
//
// Wire order is preserved exactly: each deferred Bind's BindComplete
// is suppressed at Bind time and re-sent interleaved with its
// CommandComplete at flush. If execute `s` of a batch fails, the
// flush sends CommandCompletes for `< s`, the ErrorResponse for `s`,
// drops the rest, and sets `skip_until_sync` (PostgreSQL pipeline
// semantics: further executes until Sync are consumed silently).
// The already-committed prefix is exactly what per-execute
// autocommit would have committed.
//
// Describe(portal) handling (Phase 7d, Bug #16): psycopg/libpq
// pipeline sends Bind/Describe/Execute per row. Flushing the
// batch at Describe (the only way to answer it in-order without
// queueing) made every batch size 1 (~650 rows/s loopback).
// Instead, a Describe for the unnamed portal whose bind was
// suppressed and whose statement is coalescing-eligible queues
// a NoData marker (the statement is a fast INSERT without
// RETURNING, so its portal description is always NoData); the
// flush interleaves that NoData between the execute's
// BindComplete and CommandComplete — byte-identical wire order.
// Any other Describe flushes first, as before.
//
// Parse handling (Bug #22): clients using the *unnamed* statement
// send `Parse/Bind/Execute` per row (one Sync per N in pipeline
// mode). Flushing the batch at every Parse collapsed the batch
// to one execute per append — on a disk store that is one WAL
// group-commit fsync per row (~1k rows/s, vs ~150k for the named
// pipeline). Instead, a Parse arriving while a batch is pending
// queues its ParseComplete after the last deferred execute
// (identical unnamed re-Parses also skip the re-parse; see
// `store_parsed_statement`), and the flush re-emits it after
// that execute's CommandComplete. Durability is unchanged: the
// whole Sync interval lands in ONE append whose WAL fsync
// completes before any of its CommandCompletes (or the Sync's
// ReadyForQuery) is sent — exactly the per-execute fsync-then-ack
// ordering, coalesced. A Sync-per-row client still pays one
// fsync per row, as it must. Error semantics stay
// PostgreSQL-like: a failing execute commits the already-queued
// prefix, its ParseComplete predecessors are emitted in order,
// and queued responses after it are dropped until Sync.

const DEFERRED_MAX_SETS: usize = 8192;

fn deferred_sql_eligible(sql: &str, param_count: usize) -> bool {
    matches!(classify(sql), SessionCmd::Other)
        && crate::sql::exec::parse_fast_insert(sql).is_some_and(|p| p.param_count == param_count)
}

/// Memoised `deferred_sql_eligible` (one-entry session cache; a
/// pipeline re-checks one named statement per row).
fn deferred_sql_eligible_cached(
    session: &std::sync::Mutex<SessionState>,
    sql: &str,
    param_count: usize,
) -> bool {
    {
        let g = lock_session(session);
        if let Some((cached_sql, cached_n, value)) = &g.elig_cache {
            if cached_sql == sql && *cached_n == param_count {
                return *value;
            }
        }
    }
    let value = deferred_sql_eligible(sql, param_count);
    lock_session(session).elig_cache = Some((sql.to_string(), param_count, value));
    value
}

/// Flush queued deferred executes, sending their
/// BindComplete/CommandComplete pairs (and one trailing
/// BindComplete per suppressed bind that has no queued execute, on
/// success). Returns `(errored, trailing_binds_sent)`.
pub(super) async fn flush_deferred<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
) -> PgWireResult<(bool, usize)>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let session = session_state(client, &inner.engine);
    let (deferred, binds, next_seq) = {
        let mut g = lock_session(&session);
        (
            g.deferred.take(),
            std::mem::take(&mut g.deferred_binds),
            g.deferred_execute_seq,
        )
    };
    let Some(d) = deferred else {
        // Binds whose executes have not arrived yet: their would-be
        // execute sequence numbers start at `next_seq`.
        for j in 0..binds {
            client
                .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                .await?;
            for _ in 0..take_no_data_markers(&session, next_seq + j) {
                client
                    .feed(PgWireBackendMessage::NoData(
                        pgwire::messages::data::NoData::new(),
                    ))
                    .await?;
            }
        }
        if binds > 0 {
            lock_session(&session).deferred_binds_credit += binds;
        }
        return Ok((false, binds));
    };
    let sets_len = d.sets.len();
    let trailing = binds.saturating_sub(sets_len);
    let binds_sent = d.binds_sent;
    let timeout_ms = resolve_statement_timeout(inner, &session);
    // fix: the deferred-insert sub-paths below run the fast
    // INSERT machinery on blocking threads; without installing the
    // session limit as a `LimitOverride` they only ever saw the
    // engine default, so a session `SET esuyo_query_memory_limit`
    // (incl. bound-parameter payload charges) was invisible there.
    let query_limit = resolve_query_memory_limit(inner, &session);
    // Operator ceiling for set_config's SUSET check (#171).
    let operator_limit = inner.config.query_memory_limit_bytes;
    // The statement deadline starts when the execute entered the
    // pipeline, not at flush: arm with the remaining budget
    // (ZERO once exhausted, which fails the batch before it
    // applies anything instead of granting a fresh full timeout).
    let remaining = if timeout_ms > 0 {
        Some(Duration::from_millis(timeout_ms).saturating_sub(d.queued_at.elapsed()))
    } else {
        None
    };
    let arming = arm_query_cancel_with_timeout(client, remaining).await;
    let token = arming.token.clone();
    let seq_session_id = lock_session(&session).seq_session_id;

    // Pre-validate coalescing eligibility; anything unexpected falls
    // back to plain per-set execution (identical wire behaviour).
    // Inside an explicit transaction block the coalesced path is
    // forbidden: it writes directly and would bypass session
    // staging (rows visible before COMMIT, immune to ROLLBACK).
    // The sequential fallback runs each set through the normal
    // engine path, which stages it (the transactions design notes).
    let coalesce = !inner.engine.explicit_tx_is_active(seq_session_id)
        && crate::sql::exec::parse_fast_insert(&d.sql)
            .is_some_and(|p| d.sets.iter().all(|s| s.len() == p.param_count));

    #[allow(clippy::large_enum_variant)]
    enum Outcome {
        Done(Vec<u64>),
        Failed(Vec<u64>, ErrorInfo),
    }
    let outcome: Outcome = if !coalesce {
        // Sequential fallback (unreachable in practice: eligibility
        // was checked at defer time with the same deterministic
        // parser). Sends its own pairs inline below via Done/Failed
        // bookkeeping is not possible here, so execute now and
        // report through the same outcome channel: per-set results
        // are appended as they succeed.
        let mut done: Vec<u64> = Vec::new();
        let mut failed: Option<ErrorInfo> = None;
        for set in &d.sets {
            // Per-set SchemaChanged retry (review fix 2): each set
            // is its own autocommit statement and SchemaChanged
            // fires before anything of this set is written.
            let mut attempt: u32 = 0;
            let res: Result<QueryResult, ErrorInfo> = loop {
                attempt += 1;
                let sql_owned = d.sql.clone();
                let hints_owned = d.param_oids.clone();
                let set_owned = set.clone();
                let engine = inner.engine.clone();
                let tok = token.clone();
                // carry the session zone into the blocking
                // thread (its thread-local would default to UTC and
                // mis-read every naive temporal parameter).
                let zone_name = resolve_session_zone_name(&session);
                match run_engine_blocking_typed_lane(
                    engine,
                    token.clone(),
                    move |e| {
                        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                        let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                        let _operator_ceiling =
                            crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                        e.execute_params_typed_cancel_in_session(
                            &sql_owned,
                            &set_owned,
                            &hints_owned,
                            tok,
                            seq_session_id,
                        )
                    },
                    true,
                    true,
                )
                .await
                {
                    Ok(qr) => break Ok(qr),
                    Err(e) if e.is_schema_changed() && attempt < SCHEMA_CHANGED_RETRIES => {
                        tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                        continue;
                    }
                    Err(e) => break Err(e.into_info()),
                }
            };
            match res {
                Ok(QueryResult::Command { rows_affected, .. }) => done.push(rows_affected),
                Ok(_) => done.push(0),
                Err(info) => {
                    failed = Some(info);
                    break;
                }
            }
        }
        match failed {
            Some(info) => Outcome::Failed(done, info),
            None => Outcome::Done(done),
        }
    } else {
        let started = std::time::Instant::now();
        // SchemaChanged retry (review fix 2) is only sound when
        // NOTHING of the batch was written: a typed SchemaChanged
        // with `committed_executes == 0` fired before the point of
        // no return, so the whole batch can safely re-run against
        // the fresh handle. Once any execute committed, the batch
        // is never replayed (that would duplicate rows).
        let mut attempt: u32 = 0;
        let outcome: Outcome = loop {
            attempt += 1;
            let engine = inner.engine.clone();
            let sql_owned = d.sql.clone();
            let hints_owned = d.param_oids.clone();
            let sets_owned = d.sets.clone();
            let tok = token.clone();
            // carry the session zone into the coalesced batch
            // thread (see the sequential fallback above).
            let zone_name = resolve_session_zone_name(&session);
            let handle = spawn_engine_blocking(true, move || {
                let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                let _limit = crate::sql::mem_budget::LimitOverride::new(query_limit);
                let _operator_ceiling =
                    crate::sql::session_guc::enter_operator_ceiling(operator_limit);
                crate::sql::exec::try_execute_insert_many(
                    &engine,
                    &sql_owned,
                    &sets_owned,
                    &hints_owned,
                    Some(tok.as_ref()),
                )
            });
            match await_blocking_with_grace(handle, &token, true).await {
                Ok(Some(Ok(out))) => break Outcome::Done(out.per_execute_rows),
                Ok(Some(Err(f))) => {
                    if matches!(f.error, EngineError::SchemaChanged(_))
                        && f.committed_executes == 0
                        && attempt < SCHEMA_CHANGED_RETRIES
                    {
                        tokio::time::sleep(Duration::from_millis(1u64 << attempt.min(4))).await;
                        continue;
                    }
                    let mut rows = f.per_execute_rows;
                    rows.truncate(f.committed_executes);
                    break Outcome::Failed(rows, map_engine_error(&f.error));
                }
                Ok(None) => {
                    break Outcome::Failed(
                        Vec::new(),
                        err_info(
                            "XX000",
                            "deferred INSERT batch lost coalescing eligibility".to_string(),
                        ),
                    )
                }
                Err(info) => break Outcome::Failed(Vec::new(), info),
            }
        };
        // Metrics: the coalesced path bypasses engine-level
        // recording, so record here — one success per committed
        // execute plus one error for the failing execute,
        // mirroring the sequential fallback's per-set accounting.
        let elapsed = started.elapsed();
        let per_set = if sets_len > 0 {
            elapsed
                .checked_div(u32::try_from(sets_len).unwrap_or(u32::MAX))
                .unwrap_or(elapsed)
        } else {
            elapsed
        };
        let registry = inner.engine.metrics_registry();
        match &outcome {
            Outcome::Done(rows) => {
                for rows_affected in rows {
                    registry.record_statement(
                        crate::ops::StatementKind::Insert,
                        false,
                        per_set,
                        *rows_affected,
                    );
                }
            }
            Outcome::Failed(rows, _) => {
                for rows_affected in rows {
                    registry.record_statement(
                        crate::ops::StatementKind::Insert,
                        false,
                        per_set,
                        *rows_affected,
                    );
                }
                registry.record_statement(crate::ops::StatementKind::Insert, true, elapsed, 0);
            }
        }
        outcome
    };

    arming.abort();
    let (committed_rows, error_info) = match outcome {
        Outcome::Done(rows) => (rows, None),
        Outcome::Failed(rows, info) => (rows, Some(info)),
    };
    // #688 F3, round 3: executes before the failing one committed
    // as their own autocommit statements and their
    // CommandCompletes are sent below. A retry-safe code
    // (57014/40001/25006/…) on the failing execute must not invite
    // resending the request: report 40003 naming the committed
    // count. Hard errors keep their code. Applies to the
    // sequential fallback too.
    //
    // Round 3 (gateway finding R2-F1): the count is per Sync
    // cycle, not per flush. One client request reaches this flush
    // in several pieces whenever the client (or the gateway
    // forwarding for it) sends Flush — or a large pipeline split
    // over reads — between executes: an earlier flush of the same
    // cycle already committed executes (and sent their
    // CommandCompletes), so a later flush that commits nothing of
    // its own still may not answer retry-safe. The cycle counter
    // is bumped here for autocommit commits only (inside an
    // explicit block the sequential fallback stages; an error
    // aborts the block whole, so nothing committed yet) and is
    // reset at Sync / simple Query.
    // Round 4: lock-free counter, bumped once per flush (batch
    // level); transaction shape from the client status byte the
    // wire layer already maintains (no engine call, no session lock).
    let counter = cycle_committed_counter(client);
    let cycle_before = counter.load(std::sync::atomic::Ordering::Relaxed);
    if client.transaction_status() == TransactionStatus::Idle && !committed_rows.is_empty() {
        counter.fetch_add(committed_rows.len(), std::sync::atomic::Ordering::Relaxed);
    }
    let error_info = error_info
        .map(|info| rewrite_retry_safe(&info, cycle_before + committed_rows.len()).unwrap_or(info));
    let committed_sets = committed_rows.len();

    for (i, rows_affected) in committed_rows.iter().enumerate() {
        if i >= binds_sent {
            client
                .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                .await?;
        }
        // Queued Describe(portal) response for this execute
        // (BindComplete, NoData, CommandComplete — PostgreSQL
        // order). Zero for clients that never describe.
        for _ in 0..take_no_data_markers(&session, d.first_seq + i) {
            client
                .feed(PgWireBackendMessage::NoData(
                    pgwire::messages::data::NoData::new(),
                ))
                .await?;
        }
        client
            .feed(PgWireBackendMessage::CommandComplete(
                command_tag("INSERT", *rows_affected).into(),
            ))
            .await?;
        // ParseCompletes queued after this execute (Bug #22: the
        // next row's unnamed Parse arrived while this batch was
        // deferred). Wire order: CommandComplete, then the
        // ParseComplete(s) that followed it in the pipeline.
        for _ in 0..take_parse_complete_markers(&session, d.first_seq + i) {
            client
                .feed(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
                .await?;
        }
    }
    if !committed_rows.is_empty() {
        if client.transaction_status() == TransactionStatus::Transaction {
            lock_session(&session).wrote_in_tx = true;
        }
        if let Some(state) = inner.replication_state() {
            let _ = client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    "esuyo_last_write_seq".to_string(),
                    state.last_write_seq().to_string(),
                )))
                .await;
        }
    }

    match error_info {
        None => {
            for j in 0..trailing {
                client
                    .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await?;
                for _ in 0..take_no_data_markers(&session, d.first_seq + sets_len + j) {
                    client
                        .feed(PgWireBackendMessage::NoData(
                            pgwire::messages::data::NoData::new(),
                        ))
                        .await?;
                }
            }
            if trailing > 0 {
                lock_session(&session).deferred_binds_credit += trailing;
            }
            Ok((false, trailing))
        }
        Some(info) => {
            // The failing execute's BindComplete legitimately
            // precedes its ErrorResponse; later queued executes are
            // skipped entirely (pipeline semantics).
            if committed_sets >= binds_sent {
                let _ = client
                    .feed(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await;
            }
            for _ in 0..take_no_data_markers(&session, d.first_seq + committed_sets) {
                let _ = client
                    .feed(PgWireBackendMessage::NoData(
                        pgwire::messages::data::NoData::new(),
                    ))
                    .await;
            }
            let plan_class = info.code.starts_with("42");
            let _ = client
                .send(PgWireBackendMessage::ErrorResponse(info.into()))
                .await;
            {
                let mut g = lock_session(&session);
                g.skip_until_sync = true;
                // Pipeline aborted: queued executes (and their
                // Describe markers) are dropped, never answered.
                g.deferred_no_data.clear();
                g.deferred_parse_complete_after.clear();
            }
            if client.transaction_status() == TransactionStatus::Transaction {
                client.set_transaction_status(TransactionStatus::Error);
            }
            let sid = lock_session(&session).seq_session_id;
            inner.engine.explicit_tx_mark_aborted(sid);
            // #670 round 2: deferred executes never reach
            // `do_query`, so record a class-42 (analysis)
            // failure here; `apply_deferred_plan_removal` (at
            // Sync/Describe, where the portal store is in scope)
            // destroys the unnamed portal — and the unnamed
            // statement when bound from it — exactly as
            // `do_query` does for a plan failure. Runtime
            // failures keep both.
            if plan_class {
                lock_session(&session).deferred_plan_error = true;
            }
            Ok((true, 0))
        }
    }
}

/// #670 round 2: apply a deferred batch's plan-class failure
/// recorded by `flush_deferred` — destroy the unnamed portal,
/// and the unnamed statement when the portal was bound from
/// it. No-op when no such failure is pending. Called at Sync
/// (after the flush that may just have set the flag) and at
/// Describe, the two points where a stale portal would
/// otherwise become observable.
pub(super) fn apply_deferred_plan_removal<C>(
    client: &mut C,
    session: &std::sync::Mutex<SessionState>,
) where
    C: ClientPortalStore,
    C::PortalStore: PortalStore<Statement = PgStatement>,
{
    let plan_error = std::mem::take(&mut lock_session(session).deferred_plan_error);
    if !plan_error {
        return;
    }
    let bound_from_unnamed = matches!(
        client.portal_store().get_portal(pgwire::api::DEFAULT_NAME),
        Some(Entry::Value(p)) if p.statement.id == pgwire::api::DEFAULT_NAME
    );
    client.portal_store().rm_portal(pgwire::api::DEFAULT_NAME);
    if bound_from_unnamed {
        client
            .portal_store()
            .rm_statement(pgwire::api::DEFAULT_NAME);
    }
}

/// Whether a raw token scan of `sql` (word-splitting for a
/// RETURNING token) can be trusted (#684): false whenever the
/// SQL contains a comment starter (`--`, `/*`), a string
/// literal (`'`), a quoted identifier (`"`), or a dollar sign
/// (`$` — dollar-quoted strings and placeholders), any of
/// which could hide or fake a RETURNING token. Unsafe SQL
/// takes the prepare-based `get_result_schema` fallback.
fn sql_token_scan_safe(sql: &str) -> bool {
    !sql.contains('\'')
        && !sql.contains('"')
        && !sql.contains('$')
        && !sql.contains("--")
        && !sql.contains("/*")
}

/// #670 round 2 speed fix: the NoData test for an aborted
/// Describe must not re-prepare the statement on the common
/// shapes (a prepare per aborted Describe measured +11% on an
/// abort-heavy workload). Session commands mirror
/// `get_result_schema`'s empty list; INSERT/UPDATE/DELETE
/// without RETURNING and SELECT-like statements are decided
/// by first word; everything else (WITH, quoted SQL, role
/// statements, EXPLAIN, ...) falls back to the prepare-based
/// result schema, whose errors count as row-producing.
fn aborted_describe_no_data(
    parser: &PgQueryParser,
    stmt: &PgStatement,
    column_format: Option<&Format>,
) -> bool {
    // Fast path by first word, only for SQL whose raw token
    // scan cannot be fooled (#684): a RETURNING-shaped token
    // inside a comment (`--` / `/*`), a string literal (`'`),
    // a quoted identifier (`"`), or a dollar-quoted string /
    // placeholder (`$`) must not count. Such SQL falls through
    // to the prepare-based result schema below, which parses
    // comments, literals and quoted identifiers correctly.
    // DML without RETURNING is NoData, SELECT-shaped
    // statements are row-producing. Everything else falls
    // through to the classify-based decision.
    if sql_token_scan_safe(&stmt.sql) {
        let first = first_word(strip_leading_comments(&stmt.sql)).0;
        if first.eq_ignore_ascii_case("INSERT")
            || first.eq_ignore_ascii_case("UPDATE")
            || first.eq_ignore_ascii_case("DELETE")
        {
            return !stmt
                .sql
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .any(|w| w.eq_ignore_ascii_case("RETURNING"));
        }
        if first.eq_ignore_ascii_case("SELECT")
            || first.eq_ignore_ascii_case("VALUES")
            || first.eq_ignore_ascii_case("TABLE")
        {
            return false;
        }
    }
    match classify(&stmt.sql) {
        SessionCmd::Show(_) | SessionCmd::ShowAll | SessionCmd::Unsupported(_) => false,
        SessionCmd::Declare { .. }
        | SessionCmd::Fetch { .. }
        | SessionCmd::Move { .. }
        | SessionCmd::Close(_)
        | SessionCmd::Set(_)
        | SessionCmd::SetLocal(_)
        | SessionCmd::RoleSet(_)
        | SessionCmd::Reset(_)
        | SessionCmd::Begin
        | SessionCmd::LockTable { .. }
        | SessionCmd::Commit
        | SessionCmd::Rollback
        | SessionCmd::Savepoint(_)
        | SessionCmd::ReleaseSavepoint(_)
        | SessionCmd::RollbackToSavepoint(_)
        | SessionCmd::DiscardAll
        | SessionCmd::DiscardOther(_)
        | SessionCmd::Listen(_)
        | SessionCmd::Unlisten(_)
        | SessionCmd::Notify { .. }
        | SessionCmd::ListenBad(_)
        | SessionCmd::CopyIn(_)
        | SessionCmd::CopyOut(_)
        | SessionCmd::Deallocate(_)
        | SessionCmd::CopyBad(..) => true,
        SessionCmd::Other => {
            if crate::sql::roles::is_role_statement_sql(&stmt.sql) {
                return true;
            }
            if sql_token_scan_safe(&stmt.sql) {
                let first = first_word(strip_leading_comments(&stmt.sql)).0;
                let upper = first.to_ascii_uppercase();
                match upper.as_str() {
                    "INSERT" | "UPDATE" | "DELETE" => {
                        return !stmt
                            .sql
                            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                            .any(|w| w.eq_ignore_ascii_case("RETURNING"));
                    }
                    "SELECT" | "VALUES" | "TABLE" => return false,
                    _ => {}
                }
            }
            parser
                .get_result_schema(stmt, column_format)
                .map(|f| f.is_empty())
                .unwrap_or(false)
        }
    }
}

/// Parse `message` and store the resulting statement in the
/// portal store (shared by the immediate and deferred-ParseComplete
/// paths of `on_parse`).
///
/// Identical unnamed re-Parse shortcut (Bug #22): pipelined
/// unnamed clients re-Parse byte-identical SQL + type OIDs per row.
/// `parse_sql` only syntax-checks (a pure function of the string),
/// so when the stored unnamed statement is already exactly this
/// SQL/OID set, re-parsing cannot change the outcome — skip it.
/// (Named statements are parsed once by definition; DEALLOCATE /
/// DISCARD remove the stored entry, so a stale hit is impossible
/// through those paths.)
async fn store_parsed_statement<C>(
    client: &mut C,
    message: &Parse,
    parser: Arc<PgQueryParser>,
) -> PgWireResult<()>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore<Statement = PgStatement>,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if is_unnamed_portal(message.name.as_deref()) {
        let want_oids: Vec<Option<u32>> = message
            .type_oids
            .iter()
            .map(|oid| (*oid != 0).then_some(*oid))
            .collect();
        if let Some(Entry::Value(stmt)) = client
            .portal_store()
            .get_statement(pgwire::api::DEFAULT_NAME)
        {
            if stmt.statement.sql == message.query && stmt.statement.param_oids == want_oids {
                return Ok(());
            }
        }
    }
    let name = message
        .name
        .clone()
        .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned());
    match StoredStatement::parse(client, message, parser).await? {
        Some(stmt) => client.portal_store().put_statement(Arc::new(stmt)),
        None => client.portal_store().put_empty_statement(&name),
    }
    Ok(())
}

#[async_trait]
impl ExtendedQueryHandler for Backend {
    type Statement = PgStatement;
    type QueryParser = PgQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(PgQueryParser {
            inner: self.inner.clone(),
        })
    }

    /// Parse and store the statement. The ParseComplete normally
    /// goes out immediately, but when a deferred batch is pending
    /// the response is *queued* after the last deferred execute
    /// (Bug #22) instead of flushing the batch here: flushing at
    /// every Parse collapsed a pipelined unnamed-statement stream
    /// (`Parse/Bind/Execute` repeated, one Sync per N) to one
    /// execute per append — one WAL group-commit fsync per row
    /// (~0.5-0.7 ms/row on the bench host, ~1k rows/s vs ~150k for
    /// the named-statement pipeline). `flush_deferred` re-emits
    /// the queued ParseComplete(s) interleaved after that
    /// execute's CommandComplete, preserving exact wire order;
    /// a parse error flushes the committed prefix first, then
    /// aborts the pipeline until Sync (PostgreSQL semantics).
    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Parse name={:?} sql={:?} oids={:?}",
            message.name, message.query, message.type_oids
        ));
        let session = session_state(client, &self.inner.engine);
        // Pipeline aborted by an earlier error: remaining messages
        // until Sync are consumed silently (PostgreSQL pipeline
        // semantics), Parse included — its statement is not stored
        // and no ParseComplete is sent.
        if lock_session(&session).skip_until_sync {
            return Ok(());
        }
        // #623: PostgreSQL parses at Parse time, so an END
        // statement with trailing junk (`END FOO`, `END AND`)
        // fails here with 42601 and no statement is stored —
        // before the duplicate-name check, as in PG's
        // exec_parse_message. The same check in `do_query`
        // covers the simple protocol.
        if let Some(msg) = end_stmt_syntax_error(&message.query) {
            let flush_result = flush_deferred(&self.inner, client).await;
            {
                let mut g = lock_session(&session);
                g.skip_until_sync = true;
                g.deferred_no_data.clear();
                g.deferred_parse_complete_after.clear();
            }
            mark_extended_error(client, &self.inner);
            return Err(match flush_result {
                Err(flush_err) => flush_err,
                Ok(_) => PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "42601".to_owned(),
                    msg,
                ))),
            });
        }
        // #634 (PostgreSQL 42P05): a named Parse may not redefine
        // a live prepared statement — the original survives and
        // the pipeline aborts until Sync. The unnamed Parse
        // replaces silently, as in PostgreSQL.
        if let Some(dup_name) = message.name.as_deref().filter(|n| !n.is_empty()) {
            if client.portal_store().get_statement(dup_name).is_some() {
                flush_deferred(&self.inner, client).await?;
                lock_session(&session).skip_until_sync = true;
                mark_extended_error(client, &self.inner);
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "42P05".to_owned(),
                    format!("prepared statement \"{dup_name}\" already exists"),
                ))));
            }
        }
        pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        let defer_pc = {
            let g = lock_session(&session);
            g.deferred.is_some() && client.transaction_status() != TransactionStatus::Error
        };
        if !defer_pc {
            // No pending batch to overtake: flush first (their
            // CommandCompletes must not be overtaken by this
            // ParseComplete), then parse and answer immediately.
            flush_deferred(&self.inner, client).await?;
            if let Err(e) = store_parsed_statement(client, &message, self.query_parser()).await {
                lock_session(&session).skip_until_sync = true;
                mark_extended_error(client, &self.inner);
                return Err(e);
            }
            // Remember the name so DISCARD ALL / DEALLOCATE ALL can
            // remove it from the portal store (#167). Prepared
            // statements are session-owned (#632): no journal.
            note_statement_name(
                &session,
                message
                    .name
                    .clone()
                    .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned()),
            );
            client
                .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
                .await?;
            return Ok(());
        }
        if let Err(e) = store_parsed_statement(client, &message, self.query_parser()).await {
            // Flush the committed prefix before reporting the parse
            // error — but if that flush itself fails, the earlier
            // failure is the one reported: the prefix could not be
            // acknowledged, so the parse error must not mask it.
            let flush_result = flush_deferred(&self.inner, client).await;
            {
                let mut g = lock_session(&session);
                g.skip_until_sync = true;
                g.deferred_no_data.clear();
                g.deferred_parse_complete_after.clear();
            }
            mark_extended_error(client, &self.inner);
            return Err(match flush_result {
                Err(flush_err) => flush_err,
                Ok(_) => e,
            });
        }
        // Remember the name so DISCARD ALL / DEALLOCATE ALL can
        // remove it from the portal store (#167). Prepared
        // statements are session-owned (#632): no journal.
        note_statement_name(
            &session,
            message
                .name
                .clone()
                .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned()),
        );
        // Queue this ParseComplete after the last deferred execute
        // so far (`deferred_execute_seq` is the next execute's seq).
        let seq = lock_session(&session).deferred_execute_seq;
        if seq > 0 {
            lock_session(&session)
                .deferred_parse_complete_after
                .push_back(seq - 1);
        }
        Ok(())
    }

    /// Default bind, except: for a bind whose Execute will be
    /// deferred, the BindComplete is suppressed (counted in the
    /// session) and re-sent interleaved at flush time. Any other
    /// bind first flushes pending deferred executes so its
    /// BindComplete cannot overtake their CommandCompletes.
    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Bind portal={:?} stmt={:?} nparams={} param_fmts={:?} result_fmts={:?}",
            message.portal_name,
            message.statement_name,
            message.parameters.len(),
            message.parameter_format_codes,
            message.result_column_format_codes
        ));
        let statement_name = message
            .statement_name
            .as_deref()
            .unwrap_or(pgwire::api::DEFAULT_NAME);
        let portal_name = message
            .portal_name
            .as_deref()
            .unwrap_or(pgwire::api::DEFAULT_NAME);
        let session = session_state(client, &self.inner.engine);
        let skip = lock_session(&session).skip_until_sync;
        let tx_error = client.transaction_status() == TransactionStatus::Error;
        // #670 round 2 (F2, PostgreSQL 18.7 measured): a Bind in a
        // pipeline already aborted by an earlier error is consumed
        // silently and creates NO portal — PostgreSQL consumes the
        // whole pipeline until Sync. Creating one here left a stale
        // portal that #670's in-block Sync survival then kept
        // describable/executable inside the aborted block.
        if skip {
            return Ok(());
        }
        pump_notifications_at_ext_start(client, &self.inner, &session).await?;

        let mut suppress = false;
        let mut suppress_sql = String::new();
        let mut suppress_hints: Vec<Option<u32>> = Vec::new();
        match client.portal_store().get_statement(statement_name) {
            Some(Entry::Value(statement)) => {
                let portal = match Portal::try_new(&message, statement) {
                    Ok(p) => p,
                    Err(e) => {
                        if !skip {
                            mark_extended_error(client, &self.inner);
                        }
                        return Err(e);
                    }
                };
                // #633/#634 (PostgreSQL 42P03): a named Bind may
                // not replace a live portal — the existing
                // portal survives untouched (ownership stays with
                // the epoch that created it). Unnamed portals
                // replace silently, as in PostgreSQL.
                if !skip
                    && !is_unnamed_portal(message.portal_name.as_deref())
                    && client.portal_store().get_portal(portal_name).is_some()
                {
                    mark_extended_error(client, &self.inner);
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "42P03".to_owned(),
                        format!("cursor \"{portal_name}\" already exists"),
                    ))));
                }
                suppress = is_unnamed_portal(message.portal_name.as_deref())
                    && !skip
                    && !tx_error
                    && deferred_sql_eligible_cached(
                        &session,
                        &portal.statement.statement.sql,
                        portal.parameters.len(),
                    );
                if suppress {
                    suppress_sql = portal.statement.statement.sql.clone();
                    // Deferred batches key on the EFFECTIVE (inferred)
                    // parameter types returned by `decode_params`, not
                    // the raw client Parse OIDs: comparing against the
                    // raw hints flushed the pending batch on every Bind
                    // of a pipelined executemany (each row then executed
                    // separately, ~2x slower than main). Mirror
                    // `decode_params`' hint computation exactly.
                    suppress_hints = (0..portal.parameters.len())
                        .map(|i| {
                            portal
                                .statement
                                .statement
                                .param_types
                                .get(i)
                                .copied()
                                .flatten()
                                .or_else(|| {
                                    portal
                                        .statement
                                        .parameter_types
                                        .get(i)
                                        .cloned()
                                        .flatten()
                                        .map(|t| t.oid())
                                })
                                .filter(|o| *o != 0)
                        })
                        .collect();
                }
                // R11: a DECLARE also creates a server-side cursor that
                // PostgreSQL exposes as a named portal. Real clients (e.g.
                // psycopg) issue Describe(portal = cursor_name) right after
                // the DECLARE to learn the result shape; register a portal
                // under the cursor name whose statement is the inner SELECT
                // so that lookup succeeds and reports the correct row schema.
                if let Some((name, query)) = &portal.statement.statement.declare_cursor {
                    let inner = PgStatement {
                        sql: query.clone(),
                        param_oids: portal.statement.statement.param_oids.clone(),
                        param_types: portal.statement.statement.param_types.clone(),
                        param_count: portal.statement.statement.param_count,
                        declare_cursor: None,
                    };
                    let stored = Arc::new(StoredStatement::new(
                        name.clone(),
                        inner,
                        portal.statement.parameter_types.clone(),
                    ));
                    note_portal_created(&session, &self.inner.engine, name);
                    client
                        .portal_store()
                        .put_portal(Arc::new(Portal::new_cursor(name.clone(), stored)));
                }
                note_portal_created(&session, &self.inner.engine, portal_name);
                client.portal_store().put_portal(Arc::new(portal));
            }
            Some(Entry::Empty) => {
                if !message.parameters.is_empty() {
                    if !skip {
                        mark_extended_error(client, &self.inner);
                    }
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "08P01".to_owned(),
                        format!(
                            "bind message supplies {} parameters, but prepared statement {:?} requires 0",
                            message.parameters.len(),
                            statement_name
                        ),
                    ))));
                }
                note_portal_created(&session, &self.inner.engine, portal_name);
                client.portal_store().put_empty_portal(portal_name);
            }
            None => {
                mark_extended_error(client, &self.inner);
                // PostgreSQL's invalid_sql_statement_name (26000)
                // text, not pgwire's "Statement not found for name".
                let message =
                    if statement_name.is_empty() || statement_name == pgwire::api::DEFAULT_NAME {
                        "unnamed prepared statement does not exist".to_string()
                    } else {
                        format!("prepared statement \"{statement_name}\" does not exist")
                    };
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "26000".to_owned(),
                    message,
                ))));
            }
        }

        if suppress {
            let mismatch = {
                let g = lock_session(&session);
                match &g.deferred {
                    Some(d) => d.sql != suppress_sql || d.param_oids != suppress_hints,
                    None => false,
                }
            };
            let mut skip_now = skip;
            if mismatch {
                let (errored, _) = flush_deferred(&self.inner, client).await?;
                skip_now = errored || lock_session(&session).skip_until_sync;
            }
            if !skip_now {
                lock_session(&session).deferred_binds += 1;
            }
            // Suppressed: NO BindComplete now (sent at flush).
        } else if !skip {
            let (errored, _) = flush_deferred(&self.inner, client).await?;
            if !errored {
                client
                    .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
                    .await?;
            }
        }
        // skip_until_sync: consume silently (no BindComplete).
        Ok(())
    }

    /// Defer eligible pipelined INSERT executes (unnamed portal,
    /// fast-INSERT shape, params decoded); everything else flushes
    /// the pending batch first and falls through to the default
    /// `_on_execute`.
    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Execute name={:?} max_rows={}",
            message.name, message.max_rows
        ));
        let session = session_state(client, &self.inner.engine);
        if lock_session(&session).skip_until_sync {
            return Ok(());
        }
        pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        let portal_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        let portal = if is_unnamed_portal(message.name.as_deref()) {
            match client.portal_store().get_portal(portal_name) {
                Some(Entry::Value(p)) => Some(p),
                _ => None,
            }
        } else {
            None
        };
        if let Some(portal) = &portal {
            let tx_error = client.transaction_status() == TransactionStatus::Error;
            if !tx_error {
                match decode_params_in_session_zone(portal, &session) {
                    Err(info)
                        if deferred_sql_eligible_cached(
                            &session,
                            &portal.statement.statement.sql,
                            portal.parameters.len(),
                        ) =>
                    {
                        // Parameter decode error on an execute that
                        // would have been deferred: flush the pending
                        // prefix (its trailing BindComplete is this
                        // execute's), then error here and skip the
                        // rest of the pipeline until Sync.
                        let (errored, _) = flush_deferred(&self.inner, client).await?;
                        if errored {
                            return Ok(());
                        }
                        lock_session(&session).deferred_binds_credit = 0;
                        // #688 round 3: the flush above may have
                        // committed executes of this same cycle.
                        let committed = cycle_committed_counter(client)
                            .load(std::sync::atomic::Ordering::Relaxed);
                        let info = rewrite_retry_safe(&info, committed).unwrap_or(info);
                        let _ = client
                            .send(PgWireBackendMessage::ErrorResponse(info.into()))
                            .await;
                        {
                            let mut g = lock_session(&session);
                            g.skip_until_sync = true;
                            g.deferred_no_data.clear();
                            g.deferred_parse_complete_after.clear();
                        }
                        mark_extended_error(client, &self.inner);
                        return Ok(());
                    }
                    Ok((values, hints)) => {
                        let sql = portal.statement.statement.sql.clone();
                        if deferred_sql_eligible_cached(&session, &sql, values.len()) {
                            // Store or flush-then-store when the pending
                            // batch is for a different statement/hints or
                            // hit the cap.
                            let needs_flush = {
                                let g = lock_session(&session);
                                match &g.deferred {
                                    Some(d) => {
                                        d.sql != sql
                                            || d.param_oids != hints
                                            || d.sets.len() >= DEFERRED_MAX_SETS
                                    }
                                    None => false,
                                }
                            };
                            if needs_flush {
                                let (errored, _) = flush_deferred(&self.inner, client).await?;
                                if errored {
                                    return Ok(());
                                }
                            }
                            {
                                let mut g = lock_session(&session);
                                // BindCompletes sent by an intervening
                                // flush (e.g. Describe) are credited to
                                // the new batch created here.
                                let binds_sent = if g.deferred.is_none() {
                                    std::mem::take(&mut g.deferred_binds_credit)
                                } else {
                                    0
                                };
                                let first_seq = g.deferred_execute_seq;
                                let d = g.deferred.get_or_insert_with(|| DeferredExecutes {
                                    sql: sql.clone(),
                                    param_oids: hints.clone(),
                                    sets: Vec::new(),
                                    binds_sent,
                                    first_seq,
                                    queued_at: std::time::Instant::now(),
                                });
                                d.sets.push(values);
                                g.deferred_execute_seq += 1;
                            }
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
        }
        // Fall through: pending pairs (and this execute's suppressed
        // BindComplete, if any) go out before the default execute.
        let (errored, _) = flush_deferred(&self.inner, client).await?;
        if errored {
            return Ok(());
        }
        lock_session(&session).deferred_binds_credit = 0;
        // #622: executing a portal that does not (or no longer)
        // exists is PostgreSQL's 34000 invalid_cursor_name, not
        // pgwire's 26000 PortalNotFound. This is also the wire
        // answer for a portal destroyed at transaction end.
        {
            let execute_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
            if client.portal_store().get_portal(execute_name).is_none() {
                let sent_name = message.name.as_deref().unwrap_or("");
                mark_extended_error(client, &self.inner);
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "34000".to_owned(),
                    format!("portal \"{sent_name}\" does not exist"),
                ))));
            }
        }
        // #622 class: a suspended/finished portal fetched while
        // the transaction is aborted must not stream its rows —
        // pgwire's fetch path bypasses `do_query`'s 25P02 gate,
        // so enforce it here. Clearable statements (endings /
        // ROLLBACK TO) still go through `do_query` below, whose
        // pre-clear decides; the check below extends the same
        // 25P02 to Initial portals of non-clearable statements
        // (#670 round 2 speed, see inline comment).
        if client.transaction_status() == TransactionStatus::Error {
            let execute_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
            if let Some(Entry::Value(p)) = client.portal_store().get_portal(execute_name) {
                // #670 round 2 speed: an Execute in an already
                // aborted block that `handle_sql` would reject
                // with 25P02 (everything except the endings /
                // ROLLBACK TO that clear the aborted state in
                // `do_query`) is rejected here directly — the
                // portal is kept, as in PostgreSQL (F1), without
                // paying decode + `do_query` for a refusal.
                let sql = &p.statement.statement.sql;
                let first = first_word(strip_leading_comments(sql)).0;
                let clearable = first.eq_ignore_ascii_case("COMMIT")
                    || first.eq_ignore_ascii_case("END")
                    || first.eq_ignore_ascii_case("ROLLBACK");
                if !clearable {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "25P02".to_owned(),
                        "current transaction is aborted, commands ignored until end of transaction block"
                            .to_string(),
                    ))));
                }
                let state_arc = p.state();
                let st = state_arc.lock().await;
                if !matches!(&*st, pgwire::api::portal::PortalExecutionState::Initial) {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "25P02".to_owned(),
                        "current transaction is aborted, commands ignored until end of transaction block"
                            .to_string(),
                    ))));
                }
            }
        }
        // Clear the aborted state before pgwire snapshots it (see
        // `clear_aborted_for_rollback_to`).
        {
            let execute_name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
            if let Some(Entry::Value(p)) = client.portal_store().get_portal(execute_name) {
                let sql = p.statement.statement.sql.clone();
                clear_aborted_for_rollback_to(client, &sql);
            }
        }
        // pgwire casts `max_rows` to `usize` and passes it to
        // `Vec::with_capacity`; a hostile negative or enormous value
        // would otherwise panic the connection task or reserve GBs.
        let normalized = if message.max_rows < 0 || message.max_rows > MAX_EXECUTE_ROWS {
            0
        } else {
            message.max_rows
        };
        let message = if normalized == message.max_rows {
            message
        } else {
            Execute::new(message.name.clone(), normalized)
        };
        self._on_execute(client, message).await
    }

    async fn on_describe<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::extendedquery::Describe,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        cancel_cycle_start(client);
        wire_log(format_args!(
            "Describe target_type={} name={:?}",
            message.target_type, message.name
        ));
        // Pipeline aborted by an earlier deferred-batch error:
        // remaining messages until Sync are consumed silently
        // (PostgreSQL pipeline semantics), Describe included.
        {
            let session = session_state(client, &self.inner.engine);
            if lock_session(&session).skip_until_sync {
                return Ok(());
            }
        }
        {
            let session = session_state(client, &self.inner.engine);
            pump_notifications_at_ext_start(client, &self.inner, &session).await?;
        }
        // #670 round 2: a deferred plan-class failure recorded
        // by an earlier flush destroys the unnamed portal (and
        // its statement when bound from it) before this
        // Describe's existence check.
        apply_deferred_plan_removal(client, &session_state(client, &self.inner.engine));
        // #635/#624/#670 (PostgreSQL 18.7 measured): the existence
        // check comes first — a missing portal is 34000 (the
        // same answer Execute gives for a portal destroyed at
        // transaction end) and a missing statement is 26000,
        // both with PostgreSQL's messages, even in an aborted
        // transaction. In the aborted state an EXISTING target
        // whose description is NoData (no result columns: an
        // INSERT-shaped portal/statement, an empty portal) is
        // still described successfully; only a target that
        // would produce a RowDescription is rejected with
        // 25P02 (#624/#670; the pipeline-skip check above
        // already consumed Describe after an error in the same
        // cycle, silently). The unnamed portal's sent name is
        // the empty string in PG's message; the unnamed
        // statement has its own wording. A description that
        // cannot be computed here (e.g. a missing relation,
        // whose planning PostgreSQL refuses in the aborted
        // state) counts as row-producing, i.e. 25P02.
        {
            let sent_name = message.name.as_deref().unwrap_or("");
            let lookup_name = if sent_name.is_empty() {
                pgwire::api::DEFAULT_NAME
            } else {
                sent_name
            };
            let aborted = client.transaction_status() == TransactionStatus::Error;
            let aborted_err = || {
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "25P02".to_owned(),
                    "current transaction is aborted, commands ignored until end of transaction block"
                        .to_string(),
                )))
            };
            if message.target_type == b'P' {
                match client.portal_store().get_portal(lookup_name) {
                    None => {
                        mark_extended_error(client, &self.inner);
                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                            SEVERITY_ERROR.to_owned(),
                            "34000".to_owned(),
                            format!("portal \"{sent_name}\" does not exist"),
                        ))));
                    }
                    Some(entry) => {
                        if aborted {
                            let no_data = match &entry {
                                Entry::Empty => true,
                                Entry::Value(p) => aborted_describe_no_data(
                                    &self.query_parser(),
                                    &p.statement.statement,
                                    Some(&p.result_column_format),
                                ),
                            };
                            if !no_data {
                                return Err(aborted_err());
                            }
                            // #670 round 2 speed: answer NoData
                            // directly — falling through to
                            // `_on_describe` would re-prepare the
                            // statement per aborted Describe.
                            client
                                .feed(PgWireBackendMessage::NoData(
                                    pgwire::messages::data::NoData::new(),
                                ))
                                .await?;
                            return Ok(());
                        }
                    }
                }
            } else if message.target_type == b'S' {
                match client.portal_store().get_statement(lookup_name) {
                    None => {
                        mark_extended_error(client, &self.inner);
                        let msg = if sent_name.is_empty() {
                            "unnamed prepared statement does not exist".to_string()
                        } else {
                            format!("prepared statement \"{sent_name}\" does not exist")
                        };
                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                            SEVERITY_ERROR.to_owned(),
                            "26000".to_owned(),
                            msg,
                        ))));
                    }
                    Some(entry) => {
                        if aborted {
                            let no_data = match &entry {
                                Entry::Empty => true,
                                Entry::Value(s) => aborted_describe_no_data(
                                    &self.query_parser(),
                                    &s.statement,
                                    None,
                                ),
                            };
                            if !no_data {
                                return Err(aborted_err());
                            }
                            // #670 round 2 speed: answer directly
                            // — falling through to `_on_describe`
                            // would re-prepare via
                            // `get_result_schema` per aborted
                            // Describe. Parameter types use the
                            // cheap merge pgwire's default
                            // `do_describe_statement` performs
                            // (client hints over server-inferred
                            // `get_parameter_types`, which does not
                            // re-prepare); Empty sends an empty
                            // ParameterDescription, as pgwire's
                            // `no_data()` response does.
                            let oids: Vec<u32> = match &entry {
                                Entry::Empty => Vec::new(),
                                Entry::Value(s) => {
                                    let server_types =
                                        self.query_parser().get_parameter_types(&s.statement)?;
                                    let len =
                                        std::cmp::max(s.parameter_types.len(), server_types.len());
                                    (0..len)
                                        .map(|idx| {
                                            s.parameter_types
                                                .get(idx)
                                                .cloned()
                                                .flatten()
                                                .or_else(|| server_types.get(idx).cloned())
                                                .unwrap_or(Type::UNKNOWN)
                                                .oid()
                                        })
                                        .collect()
                                }
                            };
                            client
                                .feed(PgWireBackendMessage::ParameterDescription(
                                    pgwire::messages::data::ParameterDescription::new(oids),
                                ))
                                .await?;
                            client
                                .feed(PgWireBackendMessage::NoData(
                                    pgwire::messages::data::NoData::new(),
                                ))
                                .await?;
                            return Ok(());
                        }
                    }
                }
            } else if aborted {
                return Err(aborted_err());
            }
        }
        // Deferred Describe(portal) (Phase 7d, Bug #16): the
        // canonical pipelined shape is Bind -> Describe -> Execute
        // per row against the unnamed portal. When this bind was
        // suppressed and its statement is coalescing-eligible,
        // queue the NoData instead of flushing the batch here;
        // `flush_deferred` interleaves it in wire order. Every
        // other Describe flushes first, exactly as before.
        if message.target_type == b'P' && is_unnamed_portal(message.name.as_deref()) {
            let session = session_state(client, &self.inner.engine);
            let defer = {
                let g = lock_session(&session);
                !g.skip_until_sync
                    && g.deferred_binds > 0
                    && client.transaction_status() != TransactionStatus::Error
            };
            if defer {
                if let Some(Entry::Value(portal)) =
                    client.portal_store().get_portal(pgwire::api::DEFAULT_NAME)
                {
                    if deferred_sql_eligible_cached(
                        &session,
                        &portal.statement.statement.sql,
                        portal.parameters.len(),
                    ) {
                        let mut g = lock_session(&session);
                        let seq = g.deferred_execute_seq;
                        g.deferred_no_data.push_back(seq);
                        return Ok(());
                    }
                }
            }
        }
        flush_deferred(&self.inner, client).await?;
        self._on_describe(client, message).await
    }

    /// Close always runs, even in an error-skipped pipeline:
    /// PostgreSQL answers CloseComplete for pipelined Close
    /// messages after an error, and #622 showed skipping them
    /// left the portal alive to publish rows from the discarded
    /// transaction. (Transaction-end cleanup in the COMMIT/
    /// ROLLBACK arms is the primary defence; this keeps Close
    /// itself honest.) Tracking is dropped with the entry.
    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        {
            // #633: epoch-tagged journal entries forget cleanly —
            // removing this name never disturbs another object's
            // (sub)transaction ownership.
            let mut guard = lock_session(&session);
            match message.target_type {
                b'S' => {
                    guard.prepared_names.remove(name);
                }
                b'P' => {
                    guard.portal_names.retain(|n| n != name);
                    guard
                        .tx_journal
                        .retain(|e| !(e.kind == TxOwnedKind::Portal && e.name == name));
                }
                _ => {}
            }
        }
        match message.target_type {
            b'S' => {
                client.portal_store().rm_statement(name);
            }
            b'P' => {
                client.portal_store().rm_portal(name);
            }
            _ => {}
        }
        client
            .send(PgWireBackendMessage::CloseComplete(CloseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_flush<C>(&self, client: &mut C, _message: Flush) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        wire_log(format_args!("Flush"));
        flush_deferred(&self.inner, client).await?;
        client.flush().await?;
        Ok(())
    }

    async fn on_sync<C>(
        &self,
        client: &mut C,
        _message: pgwire::messages::extendedquery::Sync,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        wire_log(format_args!("Sync"));
        // The deferred flush executes under a cancel token, so the
        // cycle stays in flight until it completes; only then does
        // ReadyForQuery end it (clearing any latched cancel). The
        // marker runs even if the flush errors.
        let flush_result = flush_deferred(&self.inner, client).await;
        cancel_cycle_end(client);
        flush_result?;
        // #670 round 2: a deferred plan-class failure in this
        // or an earlier cycle destroys the unnamed portal (and
        // its unnamed statement when bound from it) here.
        apply_deferred_plan_removal(client, &session_state(client, &self.inner.engine));
        // #688 rounds 3/4: Sync ends the cycle the counter belongs
        // to (Flush does not).
        cycle_committed_counter(client).store(0, std::sync::atomic::Ordering::Relaxed);
        let (sid, has_portals) = {
            let session = session_state(client, &self.inner.engine);
            let mut g = lock_session(&session);
            g.skip_until_sync = false;
            g.deferred_binds_credit = 0;
            g.deferred_execute_seq = 0;
            g.deferred_no_data.clear();
            g.deferred_parse_complete_after.clear();
            g.ext_notify_pumped = false;
            (g.seq_session_id, !g.portal_names.is_empty())
        };
        // #622/#670: this Sync ends the cycle's implicit
        // transaction when no block is open (an autocommit
        // cycle, or one whose COMMIT/ROLLBACK already ended
        // the block) — leftover portals die here, hold cursors
        // excepted. Inside an open block portals survive Sync,
        // as in PostgreSQL (suspended portals fetch in later
        // cycles) — the unnamed portal included (#670: a
        // portal bound inside a block is still describable
        // there, e.g. NoData/25P02 in its aborted state; it
        // dies at the block's end through the same cleanup,
        // or when its own Execute errors, in `do_query`).
        if !self.inner.engine.explicit_tx_is_active(sid) {
            client.portal_store().rm_portal(pgwire::api::DEFAULT_NAME);
            if has_portals {
                let session = session_state(client, &self.inner.engine);
                lock_session(&session)
                    .portal_names
                    .retain(|n| n != pgwire::api::DEFAULT_NAME);
                cleanup_after_tx_end(client, &session, true);
            }
        }
        // #596: if this cycle errored, the ReadyForQuery byte
        // must reflect whether the engine block still exists (a
        // failed COMMIT ended it: 'I', session usable; a failed
        // statement inside a block: 'E'). No-op unless the status
        // is Error, so the success path pays nothing.
        reconcile_tx_status_after_error(client, &self.inner);
        // Review N4: notifications queued during this extended
        // cycle (the deferred executes just flushed included)
        // are delivered at the sync point, after CommandComplete
        // and before ReadyForQuery, as in PostgreSQL.
        pump_notifications_for_client(client, &self.inner).await?;
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                client.transaction_status(),
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let parsed: PgStatement = portal.statement.statement.clone();
        let session = session_state(client, &self.inner.engine);
        let params = match decode_params_in_session_zone(portal, &session) {
            Ok(p) => Some(p),
            Err(info) => {
                mark_extended_error(client, &self.inner);
                // #596 pipeline semantics (below).
                lock_session(&session).skip_until_sync = true;
                let committed =
                    cycle_committed_counter(client).load(std::sync::atomic::Ordering::Relaxed);
                let info = rewrite_retry_safe(&info, committed).unwrap_or(info);
                return Ok(Response::Error(Box::new(info)));
            }
        };
        clear_aborted_for_rollback_to(client, &parsed.sql);
        // #670 round 2 (F1): an Execute that arrives while the
        // block is ALREADY aborted is rejected with 25P02 without
        // running — PostgreSQL keeps its portal and statement.
        // Capture that here (after the ROLLBACK TO pre-clear) so
        // the error path below destroys only a portal whose own
        // execution actually failed.
        let rejected_aborted = client.transaction_status() == TransactionStatus::Error;
        // #688 rounds 3/4 per-cycle accounting (see
        // `flush_deferred`): count a success only when it actually
        // committed — an autocommit write execute (wire status
        // Idle before execution), or a COMMIT/END (plain
        // TransactionEnd, or AND CHAIN TransactionStart) that
        // published writes staged earlier in the block. Round 4
        // (speed): no session lock and no `classify()` for ordinary
        // executes — the wire status byte says whether a block is
        // open, the first-word scans are allocation-free, and the
        // counter is a lock-free atomic fetched once per execute
        // alongside `session_state`. `wrote_in_tx` (cleared inside
        // COMMIT's own handling, hence read before) is consulted
        // only for COMMIT/END-headed statements.
        let tx_idle_before = client.transaction_status() == TransactionStatus::Idle;
        let is_commit_end = first_word_is_commit_end(&parsed.sql);
        let counter = cycle_committed_counter(client);
        let wrote_before = if is_commit_end {
            lock_session(&session).wrote_in_tx
        } else {
            false
        };
        let mut resp = handle_sql(
            &self.inner,
            client,
            &parsed.sql,
            params,
            Some(&portal.result_column_format),
        )
        .await;
        match &mut resp {
            Response::Error(info) => {
                let committed = counter.load(std::sync::atomic::Ordering::Relaxed);
                if let Some(rewritten) = rewrite_retry_safe(info, committed) {
                    **info = rewritten;
                }
            }
            Response::Execution(_) | Response::Query(_) => {
                if tx_idle_before && first_word_is_write_head(&parsed.sql) {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            // Plain COMMIT/END ends the block (TransactionEnd);
            // COMMIT/END AND CHAIN publishes and opens the next
            // block (TransactionStart, #596) — both publish the
            // staged writes (round 4, A1/A2). ROLLBACK AND CHAIN
            // also returns TransactionStart but is headed by
            // ROLLBACK (guard excludes it; its staged writes were
            // never counted).
            Response::TransactionEnd(_) | Response::TransactionStart(_)
                if is_commit_end && wrote_before =>
            {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            _ => {}
        }
        // #596: PostgreSQL consumes silently every extended
        // message after an error until Sync. The deferred-batch
        // paths already set this; an ordinary Execute error must
        // too, so a pipelined BEGIN/INSERT after a failed COMMIT
        // is skipped (not run, not answered 25P02) and the Sync
        // that follows reports the engine's true state via
        // `reconcile_tx_status_after_error`.
        if matches!(resp, Response::Error(_)) {
            lock_session(&session).skip_until_sync = true;
            // #670: PostgreSQL's lifetimes by error class
            // (18.7 measured, probes 4/5): a plan-time failure
            // (missing relation/column — esuyo reaches it at
            // Execute, PG at Parse) leaves no portal to
            // Describe afterwards (34000) and destroys the
            // unnamed statement when this portal was bound
            // from it (26000; an unrelated unnamed statement
            // survives a portal bound from a named statement).
            // A runtime failure (division by zero, duplicate
            // key, failed COMMIT publish) keeps both, as does
            // an Execute rejected 25P02 because the block was
            // already aborted (F1: it never ran). Statements
            // bound by name always survive their portal.
            // Plan failure is detected two ways (either is
            // enough): re-preparing fails for analysis errors
            // esuyo defers to Execute, and class-42 SQLSTATEs
            // are PostgreSQL's access/analysis class (missing
            // relation/column, privilege, undefined object) —
            // prepare alone misses INSERTs into missing tables,
            // whose target esuyo does not resolve when
            // preparing. Runtime classes (22/23/40/53...) and
            // session commands (COMMIT/SET/...) are kept.
            let resp_code = match &resp {
                Response::Error(e) => e.code.clone(),
                _ => String::new(),
            };
            let plan_failed = !rejected_aborted
                && (resp_code.starts_with("42")
                    || (matches!(classify(&parsed.sql), SessionCmd::Other) && {
                        let hint_source: &[Option<u32>] = if parsed.param_types.is_empty() {
                            &parsed.param_oids
                        } else {
                            &parsed.param_types
                        };
                        self.inner
                            .engine
                            .prepare_typed(&parsed.sql, hint_source)
                            .is_err()
                    }));
            if plan_failed {
                let portal_name = portal.name.clone();
                client.portal_store().rm_portal(&portal_name);
                if portal_name == pgwire::api::DEFAULT_NAME
                    && portal.statement.id == pgwire::api::DEFAULT_NAME
                {
                    client
                        .portal_store()
                        .rm_statement(pgwire::api::DEFAULT_NAME);
                }
            }
        }
        Ok(resp)
    }
}
