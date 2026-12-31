use super::*;

/// Test-only (#689 round 2): arm a panic fired after the COPY finish
/// body returns, inside `on_copy_done` only — the generic task-panic
/// hook cannot be aimed at that one spawn from black-box tests
/// because CopyData feed tasks spawn first.
#[cfg(feature = "fault-inject")]
static COPY_FINISH_PANIC_AFTER_ONCE: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot panic after the next COPY finish body (#689).
#[cfg(feature = "fault-inject")]
pub fn arm_copy_finish_panic_after_once() {
    COPY_FINISH_PANIC_AFTER_ONCE.store(true, Ordering::SeqCst);
}

#[cfg(feature = "fault-inject")]
fn copy_finish_panic_after_if_armed() {
    if COPY_FINISH_PANIC_AFTER_ONCE.swap(false, Ordering::SeqCst) {
        panic!("injected COPY finish panic after body (#689)");
    }
}

#[cfg(not(feature = "fault-inject"))]
fn copy_finish_panic_after_if_armed() {}

/// Test-only (#689 round 2): arm a panic fired after the COPY FROM
/// file load body returns (rows committed by `state.finish`), so
/// the joined-task error arm must answer 40003.
#[cfg(feature = "fault-inject")]
static COPY_FROM_FILE_PANIC_AFTER_ONCE: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot panic after the next COPY FROM file body (#689).
#[cfg(feature = "fault-inject")]
pub fn arm_copy_from_file_panic_after_once() {
    COPY_FROM_FILE_PANIC_AFTER_ONCE.store(true, Ordering::SeqCst);
}

#[cfg(feature = "fault-inject")]
fn copy_from_file_panic_after_if_armed() {
    if COPY_FROM_FILE_PANIC_AFTER_ONCE.swap(false, Ordering::SeqCst) {
        panic!("injected COPY FROM file panic after body (#689)");
    }
}

#[cfg(not(feature = "fault-inject"))]
fn copy_from_file_panic_after_if_armed() {}

/// Validate a COPY FROM spec and arm per-session copy-in state.
/// On success the framework sends CopyInResponse and routes
/// CopyData messages to `EsuyoCopyHandler`.
pub(super) fn start_copy_in(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    spec: CopySpec,
    cancel_token: Arc<CancelToken>,
) -> Response {
    let handle = match inner.engine.lookup_table(&spec.table) {
        Ok(h) => h,
        Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
    };
    let schema = handle.schema().to_vec();
    // Raft mode cannot allocate serial values safely (review issue 1).
    if let Err(e) = crate::sql::exec::reject_serial_in_raft(&inner.engine, &schema) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_indexes =
        match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
            Ok(v) => v,
            Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
        };
    if let Err(e) =
        crate::sql::exec::reject_generated_copy_targets(&handle, &schema, &target_indexes)
    {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_defs: Vec<crate::types::ColumnDef> =
        target_indexes.iter().map(|&i| schema[i].clone()).collect();
    let designated = handle.designated_ts_index();
    let mut builder = crate::sql::exec::PartitionedColumns::new_with_sequences(
        schema,
        &target_indexes,
        designated,
        Some(inner.engine.sequences()),
    );
    let dict = inner.engine.symbol_snapshot();
    if let Err(e) = builder.attach_enforcement(
        &inner.engine,
        &handle,
        &dict,
        crate::sql::exec::wall_now_ns(),
    ) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let ncols = target_defs.len();
    let format_code = spec.format.wire_code();
    // Inside an explicit transaction block the COPY stages into the
    // session buffer and publishes at COMMIT, all-or-nothing with
    // any other tables staged in the same block (the transactions design notes).
    let mut spec = spec;
    let sid = lock_session(session).seq_session_id;
    let stage_session = if inner.engine.explicit_tx_is_active(sid) {
        // Canonical catalog name, so the staged merge matches the
        // name INSERT staging recorded regardless of COPY spelling.
        spec.table = handle.name().to_string();
        Some(sid)
    } else {
        None
    };
    // Resolve the staging byte bound HERE, on the session thread:
    // the COPY data path runs with no statement memory guard
    // installed, so the engine-side thread-local session override
    // (`SET esuyo_query_memory_limit`) would be invisible to it and
    // the server default would silently apply (review D2). The
    // resolved value already folds session SET over the server
    // flag, exactly as statement execution resolves it.
    let stage_limit = if stage_session.is_some() {
        Some(resolve_query_memory_limit(inner, session))
    } else {
        None
    };
    // #337: enter the wire session so `current_lock_key()` resolves
    // to this session inside `CopyInState::new` — its RowExclusive
    // lock wait must honour the session's `lock_timeout` (55P03 via
    // `acquire_current_lock`), exactly like every other statement.
    // Without this the thread-hash fallback key misses the session
    // GUC and COPY waits only for `statement_timeout` (57014).
    let _session_guard = crate::sql::sequences::enter_session(sid);
    let state = match CopyInState::new(
        inner.engine.clone(),
        spec,
        handle,
        target_defs,
        builder,
        inner.config.copy_chunk_rows,
        cancel_token,
        stage_session,
        stage_limit,
        // Resolved on the session thread like `stage_limit`: the
        // COPY data path has no statement guard, so the retained
        // UNIQUE key set is bounded by this value (MED-1).
        Some(resolve_query_memory_limit(inner, session)),
    ) {
        Ok(s) => s,
        Err(e) => return Response::Error(Box::new(map_engine_error(&e))),
    };
    {
        let mut guard = lock_session(session);
        guard.copy_in = Some(state);
        guard.copy_started_at = Some(std::time::Instant::now());
    }
    Response::CopyIn(CopyResponse::new(
        format_code,
        ncols,
        futures::stream::empty::<PgWireResult<pgwire::messages::copy::CopyData>>(),
    ))
}

/// `COPY FROM '<path>'`: read the operator-approved file on the server
/// and feed it through the *same* incremental parser / COPY transaction
/// used by `COPY FROM STDIN`. There is no CopyData exchange: the whole
/// statement completes with one CommandComplete (`COPY n`), in both the
/// simple and extended protocols. Cancellation, atomicity and partial
/// chunk landing are inherited unchanged from `CopyInState`.
pub(super) async fn copy_from_file_response<C>(
    inner: &Arc<ServerInner>,
    session: &Arc<std::sync::Mutex<SessionState>>,
    client: &mut C,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    use std::io::Read;

    let path = spec.file_path.clone().unwrap_or_default();
    // #595: a server file is not table data — only a superuser session
    // (current role, after any SET ROLE) may reach it, checked before
    // the copy dir is enabled-checked, opened, or even stat'ed. This
    // single funnel serves the simple protocol, the extended
    // protocol and prepared statements (all execute through here).
    {
        let sid = lock_session(session).seq_session_id;
        if let Err(e) = inner.engine.check_server_copy_file_privilege(sid, true) {
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dir = match &inner.copy_dir {
        Some(d) => d,
        None => return file_error_response(copy_file::CopyDir::disabled_error()),
    };
    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();

    // Build the COPY transaction state BEFORE opening the file. This is
    // where `check_writes_allowed()` rejects followers and read-only
    // engines, so a follower never touches a local file.
    let handle = match inner.engine.lookup_table(&spec.table) {
        Ok(h) => h,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let schema = handle.schema().to_vec();
    if let Err(e) = crate::sql::exec::reject_serial_in_raft(&inner.engine, &schema) {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_indexes =
        match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
            Ok(v) => v,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
    if let Err(e) =
        crate::sql::exec::reject_generated_copy_targets(&handle, &schema, &target_indexes)
    {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    let target_defs: Vec<crate::types::ColumnDef> =
        target_indexes.iter().map(|&i| schema[i].clone()).collect();
    let designated = handle.designated_ts_index();
    let mut builder = crate::sql::exec::PartitionedColumns::new_with_sequences(
        schema,
        &target_indexes,
        designated,
        Some(inner.engine.sequences()),
    );
    let dict = inner.engine.symbol_snapshot();
    if let Err(e) = builder.attach_enforcement(
        &inner.engine,
        &handle,
        &dict,
        crate::sql::exec::wall_now_ns(),
    ) {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    // A file load lands rows immediately; inside an explicit
    // transaction block that would silently break the block's
    // all-or-nothing contract, so it is refused there.
    if inner
        .engine
        .explicit_tx_is_active(lock_session(session).seq_session_id)
    {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&crate::Error::Unsupported(
            "server-side COPY FROM a file cannot run inside a transaction block; COMMIT or ROLLBACK first"
                .to_string(),
        ))));
    }
    // #337: enter the wire session around `CopyInState::new` (see
    // `start_copy_in`) so the COPY lock wait honours `lock_timeout`.
    let sid = lock_session(session).seq_session_id;
    let _session_guard = crate::sql::sequences::enter_session(sid);
    let state = match CopyInState::new(
        inner.engine.clone(),
        spec,
        handle,
        target_defs,
        builder,
        inner.config.copy_chunk_rows,
        token.clone(),
        None,
        None,
        Some(resolve_query_memory_limit(inner, session)),
    ) {
        Ok(s) => s,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let read_file = match dir.open_read(&path) {
        Ok(f) => f,
        Err(e) => {
            arming.abort();
            return file_error_response(e);
        }
    };

    let engine = inner.engine.clone();
    // The file load runs on a blocking thread: carry the session
    // zone into it so offset-less TIMESTAMPTZ text parses exactly as
    // it does over STDIN COPY (review N3).
    let zone_name = resolve_session_zone_name(session);
    let joined = spawn_engine_blocking(true, move || {
        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
        let mut state = state;
        let mut reader = std::io::BufReader::with_capacity(copy_file::READ_BUF, read_file.file);
        let mut buf = vec![0u8; copy_file::READ_BUF];
        let mut total = 0u64;
        let mut io_error: Option<copy_file::FileError> = None;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total += n as u64;
                    if total > read_file.size {
                        io_error = Some(copy_file::FileError {
                            code: "54000",
                            message: "COPY FROM file grew past its declared size while loading"
                                .to_string(),
                        });
                        break;
                    }
                    state.feed(&engine, &buf[..n]);
                    if state.error.is_some() {
                        break; // a parse/data error surfaces at the end
                    }
                }
                Err(e) => {
                    io_error = Some(copy_file::FileError {
                        code: "58000",
                        message: format!("cannot read COPY FROM file: {e}"),
                    });
                    break;
                }
            }
        }
        let committed = if state.error.is_none() && io_error.is_none() {
            state.finish(&engine)
        } else {
            state.abort_tx();
            0
        };
        copy_from_file_panic_after_if_armed();
        (state, io_error, committed)
    })
    .await;
    let (mut state, io_error, committed) = match joined {
        Ok(v) => v,
        Err(_) => {
            arming.abort();
            // The task ran the COPY commit: a panic may have landed
            // rows (#688 F2).
            return Response::Error(Box::new(err_info(
                "40003",
                "internal error during COPY FROM file; outcome unknown — check \
                 whether the rows landed before retrying"
                    .to_string(),
            )));
        }
    };
    arming.abort();
    let error = state
        .error
        .take()
        .or_else(|| io_error.map(|e| err_info(e.code, e.message)));
    inner.engine.metrics_registry().record_statement(
        crate::ops::StatementKind::Copy,
        error.is_some(),
        started.elapsed(),
        committed,
    );
    if committed > 0 {
        if client.transaction_status() == TransactionStatus::Transaction {
            lock_session(session).wrote_in_tx = true;
        }
        if let Some(s) = inner.replication_state() {
            let _ = client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    "esuyo_last_write_seq".to_string(),
                    s.last_write_seq().to_string(),
                )))
                .await;
        }
    }
    match error {
        Some(e) => Response::Error(Box::new(e)),
        None => Response::Execution(Tag::new("COPY").with_rows(committed as usize)),
    }
}

/// `COPY TO '<path>'`: write the server-side file from a consistent
/// snapshot using the same encoders as `COPY TO STDOUT`. Rows are
/// streamed into a bounded writer (no per-row syscalls, bounded memory),
/// then published atomically by rename. No CopyOutResponse is sent.
pub(super) async fn copy_to_file_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    session: &Arc<std::sync::Mutex<SessionState>>,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    use std::io::Write;

    let path = spec.file_path.clone().unwrap_or_default();
    // #595: superuser-only, as for COPY FROM file — checked before the
    // copy dir is touched at all (no temp file, no target stat), for
    // the plain-table and COPY (query) forms alike, in both wire
    // protocols and for prepared statements (execution-time check).
    {
        let sid = lock_session(session).seq_session_id;
        if let Err(e) = inner.engine.check_server_copy_file_privilege(sid, false) {
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dir = match &inner.copy_dir {
        Some(d) => d,
        None => return file_error_response(copy_file::CopyDir::disabled_error()),
    };

    // F1: writing a server-side file is a write on this node, so it must
    // pass the same gate as COPY FROM (CopyInState -> CopyTxState) BEFORE
    // any filesystem work. A follower / read-only engine is refused with
    // 25006 and its copy-dir is never touched — not even by a temp file.
    if let Err(e) = inner.engine.check_writes_allowed() {
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    if let Err(e) = crate::sql::exec::copy_tx_mode(&inner.engine) {
        return Response::Error(Box::new(map_engine_error(&e)));
    }

    // F2: COPY TO reads committed state only. While this session holds
    // staged rows it must fail loudly (0A000, like COPY TO STDOUT) rather
    // than silently omit them — and it must do so before creating a temp
    // file or running the query.
    {
        let sid = lock_session(session).seq_session_id;
        if inner.engine.explicit_tx_buffer_nonempty(sid) {
            return Response::Error(Box::new(err_info(
                "0A000",
                crate::sql::explicit_tx::read_own_writes_message(
                    inner.engine.explicit_tx_table(sid).as_deref(),
                ),
            )));
        }
    }

    let timeout_ms = resolve_statement_timeout(inner, session);
    let arming = arm_query_cancel(client, timeout_ms).await;
    let token = arming.token.clone();
    let engine = inner.engine.clone();
    let mut pending = match dir.prepare_write(&path, spec.overwrite) {
        Ok(p) => p,
        Err(e) => {
            arming.abort();
            return file_error_response(e);
        }
    };
    let digits = resolve_timestamp_precision(inner, session);
    let format = spec.format;
    let max_bytes = inner.config.copy_file_max_bytes;

    // Build the SELECT exactly as the STDOUT path does.
    let (sql, table_defs) = if let Some(query) = spec.query.as_deref() {
        (query.to_string(), None)
    } else {
        let handle = match engine.lookup_table(&spec.table) {
            Ok(h) => h,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let schema = handle.schema().to_vec();
        let target_indexes =
            match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
                Ok(v) => v,
                Err(e) => {
                    arming.abort();
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            };
        let defs: Vec<crate::types::ColumnDef> =
            target_indexes.iter().map(|&i| schema[i].clone()).collect();
        let cols_sql = defs
            .iter()
            .map(|d| quote_ident(&d.name))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("SELECT {cols_sql} FROM {}", quote_ident(&spec.table)),
            Some(defs),
        )
    };
    let (stmt, extras) = match engine.parse_one(&sql) {
        Ok(v) => v,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(&engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(e) => {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    if let Err(e) = crate::sql::ts_syntax::lock_cursor(&ts_cursor).finish() {
        arming.abort();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    {
        let sid = lock_session(session).seq_session_id;
        if let Err(e) = engine.check_plan_privileges_for_session(sid, &plan) {
            arming.abort();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();

    let streamable_sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                Some(sel.as_ref().clone())
            }
            _ => None,
        },
        _ => None,
    };

    let mut rows: usize = 0;
    let mut bytes: u64 = 0;
    let mut write_error: Option<ErrorInfo> = None;
    let mut persisted = false;

    // Append one encoded chunk, enforcing the byte ceiling.
    fn append(
        pending: &mut copy_file::PendingWrite,
        bytes: &mut u64,
        max: u64,
        chunk: &[u8],
    ) -> Option<ErrorInfo> {
        if *bytes + chunk.len() as u64 > max {
            return Some(err_info(
                "54000",
                format!("COPY TO output exceeds the --copy-file-max-bytes limit ({max} bytes)"),
            ));
        }
        match pending.write_all(chunk) {
            Ok(()) => {
                *bytes += chunk.len() as u64;
                None
            }
            Err(e) => Some(err_info("58000", format!("COPY TO file write failed: {e}"))),
        }
    }

    if let Some(sel) = streamable_sel {
        let defs = table_defs.unwrap_or_else(|| copy_out_column_defs(&sel));
        if let Some(name) = spec.unknown_force_quote_column(&defs) {
            let msg = spec.force_quote_unknown_message(&name);
            return Response::Error(Box::new(err_info("42703", msg)));
        }
        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
        let scanner_sid = lock_session(session).seq_session_id;
        let scanner_zone = resolve_session_zone_name(session);
        let scanner_iv = resolve_session_interval_style(session);
        let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
            &engine,
            scanner_sid,
            Some(&scanner_zone),
            Some(scanner_iv),
            || {
                crate::sql::exec::CopyOutScanner::new(
                    engine.clone(),
                    sel,
                    dict,
                    now_ns,
                    Some(token),
                    inner.config.copy_chunk_rows,
                )
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                arming.abort();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        // The stream's recorder would count 0 rows; we record this
        // statement ourselves below with the real row count.
        let sink_metrics = StreamStatementRecorder::new(
            inner.engine.metrics_registry(),
            crate::ops::StatementKind::Copy,
            started,
        );
        sink_metrics.dismiss();
        let mut stream = copy_out::start_copy_out_stream(
            scanner,
            spec,
            defs,
            arming.token.clone(),
            arming,
            sink_metrics,
            digits,
            resolve_session_zone_name(session),
            scanner_iv,
        );
        while let Some(item) = stream.next().await {
            match item {
                Ok(data) => {
                    let chunk = data.data.as_ref();
                    if let Some(e) = append(&mut pending, &mut bytes, max_bytes, chunk) {
                        write_error = Some(e);
                        break;
                    }
                    rows += 1;
                }
                Err(e) => {
                    let info = match e {
                        PgWireError::UserError(info) => *info,
                        other => err_info("XX000", format!("{other}")),
                    };
                    write_error = Some(info);
                    break;
                }
            }
        }
        // A zero-row COPY still emits the header as its only chunk.
        if rows == 1 && bytes == prefix.len() as u64 && !prefix.is_empty() {
            rows = 0;
        }
    } else {
        // In-memory / non-streamable shapes: materialise the query,
        // then encode in bounded chunks to the file.
        let tok2 = token.clone();
        let zone_name = resolve_session_zone_name(session);
        let zn2 = zone_name.clone();
        let iv_style = resolve_session_interval_style(session);
        let result = run_engine_blocking(engine, token.clone(), move |e| {
            let _zone_guard = crate::sql::tz::enter_zone(&zn2);
            let _style_guard = crate::sql::tz::enter_interval_style(iv_style);
            e.execute_with_cancel(&sql, tok2)
        })
        .await;
        match result {
            Ok(QueryResult::Rows(rs)) => {
                let defs = table_defs.unwrap_or_else(|| match &plan {
                    crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
                        crate::sql::plan::QueryPlan::Select(sel) => copy_out_column_defs(sel),
                        _ => Vec::new(),
                    },
                    _ => Vec::new(),
                });
                let encoded = {
                    let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
                    let _style_guard = enter_session_interval_style(session);
                    copy::encode_copy_out_rs_precision(
                        &spec,
                        &defs,
                        &rs,
                        Some(&token),
                        digits,
                        resolve_session_interval_style(session),
                    )
                };
                match encoded {
                    Ok(chunks) => {
                        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
                        for chunk in &chunks {
                            if let Some(e) = append(&mut pending, &mut bytes, max_bytes, chunk) {
                                write_error = Some(e);
                                break;
                            }
                            rows += 1;
                        }
                        if rows == 1 && bytes == prefix.len() as u64 && !prefix.is_empty() {
                            rows = 0;
                        }
                    }
                    Err(e) => write_error = Some(map_engine_error(&e)),
                }
            }
            Ok(QueryResult::Command { .. }) => {
                write_error = Some(err_info(
                    "XX000",
                    "COPY TO file produced no rows".to_string(),
                ));
            }
            Err(e) => write_error = Some(e),
        }
        arming.abort();
    }

    // PostgreSQL's binary COPY file ends with the -1 (0xFFFF) trailer;
    // pgwire adds it for STDOUT, but here we write the file ourselves.
    if write_error.is_none() && format == CopyFormat::Binary {
        if let Some(e) = append(&mut pending, &mut bytes, max_bytes, &[0xFF, 0xFF]) {
            write_error = Some(e);
        }
    }
    if write_error.is_none() {
        match pending.commit() {
            Ok(_) => persisted = true,
            Err(e) => write_error = Some(err_info(e.code, e.message)),
        }
    }
    let failed = write_error.is_some();
    if !persisted {
        // PendingWrite's Drop unlinks the temp file.
        drop(pending);
    }
    inner.engine.metrics_registry().record_statement(
        crate::ops::StatementKind::Copy,
        failed,
        started.elapsed(),
        rows as u64,
    );
    match write_error {
        Some(e) => Response::Error(Box::new(e)),
        None => Response::Execution(Tag::new("COPY").with_rows(rows)),
    }
}

/// Column definitions for a projected SELECT used by `COPY (SELECT...)`.
/// The COPY encoders only need the column type (binary field codec) and
/// name (CSV/TEXT header), so a planner output type converts directly.
fn copy_out_column_defs(sel: &crate::sql::plan::SelectPlan) -> Vec<crate::types::ColumnDef> {
    use crate::types::{ColumnDef, ColumnType};
    sel.output_names()
        .into_iter()
        .zip(sel.output_types())
        .enumerate()
        .map(|(i, (name, ty))| {
            let (cty, typmod): (ColumnType, i32) = match ty {
                SqlType::Bool => (ColumnType::Bool, -1),
                SqlType::Short => (ColumnType::Short, -1),
                SqlType::Int => (ColumnType::Int, -1),
                SqlType::Long => (ColumnType::Long, -1),
                SqlType::Real => (ColumnType::Real, -1),
                SqlType::Float => (ColumnType::Float, -1),
                SqlType::Symbol | SqlType::Text | SqlType::Null => (ColumnType::Symbol, -1),
                SqlType::TypedText(oid, tm) => (
                    ColumnType::Symbol,
                    crate::types::symbol_typmod_from_pg(oid, tm),
                ),
                SqlType::Timestamp => (ColumnType::Timestamp, -1),
                SqlType::Date => (ColumnType::Timestamp, crate::types::DATE_TYPMOD),
                SqlType::Time => (ColumnType::Timestamp, crate::types::TIME_TYPMOD),
                SqlType::TimestampTz => (ColumnType::Timestamp, crate::types::TIMESTAMPTZ_TYPMOD),
                // INTERVAL has no storage form; the typmod sentinel
                // marks it so binary COPY emits PG's 16-byte interval.
                SqlType::Interval => (ColumnType::Symbol, copy::OUT_INTERVAL_TYPMOD),
                SqlType::Numeric(tm) => (ColumnType::Numeric, tm),
                SqlType::Uuid => (ColumnType::Uuid, -1),
                SqlType::Json | SqlType::Jsonb | SqlType::Array(_) => (ColumnType::Symbol, -1),
            };
            ColumnDef {
                name,
                ty: cty,
                id: (i + 1) as u32,
                default: None,
                typmod,
            }
        })
        .collect()
}

/// Write a zero-row COPY TO response directly to the client sink.
///
/// pgwire's `send_copy_out_response` counts every non-empty `CopyData`
/// (except the 2-byte binary trailer) as one row, so the standalone
/// CSV/binary header a zero-row COPY must send would turn the command
/// tag into `COPY 1`. We write the exact PostgreSQL framing ourselves —
/// `CopyOutResponse`, the header `CopyData`, the binary trailer when
/// applicable, then `CopyDone` — and let the caller return
/// `Response::Execution(Tag::new("COPY").with_rows(0))` so pgwire emits
/// the `CommandComplete` and `ReadyForQuery` for both the simple and
/// extended query protocols.
async fn send_empty_copy_out<C>(
    client: &mut C,
    format_code: i8,
    ncols: usize,
    header: Vec<u8>,
) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let column_formats = vec![format_code as i16; ncols];
    client
        .send(PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(
            format_code,
            ncols as i16,
            column_formats,
        )))
        .await?;
    client
        .feed(PgWireBackendMessage::CopyData(CopyData::new(Bytes::from(
            header,
        ))))
        .await?;
    if format_code == 1 {
        // A binary COPY stream always ends with the -1 (0xFFFF) trailer.
        // pgwire appends it in `CopyResponse::new`; do the same here.
        client
            .feed(PgWireBackendMessage::CopyData(CopyData::new(
                Bytes::from_static(&[0xFF, 0xFF]),
            )))
            .await?;
    }
    client
        .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
        .await?;
    Ok(())
}

/// Serve a long-lived `COPY … WITH (SUBSCRIBE)` as a bounded commit-
/// following CopyOut stream. Start-of-stream notices (rebaseline, live
/// cursor) are pushed before the response; cut-off notices travel in-band
/// as an `X` control row because pgwire 0.43 cannot yield a
/// `NoticeResponse` from a CopyOut stream (design correction).
async fn subscription_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    spec: CopySpec,
    arming: QueryCancel,
    sid: u64,
) -> Response
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let limits = subscription::SubLimits {
        max_producers: inner.config.subscription_max_producers,
        lag_seq: inner.config.subscription_lag_seq,
        lag_secs: inner.config.subscription_lag_secs,
    };
    match subscription::start_subscription(inner.engine.clone(), spec, arming, &limits, sid) {
        Ok(Some((body, start_seq, ncols, format_code))) => {
            send_notice(
                client,
                "01000",
                &format!("SUBSCRIBE started at seq {start_seq}"),
            )
            .await;
            // pgwire 0.43's `send_copy_out_response` buffers CopyData with
            // `SinkExt::feed` and flushes only at CopyDone. A live COPY with
            // no end would therefore never deliver a row to a client that
            // waits for data (all wire tests, stock libpq/psycopg/pgjdbc).
            // Drive the bounded stream here and `send` each frame so every
            // chunk is flushed. The wire sequence is byte-identical to a
            // finite CopyOut: header, CopyData*, CopyDone, then the
            // framework's CommandComplete + ReadyForQuery (we return an
            // `Execution` response so pgwire emits only CommandComplete).
            let column_formats = vec![format_code as i16; ncols];
            let header = PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(
                format_code,
                ncols as i16,
                column_formats,
            ));
            if client.send(header).await.is_err() {
                return Response::EmptyQuery;
            }
            let mut body = Box::pin(body);
            while let Some(item) = body.next().await {
                match item {
                    Ok(data) => {
                        if client
                            .send(PgWireBackendMessage::CopyData(data))
                            .await
                            .is_err()
                        {
                            return Response::EmptyQuery;
                        }
                    }
                    Err(e) => {
                        // CopyFail is a FRONTEND->backend message: sending
                        // it to a stock client is protocol garbage ("unknown
                        // message tag") that hides the real error. Terminate
                        // the COPY with a proper ErrorResponse instead.
                        let info = match e {
                            PgWireError::UserError(info) => *info,
                            other => err_info("XX000", format!("{other}")),
                        };
                        let _ = client
                            .send(PgWireBackendMessage::ErrorResponse(info.into()))
                            .await;
                        return Response::EmptyQuery;
                    }
                }
            }
            let _ = client
                .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                .await;
            Response::Execution(Tag::new("COPY"))
        }
        Ok(None) => Response::Error(Box::new(err_info(
            "0A000",
            "too many concurrent subscriptions".to_string(),
        ))),
        Err(e) => {
            let info = match &e {
                EngineError::Unsupported(msg) => err_info("0A000", msg.clone()),
                _ => map_engine_error(&e),
            };
            Response::Error(Box::new(info))
        }
    }
}

/// Execute a COPY TO STDOUT as a SELECT over the target columns and
/// encode the result rows in the requested wire format.
///
/// Plain table COPY and simple `COPY (SELECT...)` (projection + WHERE)
/// stream in bounded memory over a consistent partition snapshot.
/// Shapes that need the whole result (ORDER BY, GROUP BY,...) keep the
/// original materialise-then-encode path. Both paths check the statement
/// cancellation token. Live subscriptions are handed to
/// [`subscription_response`] before any of this runs.
pub(super) async fn copy_out_response<C>(
    inner: &Arc<ServerInner>,
    client: &mut C,
    spec: CopySpec,
    started: std::time::Instant,
) -> Response
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let engine = inner.engine.clone();
    let session = session_state(client, &inner.engine);
    // COPY TO (including SUBSCRIBE) reads committed state only:
    // while this session holds staged rows it must fail loudly
    // rather than omit them (the transactions design notes). Other sessions'
    // subscriptions are unaffected — they only ever see commits.
    {
        let sid = lock_session(&session).seq_session_id;
        if inner.engine.explicit_tx_buffer_nonempty(sid) {
            return Response::Error(Box::new(err_info(
                "0A000",
                crate::sql::explicit_tx::read_own_writes_message(
                    inner.engine.explicit_tx_table(sid).as_deref(),
                ),
            )));
        }
    }
    let timeout_ms = resolve_statement_timeout(inner, &session);
    let arming = arm_query_cancel(client, timeout_ms).await;

    // Live subscription: a commit-following COPY-out (PUBSUB design).
    if spec.subscribe.is_some() {
        let sid = lock_session(&session).seq_session_id;
        return subscription_response(inner, client, spec, arming, sid).await;
    }
    let tok = arming.token.clone();
    // One COPY TO statement. The streamed path hands this to the
    // CopyData stream (which records success/error on drop); the
    // materialised fallback dismisses it because the engine SELECT
    // records the statement itself.
    let metrics = StreamStatementRecorder::new(
        inner.engine.metrics_registry(),
        crate::ops::StatementKind::Select,
        started,
    );

    // Build the SELECT text: the explicit COPY (query), or the canonical
    // projection over the named table.
    let (sql, table_defs) = if let Some(query) = spec.query.as_deref() {
        (query.to_string(), None)
    } else {
        let handle = match engine.lookup_table(&spec.table) {
            Ok(h) => h,
            Err(e) => {
                metrics.fail();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let schema = handle.schema().to_vec();
        let target_indexes =
            match crate::sql::exec::resolve_target_indexes(&schema, spec.columns.as_deref()) {
                Ok(v) => v,
                Err(e) => {
                    metrics.fail();
                    return Response::Error(Box::new(map_engine_error(&e)));
                }
            };
        let defs: Vec<crate::types::ColumnDef> =
            target_indexes.iter().map(|&i| schema[i].clone()).collect();
        let cols_sql = defs
            .iter()
            .map(|d| quote_ident(&d.name))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("SELECT {cols_sql} FROM {}", quote_ident(&spec.table)),
            Some(defs),
        )
    };

    // Plan the SELECT once. Planning is cheap and gives us the exact
    // projection/WHERE shape plus the dictionary/now snapshot needed
    // by the streaming scanner.
    let (stmt, extras) = match engine.parse_one(&sql) {
        Ok(v) => v,
        Err(e) => {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    let ts_cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = match crate::sql::plan::plan_statement(&engine, &stmt, ts_cursor.clone()) {
        Ok(p) => p,
        Err(e) => {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    };
    if let Err(e) = crate::sql::ts_syntax::lock_cursor(&ts_cursor).finish() {
        metrics.fail();
        return Response::Error(Box::new(map_engine_error(&e)));
    }
    {
        let sid = lock_session(&session).seq_session_id;
        if let Err(e) = engine.check_plan_privileges_for_session(sid, &plan) {
            metrics.fail();
            return Response::Error(Box::new(map_engine_error(&e)));
        }
    }
    let dict = engine.symbol_snapshot();
    let now_ns = crate::sql::value::now_ns();

    let streamable_sel = match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(sel)
                    && sel.table.as_deref().is_some_and(|t| {
                        engine.lookup_table(t).is_ok_and(|h| !h.is_in_memory())
                    }) =>
            {
                Some(sel.as_ref().clone())
            }
            _ => None,
        },
        _ => None,
    };
    if let Some(sel) = streamable_sel {
        let defs = table_defs.unwrap_or_else(|| copy_out_column_defs(&sel));
        if let Some(name) = spec.unknown_force_quote_column(&defs) {
            let msg = spec.force_quote_unknown_message(&name);
            return Response::Error(Box::new(err_info("42703", msg)));
        }
        let ncols = defs.len();
        let format_code = spec.format.wire_code();
        // Header bytes the encoder emits on their own when the result is
        // empty. Peeking the first CopyData and comparing it to these
        // bytes tells us the COPY is empty without buffering the stream.
        let prefix = copy::copy_out_initial_prefix(&spec, &defs);
        let scanner_sid = lock_session(&session).seq_session_id;
        let scanner_zone = resolve_session_zone_name(&session);
        let scanner_iv = resolve_session_interval_style(&session);
        let scanner = match crate::sql::stmt_context::StmtContext::capture_with_engine_statement(
            &engine,
            scanner_sid,
            Some(&scanner_zone),
            Some(scanner_iv),
            || {
                crate::sql::exec::CopyOutScanner::new(
                    engine.clone(),
                    sel,
                    dict,
                    now_ns,
                    Some(tok),
                    inner.config.copy_chunk_rows,
                )
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                metrics.fail();
                return Response::Error(Box::new(map_engine_error(&e)));
            }
        };
        let mut stream = copy_out::start_copy_out_stream(
            scanner,
            spec,
            defs,
            arming.token.clone(),
            arming,
            metrics,
            resolve_timestamp_precision(inner, &session),
            resolve_session_zone_name(&session),
            scanner_iv,
        );
        let first = stream.next().await;
        let empty_header = first.as_ref().and_then(|item| match item {
            Ok(d) if !prefix.is_empty() && d.data.as_ref() == prefix.as_slice() => {
                Some(d.data.as_ref().to_vec())
            }
            _ => None,
        });
        if let Some(header) = empty_header {
            // Zero rows: write the framing and tag ourselves so pgwire
            // cannot mistake the header CopyData for a data row.
            if let Err(e) = send_empty_copy_out(client, format_code, ncols, header).await {
                return Response::Error(Box::new(err_info(
                    "XX000",
                    format!("COPY TO STDOUT write failed: {e}"),
                )));
            }
            return Response::Execution(Tag::new("COPY").with_rows(0));
        }
        // Non-empty (or a first-chunk error): replay the peeked item and
        // let pgwire stream the rest. Its row counter sees the header
        // folded into the first data row, so the tag is correct.
        let replayed = futures::stream::iter(first).chain(stream);
        return Response::CopyOut(CopyResponse::new(format_code, ncols, replayed));
    }

    // Non-streamable shapes: original full-materialisation path. The
    // engine SELECT below records this statement; do not record twice.
    metrics.dismiss();
    let defs = table_defs.unwrap_or_else(|| match &plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
            crate::sql::plan::QueryPlan::Select(sel) => copy_out_column_defs(sel),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    });
    let format_code = spec.format.wire_code();
    let ncols = defs.len();
    let tok2 = tok.clone();
    let result = run_engine_blocking(engine, arming.token.clone(), move |e| {
        e.execute_with_cancel(&sql, tok2)
    })
    .await;
    let response = match result {
        Ok(QueryResult::Rows(rs)) => {
            // TIMESTAMPTZ text renders in the session zone. The
            // guard is scoped to the synchronous encode only: it
            // must never span an await (the task may migrate to
            // another worker thread, stranding the thread-local).
            let encoded = {
                let _zone_guard = crate::sql::tz::enter_zone(&resolve_session_zone_name(&session));
                let _style_guard = enter_session_interval_style(&session);
                copy::encode_copy_out_rs_precision(
                    &spec,
                    &defs,
                    &rs,
                    Some(&arming.token),
                    resolve_timestamp_precision(inner, &session),
                    resolve_session_interval_style(&session),
                )
            };
            match encoded {
                Ok(mut chunks) => {
                    // The encoder emits the header on its own only for a
                    // zero-row COPY. Detect that case and write the whole
                    // response ourselves so the tag is `COPY 0` while the
                    // header/trailer bytes still reach the client.
                    let prefix = copy::copy_out_initial_prefix(&spec, &defs);
                    let empty_header =
                        if !prefix.is_empty() && chunks.len() == 1 && chunks[0] == prefix {
                            Some(chunks.remove(0))
                        } else {
                            None
                        };
                    if let Some(header) = empty_header {
                        if let Err(e) =
                            send_empty_copy_out(client, format_code, ncols, header).await
                        {
                            return Response::Error(Box::new(err_info(
                                "XX000",
                                format!("COPY TO STDOUT write failed: {e}"),
                            )));
                        }
                        Response::Execution(Tag::new("COPY").with_rows(0))
                    } else {
                        let stream = futures::stream::iter(
                            chunks
                                .into_iter()
                                .map(|c| Ok(CopyData::new(Bytes::from(c)))),
                        );
                        Response::CopyOut(CopyResponse::new(format_code, ncols, stream))
                    }
                }
                Err(e) => Response::Error(Box::new(map_engine_error(&e))),
            }
        }
        Ok(QueryResult::Command { .. }) => Response::Error(Box::new(err_info(
            "XX000",
            "COPY TO STDOUT produced no rows".to_string(),
        ))),
        Err(info) => Response::Error(Box::new(info)),
    };
    arming.abort();
    response
}

pub(super) struct EsuyoCopyHandler {
    pub(super) inner: Arc<ServerInner>,
}

#[async_trait]
impl CopyHandler for EsuyoCopyHandler {
    async fn on_copy_data<C>(
        &self,
        client: &mut C,
        data: pgwire::messages::copy::CopyData,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let state = lock_session(&session).copy_in.take();
        let Some(mut state) = state else {
            return Err(PgWireError::UserError(Box::new(err_info(
                "08P01",
                "no COPY in progress".to_string(),
            ))));
        };
        if state.error.is_some() {
            // Swallow remaining data; the error surfaces at CopyDone.
            lock_session(&session).copy_in = Some(state);
            return Ok(());
        }
        let engine = self.inner.engine.clone();
        let bytes = data.data;
        // Offset-less TIMESTAMPTZ text decodes in the session zone
        // (PostgreSQL): enter it on the blocking thread, whose
        // thread-local would otherwise silently default to UTC.
        let zone_name = resolve_session_zone_name(&session);
        let joined = spawn_engine_blocking(true, move || {
            let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
            state.feed(&engine, &bytes);
            state
        })
        .await;
        match joined {
            Ok(state) => {
                lock_session(&session).copy_in = Some(state);
                Ok(())
            }
            Err(_) => Err(PgWireError::UserError(Box::new(err_info(
                "40003",
                "internal error during COPY; outcome unknown — check whether \
                 the rows landed before retrying"
                    .to_string(),
            )))),
        }
    }

    async fn on_copy_done<C>(
        &self,
        client: &mut C,
        _done: pgwire::messages::copy::CopyDone,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let state = lock_session(&session).copy_in.take();
        let Some(mut state) = state else {
            return Err(PgWireError::UserError(Box::new(err_info(
                "08P01",
                "no COPY in progress".to_string(),
            ))));
        };
        let engine = self.inner.engine.clone();
        let zone_name = resolve_session_zone_name(&session);
        let joined = spawn_engine_blocking(true, move || {
            let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
            let committed = state.finish(&engine);
            copy_finish_panic_after_if_armed();
            (state, committed)
        })
        .await;
        let (mut state, committed) = match joined {
            Ok(v) => v,
            Err(_) => {
                // `finish` commits the COPY: a panic there leaves the
                // outcome unknown (#688 F2).
                return Err(PgWireError::UserError(Box::new(err_info(
                    "40003",
                    "internal error during COPY; outcome unknown — check \
                     whether the rows landed before retrying"
                        .to_string(),
                ))));
            }
        };
        if let Some(s) = lock_session(&session).copy_shared.take() {
            s.clear();
        }
        // COPY IN ends the cancel cycle here (pgwire sends
        // ReadyForQuery after a simple-protocol CopyDone, or routes
        // the following Sync to `on_sync` for extended protocol —
        // ending again there is a no-op).
        cancel_cycle_end(client);
        let error = state.error.take();
        let copy_duration = lock_session(&session)
            .copy_started_at
            .take()
            .map(|t| t.elapsed())
            .unwrap_or_default();
        self.inner.engine.metrics_registry().record_statement(
            crate::ops::StatementKind::Copy,
            error.is_some(),
            copy_duration,
            committed,
        );
        if committed > 0 {
            if client.transaction_status() == TransactionStatus::Transaction {
                lock_session(&session).wrote_in_tx = true;
            } else if error.is_none() && client.transaction_status() == TransactionStatus::Idle {
                // #688 rounds 3/4: an autocommit COPY that landed is
                // a committed execute of this cycle (COPY inside a
                // pipeline; staged COPYs count only at COMMIT).
                cycle_committed_counter(client).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            if let Some(state) = self.inner.replication_state() {
                let _ = client
                    .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                        "esuyo_last_write_seq".to_string(),
                        state.last_write_seq().to_string(),
                    )))
                    .await;
            }
        }
        match error {
            Some(info) => {
                // A failed COPY inside a transaction block puts the
                // block in the aborted state (25P02 until ROLLBACK
                // or ROLLBACK TO a savepoint), as in PostgreSQL.
                // Its staged rows were discarded; rows staged by
                // earlier statements remain for ROLLBACK TO. The
                // engine-side mark (review N1) applies the
                // subtransaction abort too: locks taken and
                // notifications staged after the innermost
                // savepoint are released/discarded at once.
                if client.transaction_status() == TransactionStatus::Transaction {
                    client.set_transaction_status(TransactionStatus::Error);
                }
                let sid = lock_session(&session).seq_session_id;
                self.inner.engine.explicit_tx_mark_aborted(sid);
                // #688 round 3: a retry-safe COPY failure after an
                // earlier committed execute of this cycle must not
                // invite resending the cycle.
                let committed_before =
                    cycle_committed_counter(client).load(std::sync::atomic::Ordering::Relaxed);
                let info = rewrite_retry_safe(&info, committed_before).unwrap_or(info);
                Err(PgWireError::UserError(Box::new(info)))
            }
            None => {
                let tag = Tag::new("COPY").with_rows(committed as usize);
                client
                    .send(PgWireBackendMessage::CommandComplete(tag.into()))
                    .await?;
                // Review N4: pending notifications are delivered
                // after CopyDone's CommandComplete and before the
                // ReadyForQuery pgwire sends for a simple-protocol COPY
                // (never while COPY IN is still in progress).
                pump_notifications_for_client(client, &self.inner).await?;
                Ok(())
            }
        }
    }

    async fn on_copy_fail<C>(
        &self,
        client: &mut C,
        fail: pgwire::messages::copy::CopyFail,
    ) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = session_state(client, &self.inner.engine);
        let copy_duration = lock_session(&session)
            .copy_started_at
            .take()
            .map(|t| t.elapsed())
            .unwrap_or_default();
        // Abort the COPY transaction off-thread (a replicated abort
        // proposes TX_ABORT; dropping the state alone would also
        // abort via `CopyInState::drop`, but do it explicitly here
        // so the abort is ordered before the error reply).
        let state = lock_session(&session).copy_in.take();
        if let Some(mut state) = state {
            let _ = tokio::task::spawn_blocking(move || state.abort_tx()).await;
        }
        if let Some(s) = lock_session(&session).copy_shared.take() {
            s.clear();
        }
        cancel_cycle_end(client);
        // A COPY aborted by the client inside a block aborts the
        // block's subtransaction too (review N1), releasing
        // post-savepoint locks/notifications at once.
        {
            let sid = lock_session(&session).seq_session_id;
            self.inner.engine.explicit_tx_mark_aborted(sid);
        }
        self.inner.engine.metrics_registry().record_statement(
            crate::ops::StatementKind::Copy,
            true,
            copy_duration,
            0,
        );
        PgWireError::UserError(Box::new(err_info(
            "XX000",
            format!("COPY IN mode terminated by the user: {}", fail.message),
        )))
    }
}
