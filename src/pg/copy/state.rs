use super::*;

// ---------------------------------------------------------------------------
// COPY IN state + incremental parsers
// ---------------------------------------------------------------------------

pub(crate) struct CopyInState {
    pub spec: CopySpec,
    pub handle: Arc<TableHandle>,
    /// Kept for the `Drop` abort (the dropper may be an async task
    /// with no engine at hand).
    pub(super) engine: Arc<crate::Engine>,
    /// Atomic-COPY transaction frontend; `None` only before `new`
    /// wires it. Rows count as committed only after its commit
    /// marker succeeds (see `finish`).
    pub(super) tx: Option<CopyTxState>,
    pub target_defs: Vec<ColumnDef>,
    pub builder: PartitionedColumns,
    pub parser: CopyParser,
    pub committed_rows: u64,
    pub error: Option<ErrorInfo>,
    /// 1-based physical line (text/CSV) or row (binary) most recently
    /// completed. Used to give COPY data errors a location instead of
    /// the bare "invalid double literal" reported at CopyDone.
    pub(super) line_no: u64,
    /// Per-COPY cancellation token (deadline + CancelRequest
    /// watcher): checked before each feed, at every chunk land, and
    /// at commit. A cancel discards the whole load (atomic COPY).
    pub cancel_token: Option<Arc<crate::CancelToken>>,
    pub(super) chunk_rows: u64,
    /// Explicit-transaction staging (see the TRANSACTIONS design notes):
    /// when set, builder flushes accumulate in `staged_partitions`
    /// and merge into the session's staged buffer only at a
    /// successful CopyDone; the COPY frontend transaction itself
    /// never lands or commits. Any COPY error discards the temp
    /// buffer whole, exactly like an autocommit COPY abort.
    pub(super) stage_session: Option<u64>,
    /// Byte bound for in-block staging, resolved by the COPY
    /// handler at COPY start (session `SET esuyo_query_memory_limit`
    /// wins over the server flag). The COPY protocol path runs with
    /// no statement memory guard installed on this thread, so
    /// `Engine::explicit_tx_limit` cannot see the per-session
    /// override here — the handler resolves and passes it instead
    /// (review D2). `None` outside a block.
    pub(super) stage_limit: Option<u64>,
    pub(super) staged_partitions: std::collections::BTreeMap<Date, Vec<ColumnData>>,
    pub(super) staged_rows: u64,
    pub(super) staged_bytes: u64,
    /// Env-gated profiling accumulators (`ESUYO_COPY_PROFILE=1`,
    /// Phase 7d item 4): nanoseconds in parser feed vs builder
    /// flush/append, printed at finish.
    pub(super) parse_ns: u64,
    pub(super) flush_ns: u64,
    /// Sub-timer inside `parse_ns`: time in `builder.push_row`
    /// (typed conversion + column pushes) vs frame splitting.
    pub(super) push_ns: u64,
    /// session zone resolved once per COPY statement (lazily
    /// on first timestamptz text field) for `push_row_fields`
    /// pre-parsing. A session zone cannot change mid-COPY (the
    /// session is busy streaming), so one resolution is exact.
    pub(super) zone: Option<crate::sql::tz::Zone>,
    /// number of timestamptz target columns (precomputed in
    /// `new`); ≥2 selects the error-context-preserving capture in
    /// `push_row_fields` without any per-row scan.
    pub(super) tstz_def_count: usize,
    /// decided ONCE per COPY statement: text-format COPY
    /// into a table with a timestamptz column needs the
    /// `push_row_fields` pre-parse; binary COPY fields arrive
    /// already typed (kind == target kind), so the loop is skipped
    /// wholesale instead of variant-matching every field per row.
    pub(super) preparse_tstz_text: bool,
    /// Session key of the RowExclusive table lock this COPY holds
    /// (#331 decision 1): a landing (non-staged) COPY takes the same
    /// RowExclusive lock an autocommit INSERT takes, so a concurrent
    /// ALTER's AccessExclusive waits for the COPY to commit/abort
    /// instead of meeting schema-less `.seg-*` staging mid-publish.
    /// `None` when staged in an explicit block (nothing lands on
    /// disk during streaming) or when the session already held the
    /// lock (`preexisting` — not ours to release).
    pub(super) copy_lock_sid: Option<u64>,
}

pub(super) fn data_err(msg: impl Into<String>) -> ErrorInfo {
    super::super::err_info("22P02", msg.into())
}

/// Protocol violation (PostgreSQL SQLSTATE 22P04): data arriving
/// after the COPY EOF marker, or a COPY binary header repeated
/// mid-stream. Before Phase 7d this was silently discarded, so a
/// client framing bug could lose almost a whole load behind a
/// success response (Bug #15).
pub(super) fn proto_err(msg: impl Into<String>) -> ErrorInfo {
    super::super::err_info("22P04", msg.into())
}

pub(super) fn after_eof_err() -> ErrorInfo {
    proto_err("received copy data after EOF marker")
}

pub(super) fn utf8_err() -> ErrorInfo {
    // PostgreSQL: 22021 (character_not_in_repertoire) for an invalid
    // byte sequence in COPY input.
    super::super::err_info("22021", "invalid UTF-8 in COPY data".to_string())
}

/// Structural COPY parse errors (field-count, header-line and
/// unterminated-quoted-field problems): PostgreSQL reports these
/// with SQLSTATE 22P04, not the 22P02 of a value conversion failure.
/// Verified against the PostgreSQL 18 oracle (missing/extra data,
/// header mismatch, unterminated CSV quoted field are all 22P04).
pub(super) fn copy_parse_err(msg: impl Into<String>) -> ErrorInfo {
    super::super::err_info("22P04", msg.into())
}

pub(super) fn nul_err() -> ErrorInfo {
    // PostgreSQL: 22021 for a NUL byte in COPY text data.
    super::super::err_info("22021", "invalid NUL byte in COPY data".to_string())
}

/// Hard bound on bytes buffered for one incomplete COPY row/field/header.
/// COPY data arrives in many small CopyData frames, so a client that
/// never terminates a row could otherwise grow parser state without
/// bound. 16 MiB matches the default `--max-message-bytes` ceiling.
pub(super) const MAX_INCOMPLETE_COPY_BYTES: usize = 16 * 1024 * 1024;

pub(super) fn copy_too_large_err(what: &str) -> ErrorInfo {
    data_err(format!(
        "COPY {what} exceeds the maximum incomplete row size ({MAX_INCOMPLETE_COPY_BYTES} bytes)"
    ))
}

/// `ESUYO_COPY_PROFILE=1` phase timers (see `CopyInState` fields).
/// Checked once; timing calls are skipped entirely when off so
/// the profiling fields cost nothing on the hot path.
fn copy_profile_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_COPY_PROFILE").is_some())
}

pub(crate) enum CopyParser {
    Text(TextParser),
    Csv(CsvParser),
    Binary(BinaryParser),
    /// Placeholder while the real parser is taken out for feeding.
    #[allow(dead_code)]
    Empty,
}

impl CopyInState {
    pub(crate) fn new(
        engine: Arc<crate::Engine>,
        spec: CopySpec,
        handle: Arc<TableHandle>,
        target_defs: Vec<ColumnDef>,
        builder: PartitionedColumns,
        chunk_rows: usize,
        cancel_token: Arc<crate::CancelToken>,
        stage_session: Option<u64>,
        stage_limit: Option<u64>,
        memory_limit: Option<u64>,
    ) -> Result<Self, crate::Error> {
        // Materialized views refuse COPY FROM (42809), like INSERT.
        if engine.matview_exists(&spec.table) {
            return Err(crate::Error::WrongObjectType(format!(
                "relation {:?} is a materialized view; COPY FROM is refused — use REFRESH MATERIALIZED VIEW {}",
                spec.table, spec.table
            )));
        }
        // Synchronous mode/role gate (design §3.4): a follower or
        // read-only engine fails here, before CopyInResponse.
        // `memory_limit` is the handler-resolved per-statement
        // query-memory limit (session SET folded over the server
        // flag); it bounds the COPY's retained UNIQUE key set
        // (MED-1) since the data path runs with no statement guard.
        // #331 decision 1: a landing COPY holds the table's
        // RowExclusive lock (the lock an autocommit INSERT takes)
        // for the whole stream, taken BEFORE the tx begins so no
        // window exists where staging lands without the fence. The
        // wait is bounded by the statement token / `lock_timeout`
        // (55P03) inside `acquire_current_lock`. Staged (explicit
        // block) COPYs land nothing during streaming and skip it,
        // exactly like in-block INSERTs. The pg callers enter the
        // wire session around `new` (#337), so `current_lock_key()`
        // is the real session key (lock_timeout honoured) and every
        // release path frees the same key.
        let copy_lock_sid = if stage_session.is_none() {
            let sid = crate::sql::locks::current_lock_key();
            match engine.acquire_current_lock(
                handle.name(),
                crate::sql::locks::LockMode::RowExclusive,
                crate::sql::locks::LockWait::Wait,
                Some(&cancel_token),
            ) {
                // `preexisting`: the session already held a lock on
                // this table — not ours to release at COPY end.
                Ok(crate::sql::locks::AcquireOutcome::Granted { preexisting: false }) => Some(sid),
                Ok(_) => None,
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let tx = match CopyTxState::new(&engine, &handle, memory_limit.or(stage_limit)) {
            Ok(tx) => tx,
            Err(e) => {
                if let Some(sid) = copy_lock_sid {
                    engine.lock_manager().release(sid, handle.name());
                }
                return Err(e);
            }
        };
        let parser = match spec.format {
            CopyFormat::Text => CopyParser::Text(TextParser {
                pending: Vec::new(),
                header_pending: spec.header,
                finished: false,
            }),
            CopyFormat::Csv => CopyParser::Csv(CsvParser {
                state: CsvState::StartField,
                field: Vec::with_capacity(32),
                pool: Vec::new(),
                field_quoted: false,
                row: Vec::new(),
                header_pending: spec.header,
                skip_lf: false,
                eol_style: None,
                cr_pending: false,
                finished: false,
            }),
            CopyFormat::Binary => CopyParser::Binary(BinaryParser {
                buffer: Vec::new(),
                header_parsed: false,
                finished: false,
                trailer_bytes: 0,
            }),
        };
        let tstz_def_count = target_defs.iter().filter(|d| d.is_timestamptz()).count();
        let preparse_tstz_text = spec.format != CopyFormat::Binary && tstz_def_count > 0;
        Ok(CopyInState {
            spec,
            handle,
            engine,
            tx: Some(tx),
            target_defs,
            builder,
            parser,
            committed_rows: 0,
            error: None,
            line_no: 0,
            cancel_token: Some(cancel_token),
            chunk_rows: chunk_rows.max(1) as u64,
            stage_session,
            stage_limit,
            staged_partitions: std::collections::BTreeMap::new(),
            staged_rows: 0,
            staged_bytes: 0,
            parse_ns: 0,
            flush_ns: 0,
            push_ns: 0,
            zone: None,
            tstz_def_count,
            preparse_tstz_text,
            copy_lock_sid,
        })
    }

    /// Abort the COPY transaction (idempotent; a no-op after a
    /// resolved commit). Runs on the caller's thread.
    pub(crate) fn abort_tx(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.abort(&self.engine, &self.handle);
        }
    }

    /// Release the RowExclusive table lock taken in `new` (#331),
    /// idempotent: finish (every path), Drop, and the `new` error
    /// path all funnel here via the taken session key.
    fn release_copy_lock(&mut self) {
        if let Some(sid) = self.copy_lock_sid.take() {
            self.engine.lock_manager().release(sid, self.handle.name());
        }
    }

    fn flush_builder(&mut self, engine: &crate::Engine) -> Result<(), ErrorInfo> {
        let started = copy_profile_enabled().then(std::time::Instant::now);
        let result = self.flush_builder_inner(engine);
        if let Some(s) = started {
            self.flush_ns += s.elapsed().as_nanos() as u64;
        }
        result
    }

    fn flush_builder_inner(&mut self, engine: &crate::Engine) -> Result<(), ErrorInfo> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let partitions = self.builder.take_partitions();
        if let Some(sid) = self.stage_session {
            // Explicit transaction block: accumulate into the
            // per-COPY temp buffer (merged into the session buffer
            // only at a successful CopyDone). Bounded by the same
            // query memory limit as the session buffer itself.
            let added_bytes: u64 = partitions
                .iter()
                .map(|(_, cols)| crate::sql::explicit_tx::estimate_columns_bytes(cols))
                .sum();
            let added_rows: u64 = partitions
                .iter()
                .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
                .sum();
            // The handler-resolved session limit when staging;
            // the engine query (guard thread-local / server flag)
            // only as a fallback for direct constructors.
            let limit = self
                .stage_limit
                .unwrap_or_else(|| engine.explicit_tx_limit());
            let projected = engine
                .explicit_tx_buffer_bytes(sid)
                .saturating_add(self.staged_bytes)
                .saturating_add(added_bytes);
            if limit > 0 && projected > limit {
                return Err(super::super::err_info(
                    "53200",
                    format!(
                        "staged COPY data needs {projected} bytes, exceeding \
                         the query memory limit of {limit} bytes; the COPY \
                         was discarded and nothing was staged"
                    ),
                ));
            }
            crate::sql::explicit_tx::merge_partitions(&mut self.staged_partitions, partitions);
            self.staged_rows += added_rows;
            self.staged_bytes += added_bytes;
            return Ok(());
        }
        // Land invisibly under the COPY transaction; `committed_rows`
        // only advances at the commit marker in `finish`.
        let tx = self.tx.as_mut().ok_or_else(|| {
            super::super::err_info("XX000", "COPY transaction missing (internal)".to_string())
        })?;
        match tx.land(
            engine,
            &self.handle,
            partitions,
            self.cancel_token.as_deref(),
        ) {
            Ok(_) => Ok(()),
            Err(e) => Err(super::super::map_engine_error(&e)),
        }
    }

    /// Feed one CopyData chunk. Errors are stashed in `self.error`
    /// (the handler swallows data until CopyDone, like PostgreSQL).
    pub(crate) fn feed(&mut self, engine: &crate::Engine, data: &[u8]) {
        if self.error.is_some() {
            return;
        }
        if let Some(token) = &self.cancel_token {
            if let Err(e) = token.check() {
                self.error = Some(super::super::map_engine_error(&e));
                return;
            }
        }
        let mut parser = std::mem::replace(
            &mut self.parser,
            CopyParser::Text(TextParser {
                pending: Vec::new(),
                header_pending: false,
                finished: true,
            }),
        );
        let started = copy_profile_enabled().then(std::time::Instant::now);
        let result = match &mut parser {
            CopyParser::Text(p) => p.feed(data, self),
            CopyParser::Csv(p) => p.feed(data, self),
            CopyParser::Binary(p) => p.feed(data, self),
            CopyParser::Empty => Ok(()),
        };
        self.parser = parser;
        if let Some(s) = started {
            self.parse_ns += s.elapsed().as_nanos() as u64;
        }
        if let Err(e) = result {
            self.error = Some(e);
            return;
        }
        if self.builder.total_rows() >= self.chunk_rows {
            if let Err(e) = self.flush_builder(engine) {
                self.error = Some(e);
            }
        }
    }

    /// Finalize at CopyDone: flush parser tail + remaining builder.
    /// Returns total committed rows; `self.error` takes precedence.
    pub(crate) fn finish(&mut self, engine: &crate::Engine) -> u64 {
        if self.error.is_none() {
            if let Some(token) = &self.cancel_token {
                if let Err(e) = token.check() {
                    self.error = Some(super::super::map_engine_error(&e));
                }
            }
        }
        if self.error.is_none() {
            let mut parser = std::mem::replace(
                &mut self.parser,
                CopyParser::Text(TextParser {
                    pending: Vec::new(),
                    header_pending: false,
                    finished: true,
                }),
            );
            let result = match &mut parser {
                CopyParser::Text(p) => p.finish(self),
                CopyParser::Csv(p) => p.finish(self),
                CopyParser::Binary(p) => p.finish(self),
                CopyParser::Empty => Ok(()),
            };
            self.parser = parser;
            if let Err(e) = result {
                self.error = Some(e);
            }
        }
        if self.error.is_none() {
            // Land the final chunk, then publish everything at the
            // single commit marker (atomic COPY, design §3). A
            // land failure aborts below; a commit failure after the
            // marker is durable is outcome-unknown (the substrate
            // resolves it, never an abort past the marker).
            if let Err(e) = self.flush_builder(engine) {
                self.error = Some(e);
            }
        }
        if self.error.is_none() && self.stage_session.is_some() {
            // Successful COPY inside an explicit block: merge the
            // temp buffer into the session's staged buffer. The
            // COPY frontend transaction never began (nothing was
            // landed); abort_tx only unregisters it.
            let sid = self.stage_session.expect("checked above");
            let partitions: Vec<(Date, Vec<ColumnData>)> =
                std::mem::take(&mut self.staged_partitions)
                    .into_iter()
                    .collect();
            let table = self.spec.table.clone();
            // Statement-time NOT NULL / CHECK validation (constraints4):
            // PostgreSQL rejects a violating COPY row at the COPY
            // statement, not only at COMMIT. The authoritative
            // re-check at commit apply stays as the final guard.
            // (UNIQUE/PK-against-committed is checked by
            // `explicit_tx_stage_with_limit`; keyed tables refuse
            // COPY outright before this point.)
            let dict = engine.symbol_snapshot();
            let validation = crate::sql::constraints::validate_partitions(
                engine,
                &self.handle,
                &partitions,
                &dict,
                crate::sql::exec::wall_now_ns(),
            );
            match validation.and_then(|_| {
                engine.explicit_tx_stage_with_limit(sid, &table, partitions, self.stage_limit)
            }) {
                Ok(_) => {
                    self.committed_rows = self.staged_rows;
                }
                Err(e) => {
                    self.error = Some(super::super::map_engine_error(&e));
                }
            }
            self.abort_tx();
        } else if self.error.is_none() {
            let commit_result = match &mut self.tx {
                Some(tx) => {
                    let r = tx.commit(engine, &self.handle, self.cancel_token.as_deref());
                    let rows = tx.landed_rows();
                    let resolved = tx.is_resolved();
                    (r, rows, resolved)
                }
                None => (
                    Err(crate::Error::Repl(
                        "COPY transaction missing (internal)".into(),
                    )),
                    0,
                    true,
                ),
            };
            match commit_result {
                (Ok(()), rows, _) => {
                    self.committed_rows = rows;
                }
                (Err(e), _, resolved) => {
                    self.error = Some(super::super::map_engine_error(&e));
                    if !resolved {
                        self.abort_tx();
                    }
                }
            }
        } else {
            // Any parse/cancel/land failure discards the whole load.
            self.abort_tx();
        }
        if copy_profile_enabled() {
            crate::log_line!(
                "[copy-profile] format={:?} rows={} parse_ms={:.1} push_ms={:.1} flush_ms={:.1}",
                self.spec.format,
                self.committed_rows,
                self.parse_ns as f64 / 1e6,
                self.push_ns as f64 / 1e6,
                self.flush_ns as f64 / 1e6,
            );
        }
        // Every finish path (commit, abort, parse/cancel failure)
        // ends the COPY's hold on the table: a waiting ALTER's
        // AccessExclusive acquisition proceeds from here (#331).
        self.release_copy_lock();
        self.committed_rows
    }
}

/// A COPY state dropped without `finish` (client disconnect,
/// session teardown, a failed feed task) must not leave an open
/// transaction behind: abort it so its landed rows are discarded
/// and its append tokens/watermark block are released. A resolved
/// (committed/aborted) transaction is a no-op here.
impl Drop for CopyInState {
    fn drop(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.abort_on_drop(&self.engine, &self.handle);
        }
        self.release_copy_lock();
    }
}

/// Validate a `HEADER match` line against the target columns,
/// mirroring PostgreSQL (`NextCopyFromRawFields`): the field count
/// must equal the number of target columns and each field must be
/// exactly that column's name, in order. `None` marks a field that
/// matched the NULL string.
pub(super) fn check_header_fields(
    state: &CopyInState,
    fields: &[Option<String>],
) -> Result<(), ErrorInfo> {
    if fields.len() != state.target_defs.len() {
        return Err(copy_parse_err(format!(
            "wrong number of fields in header line: got {}, expected {}",
            fields.len(),
            state.target_defs.len()
        )));
    }
    for (i, (field, def)) in fields.iter().zip(state.target_defs.iter()).enumerate() {
        match field {
            None => {
                return Err(copy_parse_err(format!(
                    "column name mismatch in header line field {}: got null value (\"{}\"), expected \"{}\"",
                    i + 1,
                    state.spec.null_str,
                    def.name
                )));
            }
            Some(name) if name != &def.name => {
                return Err(copy_parse_err(format!(
                    "column name mismatch in header line field {}: got {:?}, expected {:?}",
                    i + 1,
                    name,
                    def.name
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Attach the COPY input location (and column, when known) to a data
/// error. PostgreSQL reports these with the physical line/column so a
/// single bad row in a million-row file can be found; previously COPY
/// reported only the bare conversion error at CopyDone.
pub(super) fn located_copy_err(
    state: &CopyInState,
    e: &ErrorInfo,
    column: Option<&str>,
    line_content: Option<&str>,
) -> ErrorInfo {
    let where_ = if state.spec.format == CopyFormat::Binary {
        "row"
    } else {
        "line"
    };
    let message = match column {
        Some(name) => format!("{where_} {}: column {name:?}: {}", state.line_no, e.message),
        None => format!("{where_} {}: {}", state.line_no, e.message),
    };
    let mut out = super::super::err_info(&e.code, message);
    out.severity = e.severity.clone();
    if let Some(name) = column {
        out.column = Some(name.to_string());
    }
    // PostgreSQL attaches the offending input line as CONTEXT
    // (`COPY t, line 1, column ts: "3<TAB>2026-... "`). Without it a
    // field-count error on text-format bytes sent to a CSV COPY
    // reads as "missing data for column ts" with no hint that the
    // row is tab-delimited (durability-audit incidental finding):
    // the line content makes the actual format mismatch obvious.
    let mut context = format!("COPY {}, {where_} {}", state.spec.table, state.line_no);
    if let Some(name) = column {
        context.push_str(&format!(", column {name}"));
    }
    if let Some(line) = line_content {
        context.push_str(&format!(": \"{line}\""));
    }
    out.where_context = Some(context);
    out
}

/// Re-join parsed fields with the COPY delimiter for error CONTEXT
/// (see [`located_copy_err`]); bounded so a huge field cannot make
/// the error message unbounded.
fn copy_line_context(state: &CopyInState, fields: &[RawScalar<'_>]) -> String {
    const MAX_CONTEXT: usize = 512;
    let delim = state.spec.delimiter.chars().next().unwrap_or('\t');
    let mut joined = String::new();
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            joined.push(delim);
        }
        match field {
            RawScalar::Null | RawScalar::Default => joined.push_str(&state.spec.null_str),
            RawScalar::Text(s) => joined.push_str(s),
            RawScalar::OwnedText(s) => joined.push_str(s),
            other => joined.push_str(&format!("{other:?}")),
        }
        if joined.len() > MAX_CONTEXT {
            joined.truncate(MAX_CONTEXT);
            joined.push('…');
            break;
        }
    }
    joined
}

pub(super) fn push_row_fields(
    state: &mut CopyInState,
    fields: &mut [RawScalar<'_>],
) -> Result<(), ErrorInfo> {
    if fields.len() > state.target_defs.len() {
        // PostgreSQL reports extra data as soon as the field count
        // exceeds the target count, before converting any field.
        let line = copy_line_context(state, fields);
        return Err(located_copy_err(
            state,
            &copy_parse_err("extra data after last expected column"),
            None,
            Some(&line),
        ));
    }
    if fields.len() != state.target_defs.len() {
        // PostgreSQL converts the supplied fields first (in COPY
        // order) and only then reports a short/long row: a
        // tab-delimited line sent under FORMAT csv therefore fails
        // converting its single field to the first column's type,
        // not with "missing data". Probe-convert the supplied
        // fields (throwaway columns; failure path only, never the
        // hot path) and report the first conversion failure.
        let line = copy_line_context(state, fields);
        let supplied = fields.len().min(state.target_defs.len());
        for i in 0..supplied {
            let def = &state.target_defs[i];
            if def.is_timestamptz() {
                let text: Option<&str> = match &fields[i] {
                    RawScalar::Text(t) => Some(t),
                    RawScalar::OwnedText(t) => Some(t.as_str()),
                    _ => None,
                };
                if let Some(text) = text {
                    let zone = state
                        .zone
                        .get_or_insert_with(crate::sql::tz::current_zone)
                        .clone();
                    if let Err(e) = crate::sql::value::parse_timestamptz_ns(text, zone) {
                        let mapped = super::super::map_engine_error(&e);
                        return Err(located_copy_err(
                            state,
                            &mapped,
                            Some(def.name.as_str()),
                            Some(&line),
                        ));
                    }
                    continue;
                }
            }
            let mut probe = crate::sql::exec::empty_column_for_def(def);
            if let Err(e) = crate::sql::exec::push_typed(&mut probe, def, &fields[i]) {
                let mapped = super::super::map_engine_error(&e);
                return Err(located_copy_err(
                    state,
                    &mapped,
                    Some(def.name.as_str()),
                    Some(&line),
                ));
            }
        }
        let (msg, column) = if fields.len() < state.target_defs.len() {
            let idx = fields.len();
            let name = state.target_defs.get(idx).map_or("?", |d| d.name.as_str());
            (
                format!("missing data for column {name:?}"),
                Some(name.to_string()),
            )
        } else {
            ("extra data after last expected column".to_string(), None)
        };
        return Err(located_copy_err(
            state,
            &copy_parse_err(msg),
            column.as_deref(),
            Some(&line),
        ));
    }
    // (COPY lazy zone + single parse): timestamptz text fields
    // are parsed ONCE here with the session zone resolved once per
    // COPY statement, replaced IN PLACE by typed `TimestampTz`
    // scalars (no per-row allocation, no per-row scan: the variant
    // match rejects binary COPY's already-typed fields at once).
    // Previously each such field was parsed twice per row
    // (partition_date for the designated column, then push_typed),
    // each time re-fetching `current_zone()`. Stored ns is
    // identical: same parser, same text, and the zone cannot
    // change mid-COPY. For tables with ≥2 timestamptz columns the
    // error line context is captured just before the first
    // replacement, so a later field's parse failure still reports
    // the original line byte-identically (with ≤1 timestamptz
    // column the failing field is replaced only after its own
    // parse succeeds, so its context is likewise untouched).
    if state.preparse_tstz_text {
        let mut err_line: Option<String> = None;
        for i in 0..fields.len() {
            let text: &str = match &fields[i] {
                RawScalar::Text(t) => t,
                RawScalar::OwnedText(t) => t.as_str(),
                _ => continue,
            };
            if !state.target_defs[i].is_timestamptz() {
                continue;
            }
            let zone = state
                .zone
                .get_or_insert_with(crate::sql::tz::current_zone)
                .clone();
            match crate::sql::value::parse_timestamptz_ns(text, zone) {
                Ok(ns) => {
                    if state.tstz_def_count >= 2 && err_line.is_none() {
                        err_line = Some(copy_line_context(state, fields));
                    }
                    fields[i] = RawScalar::TimestampTz(ns);
                }
                Err(e) => {
                    let mapped = super::super::map_engine_error(&e);
                    let line = match err_line {
                        Some(l) => l,
                        None => copy_line_context(state, fields),
                    };
                    return Err(located_copy_err(
                        state,
                        &mapped,
                        Some(state.target_defs[i].name.as_str()),
                        Some(&line),
                    ));
                }
            }
        }
    }
    let started = copy_profile_enabled().then(std::time::Instant::now);
    let result = state.builder.push_row(fields);
    if let Some(s) = started {
        state.push_ns += s.elapsed().as_nanos() as u64;
    }
    result.map_err(|e| {
        // Find the offending field by replaying the conversion on a
        // throwaway buffer, in COPY field order. This runs only
        // after a failure, never on the successful hot path. When a
        // field conversion fails, its error (message and column)
        // wins over the builder's: the builder converts in its own
        // internal order (designated-timestamp extraction first),
        // PostgreSQL converts in field order, first failure first.
        // Non-conversion builder errors (constraints, closed
        // partitions) find no failing field and keep their message.
        let mut replay: Option<(String, ErrorInfo)> = None;
        for (def, field) in state.target_defs.iter().zip(fields.iter()) {
            let mut probe = crate::sql::exec::empty_column_for_def(def);
            if let Err(pe) = crate::sql::exec::push_typed(&mut probe, def, field) {
                replay = Some((def.name.clone(), super::super::map_engine_error(&pe)));
                break;
            }
        }
        let (column, mapped) = match replay {
            Some((name, mapped)) => (Some(name), mapped),
            None => (None, super::super::map_engine_error(&e)),
        };
        let line = copy_line_context(state, fields);
        located_copy_err(state, &mapped, column.as_deref(), Some(&line))
    })
}
