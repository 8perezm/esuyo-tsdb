use super::*;

/// Fault-inject sync counter (#244b): failed opportunistic
/// AUTO_REFRESH attempts. Wire/integration tests poll this to know
/// a failed attempt (and its backoff) actually happened, instead
/// of sleeping out the refresh interval.
#[cfg(any(test, feature = "fault-inject"))]
static MATVIEW_AUTO_REFRESH_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Number of failed AUTO_REFRESH attempts so far (fault-inject
/// builds only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn matview_auto_refresh_failure_count() -> u64 {
    MATVIEW_AUTO_REFRESH_FAILURES.load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether `sql` is an `INSERT ... SELECT` shape (including the
/// `WITH ... INSERT ... SELECT` form): the stale-handle retry in
/// `execute_with_stats_token` must not re-resolve such a statement
/// against a replacement table after racing DDL — the retry would
/// silently retarget rows computed from the old generation's
/// source snapshot (or fail with a type error against the new
/// schema). The caller receives the retryable `SchemaChanged`
/// error instead and decides consciously. A false positive (the
/// word SELECT inside a string literal of a VALUES insert) only
/// forfeits the transparent retry, never correctness.
fn is_insert_select_statement(sql: &str, kind: crate::ops::StatementKind) -> bool {
    use crate::ops::StatementKind;
    matches!(kind, StatementKind::Insert | StatementKind::With)
        && super::engine_dispatch::contains_ascii_ci(sql, "SELECT")
}

impl Engine {
    /// Parse and execute exactly one SQL statement.
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        Ok(self.execute_with_stats(sql)?.0)
    }

    /// Like [`Engine::execute`], but with an explicit session id for the
    /// session-local `currval` of design §10.6. pgwire gives each
    /// connection its own id; embedded callers without a session concept
    /// use [`sequences::DEFAULT_SESSION_ID`] via `execute` (all such calls
    /// then share one currval namespace, which is documented in the user
    /// guide). The guard is restored even when the statement fails.
    ///
    /// Session GUC lifetime (#195): `session_id` is pinned live for
    /// the duration of this call; between calls its `set_config`
    /// state is retained but evictable once more than the store cap
    /// (4096) other unpinned sessions intervene. Callers that hold a
    /// session open across many interleaved sessions pin it with
    /// [`Engine::register_guc_session`] and release it with
    /// [`Engine::unregister_guc_session`]; wire connections are pinned
    /// automatically at login until disconnect.
    pub fn execute_in_session(&self, sql: &str, session_id: u64) -> Result<QueryResult> {
        // RAII pin (#201): the guard unpins on every exit, including
        // unwind from a panic inside `execute`.
        let _pin = self.session_guc_pin_guard(session_id);
        let _session = sequences::enter_session(session_id);
        self.execute(sql)
    }

    /// Execute `sql` as a registered role session (`user` becomes the
    /// session identity for `session_id`); used by the wire frontend,
    /// the gateway tests, and embedded multi-user callers. Privilege
    /// enforcement applies exactly as for a wire login as `user`.
    /// Re-registering with the *same* user preserves a prior
    /// `SET ROLE` on this session (as a real connection would);
    /// a different `user` starts a fresh session identity.
    ///
    /// Pin lifetime (#201 audit): the pin taken by
    /// `register_role_session` on first registration is for the
    /// registration's lifetime (released by `clear_role_session`),
    /// not per call, so a panicking statement leaves exactly that
    /// one registration pin — no extra per-call pin exists to leak.
    pub fn execute_as_user(&self, sql: &str, session_id: u64, user: &str) -> Result<QueryResult> {
        if self.role_session_user(session_id).as_deref() != Some(user) {
            self.register_role_session(session_id, user);
        }
        let _session = sequences::enter_session(session_id);
        self.execute(sql)
    }

    /// Like [`Engine::execute_with_cancel`], with a session id for `currval`.
    pub fn execute_with_cancel_in_session(
        &self,
        sql: &str,
        token: Arc<CancelToken>,
        session_id: u64,
    ) -> Result<QueryResult> {
        // Same #195 pinning/lifetime as `execute_in_session`, and the
        // same RAII pin (#201) so a panic also unpins here.
        let _pin = self.session_guc_pin_guard(session_id);
        let _session = sequences::enter_session(session_id);
        self.execute_with_cancel(sql, token)
    }

    /// Like [`Engine::execute`], also returning per-query execution
    /// statistics (partitions scanned after pruning, rows scanned,
    /// columns opened). Every call is recorded in the metrics
    /// registry by statement kind (first keyword), result and
    /// latency; `INSERT` rows count as rows ingested.
    pub fn execute_with_stats(&self, sql: &str) -> Result<(QueryResult, ExecStats)> {
        self.execute_with_stats_token(sql, None)
    }

    /// Execute one statement cooperatively cancellable via `token`:
    /// the executor checks the token per partition / per chunk (never
    /// per row) and aborts with [`Error::Cancelled`] — freeing the
    /// calling thread within one chunk of the cancel — instead of
    /// running to completion. A write cancelled *before* it is
    /// logged/proposed applies nothing; once past that point it is
    /// not cancellable and completes (see <https://tsdb.esuyo.com/docs/write/transactions/>).
    pub fn execute_with_cancel(&self, sql: &str, token: Arc<CancelToken>) -> Result<QueryResult> {
        Ok(self.execute_with_stats_token(sql, Some(token))?.0)
    }

    pub(crate) fn execute_with_stats_token(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        // Test/fault-inject only (#201): panic at entry, before any
        // statement-entry TLS is installed, to prove outer RAII guards
        // (the one-shot session pin) run on unwind.
        #[cfg(any(test, feature = "fault-inject"))]
        if consume_statement_panic_once() {
            panic!("injected statement panic (#201 test hook)");
        }
        let started = std::time::Instant::now();
        let kind = crate::ops::StatementKind::from_sql(sql);
        // A concurrent ALTER/RENAME (notably a Raft follower applying a
        // schema record) can retire the table handle this statement looked
        // up between lookup and use. The executor fails with a typed,
        // pre-write `SchemaChanged`; re-running the statement re-resolves
        // the handle from the catalog, just as PostgreSQL invalidates and
        // re-plans a cached plan after a schema change. Without this, a
        // real client racing an ALTER sees a spurious 40001 (the pgwire
        // layer retries too, but embedded/engine callers do not). The
        // bound keeps continuous schema churn finite; explicit
        // transactions are excluded because staged rows are bound to the
        // handle they were staged against and cannot be replayed.
        const SCHEMA_CHANGED_RESOLVE_RETRIES: u32 = 8;
        let mut attempt = 0u32;
        let outcome = loop {
            attempt += 1;
            match self.execute_with_stats_inner(sql, token.clone()) {
                // ONLY the catalog stale-handle failure is a plan-cache
                // miss: the handle was retired before this statement used
                // it, so no work was done and re-resolving is safe. Every
                // other `SchemaChanged` (ALTER/SEAL racing a DELETE scan,
                // commit-time layout changes) is a real abort the caller
                // must see — retrying it would commit against the wrong
                // generation and break the race contracts.
                Err(Error::SchemaChanged(ref msg))
                    if msg.contains("(stale handle)")
                        && attempt <= SCHEMA_CHANGED_RESOLVE_RETRIES
                        && !is_insert_select_statement(sql, kind)
                        && !self.explicit_tx_is_active_current() =>
                {
                    std::thread::yield_now();
                    continue;
                }
                other => break other,
            }
        };
        match outcome {
            Ok(v) => {
                // Library-mode durability (see `EngineOptions::
                // sync_on_commit`): a disk engine with no WAL
                // attached fsyncs before acking a write, so the
                // ack means the rows survive power loss.
                // Replicated engines skip this entirely — their
                // acks ride the WAL sync. Inside an explicit
                // block the staged rows are not on disk yet; the
                // sync happens at its COMMIT (kind == Commit,
                // evaluated after the block has ended).
                if self.options.sync_on_commit
                    && self.options.replication.is_none()
                    && self.is_on_disk()
                    && !self.is_read_only()
                    && (kind.is_write()
                        || matches!(
                            kind,
                            crate::ops::StatementKind::Commit | crate::ops::StatementKind::Other
                        ))
                    && (kind == crate::ops::StatementKind::Commit
                        || !self.explicit_tx_is_active_current())
                {
                    if let Err(e) = self.sync() {
                        self.metrics
                            .record_statement(kind, true, started.elapsed(), 0);
                        return Err(e);
                    }
                }
                let rows = match &v.0 {
                    QueryResult::Command { tag, rows_affected } if tag == "INSERT" => {
                        *rows_affected
                    }
                    _ => 0,
                };
                self.metrics
                    .record_statement(kind, false, started.elapsed(), rows);
                Ok(v)
            }
            Err(e) => {
                self.metrics
                    .record_statement(kind, true, started.elapsed(), 0);
                Err(e)
            }
        }
    }

    /// Opportunistic AUTO_REFRESH: at statement entry, refresh any
    /// matview whose interval elapsed since its last successful
    /// refresh. No background thread (an `Arc<Engine>`-owning thread
    /// would fight the engine lifecycle); the guard flag stops
    /// recursion and concurrent statements from double-refreshing.
    /// Best-effort: failures are logged and backed off per view, never
    /// fail the caller's statement. Skipped inside explicit transaction
    /// blocks and on read-only/replica roles.
    pub(crate) fn maybe_matview_auto_refresh(&self, sql: &str) {
        if self.explicit_tx_is_active_current() {
            return;
        }
        if let Some(state) = self.replication() {
            if !state.is_write_allowed() {
                return;
            }
        }
        // #238: allocation-free case-insensitive substring test;
        // identical matching (including inside literals) to the old
        // whole-text uppercase copy.
        if super::engine_dispatch::contains_ascii_ci(sql, "REFRESH")
            || super::engine_dispatch::contains_ascii_ci(sql, "MATERIALIZED")
        {
            return;
        }
        let now = matview::now_ms();
        let backoff = self
            .matview_auto_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let due: Vec<String> = self
            .all_matview_defs()
            .into_iter()
            .filter(|d| {
                let interval_due = d
                    .auto_refresh_secs
                    .map(|s| {
                        s > 0 && now >= d.last_refresh_ms.saturating_add(s.saturating_mul(1000))
                    })
                    .unwrap_or(false);
                if !interval_due {
                    return false;
                }
                let key = d.name.to_ascii_lowercase();
                !backoff.get(&key).is_some_and(|&next| now < next)
            })
            .map(|d| d.name)
            .collect();
        drop(backoff);
        if due.is_empty() {
            return;
        }
        if self
            .matview_auto_running
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        for name in &due {
            let escaped = name.replace('"', "\"\"");
            match self.execute(&format!("REFRESH MATERIALIZED VIEW \"{escaped}\"")) {
                Ok(_) => {
                    self.clear_matview_auto_backoff(name);
                }
                Err(e) => {
                    #[cfg(any(test, feature = "fault-inject"))]
                    MATVIEW_AUTO_REFRESH_FAILURES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    crate::log_line!(
                        "warning: AUTO_REFRESH of materialized view {name:?} failed: {e}"
                    );
                    let retry_at =
                        matview::now_ms().saturating_add(matview::AUTO_REFRESH_FAILURE_BACKOFF_MS);
                    self.matview_auto_backoff
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(name.to_ascii_lowercase(), retry_at);
                }
            }
        }
        self.matview_auto_running
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Clear the AUTO_REFRESH failure backoff for `name` (successful
    /// refresh or explicit REFRESH resets the retry clock).
    pub(crate) fn clear_matview_auto_backoff(&self, name: &str) {
        self.matview_auto_backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&name.to_ascii_lowercase());
    }

    fn execute_with_stats_inner(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        let prev_identity = self.begin_statement_identity()?;
        let (prev_guc, op_ceiling) = self.enter_statement_guc();
        let outcome = self.execute_with_stats_inner_impl(sql, token);
        Self::leave_statement_guc(prev_guc, op_ceiling);
        roles::clear_identity_snapshot(prev_identity);
        outcome
    }

    fn execute_with_stats_inner_impl(
        &self,
        sql: &str,
        token: Option<Arc<CancelToken>>,
    ) -> Result<(QueryResult, ExecStats)> {
        cancel::check_token(token.as_deref())?;
        #[cfg(any(test, feature = "fault-inject"))]
        if consume_stale_handle_once() {
            return Err(Error::SchemaChanged(
                "table \"t\" schema changed (stale handle); retry the statement".to_string(),
            ));
        }
        self.maybe_matview_auto_refresh(sql);
        if crate::ops::StatementKind::from_sql(sql).is_write()
            || super::engine_dispatch::strip_prefix_ci(sql.trim_start(), "refresh").is_some()
        {
            self.check_writes_allowed()?;
        }
        if let Some(r) = self.try_tz_statement(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_repl_show(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_tier_statement(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_lock_table(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_verify_table(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_wait_for_seq_text(sql, token.as_deref())? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_pg_get_serial_sequence(sql)? {
            return Ok((r, ExecStats::default()));
        }
        if let Some(r) = self.try_role_statement(sql, token.as_deref()) {
            return Ok((r?, ExecStats::default()));
        }
        // Phase 7b fast INSERT: literal VALUES templates bypass
        // sqlparser/planner and append straight into typed columns.
        // Shapes outside the template grammar fall back below. Inside
        // an explicit transaction block the fast path is skipped
        // entirely: the statement must stage, not append
        // (the transactions design notes). Autocommit pays one relaxed atomic load.
        let fast_insert = if self.explicit_tx_is_active_current() {
            None
        } else {
            exec::try_fast_insert(self, sql, &[], &[], token.as_deref())
        };
        if let Some(res) = fast_insert {
            let rows = res?;
            return Ok((
                QueryResult::Command {
                    tag: "INSERT".to_string(),
                    rows_affected: rows,
                },
                ExecStats::default(),
            ));
        }
        let (mut stmt, extras) = self.parse_one(sql)?;
        let overlay = pg_compat::maybe_refresh(self, sql)?;
        pg_compat::rewrite_statement_maybe(self, &mut stmt, sql)?;
        // N4b: evaluate sequence functions against the leader allocator and
        // the session's currval, replacing them with integer literals before
        // the planner sees them. This must happen after the read-only fast
        // paths above so a `SELECT nextval(...)` on a follower is refused.
        let touched = seq_functions::rewrite(self, &mut stmt, sequences::current_session_id())?;
        let (result, stats) = self.execute_parsed(&stmt, extras, token, overlay)?;
        if touched {
            // A SELECT has no INSERT commit path to drain pending sequence
            // operations into the WAL; do it here, under the write lock.
            seq_functions::flush_pending(self)?;
        }
        Ok((result, stats))
    }

    /// `LOCK TABLE ... [IN <mode> MODE] [NOWAIT]`: accepted as a
    /// no-op (this engine has no lock-conflict semantics to honor;
    /// pg_dump issues ACCESS SHARE locks before reading table data,
    /// and refusing the statement would abort the dump). For a
    /// registered wire identity the PostgreSQL prerequisites apply:
    /// inside a transaction block or `25P01`, plus the per-mode
    /// table privilege and schema USAGE. The unregistered embedded
    /// path keeps the historical no-op acknowledgement.
    fn try_lock_table(&self, sql: &str) -> Result<Option<QueryResult>> {
        // #238: slice the original text and compare keywords
        // case-insensitively instead of lowercasing the whole
        // statement. Only the mode and table-name pieces (already
        // materialised as owned strings below) are lowercased,
        // exactly as the old whole-text version produced them.
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let Some(rest) = super::engine_dispatch::strip_prefix_ci(trimmed, "lock") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let rest = rest.trim();
        let rest = super::engine_dispatch::strip_prefix_ci(rest, "table")
            .unwrap_or(rest)
            .trim_start();
        if rest.is_empty() {
            return Ok(None);
        }
        let (tables_part, mode) = match super::engine_dispatch::find_ascii_ci(rest, " in ") {
            Some(i) => {
                let mut m = rest[i + 4..].trim();
                // Mirror `trim_end_matches("nowait")` exactly:
                // repeated suffix removal with no trim in between.
                while let Some(stripped) = super::engine_dispatch::strip_suffix_ci(m, "nowait") {
                    m = stripped;
                }
                let mut m = m.trim();
                if let Some(stripped) = super::engine_dispatch::strip_suffix_ci(m, " mode") {
                    m = stripped.trim();
                }
                (
                    &rest[..i],
                    if m.is_empty() {
                        "ACCESS EXCLUSIVE".to_string()
                    } else {
                        m.to_ascii_lowercase()
                            .split_whitespace()
                            .collect::<Vec<_>>()
                            .join(" ")
                    },
                )
            }
            None => (rest, "ACCESS EXCLUSIVE".to_string()),
        };
        let tables: Vec<String> = tables_part
            .split(',')
            .map(|t| {
                let t = t.trim().trim_matches('"').trim_end_matches(';').trim();
                t.rsplit('.')
                    .next()
                    .unwrap_or(t)
                    .trim_matches('"')
                    .to_ascii_lowercase()
            })
            .filter(|t| !t.is_empty())
            .collect();
        if let Some(ident) = roles::identity_snapshot() {
            if ident.registered {
                if !self.explicit_tx_is_active_current() {
                    return Err(Error::NoActiveTransaction(
                        "LOCK TABLE can only be used in transaction blocks".to_string(),
                    ));
                }
                if self.enforcement_active(&ident) {
                    let sid = sequences::current_session_id();
                    self.check_lock_table_privileges(sid, &tables, &mode)?;
                }
            }
        }
        Ok(Some(QueryResult::Command {
            tag: "LOCK TABLE".to_string(),
            rows_affected: 0,
        }))
    }

    /// `SHOW esuyo_applied_seq|esuyo_last_write_seq|esuyo_status|...`
    /// at the engine level (the PG server handles SHOW itself too).
    fn try_repl_show(&self, sql: &str) -> Result<Option<QueryResult>> {
        // #238: slice the original text and compare keywords
        // case-insensitively instead of lowercasing the whole
        // statement. The canonical (lowercase) names below are
        // what the old whole-text version compared and returned.
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let Some(rest) = super::engine_dispatch::strip_prefix_ci(trimmed, "show") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let raw_name = rest.trim().trim_matches('"');
        const NAMES: [&str; 6] = [
            "esuyo_applied_seq",
            "esuyo_last_write_seq",
            "esuyo_status",
            "esuyo_role",
            "esuyo_term",
            "esuyo_replication",
        ];
        let Some(&name) = NAMES.iter().find(|k| raw_name.eq_ignore_ascii_case(k)) else {
            return Ok(None);
        };
        let value = match self.replication() {
            Some(s) => match name {
                "esuyo_applied_seq" => s.applied_seq().to_string(),
                "esuyo_last_write_seq" => s.last_write_seq().to_string(),
                "esuyo_role" => s.role().as_str().to_string(),
                "esuyo_term" => s.term().to_string(),
                _ => s.status_text(),
            },
            None => {
                // Standalone (no replication state attached) on a
                // disk tree: report the position recorded in the
                // tree's `.repl_state` (a restored online/incremental
                // backup seeds applied/synced/last-write there)
                // instead of a hard-coded 0, so a restored tree does
                // not misreport itself as being at seq 0. Absent or
                // unparsable file keeps the historical 0.
                let seeded = self
                    .root()
                    .and_then(|r| std::fs::read_to_string(r.join(".repl_state")).ok());
                let get_num = |key: &str| -> String {
                    seeded
                        .as_deref()
                        .and_then(|t| t.lines().find_map(|l| l.strip_prefix(&format!("{key}="))))
                        .map(|v| v.trim().to_string())
                        .filter(|v| v.parse::<u64>().is_ok())
                        .unwrap_or_else(|| "0".to_string())
                };
                match name {
                    "esuyo_applied_seq" => get_num("applied_seq"),
                    "esuyo_last_write_seq" => get_num("last_write_seq"),
                    "esuyo_term" => get_num("term"),
                    "esuyo_role" => "standalone".to_string(),
                    _ => "role=standalone".to_string(),
                }
            }
        };
        let rs = ResultSet::from_rows(
            vec![name.to_string()],
            &[SqlType::Text],
            vec![vec![Value::Text(value)]],
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }
}
