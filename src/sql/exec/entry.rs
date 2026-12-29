use super::*;

// Committed-publish marker (#382 fence follow-up): set by the
// DELETE/UPDATE commit paths on this thread once their marker is
// durable (standalone journal) or their record has applied
// (replicated), cleared at statement start by `execute_plan`.
// The touch epilogue below converts an Ok into a retryable
// SchemaChanged when a racing TRUNCATE/ALTER/DROP invalidated the
// writer's handle — correct for a statement that never committed,
// wrong for one whose marker is durable: retrying would re-run a
// committed statement, and the DDL is serial-after it. The DDL
// publishes are fenced on `seal_publish_guard` (TRUNCATE bump,
// ALTER publish, DROP removal), so an invalidation landing while
// this flag is set is always serial-after the commit point.
thread_local! {
    static STATEMENT_COMMITTED_PUBLISH: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Record that this thread's current statement committed past its
/// point of no return (durable marker / applied record).
pub(crate) fn note_statement_committed_publish() {
    STATEMENT_COMMITTED_PUBLISH.with(|c| c.set(true));
}

fn take_statement_committed_publish() -> bool {
    STATEMENT_COMMITTED_PUBLISH.with(|c| c.take())
}

// ---------------------------------------------------------------------------
// DDL / INSERT execution
// ---------------------------------------------------------------------------

/// Execute a planned statement that is not a `SELECT`.
pub fn execute_plan<'a>(
    engine: &crate::Engine,
    plan: &'a LogicalPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    // Cancellation point for CREATE/DROP/SEAL/INSERT: checked before
    // any logging or apply below, so a cancelled write applies
    // nothing. Once a write is logged/proposed (see
    // `append_partitioned`) it is past the point of cancellation.
    stats.check_cancel()?;
    // Per-statement committed-publish marker (see decl): reset here
    // so a commit by an inner call of THIS statement is the only
    // thing that can set it before the touch epilogue reads it.
    let _ = take_statement_committed_publish();
    // Replication: replica/fenced nodes reject writes outright (25006 at
    // the PG layer); leader/standalone-with-WAL nodes log before apply.
    if let Some(state) = engine.replication() {
        let is_write = matches!(
            plan,
            LogicalPlan::Create { .. }
                | LogicalPlan::CreateTableAs { .. }
                | LogicalPlan::Truncate { .. }
                | LogicalPlan::CreateView { .. }
                | LogicalPlan::DropView { .. }
                | LogicalPlan::CreateMatView { .. }
                | LogicalPlan::RefreshMatView { .. }
                | LogicalPlan::DropMatView { .. }
                | LogicalPlan::RenameMatView { .. }
                | LogicalPlan::CreateFunction { .. }
                | LogicalPlan::DropFunction { .. }
                | LogicalPlan::CreateIndex { .. }
                | LogicalPlan::DropIndex { .. }
                | LogicalPlan::UpdateFrom { .. }
                | LogicalPlan::DeleteUsing { .. }
                | LogicalPlan::Drop { .. }
                | LogicalPlan::Insert(_)
                | LogicalPlan::Delete { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Seal { .. }
                | LogicalPlan::Compress { .. }
                | LogicalPlan::Vacuum { .. }
                | LogicalPlan::Alter(_)
                | LogicalPlan::RenameTable { .. }
        );
        // Raft mode: the mirrored role can lag a just-completed
        // election; the Raft propose path itself returns 25006
        // (NotLeader, naming the leader) when this node is not the
        // leader, so skip the manual role pre-check there.
        #[cfg(feature = "server")]
        let raft_active = engine.raft_runtime().is_some();
        #[cfg(not(feature = "server"))]
        let raft_active = false;
        if is_write && !raft_active && !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
    }
    // Materialized views are read-only to DML (42809): refuse
    // before any lock/logging. Internal refresh writes target
    // staging physical names, never the logical name.
    match plan {
        LogicalPlan::Insert(insert) => refuse_matview_write(engine, &insert.table)?,
        LogicalPlan::Update { table, .. }
        | LogicalPlan::Delete { table, .. }
        | LogicalPlan::UpdateFrom { table, .. }
        | LogicalPlan::DeleteUsing { table, .. } => refuse_matview_write(engine, table)?,
        LogicalPlan::Truncate { tables, .. } => {
            for t in tables {
                refuse_matview_write(engine, t)?;
            }
        }
        LogicalPlan::Alter(_) if matches!(plan, LogicalPlan::Alter(p) if engine.matview_exists(&p.table)) =>
        {
            // handled with a typed error in the Alter arm below via execute_alter guard
        }
        _ => {}
    }
    // Row-lock writer side (`SELECT ... FOR UPDATE/SHARE/...`,
    // see `super::locks`): UPDATE/DELETE take a table-granularity
    // writer lock on their target, held to the end of the
    // explicit block when inside one, else to the end of the
    // statement. It blocks (bounded by the statement token)
    // against a conflicting FOR-lock holder instead of writing
    // through — never a silent no-op. The mode is the internal
    // `WriterUpdate`: it conflicts with every tuple lock like
    // `FOR UPDATE` does, but ACCESS EXCLUSIVE DDL does not wait
    // behind it — DDL racing a writer statement is reconciled
    // by the storage layer's optimistic publish checks (schema
    // generation), not by lock blocking (see `LockMode`).
    // (Merge: this branch keeps the plural `writer_tables` so a
    // multi-table TRUNCATE locks every target; main's singular
    // `writer_table` is the same set for UPDATE/DELETE.)
    let writer_tables: Vec<&str> = match plan {
        LogicalPlan::Update { table, .. }
        | LogicalPlan::Delete { table, .. }
        | LogicalPlan::UpdateFrom { table, .. }
        | LogicalPlan::DeleteUsing { table, .. } => vec![table.as_str()],
        // (Merge: TRUNCATE is deliberately NOT a WriterUpdate target,
        // as on main. It takes the ACCESS EXCLUSIVE ddl lock below,
        // which does not wait behind a held WriterUpdate; racing
        // writers/blocks are instead invalidated by the layout
        // generation bump in execute_truncate and, for staged disk
        // deletes, by base-txid/layout revalidation at COMMIT.
        // Taking WriterUpdate here would block a TRUNCATE behind an
        // open block's writer lock until block end — a deadlock for
        // sequential clients and the opposite of main's N2 design.)
        _ => Vec::new(),
    };
    let writer_sid = super::super::sequences::current_session_id();
    let writer_in_tx = writer_sid != 0 && engine.explicit_tx_is_active(writer_sid);
    // Review N2: capture the writer's target handle identity
    // and layout generation before execution. A racing ALTER/DROP/
    // RENAME/TRUNCATE invalidates it; the statement fails with
    // retryable SchemaChanged (40001) instead of returning a
    // downstream schema/lookup error or "ok", and an explicit block
    // records the touch so COMMIT re-validates it.
    // (Merge: TRUNCATE is excluded from touch tracking — inside an
    // explicit block it is staged in the disk overlay and validated
    // by layout/base-txid checks at COMMIT, and execute_truncate
    // itself bumps the layout generation, so recording a
    // pre-truncate touch would spuriously fail its own COMMIT.)
    let touch_table: Option<&str> = match plan {
        LogicalPlan::Update { table, .. }
        | LogicalPlan::Delete { table, .. }
        | LogicalPlan::UpdateFrom { table, .. }
        | LogicalPlan::DeleteUsing { table, .. } => Some(table.as_str()),
        LogicalPlan::Insert(ins) => Some(ins.table.as_str()),
        _ => None,
    };
    let touched_handle: Option<Arc<TableHandle>> =
        if writer_in_tx || !writer_tables.is_empty() || matches!(plan, LogicalPlan::Insert(_)) {
            // Merge: resolve the REAL catalog handle, bypassing this
            // session's in-memory shadow view — touch identity/generation
            // must describe the catalog table. If the statement resolved
            // to a private shadow (in-memory table inside a block), skip
            // touch tracking entirely: the shadow commit precheck
            // (base handle + rewrite generation + row counts) already
            // fails COMMIT with 40001 if the real table changed under
            // the block, and recording the real generation here would
            // spuriously fail same-session publish-first ALTERs, which
            // are ordered statements in the block, not races.
            touch_table.and_then(|t| {
                let real = engine.lookup_table_real(t).ok()?;
                match engine.lookup_table(t) {
                    Ok(view) if Arc::ptr_eq(&view, &real) => Some(real),
                    _ => None,
                }
            })
        } else {
            None
        };
    let touched_layout_generation = touched_handle
        .as_ref()
        .map(|h| h.layout_generation())
        .unwrap_or(0);
    let mut writer_new: Vec<&str> = Vec::new();
    for table in &writer_tables {
        if let super::super::locks::AcquireOutcome::Granted { preexisting } = engine
            .acquire_current_lock(
                table,
                super::super::locks::LockMode::WriterUpdate,
                super::super::locks::LockWait::Wait,
                stats.cancel_token(),
            )?
        {
            if !preexisting {
                writer_new.push(table);
            }
        }
    }
    // INSERT target lock: a ROW EXCLUSIVE lock on the target for
    // an autocommit INSERT statement, conflicting only with ACCESS
    // EXCLUSIVE DDL. This serializes an autocommit INSERT —
    // notably INSERT ... SELECT, whose source scan can run long
    // after the target handle was resolved — against a racing
    // DROP/ALTER/RENAME of the target: the DDL waits until the
    // insert finishes (then applies cleanly), or the insert
    // waits behind in-flight DDL and then fails the retired-
    // handle check below instead of appending into an orphaned
    // or replacement table. Explicit-block inserts deliberately
    // do NOT take it: a block must not pin the target against a
    // concurrent ALTER for the block's lifetime — the staged
    // commit-time layout validation already fails such a COMMIT
    // with 40001 (and blocking there would deadlock the
    // legitimate interleaving). Tuple locks and concurrent
    // inserts are unaffected (see `LockMode::RowExclusive`).
    let insert_target: Option<String> = match plan {
        LogicalPlan::Insert(ins) if !writer_in_tx && engine.lookup_table(&ins.table).is_ok() => {
            Some(ins.table.clone())
        }
        _ => None,
    };
    let mut insert_new: Vec<String> = Vec::new();
    if let Some(table) = &insert_target {
        match engine.acquire_current_lock(
            table,
            super::super::locks::LockMode::RowExclusive,
            super::super::locks::LockWait::Wait,
            stats.cancel_token(),
        ) {
            Ok(super::super::locks::AcquireOutcome::Granted { preexisting }) => {
                if !preexisting {
                    insert_new.push(table.clone());
                }
            }
            Ok(super::super::locks::AcquireOutcome::Skipped) => {
                unreachable!("LockWait::Wait never skips")
            }
            Err(e) => {
                if !writer_in_tx {
                    for t in &writer_new {
                        engine
                            .lock_manager()
                            .release(super::super::locks::current_lock_key(), t);
                    }
                }
                return Err(e);
            }
        }
    }
    // Test/fault-inject pause (#237): freeze here — INSERT target
    // lock held, no rows built yet — for tests racing DDL against
    // this statement. No-op outside test/fault-inject builds.
    if let Some(table) = &insert_target {
        super::super::locks::insert_target_pause_after_acquire(table);
    }
    // DDL side (review N6): `DROP TABLE` / `TRUNCATE` / `ALTER
    // TABLE` / `RENAME` / `VACUUM FULL` / `DROP INDEX` take an
    // ACCESS EXCLUSIVE lock on each target table, exactly as
    // PostgreSQL's relation locks do: they wait (bounded by the
    // statement cancel token, deadlock-detected) behind another
    // session's `FOR UPDATE`/`FOR SHARE` tuple locks instead of
    // writing through. Acquired here — the single choke point
    // every DDL plan (standalone, WAL-replicated, Raft) funnels
    // through — targeting only tables that currently exist, so a
    // missing-name error from the executor itself never leaves
    // an orphan lock row. Autocommit releases at statement end
    // (below); inside a block the lock is held to block end,
    // except that a same-session DROP/RENAME clears the dropped
    // name's rows at once (the table is gone; PostgreSQL keeps
    // no lock row for it either).
    let ddl_tables = ddl_lock_tables(engine, plan);
    let mut ddl_new: Vec<String> = Vec::new();
    for table in &ddl_tables {
        match engine.acquire_current_lock(
            table,
            super::super::locks::LockMode::AccessExclusive,
            super::super::locks::LockWait::Wait,
            stats.cancel_token(),
        ) {
            Ok(super::super::locks::AcquireOutcome::Granted { preexisting }) => {
                if !preexisting {
                    ddl_new.push(table.clone());
                }
            }
            Ok(super::super::locks::AcquireOutcome::Skipped) => {
                unreachable!("LockWait::Wait never skips")
            }
            Err(e) => {
                if !writer_in_tx {
                    for t in &ddl_new {
                        engine
                            .lock_manager()
                            .release(super::super::locks::current_lock_key(), t);
                    }
                    for t in &insert_new {
                        engine
                            .lock_manager()
                            .release(super::super::locks::current_lock_key(), t);
                    }
                }
                return Err(e);
            }
        }
    }
    let result = match plan {
        LogicalPlan::Create {
            name,
            schema,
            if_not_exists,
            or_replace,
            cluster_by,
            primary_key,
            enforcement,
        } => {
            // Raft cannot allocate serial values safely (review issue 1).
            reject_serial_in_raft(engine, schema)?;
            if repl_wal_ready(engine)? {
                repl_create(
                    engine,
                    name,
                    schema,
                    *if_not_exists,
                    *or_replace,
                    cluster_by.as_deref(),
                    primary_key,
                    enforcement,
                    stats.cancel_token(),
                )
            } else {
                execute_create(
                    engine,
                    name,
                    schema,
                    *if_not_exists,
                    *or_replace,
                    cluster_by.as_deref(),
                    primary_key,
                    enforcement,
                )
            }
        }
        LogicalPlan::CreateTableAs {
            name,
            if_not_exists,
            or_replace,
            cluster_by,
            explicit_columns,
            query,
        } => execute_create_table_as(
            engine,
            name,
            *if_not_exists,
            *or_replace,
            cluster_by.as_deref(),
            explicit_columns.as_deref(),
            query,
            dict,
            now_ns,
            stats,
        ),
        LogicalPlan::Truncate {
            tables,
            restart_identity,
            if_exists,
        } => execute_truncate(
            engine,
            tables,
            *restart_identity,
            *if_exists,
            dict,
            now_ns,
            stats,
        ),
        LogicalPlan::CreateView {
            name,
            query_sql,
            columns,
            or_replace,
        } => execute_create_view(
            engine,
            name,
            query_sql,
            columns,
            *or_replace,
            stats.cancel_token(),
        ),
        LogicalPlan::DropView { names, if_exists } => {
            execute_drop_view(engine, names, *if_exists, stats.cancel_token())
        }
        LogicalPlan::CreateMatView {
            name,
            query_sql,
            if_not_exists,
            with_data,
            auto_refresh_secs,
        } => execute_create_matview(
            engine,
            name,
            query_sql,
            *if_not_exists,
            *with_data,
            *auto_refresh_secs,
            dict,
            now_ns,
            stats,
        ),
        LogicalPlan::RefreshMatView { name, with_no_data } => {
            execute_refresh_matview(engine, name, *with_no_data, dict, now_ns, stats)
        }
        LogicalPlan::DropMatView {
            names,
            if_exists,
            cascade,
        } => execute_drop_matview(engine, names, *if_exists, *cascade, stats.cancel_token()),
        LogicalPlan::RenameMatView { old, new } => {
            execute_rename_matview(engine, old, new, stats.cancel_token())
        }
        LogicalPlan::CreateFunction { func, or_replace } => {
            execute_create_function(engine, func, *or_replace, stats.cancel_token())
        }
        LogicalPlan::DropFunction {
            targets,
            if_exists,
            cascade,
        } => execute_drop_function(engine, targets, *if_exists, *cascade, stats.cancel_token()),
        LogicalPlan::CreateIndex { def, if_not_exists } => {
            execute_create_index(engine, def, *if_not_exists, stats.cancel_token())
        }
        LogicalPlan::DropIndex { names, if_exists } => {
            execute_drop_index(engine, names, *if_exists, stats.cancel_token())
        }
        LogicalPlan::UpdateFrom {
            table,
            source_table,
            assignments,
            where_expr,
            returning,
        } => execute_update_from(
            engine,
            table,
            source_table,
            assignments,
            where_expr.as_ref(),
            returning,
            dict,
            now_ns,
            stats,
        ),
        LogicalPlan::DeleteUsing {
            table,
            source_table,
            where_expr,
            returning,
        } => execute_delete_using(
            engine,
            table,
            source_table,
            where_expr.as_ref(),
            returning,
            dict,
            now_ns,
            stats,
        ),
        LogicalPlan::Seal { table, date } => {
            if repl_wal_ready(engine)? {
                repl_seal(engine, table, *date, stats.cancel_token())
            } else {
                execute_seal(engine, table, *date, stats.cancel_token())
            }
        }
        LogicalPlan::Compress { table, date } => {
            if repl_wal_ready(engine)? {
                repl_compress(engine, table, *date, stats.cancel_token())
            } else {
                execute_compress(engine, table, *date, stats.cancel_token())
            }
        }
        LogicalPlan::Vacuum { tables, date, .. } => {
            let result = if repl_wal_ready(engine)? {
                repl_vacuum(engine, tables, *date, stats.cancel_token())
            } else {
                execute_vacuum(engine, tables, *date, stats.cancel_token())
            };
            // A VACUUM statement always publishes `last_vacuum` /
            // `vacuum_count`, on both the in-memory and the WAL-backed
            // (replicated) paths — even when nothing was reclaimable.
            // `execute_vacuum` / `repl_vacuum` own only the actual work.
            if result.is_ok() {
                publish_vacuum_stats(engine, tables, *date);
            }
            result
        }
        LogicalPlan::Backup {
            dest,
            incremental_from,
            rate_limit_mb_s,
            allow_corrupt,
        } => execute_backup(
            engine,
            dest,
            incremental_from.as_deref(),
            *rate_limit_mb_s,
            *allow_corrupt,
            stats.cancel_token.clone(),
        ),
        LogicalPlan::Drop {
            names,
            if_exists,
            cascade,
        } => {
            if repl_wal_ready(engine)? {
                repl_drop(engine, names, *if_exists, *cascade, stats.cancel_token())
            } else {
                execute_drop(engine, names, *if_exists, *cascade)
            }
        }
        LogicalPlan::Insert(insert) => execute_insert(engine, insert, dict, now_ns, stats),
        // DELETE execution (task 5, design §§5-6): standalone only —
        // replicated modes return a clear Unsupported (tasks 6-7),
        // in-memory tables likewise (task 11). Never a silent no-op.
        LogicalPlan::Delete {
            table,
            where_expr,
            referenced_cols,
            returning,
        } => {
            let result = execute_delete(
                engine,
                table,
                where_expr.as_ref(),
                referenced_cols,
                returning,
                dict,
                now_ns,
                stats,
                true,
            );
            // Auto-vacuum sweep trigger (DELETE design §9.6): a
            // successful DELETE may have pushed partitions over the
            // waste thresholds. Best-effort — never fails the DELETE.
            if result.is_ok() {
                run_auto_vacuum_sweep_table(engine, table);
            }
            result
        }
        LogicalPlan::Update {
            table,
            assignments,
            where_expr,
            referenced_cols,
            returning,
        } => execute_update(
            engine,
            table,
            assignments,
            where_expr.as_ref(),
            referenced_cols,
            returning,
            dict,
            now_ns,
            stats,
            None,
        ),
        // ALTER execution (task B5): leader pre-builds unlocked
        // (INSERTs keep flowing), then the kind-14/15/16 marker
        // (WAL / Raft entry / standalone `.tx` journal) commits and
        // apply publishes. See `execute_alter` below.
        LogicalPlan::Alter(plan) => {
            let r = execute_alter(engine, plan, stats.cancel_token());
            if r.is_ok() {
                engine.matview_on_source_altered(&plan.table);
            }
            r
        }
        LogicalPlan::RenameTable { old, new } => {
            execute_rename(engine, old, new, stats.cancel_token())
        }
        LogicalPlan::Explain {
            inner,
            analyze,
            json,
        } => {
            let mut lines = super::super::query_shapes::explain_lines(inner);
            // The single-table SELECT whose access path EXPLAIN describes.
            let table = match inner.as_ref() {
                LogicalPlan::Select(qp) => match qp.as_ref() {
                    crate::sql::plan::QueryPlan::Select(sel) => sel.table.clone(),
                    _ => None,
                },
                _ => None,
            };
            let mut actual_rows = 0usize;
            let mut elapsed_ms = 0.0f64;
            let mut partitions_scanned = 0usize;
            let mut rows_scanned = 0u64;

            // Decide the access path. Plain EXPLAIN probes the same cheap
            // index cache the executor uses through the shared decision
            // function; EXPLAIN ANALYZE reports the truth measured at run
            // time (did any idx_scan counter actually move?).
            let decision = if *analyze {
                let before = idx_scan_snapshot(engine, table.as_deref());
                let started = std::time::Instant::now();
                let mut inner_stats = ExecStats {
                    cancel_token: stats.cancel_token.clone(),
                    ..ExecStats::default()
                };
                match inner.as_ref() {
                    LogicalPlan::Select(qp) => {
                        let rs = execute_query(engine, qp, dict, now_ns, &mut inner_stats)?;
                        actual_rows = rs.rows().len();
                    }
                    _ => {
                        let rs = execute_plan(engine, inner, dict, now_ns, &mut inner_stats)?;
                        if let QueryResult::Rows(rs) = rs {
                            actual_rows = rs.rows().len();
                        }
                    }
                }
                partitions_scanned = inner_stats.partitions_scanned;
                rows_scanned = inner_stats.rows_scanned;
                elapsed_ms = started.elapsed().as_secs_f64() * 1e3;
                let after = idx_scan_snapshot(engine, table.as_deref());
                let mut used: Option<String> = None;
                for ((name, b), (_, a)) in before.iter().zip(after.iter()) {
                    if a > b {
                        used = Some(name.clone());
                        break;
                    }
                }
                used.map_or(
                    super::super::indexes::ExplainIndex::None,
                    super::super::indexes::ExplainIndex::Scan,
                )
            } else if let (Some(t), LogicalPlan::Select(qp)) = (table.as_deref(), inner.as_ref()) {
                match qp.as_ref() {
                    crate::sql::plan::QueryPlan::Select(sel) => {
                        let conjuncts = where_conjuncts(sel);
                        super::super::indexes::explain_index_decision(
                            engine,
                            t,
                            &sel.schema,
                            &conjuncts,
                            dict,
                            now_ns,
                        )
                    }
                    _ => super::super::indexes::ExplainIndex::None,
                }
            } else {
                super::super::indexes::ExplainIndex::None
            };

            if !*json {
                if let Some(line) = explain_index_line(&decision, table.as_deref().unwrap_or("")) {
                    lines.push(line);
                }
            }
            if *analyze {
                lines.push(format!("Rows returned: {actual_rows}"));
                lines.push(format!("Partitions scanned: {partitions_scanned}"));
                lines.push(format!("Rows scanned: {rows_scanned}"));
                lines.push(format!("Execution time: {elapsed_ms:.3} ms"));
            }
            let text = if *json {
                super::super::explain_json::build(
                    engine,
                    inner,
                    *analyze,
                    actual_rows,
                    elapsed_ms,
                    &decision,
                )
            } else {
                lines.join("\n")
            };
            // FORMAT TEXT keeps one line per row (existing behaviour);
            // FORMAT JSON is a single JSON document in one row. Both are
            // carried as text on the wire; see <https://esuyo.com/tsdb/docs/reference/data-types/>.
            let rows: Vec<Vec<Value>> = if *json {
                vec![vec![Value::Text(text)]]
            } else {
                lines.into_iter().map(|l| vec![Value::Text(l)]).collect()
            };
            Ok(QueryResult::Rows(ResultSet::from_rows(
                vec![super::super::explain_json::result_column_name()],
                &[super::super::explain_json::result_type()],
                rows,
            )?))
        }
        LogicalPlan::Select(_) => Err(Error::Unsupported(
            "SELECT is dispatched by the engine entry point".into(),
        )),
    };
    // Review N2: if DDL raced this writer statement, surface
    // a retryable 40001 in every case — before the fix a DROP/RENAME
    // produced 42P01, DROP COLUMN 42804, and ALTER/SEAL could return
    // success after retrying internally. Cancellation keeps its own
    // SQLSTATE so statement timeout still reports 57014.
    let handle_invalidated = match (touch_table, &touched_handle) {
        (Some(table), Some(handle)) => {
            handle.is_retired()
                || handle.layout_generation() != touched_layout_generation
                || !engine
                    .lookup_table_real(table)
                    .is_ok_and(|cur| Arc::ptr_eq(&cur, handle))
        }
        _ => false,
    };
    // A DELETE/UPDATE whose marker went durable / record applied
    // on this thread is committed: a concurrent DDL invalidation
    // is serial-after it (their publishes fence on seal_pub), so
    // the committed outcome — Ok or OutcomeUnknown — stands
    // instead of being relabelled retryable SchemaChanged.
    let committed_publish = take_statement_committed_publish();
    let result = if handle_invalidated
        && !committed_publish
        && !matches!(result, Err(Error::Cancelled(_)))
    {
        match result {
            Err(Error::SchemaChanged(msg)) => Err(Error::SchemaChanged(msg)),
            _ => Err(Error::SchemaChanged(format!(
                "table {:?} changed during the statement (ALTER/DROP/RENAME/TRUNCATE \
                 raced it); retry the statement",
                touch_table.unwrap_or("?")
            ))),
        }
    } else {
        result
    };
    if writer_in_tx && result.is_ok() {
        if let (Some(table), Some(handle)) = (touch_table, &touched_handle) {
            engine.explicit_tx_record_touched(
                writer_sid,
                table,
                Arc::clone(handle),
                touched_layout_generation,
            );
        }
    }
    // (Merge: release every newly acquired writer lock — the plural
    // form covers multi-table TRUNCATE; main's singular release is
    // the one-table case of this loop.)
    if !writer_new.is_empty() && !writer_in_tx {
        for table in &writer_new {
            engine
                .lock_manager()
                .release(super::super::locks::current_lock_key(), table);
        }
    }
    if !insert_new.is_empty() && !writer_in_tx {
        for table in &insert_new {
            engine
                .lock_manager()
                .release(super::super::locks::current_lock_key(), table);
        }
    }
    // DDL locks (review N6): a same-session DROP TABLE / RENAME
    // clears the target's lock rows outright once it succeeds —
    // including a lock row this session held from before the
    // statement — so `pg_locks` never shows orphans for a table
    // that no longer exists under that name. Every other DDL
    // lock taken here releases at statement end in autocommit
    // and is held to block end inside an explicit block.
    if result.is_ok()
        && matches!(
            plan,
            LogicalPlan::Drop { .. } | LogicalPlan::RenameTable { .. }
        )
    {
        for t in &ddl_tables {
            engine
                .lock_manager()
                .release(super::super::locks::current_lock_key(), t);
            ddl_new.retain(|x| x != t);
        }
    }
    if !writer_in_tx {
        for t in &ddl_new {
            engine
                .lock_manager()
                .release(super::super::locks::current_lock_key(), t);
        }
    }
    result
}

/// Execute a planned query (single `SELECT` or `UNION [ALL]`). Scalar
/// and `IN`/`EXISTS` subqueries (already verified uncorrelated by the
/// planner) are executed once here and rewritten to literals before
/// any chunk evaluation, so the hot paths never see them.
pub fn execute_query(
    engine: &crate::Engine,
    plan: &QueryPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    stats.check_cancel()?;
    // Test/fault-inject pause (#244): deterministic mid-flight point
    // for cancel tests, common to every SELECT family (window and
    // ASOF dispatch around `execute_select`, so the pause cannot
    // live there); a no-op in normal builds.
    query_pause_at_select_start(
        stats.cancel_token(),
        engine as *const crate::Engine as usize,
    );
    match plan {
        QueryPlan::Select(sel) => {
            // Safety backstop: DISTINCT ON and ROLLUP/CUBE/GROUPING
            // SETS are rewritten at plan time (`finalize_select_plan`);
            // a plan still carrying them must never execute silently.
            if !sel.distinct_on.is_empty() {
                return Err(Error::Unsupported(
                    "DISTINCT ON plan was not rewritten (internal planner error)".to_string(),
                ));
            }
            if !sel.grouping_sets.is_empty() {
                return Err(Error::Unsupported(
                    "GROUP BY ROLLUP/CUBE/GROUPING SETS plan was not expanded (internal planner error)"
                        .to_string(),
                ));
            }
            let rewritten = rewrite_select_plan(engine, sel, dict, now_ns, stats)?;
            if rewritten.sample_by.is_none() {
                if let Some(bucketed) = rewrite_sym_time_bucket_group(engine, &rewritten) {
                    #[cfg(feature = "fault-inject")]
                    note_bars_fastpath_hit();
                    return execute_sample_by(engine, &bucketed, dict, now_ns, stats);
                }
                if let Some(bucketed) = rewrite_time_bucket_group(engine, &rewritten) {
                    #[cfg(feature = "fault-inject")]
                    note_bars_fastpath_hit();
                    return execute_sample_by(engine, &bucketed, dict, now_ns, stats);
                }
            }
            if rewritten.sample_by.is_some() {
                return execute_sample_by(engine, &rewritten, dict, now_ns, stats);
            }
            if rewritten.latest_on.is_some() {
                return execute_latest_on(engine, &rewritten, dict, now_ns, stats);
            }
            if rewritten.source.as_ref().is_some_and(|s| {
                matches!(
                    s.as_ref(),
                    SourcePlan::Join {
                        join_type: JoinType::Window,
                        ..
                    }
                )
            }) {
                return execute_window_join(engine, &rewritten, dict, now_ns, stats);
            }
            if !rewritten.windows.is_empty() {
                return execute_with_windows(engine, &rewritten, dict, now_ns, stats);
            }
            execute_select(engine, &rewritten, dict, now_ns, stats)
        }
        QueryPlan::Union(union) => execute_union(engine, union, dict, now_ns, stats),
        QueryPlan::SetOp(setop) => execute_setop(engine, setop, dict, now_ns, stats),
        QueryPlan::Values(values) => execute_values(engine, values, dict, now_ns, stats),
    }
}
