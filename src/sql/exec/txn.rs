use super::*;

/// Whether this engine logs writes to a WAL (repl configured + WAL open).
pub(super) fn repl_wal_ready(engine: &crate::Engine) -> Result<bool> {
    match engine.replication() {
        Some(state) => {
            engine.init_replication()?;
            Ok(state.wal().is_some())
        }
        None => Ok(false),
    }
}

/// Commit a whole role-catalog mutation (multi-user access control):
/// replicated nodes log one `RoleCatalog` record (kind 31) and apply
/// it locally through the shared apply path; standalone engines
/// persist `<root>/.roles` directly. Mirrors the CreateView shape.
///
/// R5-4: the catalog is already installed in memory by
/// `mutate_catalog` (optimistic install with `base` retained for
/// rollback) and `ticket` orders replicated proposals. No catalog
/// lock is held across proposal/ack waits or the `.roles` fsync:
/// standalone commits group-commit the persist, replicated commits
/// wait for their sequencer turn (the guard advances the turn on
/// every exit path) and roll the in-memory install back on failure.
pub(crate) fn commit_role_catalog(
    engine: &crate::Engine,
    cat: super::super::roles::RoleCatalog,
    base: &super::super::roles::RoleCatalog,
    ticket: u64,
    tag: &str,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let text = cat.serialize();
    let version = cat.version;
    if repl_wal_ready(engine)? {
        let turn = match engine.wait_roles_proposal_turn(ticket, cancel) {
            Ok(turn) => turn,
            Err(e) => {
                engine.rollback_role_install(base, version);
                return Err(e);
            }
        };
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = crate::repl::RecordKind::RoleCatalog { text };
        #[allow(unused_variables)]
        let committed: Result<()> = (|| {
            #[cfg(feature = "server")]
            if let Some(rt) = engine.raft_runtime() {
                let _gate = rt.lock_write_gate();
                let _barrier =
                    rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                check_token(cancel)?;
                rt.propose_blocking(vec![record])?;
                return Ok(());
            }
            if !state.is_write_allowed() {
                return Err(state.read_only_error());
            }
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            let rec = engine.log_and_apply_batch_locked(vec![record])?;
            engine.wait_ack_mode(rec.seq)?;
            Ok(())
        })();
        drop(turn);
        committed.inspect_err(|_e| {
            engine.rollback_role_install(base, version);
        })?;
    } else if let Err(e) = engine.persist_roles_coalesced(&cat) {
        engine.rollback_role_install(base, version);
        return Err(e);
    }
    Ok(QueryResult::Command {
        tag: tag.to_string(),
        rows_affected: 0,
    })
}

/// Acquire `repl_write_lock` cancellably: wait for the lock in 1 ms
/// slices, checking the token between slices, plus a final check
/// after acquisition: a statement cancelled while queued on the lock
/// must error before anything is logged. A timed lock wakes as soon
/// as the holder releases; sleeping between `try_lock` polls instead
/// quantised every contended wakeup to 1 ms (4-connection INSERT
/// fell from ~99k to ~73k rows/s).
pub(crate) fn lock_repl_write_cancellable<'a>(
    engine: &'a crate::Engine,
    cancel: Option<&CancelToken>,
) -> Result<parking_lot::ReentrantMutexGuard<'a, ()>> {
    loop {
        let slice = std::time::Duration::from_millis(1);
        if let Some(guard) = engine.repl_write_lock().try_lock_for(slice) {
            check_token(cancel)?;
            return Ok(guard);
        }
        check_token(cancel)?;
    }
}

/// Acquire the manual-pipeline submit lock cancellably (same 1 ms
/// slice pattern as [`lock_repl_write_cancellable`]). The lock is
/// only ever held over reserve+append or by a barrier's serial
/// section, so the wait is short; the token is honoured while
/// queued, before anything is logged.
pub(super) fn lock_pipeline_submit_cancellable<'a>(
    state: &'a crate::repl::state::ReplState,
    cancel: Option<&CancelToken>,
) -> Result<parking_lot::MutexGuard<'a, ()>> {
    loop {
        let slice = std::time::Duration::from_millis(1);
        if let Some(guard) = state.try_pipeline_submit_lock(slice) {
            check_token(cancel)?;
            return Ok(guard);
        }
        check_token(cancel)?;
    }
}

#[cfg(feature = "server")]
pub(super) fn raft_propose_one(
    rt: &crate::repl::raft::RaftRuntime,
    state: &crate::repl::state::ReplState,
    entries: Vec<RecordKind>,
) -> Result<u64> {
    let rx = rt.pipeline_submit(entries)?;
    let idx = rt.await_pipeline_reply(rx)?;
    if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
        return Err(Error::OutcomeUnknown(format!(
            "raft entry {idx} committed but not yet applied on this leader; \
             outcome unknown — re-read the row count before retrying"
        )));
    }
    Ok(idx)
}

/// Propose a `TX_ABORT` under the write gate + pipeline barrier
/// (owner decision, same discipline as the commit): the barrier
/// drains in-flight pipelined appends, waits for apply, and
/// clears reservation counters before the abort proposes.
#[cfg(feature = "server")]
pub(super) fn raft_abort_tx(engine: &crate::Engine, txid: u64) -> Result<()> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let rt = engine
        .raft_runtime()
        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
    let idx = {
        let _gate = rt.lock_write_gate();
        // Cleanup path (result ignored, may run on a drop thread):
        // deliberately the non-cancellable barrier — an abort must
        // still land after the statement that triggered it was
        // cancelled.
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        let rx = rt.pipeline_submit(vec![RecordKind::TxAbort { txid }])?;
        rt.await_pipeline_reply(rx)?
    };
    // Log-assigned: release the write gate + barrier BEFORE waiting
    // for SM apply (same rule as `commit_raft`). The SM apply of
    // TX_ABORT (`tx_discard_registered`) takes the table commit
    // guard, which a concurrent COPY commit / unique INSERT can hold
    // while waiting for the write gate or barrier submit lock.
    if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
        return Err(Error::OutcomeUnknown(format!(
            "raft TX_ABORT entry {idx} committed but not yet applied on this leader; \
             outcome unknown - re-read the row count before retrying"
        )));
    }
    Ok(())
}

/// Best-effort manual-mode COPY abort: log+apply `TX_ABORT` in the
/// global lock order (HIGH-1): the table's delete -> commit guards
/// FIRST, then the pipeline barrier + repl write lock that
/// `log_and_apply` takes. `apply_tx_abort` -> `tx_discard_registered`
/// re-locks the table's commit guard (reentrant on this thread) to
/// discard landed bytes, so taking barrier/repl first ABBA-deadlocks
/// against a concurrent COPY commit or unique INSERT holding
/// delete+commit while waiting for the submit lock / repl write lock.
/// The handle is resolved by table name exactly as
/// `tx_discard_registered` resolves it, so the guards are the ones
/// apply takes (a missing table needs none).
pub(super) fn manual_abort_tx(engine: &crate::Engine, table: &str, txid: u64) {
    let handle = engine.lookup_table(table).ok();
    let _delete = handle.as_ref().and_then(|h| h.delete_guard(None).ok());
    // Take the commit guard only to keep the delete -> commit ->
    // barrier/repl global order against concurrent writers, then
    // DROP it before `log_and_apply` (txdml3 deadlock fix): the
    // TxAbort apply settles bg work in
    // `apply_log_record_inner_impl` while a publish needs this
    // guard — holding it across wedges abort against publish.
    // Apply (`tx_discard_registered`) re-takes it itself; the
    // delete guard held here excludes the writers that could race
    // that re-take.
    let _commit = handle.as_ref().map(|h| h.commit_guard());
    drop(_commit);
    let _ = engine.log_and_apply(RecordKind::TxAbort { txid });
}

/// Standalone multi-table commit: fsync segments, take every
/// table's commit guard (name order), allocate segment starts,
/// write the group INTENT, COMMIT every journal, write the group
/// DECIDED marker, then merge+publish each table. A crash before
/// DECIDED discards every journal at recovery (even COMMITted
/// ones); after DECIDED recovery rolls all of them forward.
pub(super) fn commit_txs_group_standalone(
    engine: &crate::Engine,
    txs: &mut [(CopyTxState, Arc<TableHandle>)],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    // N2: guard every tracked date of every table in the group across
    // the full standalone commit (acquired before any commit guard, in
    // ascending date order). Lock order: the outer write guards are
    // released before the trailing drain (which may take layout guards)
    // on both success and failure paths.
    let group_dates: Vec<Date> = txs
        .iter()
        .flat_map(|(tx, _)| tx.tracks.keys().copied())
        .collect();
    let tier_guards = engine.tier_write_guards(group_dates)?;
    let result = commit_txs_group_standalone_inner(engine, txs, cancel);
    drop(tier_guards);
    let drain_result = engine.tx_drain_pending();
    result?;
    drain_result?;
    for (tx, handle) in txs.iter() {
        if tx.tracks.len() > 1 {
            if let Some(newest) = tx.tracks.keys().max() {
                if let Ok(h) = engine.lookup_table(handle.name()) {
                    h.auto_seal_older_bg(*newest);
                }
            }
        }
    }
    for (tx, _) in txs.iter_mut() {
        engine.tx_frontend_unregister(tx.txid);
    }
    Ok(())
}

fn commit_txs_group_standalone_inner(
    engine: &crate::Engine,
    txs: &mut [(CopyTxState, Arc<TableHandle>)],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    for (tx, handle) in txs.iter_mut() {
        check_token(cancel)?;
        handle.flush_disk()?;
        tx.fsync_segment_files(engine, &Arc::clone(handle))?;
    }
    check_token(cancel)?;
    // Commit guards for all tables, acquired in table-name order
    // (concurrent group commits take the same order — no deadlock).
    let handles: Vec<Arc<TableHandle>> = txs.iter().map(|(_, h)| Arc::clone(h)).collect();
    let mut order: Vec<usize> = (0..txs.len()).collect();
    order.sort_by(|&a, &b| txs[a].0.table.cmp(&txs[b].0.table));
    let mut _guards = Vec::with_capacity(handles.len());
    let mut _delete_guards = Vec::with_capacity(handles.len());
    for &idx in &order {
        // Global lock order (HIGH-1 deadlock fix): delete -> commit
        // per table, tables in name order, before any other lock.
        _delete_guards.push(handles[idx].delete_guard(cancel)?);
        // Cancellable commit-guard wait (#382 round 8).
        _guards.push(handles[idx].commit_guard_cancellable(cancel)?);
    }
    for (tx, handle) in txs.iter() {
        CopyTxState::precheck_tx_group(tx, handle, engine, cancel)?;
    }
    // Allocate segment starts (persisted before journal COMMITs).
    let mut all_parts: Vec<Vec<TxPartitionCommit>> = Vec::with_capacity(txs.len());
    for (idx, (tx, handle)) in txs.iter().enumerate() {
        let _ = idx;
        let mut parts = Vec::with_capacity(tx.tracks.len());
        for (date, track) in &tx.tracks {
            let start_row = if track.placement == TxPlacement::Segment {
                engine.tx_allocate_segment_start(handle, tx.txid, *date)?
            } else {
                track.start_row
            };
            parts.push(TxPartitionCommit {
                date: *date,
                placement: track.placement,
                start_row,
                row_count: track.rows,
            });
        }
        parts.sort_by_key(|p| p.date);
        all_parts.push(parts);
    }
    let root = engine.root();
    let gid = txs.iter().map(|(tx, _)| tx.txid).min().unwrap_or(0);
    let txids: Vec<u64> = txs.iter().map(|(tx, _)| tx.txid).collect();
    if let Some(root) = root {
        crate::sql::tx::write_tx_group(root, gid, &txids, false)?;
    }
    for (idx, (tx, _handle)) in txs.iter_mut().enumerate() {
        let table_name = tx.table.clone();
        let commit_result = match &mut tx.journal {
            Some(journal) => journal.commit(&table_name, tx.schema_version, &all_parts[idx]),
            None => Ok(()),
        };
        // Undecided on error: recovery discards every grouped
        // journal. The intent file is left for recovery to clean up.
        commit_result?;
    }
    if let Some(root) = root {
        crate::sql::tx::write_tx_group(root, gid, &txids, true)?;
    }
    // DECIDED: point of no return. Post-decision failures keep the
    // journals + group files for recovery roll-forward.
    for (tx, _) in txs.iter_mut() {
        tx.resolved = true;
    }
    let mut batches: Vec<Vec<(Date, usize)>> = Vec::with_capacity(txs.len());
    for (idx, (tx, handle)) in txs.iter_mut().enumerate() {
        let targets = match engine.tx_commit_local(
            tx.txid,
            &tx.table.clone(),
            tx.schema_version,
            &all_parts[idx],
        ) {
            Ok(t) => t,
            Err(e) => {
                engine.ban_writes(format!(
                    "multi-table tx group apply failed for tx {}: {e}",
                    tx.txid
                ));
                for (tx2, _) in txs.iter_mut() {
                    engine.tx_frontend_unregister(tx2.txid);
                }
                return Err(e);
            }
        };
        match engine.take_tx_outcome(tx.txid) {
            Some(TxOutcome::Committed) | None => {}
            Some(discard) => {
                // Prechecks under the commit guards make this
                // unreachable in practice; keep the single-tx
                // discipline (delete this journal COMMIT, abort
                // the rest) rather than leave a redoable record.
                // Drop the commit guards before aborting (abort
                // takes its own tier/commit guards: total lock
                // order layout -> tier write -> commit).
                drop(_guards);
                if let Some(journal) = tx.journal.take() {
                    if let Err(je) = journal.discard() {
                        engine.ban_writes(format!(
                            "failed tx group rollback: journal discard failed: {je}"
                        ));
                    }
                }
                let _ = engine.tx_abort_local(tx.txid);
                for (tx2, _) in txs.iter_mut().skip(idx + 1) {
                    if let Some(journal) = tx2.journal.take() {
                        if let Err(je) = journal.discard() {
                            engine.ban_writes(format!(
                                "failed tx group rollback: journal discard failed: {je}"
                            ));
                        }
                    }
                    let _ = engine.tx_abort_local(tx2.txid);
                }
                for (tx2, _) in txs.iter_mut() {
                    engine.tx_frontend_unregister(tx2.txid);
                }
                if let Some(root) = root {
                    crate::sql::tx::remove_tx_group_files(root, gid);
                }
                return CopyTxState::map_outcome(Some(discard));
            }
        }
        let _ = handle;
        batches.push(targets.iter().map(|(_, d, r)| (*d, *r)).collect());
    }
    // Publish each table (still under every commit guard).
    for (idx, (tx, _handle)) in txs.iter_mut().enumerate() {
        let batch = &batches[idx];
        #[cfg(not(feature = "server"))]
        if !batch.is_empty() {
            handles[idx].publish_visible_batch(batch);
        }
        #[cfg(feature = "server")]
        if !batch.is_empty() {
            let seq = handles[idx].publish_visible_batch_live(batch);
            let hub = &handles[idx].subscription_hub;
            if tx.live_retention.gap {
                hub.publish(seq);
            } else if tx.live_retention.overflow {
                hub.publish_kind(
                    seq,
                    crate::sql::subscription::TickKind::Overflow,
                    Vec::new(),
                );
            } else {
                match tx.live_retention.rows.take() {
                    Some(rows) if !rows.is_empty() => {
                        hub.publish_kind(seq, crate::sql::subscription::TickKind::Rows, rows)
                    }
                    _ => hub.publish(seq),
                }
            }
        }
    }
    drop(_guards);
    // Deferred live fsyncs after unlock; journals + group files
    // stay on disk until every sync completes (crash redo).
    // F2 (durability audit): rows were already published under the
    // commit guards and every journal COMMIT was fsynced before
    // publish, so the group outcome is decided COMMITTED; a
    // deferred-sync failure keeps journals + group files for
    // recovery redo, bans writes, and still reports success
    // (committed-and-acked, redo-committed after any crash —
    // never error-to-client yet present after restart).
    let mut deferred_failed = false;
    for (idx, (tx, handle)) in txs.iter_mut().enumerate() {
        if let Err(e) = engine.tx_finish_deferred_sync(handle, tx.txid, &all_parts[idx]) {
            engine.ban_writes(format!(
                "deferred live fsync for tx {} failed: {e}",
                tx.txid
            ));
            crate::log_line!(
                "[repl] standalone tx group committed; deferred live fsync for tx {} failed ({e}); \
                 journals retained for recovery redo, writes banned until restart",
                tx.txid
            );
            deferred_failed = true;
            break;
        }
    }
    if deferred_failed {
        for (tx2, _) in txs.iter_mut() {
            engine.tx_frontend_unregister(tx2.txid);
        }
        return Ok(());
    }
    for (tx, _) in txs.iter_mut() {
        if let Some(journal) = tx.journal.take() {
            if let Err(je) = journal.discard() {
                engine.ban_writes(format!(
                    "tx group journal discard failed after commit: {je}"
                ));
            }
        }
    }
    if let Some(root) = root {
        crate::sql::tx::remove_tx_group_files(root, gid);
    }
    Ok(())
}

/// Manual-WAL multi-table commit: one `Batch` record carrying every
/// table's `TxCommit` is the single decision (log_and_apply_batch
/// wraps it in one frame); prechecks under the repl write lock keep
/// a follower from publishing one table and discarding another.
pub(super) fn commit_txs_group_manual(
    engine: &crate::Engine,
    txs: &mut [(CopyTxState, Arc<TableHandle>)],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    check_token(cancel)?;
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    // Global lock order (HIGH-1 deadlock fix): per-table
    // delete -> commit guards (name order) BEFORE barrier + repl
    // write lock, matching the INSERT guard order.
    let mut order: Vec<usize> = (0..txs.len()).collect();
    order.sort_by(|&a, &b| txs[a].0.table.cmp(&txs[b].0.table));
    // Targeted settle BEFORE every guard (#382 round 8, same as
    // `commit_manual`): the old order settled with
    // delete+barrier+repl held, pausing INSERTs and queueing
    // DELETE/UPDATE for the whole publish wait. Settle holding
    // nothing (cancellable), take the guards, then recheck
    // non-blockingly — a publish scheduled after the snapshot
    // means drop everything and settle again. Commit guards are
    // cancellable and drop before log+apply (txdml3 deadlock
    // fix): a bg publish needs a commit guard to settle, and the
    // inline apply settles — holding them across it wedges.
    let mut targets: Vec<(String, Date)> = Vec::new();
    for (tx, handle) in txs.iter() {
        for d in tx.tracks.keys() {
            targets.push((handle.name().to_string(), *d));
        }
    }
    targets.sort();
    targets.dedup();
    let (_delete_guards, _barrier, _lock) = loop {
        if let Some(root) = engine.root() {
            crate::bg_seal::wait_partitions_settled_cancellable(root, &targets, &|| {
                check_token(cancel)
            })?;
            crate::bg_vacuum::wait_partitions_settled_cancellable(root, &targets, &|| {
                check_token(cancel)
            })?;
        }
        let mut delete_guards = Vec::with_capacity(txs.len());
        for &idx in &order {
            delete_guards.push(txs[idx].1.delete_guard(cancel)?);
        }
        let barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let lock = lock_repl_write_cancellable(engine, cancel)?;
        let inflight = engine.root().is_some_and(|root| {
            crate::bg_seal::any_inflight(root, &targets)
                || crate::bg_vacuum::any_inflight(root, &targets)
        });
        if !inflight {
            break (delete_guards, barrier, lock);
        }
        drop(lock);
        drop(barrier);
        drop(delete_guards);
    };
    check_token(cancel)?;
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let mut _commit_guards = Vec::with_capacity(txs.len());
    for &idx in &order {
        _commit_guards.push(txs[idx].1.commit_guard_cancellable(cancel)?);
    }
    for (tx, handle) in txs.iter() {
        CopyTxState::precheck_tx_group(tx, handle, engine, cancel)?;
    }
    let mut entries: Vec<RecordKind> = Vec::with_capacity(txs.len());
    for (tx, handle) in txs.iter() {
        entries.push(RecordKind::TxCommit {
            txid: tx.txid,
            table: tx.table.clone(),
            schema_version: tx.schema_version,
            partitions: tx.commit_parts(handle)?,
        });
    }
    drop(_commit_guards);
    let rec = engine.log_and_apply_batch_locked(entries)?;
    let ack = engine.wait_ack_mode(rec.seq);
    // Decision logged + applied: release the delete guards (they
    // borrow `txs`) before taking the outcomes out mutably. (Commit
    // guards already dropped before log+apply above.)
    drop(_delete_guards);
    let mut outcomes: Vec<Option<TxOutcome>> = Vec::with_capacity(txs.len());
    for (tx, _) in txs.iter_mut() {
        tx.resolved = true;
        outcomes.push(engine.take_tx_outcome(tx.txid));
        engine.tx_frontend_unregister(tx.txid);
    }
    ack?;
    for outcome in outcomes {
        CopyTxState::map_outcome(outcome)?;
    }
    for (tx, _) in txs.iter() {
        let touched: Vec<Date> = tx.tracks.keys().copied().collect();
        manual_post_append_auto_seal_locked(engine, &tx.table, &touched, cancel).map_err(|e| {
            Error::OutcomeUnknown(format!(
                "COPY tx {} committed but the multi-date auto-seal of older \
                 partitions failed: {e}",
                tx.txid
            ))
        })?;
    }
    Ok(())
}

/// Raft multi-table commit: every table's `TxCommit` rides in ONE
/// log entry (one `Batch` behind `raft_propose_one`), so followers
/// apply the decision atomically at a single log position.
pub(super) fn commit_txs_group_raft(
    engine: &crate::Engine,
    txs: &mut [(CopyTxState, Arc<TableHandle>)],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    #[cfg(feature = "server")]
    {
        check_token(cancel)?;
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let rt = engine
            .raft_runtime()
            .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
        rt.ensure_leader_for_write()?;
        // Global lock order (HIGH-1 deadlock fix): per-table
        // delete guards (name order) before gate + barrier, then
        // per-table commit guards (name order) AFTER the barrier's
        // apply wait. The barrier's `wait_applied_through_log`
        // waits for the SM apply of earlier entries, and SM apply
        // of `TxAbort` / `TxCommit` (and background seal/vacuum
        // publishes) takes the table commit guard - holding it
        // across that wait deadlocks apply <-> proposer. The
        // commit guards are held across precheck + log submit and
        // dropped right after submit, before awaiting the reply
        // (SM TxCommit apply needs them). Delete guards stay held
        // across the reply wait (apply never takes them) so no
        // concurrent INSERT/COPY can pass its unique check against
        // pre-apply state and then append duplicates after this
        // commit applies.
        let mut order: Vec<usize> = (0..txs.len()).collect();
        order.sort_by(|&a, &b| txs[a].0.table.cmp(&txs[b].0.table));
        let mut _delete_guards = Vec::with_capacity(txs.len());
        let mut _commit_guards = Vec::with_capacity(txs.len());
        for &idx in &order {
            _delete_guards.push(txs[idx].1.delete_guard(cancel)?);
        }
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
        for &idx in &order {
            // Cancellable commit-guard wait (#382 round 8).
            _commit_guards.push(txs[idx].1.commit_guard_cancellable(cancel)?);
        }
        for (tx, handle) in txs.iter() {
            CopyTxState::precheck_tx_group(tx, handle, engine, cancel)?;
        }
        let mut entries: Vec<RecordKind> = Vec::with_capacity(txs.len());
        for (tx, handle) in txs.iter() {
            entries.push(RecordKind::TxCommit {
                txid: tx.txid,
                table: tx.table.clone(),
                schema_version: tx.schema_version,
                partitions: tx.commit_parts(handle)?,
            });
        }
        let rx = rt.pipeline_submit(entries)?;
        // Same guard-order fix as `commit_raft`: the SM apply of the
        // batched TxCommits needs these commit guards to produce the
        // bridge reply, so drop them right after log submit and
        // before awaiting confirmation. The delete guards stay held
        // across the reply wait so no concurrent INSERT/COPY can pass
        // its unique check against pre-apply state and then append
        // duplicates after this commit applies.
        drop(_commit_guards);
        let idx = rt.await_pipeline_reply(rx)?;
        drop(_delete_guards);
        drop(_barrier);
        drop(_gate);
        if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
            return Err(Error::OutcomeUnknown(format!(
                "raft entry {idx} committed but not yet applied on this leader; \
                 outcome unknown — re-read the row count before retrying"
            )));
        }
        let mut outcomes: Vec<Option<TxOutcome>> = Vec::with_capacity(txs.len());
        for (tx, _) in txs.iter_mut() {
            tx.resolved = true;
            outcomes.push(engine.take_tx_outcome(tx.txid));
            engine.tx_frontend_unregister(tx.txid);
        }
        for outcome in outcomes {
            CopyTxState::map_outcome(outcome)?;
        }
        for (tx, handle) in txs.iter() {
            let touched: Vec<Date> = tx.tracks.keys().copied().collect();
            raft_post_append_auto_seal(engine, handle, &touched, cancel).map_err(|e| {
                Error::OutcomeUnknown(format!(
                    "COPY tx {} committed but the multi-date auto-seal of \
                     older partitions failed: {e}",
                    tx.txid
                ))
            })?;
        }
        Ok(())
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = (engine, txs, cancel);
        Err(Error::Repl("raft mode unavailable".into()))
    }
}
