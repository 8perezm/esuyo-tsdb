use super::*;

/// Deterministic pause inside the coalesced INSERT-many build
/// (fault-inject/test only, #688 F3): armed at an execute index,
/// the build thread parks at that 32-set boundary until released,
/// letting a test cancel the statement mid-batch with a committed
/// prefix already built. Bounded so a stranded test cannot spin a
/// thread forever.
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_MANY_PAUSE_AT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_MANY_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static INSERT_MANY_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_insert_many_pause(at: usize) {
    INSERT_MANY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    INSERT_MANY_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    INSERT_MANY_PAUSE_AT.store(at as u64, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn insert_many_pause_reached() -> bool {
    INSERT_MANY_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_insert_many_pause() {
    INSERT_MANY_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn insert_many_pause_checkpoint(s: usize) {
    if INSERT_MANY_PAUSE_AT.load(std::sync::atomic::Ordering::SeqCst) == s as u64 {
        INSERT_MANY_PAUSE_AT.store(u64::MAX, std::sync::atomic::Ordering::SeqCst);
        INSERT_MANY_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !INSERT_MANY_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst)
            && std::time::Instant::now() < deadline
        {
            std::thread::yield_now();
        }
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn insert_many_pause_checkpoint(_s: usize) {}

/// Append partitioned typed columns through the one shared path:
/// sealed-partition refusal, then (in replication order) Raft
/// pipelined propose, manual WAL batch log+apply+ack, or a direct
/// standalone append. Returns rows appended.
///
/// Cancellation / point of no return: `cancel` is honoured only
/// *before* anything is logged, proposed or appended — at entry,
/// while waiting for the manual-replication write lock, and again
/// just before the WAL batch is logged / the Raft pipeline is
/// submitted. The moment a write is WAL-logged, Raft-proposed or
/// the first standalone partition is appended, the statement is
/// past the point of cancellation: the append runs to completion
/// (success, or the replication layer's outcome-unknown error) so
/// a cancel can never leave a partially applied or partially
/// logged statement. Callers therefore check the token while
/// *building* the rows (all in memory, no side effects) and rely
/// on the entry check here as the last pre-append gate.
pub(crate) fn append_partitioned(
    engine: &crate::Engine,
    handle: &TableHandle,
    partitions: Vec<(Date, Vec<ColumnData>)>,
    cancel: Option<&CancelToken>,
) -> Result<u64> {
    check_token(cancel)?;
    if partitions.is_empty() {
        return Ok(0);
    }
    for (date, _) in &partitions {
        if handle.is_closed(*date) {
            return Err(Error::PartitionClosed(*date));
        }
    }
    // Reject NUL-bearing symbols before anything is logged: the WAL
    // codec and the on-disk dictionary refuse NUL (the PostgreSQL
    // character-type rule), so this is the one statement-level
    // validation the builders do not already perform. Newlines/CRs are
    // ordinary characters since disk format v5 (issue #214).
    for (_, columns) in &partitions {
        for col in columns {
            if let ColumnData::SymbolStr(values) = col {
                if let Some(bad) = values.iter().flatten().find(|s| s.contains('\0')) {
                    return Err(Error::InvalidSymbol(bad.clone()));
                }
            }
        }
    }
    let total_rows: u64 = partitions
        .iter()
        .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
        .sum();
    if total_rows == 0 {
        return Ok(0);
    }
    // NOT NULL / CHECK enforcement (declared constraints; PK/serial
    // are handled by the blocks below). Constraint-free tables pay
    // one empty-state check and take no locks or allocations.
    {
        let dict = engine.symbol_snapshot();
        super::super::constraints::validate_partitions(
            engine,
            handle,
            &partitions,
            &dict,
            wall_now_ns(),
        )?;
    }
    // PRIMARY KEY enforcement (keyed tables only; unkeyed tables pay
    // one empty-vec check and take no new locks — inserts stay at
    // full speed). The table's delete lock is held across the check
    // and the whole append below (lock order always delete ->
    // commit, matching UPDATE/DELETE) so no concurrent SQL writer
    // can slip a duplicate key between the check and the append.
    // The commit guard is NOT held here: the replicated/standalone
    // paths below may log and apply a SealPartition record or wait
    // for a background seal to settle, and the seal worker's
    // publish needs that same commit guard (seal publish <-> settle
    // wait deadlock). Standalone whole-statement serialization
    // takes the guard at the append itself; DELETE/UPDATE/keyed
    // writers are already serialized by the delete lock. The check
    // consults the in-memory live-key index (O(batch), independent
    // of table size); only an overflowed index (bound exceeded at
    // rebuild) falls back to scanning the live keys through the
    // SELECT executor. NULL keys are 23502, duplicates 23505, bound
    // overflow 53400 — all before anything is logged. On success
    // the batch keys join the index (the replicated apply path
    // maintains it too; insertion is idempotent per key).
    let mut _pk_delete_guard: Option<crate::sql::catalog::TrackedGuard<'_>> = None;
    let mut pk_new_keys: Vec<Vec<u8>> = Vec::new();
    if handle.is_keyed() {
        _pk_delete_guard = Some(handle.delete_guard(cancel)?);
        check_token(cancel)?;
        let pk_names = handle.primary_key().to_vec();
        let pk_indexes = handle.primary_key_indexes();
        let symbols = engine.symbol_snapshot();
        let mut proposed_keys: Vec<Vec<u8>> = Vec::new();
        for (_, columns) in &partitions {
            let rows = super::super::keyed::column_data_rows(handle.schema(), columns, &symbols)?;
            for row in &rows {
                for &idx in &pk_indexes {
                    if matches!(row.get(idx), Some(Value::Null) | None) {
                        return Err(Error::NotNull(format!(
                            "column {:?} of relation {:?} must not be null (PRIMARY KEY)",
                            handle.schema()[idx].name,
                            handle.name()
                        )));
                    }
                }
                proposed_keys.push(super::super::keyed::encode_key(row, &pk_indexes));
            }
        }
        let pk_index = handle.pk_index();
        if pk_index.is_overflowed() {
            let mut seen = super::super::keyed::existing_key_set(engine, handle.name(), &pk_names)?;
            for key in &proposed_keys {
                if !seen.insert(key.clone()) {
                    return Err(super::super::keyed::unique_violation_named(
                        &handle.pk_constraint_name(),
                        &pk_names,
                    ));
                }
            }
        } else {
            pk_index.check_batch(
                &proposed_keys,
                handle.name(),
                &pk_names,
                &handle.pk_constraint_name(),
            )?;
        }
        pk_new_keys = proposed_keys;
    }
    // UNIQUE secondary-index enforcement (keyed and unkeyed tables
    // alike; tables without one pay one registry read). The
    // table's delete+commit locks join the PK guards above (taken
    // when absent — lock order delete -> commit) and stay held
    // across the check and the append below, so no concurrent
    // writer can slip a duplicate key between check and append.
    // Batch keys are encoded once (order-preserving form, straight
    // from the typed columns), sorted, and merge-checked against
    // the rest of the batch and the built index runs; while an
    // index is still building the check falls back to a sorted
    // merge against live keys scanned through the SELECT executor.
    // Duplicates are 23505 before anything is logged, so the
    // statement is atomic.
    let unique_index_defs: Vec<super::super::indexes::IndexDef> = engine
        .indexes_for_table(handle.name())
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();
    if !unique_index_defs.is_empty() {
        if _pk_delete_guard.is_none() {
            _pk_delete_guard = Some(handle.delete_guard(cancel)?);
        }
        check_token(cancel)?;
        let schema = handle.schema();
        let symbols = engine.symbol_snapshot();
        for def in &unique_index_defs {
            let Some(idxs) = def.column_indexes(schema) else {
                continue; // inert definition (dropped column) — see USER-GUIDE
            };
            // One ordered encoding per proposed row, straight from
            // the typed column vectors (no Value materialisation, no
            // second canonical encoding, no hash set): sort the
            // batch and merge it against the index runs. Intra-batch
            // duplicates are adjacent after the sort.
            let mut batch_keys: Vec<Vec<u8>> = Vec::new();
            for (_, columns) in &partitions {
                batch_keys.extend(super::super::indexes::ordered_keys_of_columns(
                    schema, columns, &idxs, &symbols,
                )?);
            }
            if batch_keys.is_empty() {
                continue;
            }
            batch_keys.sort();
            if batch_keys.windows(2).any(|w| w[0] == w[1]) {
                return Err(super::super::indexes::unique_violation_index(def));
            }
            // Charge the materialised batch keys to the statement
            // budget (MED-1): key bytes plus per-key overhead.
            crate::sql::mem_budget::charge(
                batch_keys
                    .iter()
                    .map(|k| k.len() as u64 + super::super::indexes::UNIQUE_KEY_OVERHEAD_BYTES)
                    .sum(),
            )?;
            // Index-accelerated membership (sort-merge/gallop) when
            // the index is built; scan fallback (sorted merge
            // against live ordered keys) while it builds. Runs under
            // the delete+commit guards taken above, so check +
            // append are atomic w.r.t. other writers here.
            match super::super::indexes::index_contains_any(
                engine,
                handle,
                def,
                &batch_keys,
                cancel,
            ) {
                Some(true) => return Err(super::super::indexes::unique_violation_index(def)),
                Some(false) => {}
                None => {
                    check_token(cancel)?;
                    let existing =
                        super::super::indexes::existing_ordered_keys(engine, handle.name(), def)?;
                    if super::super::indexes::sorted_sets_intersect_cancel(
                        &batch_keys,
                        &existing,
                        cancel,
                    )? {
                        return Err(super::super::indexes::unique_violation_index(def));
                    }
                }
            }
        }
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            // Leader auto-seal (design §8.4.3 rule 2): a date roll logs
            // SealPartition records that every node applies in order.
            // The cheap, lock-free trigger check means ordinary inserts
            // into an already-seen date take no extra gate and their
            // throughput is unchanged. The leadership check comes
            // FIRST: a follower must be refused here, never take the
            // write gate / pipeline barrier for a seal it cannot propose.
            rt.ensure_leader_for_write()?;
            check_token(cancel)?;
            let touched: Vec<_> = partitions.iter().map(|(d, _)| *d).collect();
            raft_auto_seal_preflight(engine, handle, &touched, &[], cancel)?;
            // Pre-proposal gate (again inside `raft_append_partitioned`):
            // after `pipeline_submit` the write is committed to the
            // Raft log and no longer cancellable.
            raft_append_partitioned(engine, &rt, &state, handle, partitions, cancel)?;
            // Post-append seal round: a batch spanning several dates
            // may have created its own older partition(s), which the
            // preflight (computed before the append) cannot have
            // sealed. The rows are committed now, so a seal failure
            // is outcome-unknown, never a silent success.
            raft_post_append_auto_seal(engine, handle, &touched, cancel).map_err(|e| {
                Error::OutcomeUnknown(format!(
                    "append of {total_rows} rows committed but the multi-date \
                     auto-seal of older partitions failed: {e}"
                ))
            })?;
            // Under record capture the append is deferred: the flush's
            // apply adds these keys (apply_append). Indexing now would
            // leak keys of a statement that may still abort.
            if !super::super::keyed::capture_active() {
                handle.pk_index().insert_keys(&pk_new_keys);
            }
            return Ok(total_rows);
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        // Leader auto-seal (design §8.4.3 rule 2), Raft parity: the
        // cheap lock-free trigger check runs BEFORE the pipeline
        // submit lock is taken, so the fast path (no date roll) takes
        // no barrier at all. On a date roll the preflight takes the
        // pipeline barrier + repl write lock itself: the barrier
        // drains every in-flight pipelined INSERT (so a seal record
        // can never fall between a statement's reservation and its
        // apply, where its vacuum would shrink the partition under
        // the reserved `start_row`), clears the positional counters,
        // and only then are the SealPartition records logged —
        // before this statement reserves anything. After the barrier
        // the next reservation reseeds from the post-vacuum physical
        // count on the leader, and followers apply the same records
        // in the same WAL order.
        let touched: Vec<_> = partitions.iter().map(|(d, _)| *d).collect();
        if handle.cluster_by().is_some() {
            repl_auto_seal_preflight(engine, handle, &touched, &[], cancel)?;
        }
        // Pipelined group commit (the group-commit design notes §3.2):
        // reserve + append to the WAL under the short submit lock,
        // then fsync (shared wave) and apply (WAL order) off-lock.
        // A streaming COPY lands only segment files, never live
        // files, so INSERTs never wait for it; COPY commit takes the
        // pipeline barrier before its serial section.
        // Canonical coordinates: a pending VACUUMING seal of a touched
        // partition must publish before the reservation seeds from
        // the post-vacuum physical count (the seal preflight above
        // just logged+applied such seals and cleared the counters).
        wait_vacuum_before_reserve(engine, handle.name(), &touched, cancel)?;
        let _submit = lock_pipeline_submit_cancellable(&state, cancel)?;
        check_token(cancel)?;
        // Fresh-handle schema recheck (design §5.2): under the
        // submit lock no ALTER/Rename (barrier writers) can
        // interleave, so a handle superseded since statement start
        // (schema/cluster/version moved) fails SchemaChanged here
        // instead of logging a poison Append the apply layer would
        // have to discard. Reserve against the fresh handle.
        let fresh = engine.lookup_table(handle.name())?;
        if fresh.schema() != handle.schema()
            || fresh.cluster_by() != handle.cluster_by()
            || fresh.schema_version() != handle.schema_version()
        {
            return Err(Error::SchemaChanged(format!(
                "table {:?} schema changed; retry the statement",
                handle.name()
            )));
        }
        let table_name = fresh.name().to_string();
        let record = engine.pipeline_submit_insert(&table_name, partitions)?;
        // Point of no return passed (record indexed): cancellation
        // is no longer honoured; the apply runs to completion.
        drop(_submit);
        let seq = engine.pipeline_finish_insert(record)?;
        engine.wait_ack_mode(seq)?;
        // Post-append seal round: a batch spanning several dates may
        // have created its own older partition(s), which the
        // preflight (computed before the append) cannot have sealed.
        // The rows are committed now, so a seal failure is
        // outcome-unknown, never a silent success. The seal round
        // takes the pipeline barrier itself (see
        // `manual_post_append_auto_seal`), draining any statement
        // that reserved rows in those partitions meanwhile.
        if fresh.cluster_by().is_some() {
            manual_post_append_auto_seal(engine, &table_name, &touched, cancel).map_err(|e| {
                Error::OutcomeUnknown(format!(
                    "append of {total_rows} rows committed but the multi-date \
                     auto-seal of older partitions failed: {e}"
                ))
            })?;
        }
        // Under record capture the append is deferred: the flush's
        // apply adds these keys (apply_append). Indexing now would
        // leak keys of a statement that may still abort.
        if !super::super::keyed::capture_active() {
            handle.pk_index().insert_keys(&pk_new_keys);
        }
        return Ok(total_rows);
    }

    // Atomic visibility (§3.6): hold the table commit lock for the
    // whole statement, capture each partition's pre-statement
    // visible count, append every partition WITHOUT publishing,
    // then publish all partitions together. Readers acquire the
    // publish-read lock per query (grouped), so they observe either
    // the pre-statement watermarks or the published ones — never a
    // prefix of this statement. A mid-loop failure truncates every
    // successfully appended partition back to its pre-statement visible
    // count (physical rollback, watermark untouched) and reports the
    // original error; a failed rollback is outcome-unknown.
    //
    // Streaming COPYs touch only segment files; the commit lock
    // serializes against the short commit merge+publish window.
    // #496: cancellable acquire — this is still pre-append (the
    // point of no return above), so a fired token abandons the
    // statement before any partition is touched.
    let _commit = handle.commit_guard_cancellable(cancel)?;
    // An ALTER/RENAME swap retires this handle while holding the SAME
    // commit lock (design §2.5). If the swap landed between statement
    // planning and lock acquisition, no byte of this statement has been
    // written yet — fail retryably before any append instead of failing
    // mid-loop and dragging an impossible rollback behind it.
    if handle.is_retired() {
        return Err(Error::SchemaChanged(format!(
            "table {:?} schema changed; retry the statement",
            handle.name()
        )));
    }
    let mut pre_visible: std::collections::HashMap<Date, usize> = std::collections::HashMap::new();
    for (date, _) in &partitions {
        if !pre_visible.contains_key(date) {
            pre_visible.insert(*date, handle.row_count_for_date(*date)?);
        }
    }
    // A failure below truncates this statement's partitions by
    // position, so none of them may be sealed (permuted) meanwhile.
    // Only a statement spanning several dates can do that to itself:
    // its append to a newer date auto-seals the older ones.
    let held_dates: Vec<Date> = if partitions.len() > 1 {
        partitions.iter().map(|(date, _)| *date).collect()
    } else {
        Vec::new()
    };
    for date in &held_dates {
        handle.set_auto_seal_hold(*date, true);
    }
    // Standalone (no-WAL) writes — disk AND in-memory — have no apply
    // path to feed the subscription hub, so decode the committed rows
    // here and publish them as a live-only tick after the single
    // visibility publish below. (This branch is only reached when no
    // WAL is ready; replicated writes feed the hub from apply.)
    //
    // The subscriber check runs under the commit lock held since
    // above, and subscription attach registers + captures its cursor
    // under the same lock: a writer that sees zero subscribers is
    // therefore serialized entirely before or after the attach. Before
    // (zero): no decode at all, but the live seq still advances inside
    // the visibility publish and a seq-only marker tick is left, so a
    // later explicit resume errors instead of silently skipping these
    // rows, while a fresh attach captures a cursor past them (they
    // are in its baseline). After (≥1): rows are decoded and ticked.
    #[cfg(feature = "server")]
    let live_rows: Option<Vec<crate::sql::subscription::TickRow>> = {
        if handle.has_live_subscribers() {
            let mut rows = Vec::new();
            for (_date, columns) in &partitions {
                for values in
                    crate::sql::subscription::columns_to_rows_defs(columns, Some(handle.schema()))
                {
                    let ordinal = rows.len() as u64;
                    rows.push(crate::sql::subscription::TickRow { ordinal, values });
                }
            }
            Some(rows)
        } else {
            None
        }
    };
    let mem_symbols = engine.mem_symbols();
    let mut publish_targets: Vec<(Date, usize)> = Vec::with_capacity(partitions.len());
    for (date, columns) in partitions {
        match handle.append_columns_data(date, columns, mem_symbols.as_deref()) {
            Ok(appended) => {
                let before = pre_visible[&date];
                publish_targets.push((date, before + appended));
            }
            Err(e) => {
                let mut rollback_err: Option<Error> = None;
                // Only partitions that were actually appended need
                // rolling back. `touched` also contains the partition
                // whose append just failed (nothing written there, and
                // an ALTER may already have rewritten its on-disk
                // schema, making a rollback fail spuriously).
                for (done_date, _) in publish_targets.iter().rev() {
                    let keep = pre_visible[done_date] as u64;
                    if let Err(rb) = handle.truncate_partition_date(*done_date, keep) {
                        if rollback_err.is_none() {
                            rollback_err = Some(rb);
                        }
                    }
                }
                for date in &held_dates {
                    handle.set_auto_seal_hold(*date, false);
                }
                return Err(match rollback_err {
                    Some(rb) => Error::OutcomeUnknown(format!(
                        "standalone append failed ({e}); rollback to pre-statement \
                         row counts also failed ({rb}); outcome unknown"
                    )),
                    None => e,
                });
            }
        }
    }
    // ONE publish-write hold for the whole statement (see
    // `TableHandle::publish_visible_batch`). Standalone live writes
    // advance `publish_seq` inside that same hold and feed the hub
    // here, still under the commit lock (see the check above).
    #[cfg(feature = "server")]
    {
        let seq = handle.publish_visible_batch_live(&publish_targets);
        match live_rows {
            Some(rows) => handle.subscription_hub.publish_kind(
                seq,
                crate::sql::subscription::TickKind::Rows,
                rows,
            ),
            None => handle.subscription_hub.publish(seq),
        }
    }
    #[cfg(not(feature = "server"))]
    handle.publish_visible_batch(&publish_targets);
    for date in &held_dates {
        handle.set_auto_seal_hold(*date, false);
    }
    // Run the seal the hold postponed (and the ordinary single-date
    // roll): nothing can roll back now. Background build; the job
    // carries the handle so a vacuuming seal can adjust the catalog's
    // visible watermark.
    if let Some(newest) = publish_targets.iter().map(|(d, _)| d).max() {
        engine
            .lookup_table(handle.name())
            .expect("table still in catalog")
            .auto_seal_older_bg(*newest);
    }
    // Under record capture the append is deferred: the flush's
    // apply adds these keys (apply_append). Indexing now would
    // leak keys of a statement that may still abort.
    if !super::super::keyed::capture_active() {
        handle.pk_index().insert_keys(&pk_new_keys);
    }
    Ok(total_rows)
}

/// Raft leader append of partitioned typed columns, pipelined
/// (Phase 7b): reserve positional `start_row` s and enqueue the
/// write under the pipeline submit lock (so Raft log order equals
/// reservation order — the SM applies appends positionally), then
/// await THIS write's commit+apply reply WITHOUT holding any lock,
/// letting concurrent writers' commits overlap. Commit-before-apply
/// is unchanged: the reply only arrives after the entry commits and
/// the leader SM applies it, and we additionally wait for
/// `applied >= log_idx + 1` before reporting success. Any failure
/// after reservation poisons the pipeline (see
/// `RaftRuntime::pipeline_complete`); the next reserver drains and
/// reseeds counters from the fully-applied log.
#[cfg(feature = "server")]
fn raft_append_partitioned(
    engine: &crate::Engine,
    rt: &crate::repl::raft::RaftRuntime,
    state: &crate::repl::state::ReplState,
    handle: &TableHandle,
    partitions: Vec<(Date, Vec<ColumnData>)>,
    cancel: Option<&CancelToken>,
) -> Result<u64> {
    rt.ensure_leader_for_write()?;
    let table_name = handle.name().to_string();
    let mut keys_spec: Vec<(String, Date, u64)> = Vec::with_capacity(partitions.len());
    let mut total: u64 = 0;
    for (date, columns) in &partitions {
        let rows = columns.first().map_or(0, ColumnData::len) as u64;
        total += rows;
        keys_spec.push((table_name.clone(), *date, rows));
    }
    let keys: Vec<(String, Date)> = keys_spec.iter().map(|(t, d, _)| (t.clone(), *d)).collect();
    // No token waits: a streaming COPY never touches live files.
    // The submit lock serializes reservation against COPY chunk
    // submits and the commit barrier.
    let prof_submit = crate::repl::raft::RaftProfileTimer::new();
    let rx = {
        rt.ensure_leader_for_write()?;
        check_token(cancel)?;
        // Canonical coordinates (manual-branch parity): wait out a
        // pending VACUUMING seal of any touched partition BEFORE
        // reserving, so the seed below reads the post-vacuum physical
        // count and no publish can fall between reservation and apply.
        {
            let touched_dates: Vec<Date> = partitions.iter().map(|(d, _)| *d).collect();
            wait_vacuum_before_reserve(engine, &table_name, &touched_dates, cancel)?;
        }
        // #496: cancellable submit-lock wait (pre-reserve point).
        let _submit = rt.lock_pipeline_submit_cancellable(&|| check_token(cancel))?;
        // Fresh-handle schema recheck BEFORE reserving (design
        // §5.2): a handle superseded by an ALTER since statement
        // start fails SchemaChanged here — reserving/logging would
        // otherwise land a poison Append that apply discards
        // (silently dropping the leader's own rows). Checked under
        // the submit lock so reservation order == log order holds
        // for the check too.
        {
            let fresh = engine.lookup_table(&table_name)?;
            if fresh.schema() != handle.schema()
                || fresh.cluster_by() != handle.cluster_by()
                || fresh.schema_version() != handle.schema_version()
            {
                return Err(Error::SchemaChanged(format!(
                    "table {table_name:?} schema changed; retry the statement"
                )));
            }
        }
        let reserve_root = engine.root().map(|r| r.to_path_buf());
        let starts = rt.pipeline_reserve_cancellable(
            state,
            &keys_spec,
            &|t, d| {
                // Canonical-coordinate seed (see the manual branch in
                // `append_partitioned`): positional reservation is
                // physical, and a pending VACUUMING seal of this
                // partition must publish before the seed is read — a seal
                // record may have applied between the pre-reserve wait
                // above and this seed. Waiting here (under the submit
                // lock, inner pipeline lock dropped by the reserver) is
                // the rare raced case; the publish never takes either
                // pipeline lock.
                if let Some(root) = &reserve_root {
                    // #496: honour the token here too — the seed
                    // closure returns Result, and a cancel error
                    // fails the reservation before any counter is
                    // seeded (seeds are collected first, above).
                    crate::bg_seal::wait_pending_vacuum_cancellable(
                        root,
                        &[(t.to_string(), d)],
                        &|| check_token(cancel),
                    )?;
                    // #522: a logged VACUUM reaches this same seed
                    // the same way — its record applies (scheduling
                    // the bg job) between the pre-reserve wait and
                    // here, e.g. an INSERT that queued on the submit
                    // lock behind the vacuum's pipeline barrier.
                    // Without this wait the seed reads the
                    // pre-publish physical count and the Append —
                    // proposed after the vacuum record — LogGaps at
                    // apply on every node once the publish shrinks
                    // the partition. Mirrors the manual seed barrier
                    // in `pipeline_submit_insert`.
                    crate::bg_vacuum::wait_pending_vacuum_cancellable(
                        root,
                        &[(t.to_string(), d)],
                        &|| check_token(cancel),
                    )?;
                }
                handle.physical_row_count_for_date(d).map(|n| n as u64)
            },
            &|| check_token(cancel),
        )?;
        let mut entries: Vec<crate::repl::RecordKind> = Vec::with_capacity(partitions.len());
        for ((date, columns), start_row) in partitions.into_iter().zip(starts) {
            entries.push(crate::repl::RecordKind::Append {
                table: table_name.clone(),
                date,
                start_row,
                columns,
            });
        }
        match rt.pipeline_submit(entries) {
            Ok(rx) => rx,
            Err(e) => {
                rt.pipeline_complete(&keys, false);
                return Err(e);
            }
        }
        // `_submit` drops here: reservation + bridge enqueue were
        // atomic w.r.t. other pipelined writers, so log order ==
        // reservation order. The commit/apply wait below holds no lock.
    };
    prof_submit.record(crate::repl::raft::RAFT_PROFILE_ENGINE_SUBMIT);
    // Record capture (atomic upsert flush in flight): `pipeline_submit`
    // was intercepted — the entries are buffered, nothing proposed,
    // and the receiver is preloaded. Complete the reservation slot
    // immediately (the flush barrier must not wait on it) and skip
    // the commit/apply waits (dummy log index 0 would hang them).
    if super::super::keyed::capture_active() {
        let _ = rt.await_pipeline_reply(rx);
        rt.pipeline_complete(&keys, true);
        return Ok(total);
    }
    let prof_await = crate::repl::raft::RaftProfileTimer::new();
    let reply_res = rt.await_pipeline_reply(rx);
    prof_await.record(crate::repl::raft::RAFT_PROFILE_ENGINE_AWAIT_REPLY);
    let log_idx = match reply_res {
        Ok(idx) => idx,
        Err(e) => {
            rt.pipeline_complete(&keys, false);
            return Err(e);
        }
    };
    // Commit-before-apply, made explicit on our side too: do not
    // report success (or release the reservation as reusable) until
    // the leader SM has applied this entry.
    let prof_applied = crate::repl::raft::RaftProfileTimer::new();
    // #526: shared post-commit apply wait (prompt core-stopped error
    // instead of the full 65 s deadline). Any failure here still
    // poisons the pipeline reservation below.
    let applied_res = rt.wait_applied_after_commit_cancellable(state, log_idx, &|| Ok(()));
    prof_applied.record(crate::repl::raft::RAFT_PROFILE_ENGINE_WAIT_APPLIED);
    if let Err(e) = applied_res {
        rt.pipeline_complete(&keys, false);
        return Err(e);
    }
    rt.pipeline_complete(&keys, true);
    Ok(total)
}

/// One INSERT statement's materialised output, before anything is
/// appended: typed per-date partitions plus the RETURNING capture.
/// The autocommit path appends it immediately
/// ([`append_partitioned`]); an explicit transaction block stages
/// it in memory instead (design the transactions design notes).
pub(crate) struct BuiltInsert {
    pub(crate) handle: Arc<TableHandle>,
    pub(crate) schema: Vec<ColumnDef>,
    pub(crate) partitions: Vec<(Date, Vec<ColumnData>)>,
    pub(crate) total: u64,
    pub(crate) capture_returning: bool,
    pub(crate) returning_cols: Vec<ColumnData>,
    /// `INSERT... ON CONFLICT` on a keyed table: `returning_cols`
    /// holds the materialised proposed rows and the statement runs
    /// through `execute_insert_on_conflict` instead of a plain append.
    pub(crate) upsert: bool,
    /// Replicated staged INSERT with RETURNING: detached-overlay
    /// snapshot resolving the capture's not-yet-interned strings
    /// (the live dictionary stays untouched until COMMIT applies in
    /// log order on every node). `None` on every other path.
    pub(crate) returning_snapshot: Option<Arc<SymSnapshot>>,
}

pub(super) fn execute_insert<'a>(
    engine: &crate::Engine,
    insert: &'a InsertPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let built = build_insert_partitions(engine, insert, dict, now_ns, stats, false)?;
    if built.upsert {
        return execute_insert_on_conflict(
            engine,
            insert,
            &built.handle,
            &built.schema,
            &built.returning_cols,
            dict,
            now_ns,
            stats,
        );
    }
    let total = built.total;
    let capture_returning = built.capture_returning;
    append_partitioned(
        engine,
        &built.handle,
        built.partitions,
        stats.cancel_token(),
    )?;
    if capture_returning {
        return Ok(QueryResult::Rows(returning_result(
            engine,
            &built.schema,
            &insert.returning,
            &built.returning_cols,
            total as usize,
            now_ns,
        )?));
    }
    Ok(QueryResult::Command {
        tag: "INSERT".to_string(),
        rows_affected: total,
    })
}

pub(crate) fn build_insert_partitions(
    engine: &crate::Engine,
    insert: &InsertPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
    staged: bool,
) -> Result<BuiltInsert> {
    let handle = engine.lookup_table(&insert.table)?;
    let schema = handle.schema().to_vec();
    // Refuse ingest into a serial table in Raft mode (including tables
    // created before this node joined the cluster).
    reject_serial_in_raft(engine, &schema)?;
    let target_indexes = resolve_target_indexes(&schema, insert.target_columns.as_deref())?;
    let designated = handle.designated_ts_index();
    let mut builder = PartitionedColumns::new_with_sequences(
        schema.clone(),
        &target_indexes,
        designated,
        Some(engine.sequences()),
    );
    builder.attach_enforcement(engine, &handle, dict, now_ns)?;
    // F2: PostgreSQL maps a value tuple with no column list onto the first
    // N columns and defaults the trailing ones. Restrict the relaxation to
    // tables that actually have GENERATED columns: ordinary tables keep the
    // engine's exact-count rule (relied on by the SQL compatibility suites).
    if insert.target_columns.is_none() && builder.has_generated {
        builder.allow_fewer_values();
    }
    // RETURNING capture: the builder records each row's *materialised*
    // values (including defaults such as serial nextval) in schema order.
    // ON CONFLICT on a keyed table also captures (it needs the
    // materialised proposed rows); an unkeyed DO NOTHING (no target)
    // stays a plain INSERT.
    let want_returning = !insert.returning.is_empty();
    let capture_returning = want_returning;
    // ON CONFLICT runs the conflict-aware path on keyed tables
    // (PRIMARY KEY arbiter) and on any table with a UNIQUE
    // secondary index (secondary arbiter, or no-target DO NOTHING
    // catching conflicts on ANY unique index — PG semantics,
    // MED-2). No-target DO NOTHING on a table with no unique index
    // at all stays a plain INSERT (nothing can conflict).
    let has_unique_secondary = engine
        .indexes_for_table(handle.name())
        .iter()
        .any(|i| i.def.unique);
    let upsert_mode = insert.on_conflict.is_some() && (handle.is_keyed() || has_unique_secondary);
    if want_returning || upsert_mode {
        builder.enable_returning_capture();
    }

    match &insert.source {
        InsertSource::Values(rows) => {
            let chunk = ChunkView {
                slices: Vec::new(),
                len: 1,
                deleted: None,
                base_row: 0,
                dict: dict.as_ref(),
                now_ns,
            };
            // Building rows is side-effect free, so cancellation is
            // honoured throughout; nothing is appended on cancel.
            // temporal values are tagged by their planned type
            // (`from_value_typed` below) and the ingest funnel applies
            // the session-zone assignment cast centrally — this also
            // covers bound parameters, which substitute to typed
            // literals before planning.
            for (ri, row) in rows.iter().enumerate() {
                if ri & (CHUNK_ROWS - 1) == 0 {
                    stats.check_cancel()?;
                }
                // Keep `values` alive until `push_row` returns: text
                // scalars borrow their String. DEFAULT cells skip
                // evaluation entirely and carry the marker that makes
                // `push_row` resolve the column's declared default.
                let mut values = Vec::with_capacity(row.len());
                for expr in row {
                    if matches!(expr, Expr::Default) {
                        values.push(Value::Null); // placeholder, never read
                    } else {
                        let vector = eval_expr(expr, &chunk)?;
                        values.push(vector.get_value(0, dict));
                    }
                }
                let mut scalars = Vec::with_capacity(row.len());
                for (expr, value) in row.iter().zip(&values) {
                    if matches!(expr, Expr::Default) {
                        scalars.push(RawScalar::Default);
                    } else {
                        scalars.push(RawScalar::from_value_typed(value, expr.ty()));
                    }
                }
                builder.push_row(&scalars)?;
            }
        }
        InsertSource::Query(select) => {
            // Inside an explicit block (`staged`) the source SELECT
            // reads through the scan overlay, so staged rows of the
            // source table are visible here exactly as committed
            // ones are (the transactions design notes read-your-own-writes); the
            // result then stages invisibly like any other INSERT.
            // Full SELECT first so INSERT INTO t SELECT... FROM t reads
            // a consistent snapshot. The SELECT runs under the same
            // token; the append below is the point of no return.
            let mut inner_stats = ExecStats {
                cancel_token: stats.cancel_token.clone(),
                ..ExecStats::default()
            };
            let rs = execute_query(engine, select, dict, now_ns, &mut inner_stats)?;
            stats.check_cancel()?;
            // Push straight from the columnar result set: `rs.rows()`
            // would build one `Vec<Value>` and clone every text/symbol
            // cell per row (50M allocations for a 10M-row INSERT..SELECT).
            // One reusable scratch vector borrows each cell instead.
            let nrows = rs.row_count();
            // chunk-level append when eligible (per-column
            // temporal plans decided once, zone resolved once);
            // per-row `push_row` otherwise (defaults, GENERATED,
            // RETURNING capture, non-temporal sources).
            if builder.bulk_eligible(&rs.columns, nrows) {
                builder.push_rows_bulk(&rs.columns, nrows, stats.cancel_token())?;
            } else {
                let mut scalars: Vec<RawScalar<'_>> = Vec::with_capacity(rs.columns.len());
                for ri in 0..nrows {
                    if ri & (CHUNK_ROWS - 1) == 0 {
                        stats.check_cancel()?;
                    }
                    scalars.clear();
                    for col in rs.columns.iter() {
                        // `from_result_column` tags temporal cells by
                        // result-column kind; the ingest funnel applies
                        // the assignment cast centrally in `push_typed`.
                        scalars.push(RawScalar::from_result_column(col, ri));
                    }
                    builder.push_row(&scalars)?;
                }
            }
        }
    }

    let total = builder.total_rows();
    let returning_cols = if want_returning || upsert_mode {
        builder.take_returning_capture()
    } else {
        Vec::new()
    };
    let partitions = builder.take_partitions();
    let mut returning_snapshot = None;
    // Staged rows and upsert-proposed rows bypass the ordinary
    // `append_partitioned` validation (staging defers the append to
    // COMMIT; upsert rows are filtered by conflict resolution), so
    // validate them here before returning.
    if (staged || upsert_mode) && !partitions.is_empty() {
        super::super::constraints::validate_partitions(engine, &handle, &partitions, dict, now_ns)?;
    }
    if staged && capture_returning {
        // The rows will not be appended (hence not interned) until
        // COMMIT, but RETURNING must resolve their symbols now.
        if engine.replication().is_some() {
            // Replicated: never intern at execution time (the ids
            // would precede the commit record's log position while
            // followers intern at apply — dictionary divergence).
            // Resolve the capture through a detached overlay
            // snapshot instead; the strings enter the live
            // dictionary in log order when the commit applies.
            let mut strings: Vec<String> = Vec::new();
            for col in &returning_cols {
                if let ColumnData::SymbolStr(values) = col {
                    for v in values.iter().flatten() {
                        strings.push(v.clone());
                    }
                }
            }
            returning_snapshot = Some(engine.symbol_snapshot_with_overlay(&strings));
        } else {
            // Standalone: interning is append-only and harmless if
            // the block later rolls back (the ids simply stay
            // unused, as with a failed autocommit INSERT that got
            // partway through apply).
            for (def, col) in schema.iter().zip(returning_cols.iter()) {
                let _ = intern_successor_symbols(engine, def, col)?;
            }
        }
    }
    Ok(BuiltInsert {
        handle,
        schema,
        partitions,
        total,
        capture_returning,
        returning_cols,
        upsert: upsert_mode,
        returning_snapshot,
    })
}

#[cfg(test)]
pub(crate) fn upsert_scan_path_count_for_test() -> u64 {
    UPSERT_SCAN_PATH_COUNT.with(|c| c.get())
}

#[cfg(test)]
fn note_upsert_scan_path_for_test() {
    UPSERT_SCAN_PATH_COUNT.with(|c| c.set(c.get() + 1));
}

/// `INSERT … ON CONFLICT` execution on a keyed table. The proposed
/// rows arrive materialised (defaults/serial resolved by the
/// builder capture). Under the table's delete+commit locks (always
/// in that order; reentrant, so the nested UPDATEs below can take
/// them again): NULL keys error 23502; each proposed row is matched
/// against the live rows by canonical key; `DO NOTHING` skips
/// conflicts (existing or earlier in the same batch), `DO UPDATE`
/// applies the combined-scope assignments — `EXCLUDED` columns
/// substituted with the proposed literals, the WHERE combined with
/// PK equality — through the ordinary UPDATE machinery. Accepted
/// rows append through the ordinary seam (which re-checks keys).
/// `rows_affected` counts inserted + updated rows; RETURNING merges
/// inserted and updated projections in input order.
#[allow(unused_assignments)] // _commit_guard release/reacquire around inner calls
fn execute_insert_on_conflict(
    engine: &crate::Engine,
    insert: &InsertPlan,
    handle: &TableHandle,
    schema: &[ColumnDef],
    proposed_cols: &[ColumnData],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let oc = insert
        .on_conflict
        .as_ref()
        .expect("upsert mode implies an ON CONFLICT plan");
    let pk_names = handle.primary_key().to_vec();
    let pk_indexes = handle.primary_key_indexes();
    let n = schema.len();
    // Inside an explicit transaction block on a disk table, both
    // halves of the upsert are transactional (issue #125): updates
    // stage in the disk overlay (execute_update's explicit-tx arm)
    // and accepted inserts stage in the session buffer below,
    // instead of appending immediately. In-memory tables keep the
    // ordinary append, which lands in the session shadow and rolls
    // back with it.
    let stage_in_tx = engine.explicit_tx_is_active_current() && !handle.is_in_memory();
    let cancel_owned = stats.cancel_token.clone();
    let cancel = cancel_owned.as_deref();
    let _delete_lock = handle.delete_guard(cancel)?;
    // Held across the statement EXCEPT around inner execute_update/
    // execute_delete calls: those wait for background seals to
    // settle, and a seal publish needs this very guard — holding it
    // across would deadlock (seal publish <-> settle wait). The
    // delete guard stays held throughout, fencing same-table
    // writers; a seal landing in the gap surfaces as a retryable
    // SchemaChanged from the inner statement's layout recheck.
    // #496: cancellable initial acquire (pre-mutation: phase 1
    // below is read-only classification).
    let mut _commit_guard = Some(handle.commit_guard_cancellable(cancel)?);
    check_token(cancel)?;
    let symbols = engine.symbol_snapshot();
    let proposed_rows = super::super::keyed::column_data_rows(schema, proposed_cols, &symbols)?;
    for row in &proposed_rows {
        for &idx in &pk_indexes {
            if matches!(row.get(idx), Some(Value::Null) | None) {
                return Err(Error::NotNull(format!(
                    "column {:?} of relation {:?} must not be null (PRIMARY KEY)",
                    schema[idx].name,
                    handle.name()
                )));
            }
        }
    }
    // Conflict test against the in-memory key index (O(1) per row);
    // only an overflowed index falls back to scanning live keys.
    let scan_set: Option<std::collections::HashSet<Vec<u8>>> = if handle.pk_index().is_overflowed()
    {
        Some(super::super::keyed::existing_key_set(
            engine,
            &insert.table,
            &pk_names,
        )?)
    } else {
        None
    };
    let is_conflict = |key: &[u8]| -> bool {
        match &scan_set {
            Some(s) => s.contains(key),
            None => handle.pk_index().contains(key),
        }
    };
    enum Outcome {
        Skipped,
        Inserted(usize),
        Updated(Vec<Vec<Value>>),
    }
    /// Phase-1 classification (no mutation yet).
    enum Action {
        Skipped,
        Inserted(usize),
        Update(usize),
    }
    let mut actions: Vec<Action> = Vec::with_capacity(proposed_rows.len());
    let mut batch_seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    // Fast-path DO UPDATE second-occurrence tracking (PG semantics):
    // keys inserted by an earlier proposed row, and keys of existing
    // rows an earlier occurrence actually updated (WHERE held). A
    // later occurrence of either errors 21000 whatever its own WHERE
    // says; WHERE-skipped earlier occurrences do not count, so a
    // false-then-true pair updates on the second occurrence.
    let mut do_update_inserted: std::collections::HashSet<Vec<u8>> =
        std::collections::HashSet::new();
    let mut do_update_updated: std::collections::HashSet<Vec<u8>> =
        std::collections::HashSet::new();
    let mut any_update = false;
    // Phase-1 captures for the batched Phase-2 path (indexed by
    // proposed row): the existing row, the evaluated new values and
    // the DO UPDATE WHERE verdict. Filled on both Phase-1 paths so
    // the batched apply needs no re-evaluation.
    let mut captured_existing: Vec<Option<Vec<Value>>> = vec![None; proposed_rows.len()];
    let mut captured_new: Vec<Option<Vec<(usize, Value)>>> = vec![None; proposed_rows.len()];
    let mut captured_where: Vec<Option<bool>> = vec![None; proposed_rows.len()];
    // ── Constraint set + arbiter (MED-2) ───────────────────────
    // The fast path below (keyed table, PRIMARY KEY arbiter or
    // no-target, no UNIQUE secondary index) keeps its O(1)
    // pk-index classification. Everything else — a secondary
    // unique arbiter, no-target DO NOTHING on a table with
    // secondary uniques, any ON CONFLICT on an unkeyed table —
    // classifies against a one-time snapshot of the live rows,
    // with PostgreSQL precedence (verified on PG 18.7): an
    // arbiter-index hit decides the row (skip for DO NOTHING,
    // update that row for DO UPDATE) WITHOUT consulting the other
    // unique indexes; only on the insert path do other-index
    // conflicts raise 23505.
    let secondary_defs: Vec<super::super::indexes::IndexDef> = engine
        .indexes_for_table(handle.name())
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();
    let set_eq = |a: &[usize], b: &[usize]| -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut x = a.to_vec();
        let mut y = b.to_vec();
        x.sort_unstable();
        y.sort_unstable();
        x == y
    };
    let arbiter_is_pk =
        oc.has_target && !pk_indexes.is_empty() && set_eq(&oc.arbiter_indexes, &pk_indexes);
    let fast_shape =
        handle.is_keyed() && secondary_defs.is_empty() && (!oc.has_target || arbiter_is_pk);
    // Staged rows (this block's earlier inserts) and disk-overlay
    // updates/deletes are invisible to the pk_index fast path. An
    // in-block disk upsert therefore keeps the O(1) pk-index
    // classification only when this block cannot have changed the
    // answer FOR THE PROPOSED KEYS: the pk index is not overflowed,
    // no staged row carries a proposed key, and no disk-overlay
    // dirty position carries a proposed key (see
    // `disk_overlay_pk_intersects` for the invariant; an unbounded
    // dirty set falls back to the scan). An earlier DELETE/UPDATE
    // of OTHER keys no longer forces the scan. Every other in-block
    // case classifies against a scan of the overlaid live rows,
    // exactly as before.
    let mut use_scan_path = !fast_shape;
    if stage_in_tx && fast_shape {
        use_scan_path = scan_set.is_some()
            || disk_overlay_pk_intersects(
                engine,
                handle,
                schema,
                &pk_indexes,
                &proposed_rows,
                dict,
            )
            || staged_pk_intersects(engine, handle, schema, &pk_indexes, &proposed_rows, dict);
    }
    struct ScanConstraint {
        indexes: Vec<usize>,
        def: Option<super::super::indexes::IndexDef>,
    }
    let mut scan_constraints: Vec<ScanConstraint> = Vec::new();
    if handle.is_keyed() {
        scan_constraints.push(ScanConstraint {
            indexes: pk_indexes.clone(),
            def: None,
        });
    }
    for def in &secondary_defs {
        if let Some(idxs) = def.column_indexes(schema) {
            scan_constraints.push(ScanConstraint {
                indexes: idxs,
                def: Some(def.clone()),
            });
        }
    }
    let arbiter_constraint: Option<usize> = if oc.has_target {
        scan_constraints
            .iter()
            .position(|c| set_eq(&c.indexes, &oc.arbiter_indexes))
    } else {
        None
    };
    let constraint_violation = |ci: usize| -> Error {
        match &scan_constraints[ci].def {
            Some(def) => super::super::indexes::unique_violation_index(def),
            None => {
                super::super::keyed::unique_violation_named(&handle.pk_constraint_name(), &pk_names)
            }
        }
    };
    if use_scan_path {
        #[cfg(test)]
        note_upsert_scan_path_for_test();
        // Phase 1 (scan classification): snapshot live rows once,
        // index them by every unique constraint, then classify
        // each proposed row (PG precedence above). Pre-evaluate
        // DO UPDATE assignments/WHERE against the snapshot row,
        // exactly as the fast path does against its lookup.
        let all_cols: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
        let existing_rows = super::super::keyed::scan_rows(engine, handle.name(), &all_cols)?;
        let mut existing_maps: Vec<std::collections::HashMap<Vec<u8>, usize>> =
            Vec::with_capacity(scan_constraints.len());
        for c in &scan_constraints {
            let mut m: std::collections::HashMap<Vec<u8>, usize> = Default::default();
            for (ri, row) in existing_rows.iter().enumerate() {
                if let Some(k) = super::super::indexes::ordered_key_of(row, &c.indexes) {
                    m.entry(k).or_insert(ri);
                }
            }
            existing_maps.push(m);
        }
        let mut batch_inserted: Vec<std::collections::HashSet<Vec<u8>>> = scan_constraints
            .iter()
            .map(|_| std::collections::HashSet::new())
            .collect();
        // Arbiter keys of pre-existing rows this statement has
        // already updated (their DO UPDATE WHERE held). A later
        // occurrence of such a key errors (21000) regardless of its
        // own WHERE; a key whose earlier occurrences were all
        // WHERE-skipped may still be updated by a later one
        // (PostgreSQL semantics, verified on PG 18.7).
        let mut arbiter_updated: std::collections::HashSet<Vec<u8>> =
            std::collections::HashSet::new();
        for (i, proposed) in proposed_rows.iter().enumerate() {
            check_token(cancel)?;
            let keys: Vec<Option<Vec<u8>>> = scan_constraints
                .iter()
                .map(|c| super::super::indexes::ordered_key_of(proposed, &c.indexes))
                .collect();
            match &oc.action {
                OnConflictActionPlan::DoNothing => {
                    let mut skip = false;
                    if let Some(ai) = arbiter_constraint {
                        if let Some(k) = &keys[ai] {
                            if existing_maps[ai].contains_key(k) || batch_inserted[ai].contains(k) {
                                skip = true;
                            }
                        }
                        if !skip {
                            for ci in 0..scan_constraints.len() {
                                if ci == ai {
                                    continue;
                                }
                                if let Some(k) = &keys[ci] {
                                    if existing_maps[ci].contains_key(k)
                                        || batch_inserted[ci].contains(k)
                                    {
                                        return Err(constraint_violation(ci));
                                    }
                                }
                            }
                        }
                    } else {
                        for (ci, k) in keys.iter().enumerate() {
                            if let Some(k) = k {
                                if existing_maps[ci].contains_key(k)
                                    || batch_inserted[ci].contains(k)
                                {
                                    skip = true;
                                    break;
                                }
                            }
                        }
                    }
                    if skip {
                        actions.push(Action::Skipped);
                    } else {
                        for (ci, k) in keys.iter().enumerate() {
                            if let Some(k) = k {
                                batch_inserted[ci].insert(k.clone());
                            }
                        }
                        actions.push(Action::Inserted(i));
                    }
                }
                OnConflictActionPlan::DoUpdate {
                    assignments,
                    where_expr,
                } => {
                    let ai = arbiter_constraint.expect("DO UPDATE requires an arbiter");
                    let arbiter_key = keys[ai].clone();
                    if let Some(k) = &arbiter_key {
                        // Second occurrence of an arbiter key this
                        // statement already affected: inserted by an
                        // earlier proposed row, or updated by an
                        // earlier occurrence whose WHERE held. Both
                        // error 21000 whatever this occurrence's WHERE
                        // says (PG 18.7 verified). Earlier
                        // WHERE-skipped occurrences do not count.
                        if batch_inserted[ai].contains(k) || arbiter_updated.contains(k) {
                            return Err(Error::TypeError(
                                "ON CONFLICT DO UPDATE command cannot affect row a second time"
                                    .into(),
                            ));
                        }
                    }
                    let arbiter_existing = arbiter_key
                        .as_ref()
                        .and_then(|k| existing_maps[ai].get(k).copied());
                    if let Some(er) = arbiter_existing {
                        any_update = true;
                        let existing_row = &existing_rows[er];
                        let chunk = ChunkView {
                            slices: Vec::new(),
                            len: 1,
                            deleted: None,
                            base_row: 0,
                            dict: dict.as_ref(),
                            now_ns,
                        };
                        // WHERE first: PostgreSQL evaluates the SET
                        // assignments only for a row the WHERE lets
                        // through (a WHERE-false row's SET is never
                        // evaluated — a division by zero there does
                        // not fire).
                        let where_ok = if let Some(w) = where_expr {
                            let sub = super::super::keyed::substitute_excluded(w, n, proposed);
                            let sub =
                                super::super::keyed::substitute_excluded(&sub, 0, existing_row);
                            eval_bool_literal_expr(&sub, dict, now_ns)?
                        } else {
                            true
                        };
                        captured_where[i] = Some(where_ok);
                        captured_existing[i] = Some(existing_row.clone());
                        if where_ok {
                            if let Some(k) = &arbiter_key {
                                arbiter_updated.insert(k.clone());
                            }
                            let mut new_values: Vec<(usize, Value)> =
                                Vec::with_capacity(assignments.len());
                            for (col_idx, e) in assignments {
                                let sub = super::super::keyed::substitute_excluded(e, n, proposed);
                                let sub =
                                    super::super::keyed::substitute_excluded(&sub, 0, existing_row);
                                let vector = eval_expr(&sub, &chunk)?;
                                new_values.push((*col_idx, vector.get_value(0, dict)));
                            }
                            captured_new[i] = Some(new_values);
                        }
                        actions.push(Action::Update(i));
                        continue;
                    }
                    for ci in 0..scan_constraints.len() {
                        if ci == ai {
                            continue;
                        }
                        if let Some(k) = &keys[ci] {
                            if existing_maps[ci].contains_key(k) || batch_inserted[ci].contains(k) {
                                return Err(constraint_violation(ci));
                            }
                        }
                    }
                    for (ci, k) in keys.iter().enumerate() {
                        if let Some(k) = k {
                            batch_inserted[ci].insert(k.clone());
                        }
                    }
                    actions.push(Action::Inserted(i));
                }
            }
        }
    } else {
        // Phase 1: classify every proposed row and (for DO UPDATE
        // conflicts) pre-evaluate assignments/WHERE against the stored
        // row. Nothing has mutated yet, so any error here — NULL key (above),
        // within-batch duplicate, evaluation failure — aborts the whole
        // statement cleanly.
        // Batched Phase 1: with more than the threshold of conflicts,
        // snapshot the live rows ONCE and index them by canonical
        // key, instead of a per-row pk_lookup_sql SELECT (each a
        // full partition scan). First row per key wins, matching
        // the lookup's scan order.
        let (snapshot_rows, snapshot_map): SnapshotIndex =
            if matches!(oc.action, OnConflictActionPlan::DoUpdate { .. }) {
                let conflict_count = proposed_rows
                    .iter()
                    .filter(|row| is_conflict(&super::super::keyed::encode_key(row, &pk_indexes)))
                    .count();
                if conflict_count > BATCH_CONFLICT_THRESHOLD {
                    let all_cols: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
                    let rows = super::super::keyed::scan_rows(engine, &insert.table, &all_cols)?;
                    let mut map: std::collections::HashMap<Vec<u8>, usize> =
                        std::collections::HashMap::with_capacity(rows.len());
                    for (ri, row) in rows.iter().enumerate() {
                        map.entry(super::super::keyed::encode_key(row, &pk_indexes))
                            .or_insert(ri);
                    }
                    (Some(rows), Some(map))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };
        for (i, proposed) in proposed_rows.iter().enumerate() {
            check_token(cancel)?;
            let key = super::super::keyed::encode_key(proposed, &pk_indexes);
            let dup_in_batch = batch_seen.contains(&key);
            match &oc.action {
                OnConflictActionPlan::DoNothing => {
                    if dup_in_batch || is_conflict(&key) {
                        actions.push(Action::Skipped);
                    } else {
                        batch_seen.insert(key);
                        actions.push(Action::Inserted(i));
                    }
                }
                OnConflictActionPlan::DoUpdate {
                    assignments,
                    where_expr,
                } => {
                    // PostgreSQL: "ON CONFLICT DO UPDATE command
                    // cannot affect row a second time" (21000) when
                    // this key was already inserted by an earlier
                    // proposed row, or already updated by an earlier
                    // occurrence whose WHERE held — whatever this
                    // occurrence's own WHERE says. Earlier
                    // WHERE-skipped occurrences leave the row
                    // untouched and do not count.
                    if do_update_inserted.contains(&key) || do_update_updated.contains(&key) {
                        return Err(Error::TypeError(
                            "ON CONFLICT DO UPDATE command cannot affect row a second time".into(),
                        ));
                    }
                    let _ = dup_in_batch;
                    if !is_conflict(&key) {
                        do_update_inserted.insert(key.clone());
                        actions.push(Action::Inserted(i));
                        continue;
                    }
                    any_update = true;
                    // Fetch the stored row for pre-evaluation: from
                    // the one-time snapshot when batched, else the
                    // historic per-row lookup.
                    let existing_row: Vec<Value> = match (&snapshot_rows, &snapshot_map) {
                        (Some(rows), Some(map)) => {
                            let key = super::super::keyed::encode_key(proposed, &pk_indexes);
                            match map.get(&key) {
                                Some(&ri) => rows[ri].clone(),
                                None => {
                                    return Err(Error::TypeError(format!(
                                        "internal: ON CONFLICT row vanished for {:?} during pre-evaluation",
                                        handle.name()
                                    )))
                                }
                            }
                        }
                        _ => {
                            let sql = super::super::keyed::pk_lookup_sql(
                                schema,
                                &pk_indexes,
                                &insert.table,
                                proposed,
                            );
                            match engine.execute(&sql)? {
                                QueryResult::Rows(rs) => {
                                    rs.rows().into_iter().next().ok_or_else(|| {
                                        Error::TypeError(format!(
                                            "internal: ON CONFLICT row vanished for {:?} during pre-evaluation",
                                            handle.name()
                                        ))
                                    })?
                                }
                                other => {
                                    return Err(Error::TypeError(format!(
                                        "internal: ON CONFLICT pre-evaluation scan returned {other:?}"
                                    )))
                                }
                            }
                        }
                    };
                    let chunk = ChunkView {
                        slices: Vec::new(),
                        len: 1,
                        deleted: None,
                        base_row: 0,
                        dict: dict.as_ref(),
                        now_ns,
                    };
                    // WHERE first (scan-path parity): a WHERE-false
                    // occurrence neither evaluates its SET clause nor
                    // counts as affecting the row for a later
                    // occurrence of the same key.
                    let where_ok = if let Some(w) = where_expr {
                        let sub = super::super::keyed::substitute_excluded(w, n, proposed);
                        let sub = super::super::keyed::substitute_excluded(&sub, 0, &existing_row);
                        eval_bool_literal_expr(&sub, dict, now_ns)?
                    } else {
                        true
                    };
                    captured_where[i] = Some(where_ok);
                    captured_existing[i] = Some(existing_row.clone());
                    if where_ok {
                        do_update_updated.insert(key.clone());
                        let mut new_values: Vec<(usize, Value)> =
                            Vec::with_capacity(assignments.len());
                        for (col_idx, e) in assignments {
                            let sub = super::super::keyed::substitute_excluded(e, n, proposed);
                            let sub =
                                super::super::keyed::substitute_excluded(&sub, 0, &existing_row);
                            let vector = eval_expr(&sub, &chunk)?;
                            new_values.push((*col_idx, vector.get_value(0, dict)));
                        }
                        captured_new[i] = Some(new_values);
                    }
                    actions.push(Action::Update(i));
                }
            }
        }
    }
    // ── Batched Phase 2 plan ────────────────────────────────
    // With more than the threshold of updates, apply them through
    // ONE execute_update scan keyed by the arbiter (precomputed
    // Phase-1 values), instead of one execute_update per row (each
    // rescanning every partition and committing its own patches).
    // Eligibility keeps every exotic shape on the per-row path:
    // generated columns, sequence-allocating SET/WHERE, arbiter
    // types outside the plain scalar set, and RETURNING items that
    // need chunk-level evaluation.
    let batch_arbiter_indexes: Vec<usize> = if use_scan_path {
        oc.arbiter_indexes.clone()
    } else {
        pk_indexes.clone()
    };
    let mut batch_update: Option<BatchConflictUpdate> = None;
    if let OnConflictActionPlan::DoUpdate {
        assignments,
        where_expr,
    } = &oc.action
    {
        let update_idxs: Vec<usize> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Update(i) => Some(*i),
                _ => None,
            })
            .collect();
        let types_ok = batch_arbiter_indexes.iter().all(|&idx| {
            matches!(
                schema[idx].ty,
                ColumnType::Bool
                    | ColumnType::Short
                    | ColumnType::Int
                    | ColumnType::Long
                    | ColumnType::Real
                    | ColumnType::Float
                    | ColumnType::Symbol
                    | ColumnType::Timestamp
                    | ColumnType::Numeric
                    | ColumnType::Uuid
            )
        });
        let eligible = update_idxs.len() > BATCH_CONFLICT_THRESHOLD
            && handle.enforcement().generated.is_empty()
            && !assignments.iter().any(|(_, e)| expr_uses_sequence(e))
            && !where_expr.as_ref().is_some_and(expr_uses_sequence)
            && types_ok
            && insert
                .returning
                .iter()
                .all(|item| !expr_contains_special(&item.expr))
            && update_idxs
                .iter()
                .all(|&i| captured_existing[i].is_some() && captured_new[i].is_some());
        if eligible {
            let ordered = use_scan_path;
            let mut by_key: std::collections::HashMap<Vec<u8>, usize> =
                std::collections::HashMap::with_capacity(update_idxs.len());
            let mut batch_actions: Vec<BatchConflictAction> = Vec::with_capacity(update_idxs.len());
            let mut build_ok = true;
            for &i in &update_idxs {
                for (col_idx, v) in captured_new[i].as_ref().unwrap() {
                    check_update_serial_null(&schema[*col_idx], v)?;
                }
                let key = if ordered {
                    super::super::indexes::ordered_key_of(&proposed_rows[i], &batch_arbiter_indexes)
                } else {
                    Some(super::super::keyed::encode_key(
                        &proposed_rows[i],
                        &batch_arbiter_indexes,
                    ))
                };
                let Some(key) = key else {
                    build_ok = false;
                    break;
                };
                let slot = batch_actions.len();
                by_key.insert(key, slot);
                batch_actions.push(BatchConflictAction {
                    new_values: if captured_where[i] == Some(true) {
                        captured_new[i].clone()
                    } else {
                        None
                    },
                });
            }
            if build_ok {
                batch_update = Some(BatchConflictUpdate {
                    arbiter_indexes: batch_arbiter_indexes.clone(),
                    ordered,
                    by_key,
                    actions: batch_actions,
                });
            }
        }
    }
    // Phase 2: apply. On replicated nodes, a statement that updates
    // runs under record capture: every UpdateCommit/Append it emits
    // is buffered and flushed as ONE Batch frame, so the statement
    // is all-or-nothing on the leader, after restart replay, and on
    // every follower. Any error before the flush discards the buffer
    // (nothing was applied — the seams defer apply while capturing).
    let replicated = repl_wal_ready(engine)?;
    // In-block disk upserts commit through the single TxDmlCommit
    // built from the staged buffer + disk overlay at COMMIT, so
    // there is nothing to capture/flush here (a flushed Append
    // would apply the insert half immediately, issue #125).
    let capture = replicated && any_update && !stage_in_tx;
    if capture {
        super::super::keyed::capture_begin();
    }
    // Dictionary for the batched scan: the same selection the
    // per-row loop makes for its first inner update (the single
    // batched update has no intra-statement predecessors, so the
    // pre-statement snapshot decodes every predecessor patch).
    let batch_dict: Arc<SymSnapshot> =
        if engine.explicit_tx_is_active_current() && engine.replication().is_some() {
            let sid = super::super::sequences::current_session_id();
            match engine.explicit_tx_staged_snapshot(sid) {
                Some(snap) => snap,
                None => engine.symbol_snapshot(),
            }
        } else if let Some(snap) = super::super::keyed::capture_overlay_snapshot() {
            snap
        } else {
            engine.symbol_snapshot()
        };
    let mut outcomes: Vec<Outcome> = Vec::with_capacity(actions.len());
    let mut updated_count: u64 = 0;
    let mut apply_err: Option<Error> = None;
    if let Some(batch) = &batch_update {
        // Release the commit guard around execute_update
        // (seal-settle deadlock — see decl comment).
        _commit_guard = None;
        let referenced_cols: BTreeSet<usize> = batch.arbiter_indexes.iter().copied().collect();
        let step = execute_update(
            engine,
            &insert.table,
            &[],
            None,
            &referenced_cols,
            &[],
            &batch_dict,
            now_ns,
            stats,
            Some(batch),
        );
        // Plain reacquire, deliberately (#496): the inner update
        // already committed/logged (standalone) — aborting this
        // wait on cancel would strand a partial upsert (updates
        // landed, inserts never run). Past the point of no return
        // the statement completes like the append itself.
        _commit_guard = Some(handle.commit_guard());
        match step {
            Ok(result) => {
                let (affected, _) = rows_affected_and_rows(result)?;
                updated_count += affected;
                for action in &actions {
                    match action {
                        Action::Skipped => outcomes.push(Outcome::Skipped),
                        Action::Inserted(i) => outcomes.push(Outcome::Inserted(*i)),
                        Action::Update(i) => {
                            if captured_where[*i] == Some(true) {
                                let rows = batch_returning_rows(
                                    &insert.returning,
                                    captured_existing[*i].as_ref().unwrap(),
                                    captured_new[*i].as_ref().unwrap(),
                                    &batch_dict,
                                    now_ns,
                                )?;
                                outcomes.push(Outcome::Updated(rows));
                            } else {
                                outcomes.push(Outcome::Updated(Vec::new()));
                            }
                        }
                    }
                }
            }
            Err(e) => {
                apply_err = Some(e);
            }
        }
    }
    if apply_err.is_none() && batch_update.is_none() {
        for action in &actions {
            match action {
                Action::Skipped => outcomes.push(Outcome::Skipped),
                Action::Inserted(i) => outcomes.push(Outcome::Inserted(*i)),
                Action::Update(i) => {
                    let proposed = &proposed_rows[*i];
                    let OnConflictActionPlan::DoUpdate {
                        assignments,
                        where_expr,
                    } = &oc.action
                    else {
                        unreachable!("Update action implies DO UPDATE plan")
                    };
                    let substituted: Vec<(usize, Expr)> = assignments
                        .iter()
                        .map(|(idx, e)| {
                            (
                                *idx,
                                super::super::keyed::substitute_excluded(e, n, proposed),
                            )
                        })
                        .collect();
                    // Arbiter-key columns of the conflicting stored row
                    // equal the proposed row's by definition of the
                    // conflict (PRIMARY KEY on the fast path, the
                    // matched unique index on the scan path — MED-2).
                    let where_indexes: &[usize] = if use_scan_path {
                        &oc.arbiter_indexes
                    } else {
                        &pk_indexes
                    };
                    let pk_where =
                        super::super::keyed::pk_equality_where(schema, where_indexes, proposed)
                            .ok_or_else(|| {
                                Error::TypeError(
                                    "internal: cannot build ON CONFLICT arbiter equality".into(),
                                )
                            });
                    // Dictionary snapshot for this inner UPDATE: an
                    // earlier inner update of
                    // THIS statement may have encoded brand-new symbols
                    // into its seeded patch, and the next inner update
                    // decodes that predecessor patch — and evaluates
                    // WHERE/assignments against rows it touched —
                    // against the snapshot it is handed. The source must
                    // be the SAME detached snapshot that encoded those
                    // cells, never a refresh of the live dictionary:
                    // - explicit-tx block: the block's stable dual
                    //   snapshot (tagged arena ids, append-only arena);
                    // - autocommit capture: the capture frame's ONE
                    //   statement overlay (built append-only by
                    //   `publish_captured_successors`), falling back to
                    //   the live snapshot before the first publish;
                    // - standalone: the live snapshot (append-only
                    //   superset, so a refresh sees every id encoded so far).
                    // A live refresh on a detached engine would either
                    // miss tagged ids (`UPDATE patch symbol id N does
                    // not resolve`) or silently resolve them to an
                    // unrelated live symbol at the same numeric id.
                    let fresh_dict = if engine.explicit_tx_is_active_current()
                        && engine.replication().is_some()
                    {
                        let sid = super::super::sequences::current_session_id();
                        match engine.explicit_tx_staged_snapshot(sid) {
                            Some(snap) => snap,
                            None => engine.symbol_snapshot(),
                        }
                    } else if let Some(snap) = super::super::keyed::capture_overlay_snapshot() {
                        snap
                    } else {
                        engine.symbol_snapshot()
                    };
                    // Release the commit guard around execute_update
                    // (seal-settle deadlock — see decl comment).
                    _commit_guard = None;
                    let step = (|| -> Result<Vec<Vec<Value>>> {
                        let pk_where = pk_where?;
                        let full_where = match where_expr {
                            None => pk_where,
                            Some(w) => Expr::Binary {
                                op: BinaryOp::And,
                                left: Box::new(pk_where),
                                right: Box::new(super::super::keyed::substitute_excluded(
                                    w, n, proposed,
                                )),
                                ty: SqlType::Bool,
                            },
                        };
                        let mut referenced_cols = BTreeSet::new();
                        for (_, e) in &substituted {
                            e.collect_columns(&mut referenced_cols);
                        }
                        full_where.collect_columns(&mut referenced_cols);
                        for item in &insert.returning {
                            item.expr.collect_columns(&mut referenced_cols);
                        }
                        let result = execute_update(
                            engine,
                            &insert.table,
                            &substituted,
                            Some(&full_where),
                            &referenced_cols,
                            &insert.returning,
                            &fresh_dict,
                            now_ns,
                            stats,
                            None,
                        )?;
                        let (affected, rows) = rows_affected_and_rows(result)?;
                        updated_count += affected;
                        on_conflict_pause_checkpoint(updated_count);
                        Ok(rows)
                    })();
                    // Plain reacquire: see the batch-path comment
                    // above (point of no return, #496).
                    _commit_guard = Some(handle.commit_guard());
                    match step {
                        Ok(rows) => outcomes.push(Outcome::Updated(rows)),
                        Err(e) => {
                            apply_err = Some(e);
                            break;
                        }
                    }
                }
            }
        }
    }
    if let Some(e) = apply_err {
        if capture {
            super::super::keyed::capture_discard();
        }
        // #688 F5 (same shape): standalone per-action updates commit
        // one by one above; once any landed, a retry-safe failure
        // must report 40003. Captured/staged updates applied
        // nothing yet, so their errors keep their code.
        return Err(if capture || stage_in_tx {
            e
        } else {
            per_row_applied_failure(updated_count, e)
        });
    }
    // Append the accepted (non-conflicting) proposed rows through
    // the ordinary seam, capturing their RETURNING projection.
    let inserted_idxs: Vec<usize> = outcomes
        .iter()
        .filter_map(|o| match o {
            Outcome::Inserted(i) => Some(*i),
            _ => None,
        })
        .collect();
    let mut inserted_returning_rows: Vec<Vec<Value>> = Vec::new();
    let mut inserted_count: u64 = 0;
    // Release the commit guard before the append / capture flush:
    // append_partitioned may log and apply auto-seal records (whose
    // apply waits for background seals to settle) and the capture
    // flush applies UpdateCommit/Append records (same settle wait);
    // the seal worker's publish needs this guard, so holding it
    // across those waits deadlocks. delete_guard stays held,
    // fencing same-table writers; a seal landing in the gap surfaces
    // as a retryable SchemaChanged from the statement's layout check.
    _commit_guard = None;
    if !inserted_idxs.is_empty() {
        let append_step = (|| -> Result<()> {
            let full_indexes: Vec<usize> = (0..n).collect();
            let generated_ids = handle.enforcement().generated_col_ids();
            // Generated columns are computed by the builder's post-pass;
            // do not submit the materialised NULL/value as an explicit
            // INSERT value (which the generated-column seam refuses).
            let target_indexes: Vec<usize> = full_indexes
                .iter()
                .copied()
                .filter(|&idx| !generated_ids.contains(&schema[idx].id))
                .collect();
            let mut builder = PartitionedColumns::new_with_sequences(
                schema.to_vec(),
                &target_indexes,
                handle.designated_ts_index(),
                Some(engine.sequences()),
            );
            builder.attach_enforcement(engine, handle, dict, now_ns)?;
            if !insert.returning.is_empty() {
                builder.enable_returning_capture();
            }
            for &i in &inserted_idxs {
                let scalars: Vec<RawScalar<'_>> = target_indexes
                    .iter()
                    .map(|&idx| RawScalar::from_value_for_def(&proposed_rows[i][idx], &schema[idx]))
                    .collect();
                builder.push_row(&scalars)?;
            }
            inserted_count = builder.total_rows();
            let ins_cols = if !insert.returning.is_empty() {
                builder.take_returning_capture()
            } else {
                Vec::new()
            };
            let partitions = builder.take_partitions();
            if stage_in_tx {
                // Stage, do not append (issue #125): the buffer is
                // discarded by ROLLBACK / ROLLBACK TO SAVEPOINT and
                // published by the single TxDmlCommit at COMMIT, on
                // the leader and (through that record) followers.
                let sid = super::super::sequences::current_session_id();
                engine.explicit_tx_stage(sid, handle.name(), partitions)?;
            } else {
                append_partitioned(engine, handle, partitions, stats.cancel_token())?;
            }
            if !insert.returning.is_empty() {
                // Under record capture the append above is deferred
                // (buffered, not yet applied/interned) until the
                // batch flush below, so brand-new symbols would not
                // resolve in RETURNING yet:
                // - replicated: resolve through a detached overlay
                //   snapshot, NEVER live-intern at execution time
                //   (the flush's apply interns record strings in log
                //   order; early live ids would diverge dictionaries).
                //   Inside an explicit-tx block the append above has
                //   staged the rows, so the block's dual snapshot is
                //   the resolver; in autocommit capture the capture
                //   frame's statement overlay (append-only) is.
                // - standalone: intern captured strings live first
                //   (append-only; flush apply re-interns to same ids).
                let rs = if engine.replication().is_some() {
                    let extra_strings: Vec<String> = ins_cols
                        .iter()
                        .filter_map(|c| match c {
                            ColumnData::SymbolStr(v) => Some(v.iter().flatten().cloned()),
                            _ => None,
                        })
                        .flatten()
                        .collect();
                    // Capture overlay FIRST (autocommit capture):
                    // the capture frame's append-only overlay
                    // interns the inserted strings detached. An
                    // in-block disk upsert stages instead (no
                    // capture, issue #125), so its inserted rows
                    // enter the tx arena at stage time and the
                    // staged snapshot below resolves them.
                    let snap = if super::super::keyed::capture_active() {
                        super::super::keyed::capture_overlay_intern(engine, &extra_strings)
                    } else if engine.explicit_tx_is_active_current() {
                        let sid = super::super::sequences::current_session_id();
                        match engine.explicit_tx_staged_snapshot(sid) {
                            Some(s) => s,
                            None => engine.symbol_snapshot_with_overlay(&extra_strings),
                        }
                    } else {
                        engine.symbol_snapshot_with_overlay(&extra_strings)
                    };
                    // Fallback: if the chosen snapshot still cannot
                    // resolve some inserted string (e.g. a capture
                    // overlay frozen before it, or a staged snapshot
                    // missing it), resolve through a fresh overlay
                    // built from the inserted strings themselves.
                    let snap = if extra_strings.iter().any(|s| snap.resolve(s).is_none()) {
                        engine.symbol_snapshot_with_overlay(&extra_strings)
                    } else {
                        snap
                    };
                    returning_result_in(
                        engine,
                        schema,
                        &insert.returning,
                        &ins_cols,
                        inserted_count as usize,
                        now_ns,
                        &snap,
                    )?
                } else {
                    for (def, col) in schema.iter().zip(ins_cols.iter()) {
                        let _ = intern_successor_symbols(engine, def, col)?;
                    }
                    returning_result(
                        engine,
                        schema,
                        &insert.returning,
                        &ins_cols,
                        inserted_count as usize,
                        now_ns,
                    )?
                };
                inserted_returning_rows = rs.rows();
            }
            Ok(())
        })();
        if let Err(e) = append_step {
            if capture {
                super::super::keyed::capture_discard();
            }
            // #688 F5: standalone conflict updates already landed
            // above; a retry-safe append failure reports 40003.
            return Err(if capture || stage_in_tx {
                e
            } else {
                per_row_applied_failure(updated_count, e)
            });
        }
    }
    // Atomic commit point for replicated upserts with updates: one
    // Batch frame carrying every UpdateCommit and Append above.
    if capture {
        flush_record_capture(engine, cancel)?;
    }
    if insert.returning.is_empty() {
        return Ok(QueryResult::Command {
            tag: "INSERT".to_string(),
            rows_affected: inserted_count + updated_count,
        });
    }
    let mut merged: Vec<Vec<Value>> = Vec::new();
    let mut ins_iter = inserted_returning_rows.into_iter();
    for outcome in &outcomes {
        match outcome {
            Outcome::Skipped => {}
            Outcome::Inserted(_) => {
                if let Some(row) = ins_iter.next() {
                    merged.push(row);
                }
            }
            Outcome::Updated(rows) => merged.extend(rows.iter().cloned()),
        }
    }
    merged_returning_result(&insert.returning, merged)
}

#[derive(Debug, Clone)]
pub(crate) struct FastInsert {
    pub table: String,
    pub target_columns: Option<Vec<String>>,
    pub rows: Vec<Vec<FastValue>>,
    /// Number of bind parameters (`max $n`, or count of `?`).
    pub param_count: usize,
    /// Original SQL: backs the borrowed `FastText::Borrowed` ranges.
    pub sql: String,
}

/// Parse `INSERT INTO t [(cols)] VALUES (...), (...)` with only
/// literal / placeholder values. `None` = not this shape (fallback).
pub(crate) fn parse_fast_insert(sql: &str) -> Option<FastInsert> {
    let mut cur = FastCursor::new(sql);
    if !cur.word_is("insert") {
        return None;
    }
    if !cur.word_is("into") {
        return None;
    }
    // table name (possibly schema-qualified / quoted)
    let mut table = cur.word()?;
    while cur.peek() == Some(b'.') {
        // `word()` skips leading ws but '.' adjacency: check raw
        let save = cur.pos;
        cur.pos += 1;
        match cur.word() {
            Some(part) => table = part,
            None => {
                cur.pos = save;
                break;
            }
        }
    }
    if table.is_empty() {
        return None;
    }
    // optional column list
    let mut target_columns: Option<Vec<String>> = None;
    cur.skip_ws();
    if cur.peek() == Some(b'(') {
        cur.pos += 1;
        let mut cols = Vec::new();
        loop {
            let col = cur.word()?;
            // strip schema/table qualifier if present (a.b -> b)
            let mut col = col;
            while cur.peek() == Some(b'.') {
                cur.pos += 1;
                col = cur.word()?;
            }
            cols.push(col);
            cur.skip_ws();
            match cur.peek() {
                Some(b',') => {
                    cur.pos += 1;
                }
                Some(b')') => {
                    cur.pos += 1;
                    break;
                }
                _ => return None,
            }
        }
        if cols.is_empty() {
            return None;
        }
        target_columns = Some(cols);
    }
    if !cur.word_is("values") {
        return None;
    }
    let mut rows: Vec<Vec<FastValue>> = Vec::new();
    loop {
        cur.skip_ws();
        if cur.peek() != Some(b'(') {
            return None;
        }
        cur.pos += 1;
        let mut row: Vec<FastValue> = Vec::new();
        loop {
            cur.skip_ws();
            if cur.peek() == Some(b')') {
                cur.pos += 1;
                break;
            }
            let v = cur.value()?;
            row.push(v);
            cur.skip_ws();
            match cur.peek() {
                Some(b',') => {
                    cur.pos += 1;
                }
                Some(b')') => {
                    cur.pos += 1;
                    break;
                }
                _ => return None,
            }
        }
        // Empty rows fall back to the AST path for its error message.
        if row.is_empty() {
            return None;
        }
        rows.push(row);
        cur.skip_ws();
        match cur.peek() {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b';') => {
                cur.pos += 1;
                break;
            }
            None => break,
            _ => return None,
        }
    }
    cur.skip_ws();
    if cur.pos != cur.b.len() {
        return None;
    }
    if cur.saw_q && cur.saw_dollar {
        return None;
    }
    let param_count = if cur.saw_q {
        cur.seq_param
    } else {
        cur.max_dollar
    };
    // All rows must have the same arity for the fast path; mixed
    // arity is left to the AST path for its error message.
    if let Some(first) = rows.first() {
        if rows.iter().any(|r| r.len() != first.len()) {
            return None;
        }
    }
    Some(FastInsert {
        table,
        target_columns,
        rows,
        param_count,
        sql: sql.to_string(),
    })
}

/// Retained-bytes estimate for one parsed fast-INSERT template: the
/// `Vec<Vec<FastValue>>` literal rows (one Vec header/allocation per
/// row plus one `FastValue` per cell) plus owned text/number payload
/// bytes. Borrowed text ranges into the SQL string add nothing (the
/// string already exists). Limits-batch: the fast path bypasses the
/// parser entirely, so without this check `INSERT... VALUES`
/// literals were never charged to any memory budget.
fn fast_insert_estimate(parsed: &FastInsert) -> u64 {
    fn value_bytes(v: &FastValue) -> u64 {
        let mut bytes = std::mem::size_of::<FastValue>() as u64;
        match v {
            FastValue::Text(FastText::Owned(s)) => bytes = bytes.saturating_add(s.len() as u64),
            FastValue::Number(s) => bytes = bytes.saturating_add(s.len() as u64),
            FastValue::Cast(inner, _) => bytes = bytes.saturating_add(value_bytes(inner)),
            _ => {}
        }
        bytes
    }
    let mut bytes = (parsed.rows.len() as u64).saturating_mul(24);
    for row in &parsed.rows {
        for v in row {
            bytes = bytes.saturating_add(value_bytes(v));
        }
    }
    bytes
}

/// Refuse a fast INSERT whose retained literal rows (plus, round 2,
/// bound-parameter payload) exceed the effective per-query budget
/// (0 = unlimited, like every other guard), and charge the estimate
/// when a statement guard is installed. The fast path runs outside
/// `execute_parsed`'s guard, so the explicit limit check is the
/// enforcement; `charge` keeps the process-wide accounting honest
/// for guarded callers.
fn check_fast_insert_budget(engine: &crate::Engine, estimate: u64) -> Result<()> {
    let limit = crate::sql::mem_budget::effective_limit(engine.options.query_memory_limit_bytes);
    if limit > 0 && estimate > limit {
        return Err(Error::ResultTooLarge(format!(
            "INSERT ... VALUES requires at least {estimate} bytes of memory for its literal rows and bound parameters, exceeding the per-query limit of {limit} bytes"
        )));
    }
    crate::sql::mem_budget::charge(estimate)
}

/// Execute one fast INSERT (single execute). `None` = not eligible
/// (wrong shape or parameter-count mismatch; caller falls back).
pub(crate) fn try_fast_insert(
    engine: &crate::Engine,
    sql: &str,
    params: &[Value],
    hints: &[Option<u32>],
    cancel: Option<&CancelToken>,
) -> Option<Result<u64>> {
    let mut parsed = parse_fast_insert(sql)?;
    if params.len() != parsed.param_count {
        return None;
    }
    // R10 speed fix: no roles configured => enforcement inactive;
    // don't build an identity snapshot only to gate on it.
    if engine.enforcement_possible() {
        let ident = engine.session_identity_for(None);
        if engine.enforcement_active(&ident) {
            if let Err(e) = engine.require_schema_usage(&ident) {
                return Some(Err(e));
            }
            // N8: explicit target column lists use column-level INSERT
            // grants; a bare INSERT still needs the table-level grant.
            if let Err(e) = engine.require_table_priv(
                &ident,
                &parsed.table,
                super::super::roles::PRIV_INSERT,
                parsed.target_columns.as_deref(),
            ) {
                return Some(Err(e));
            }
        }
    }
    if let Some(e) = fast_write_reject(engine) {
        return Some(Err(e));
    }
    if engine.matview_exists(&parsed.table) {
        return Some(Err(Error::WrongObjectType(format!(
            "relation {:?} is a materialized view: INSERT/UPDATE/DELETE/TRUNCATE are refused; use REFRESH MATERIALIZED VIEW {} to recompute its contents",
            parsed.table, parsed.table
        ))));
    }
    // Limits-batch: charge the literal rows to the query memory
    // budget (the fast path previously bypassed every guard).
    // Round 2: bound-parameter payload is charged too (see
    // `fast_param_payload_bytes`).
    let estimate = fast_insert_estimate(&parsed).saturating_add(fast_param_payload_bytes(params));
    if let Err(e) = check_fast_insert_budget(engine, estimate) {
        return Some(Err(e));
    }
    // INSERT target lock (see the execute_plan RowExclusive
    // acquisition): the fast path bypasses execute_plan, so take
    // the same statement lock here, after the handle-independent
    // checks and before resolving/appending, releasing it on
    // every exit (this path is autocommit-only).
    let insert_lock_new = match engine.acquire_current_lock(
        &parsed.table,
        super::super::locks::LockMode::RowExclusive,
        super::super::locks::LockWait::Wait,
        cancel,
    ) {
        Ok(super::super::locks::AcquireOutcome::Granted { preexisting }) => !preexisting,
        Ok(super::super::locks::AcquireOutcome::Skipped) => unreachable!("Wait never skips"),
        Err(e) => return Some(Err(e)),
    };
    let fast_result = (|| {
        check_token(cancel)?;
        let (handle, mut builder, target_types) = fast_builder(engine, &parsed)?;
        resolve_fast_numbers(&mut parsed, &target_types)?;
        let mut scalars: Vec<RawScalar<'_>> =
            Vec::with_capacity(parsed.rows.first().map_or(0, Vec::len));
        for (ri, row) in parsed.rows.iter().enumerate() {
            if ri & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            push_fast_row(&mut builder, row, &parsed.sql, params, hints, &mut scalars)?;
        }
        let total = builder.total_rows();
        append_partitioned(engine, &handle, builder.take_partitions(), cancel)?;
        Ok(total)
    })();
    if insert_lock_new {
        engine
            .lock_manager()
            .release(super::super::locks::current_lock_key(), &parsed.table);
    }
    Some(fast_result)
}

pub(crate) struct InsertManyOutcome {
    pub per_execute_rows: Vec<u64>,
}

pub(crate) struct InsertManyFailure {
    pub error: Error,
    pub committed_executes: usize,
    pub per_execute_rows: Vec<u64>,
}

/// One coalesced-batch failure (#688 F3/F4): `committed` executes
/// have landed as their own autocommit statements, so a retry-safe
/// error must not invite resending the batch — it becomes
/// `OutcomeUnknown` (40003) naming the committed count. Hard
/// errors (constraints, type errors) keep their code: the wire
/// already reported each committed execute's CommandComplete.
fn many_failure(error: Error, committed: usize, per_execute_rows: Vec<u64>) -> InsertManyFailure {
    let error = if committed > 0
        && matches!(
            error,
            Error::SchemaChanged(_)
                | Error::Cancelled(_)
                | Error::NotLeader(_)
                | Error::ReadOnlyReplica(_)
                | Error::LockNotAvailable(_)
                | Error::DeadlockDetected(_)
        ) {
        Error::OutcomeUnknown(format!(
            "{committed} execute(s) committed before the failure ({error}); \
             check the table before retrying"
        ))
    } else {
        error
    };
    InsertManyFailure {
        error,
        committed_executes: committed,
        per_execute_rows,
    }
}

/// Execute many parameter sets of one INSERT coalesced into (at most)
/// one append per prefix. On failure of execute `s`, executes `< s`
/// are appended first (per-execute autocommit semantics) and the
/// error reports `committed_executes = s`. `None` = not eligible.
pub(crate) fn try_execute_insert_many(
    engine: &crate::Engine,
    sql: &str,
    param_sets: &[Vec<Value>],
    hints: &[Option<u32>],
    cancel: Option<&CancelToken>,
) -> Option<std::result::Result<InsertManyOutcome, InsertManyFailure>> {
    let mut parsed = parse_fast_insert(sql)?;
    if param_sets.iter().any(|s| s.len() != parsed.param_count) {
        return None;
    }
    engine.maybe_matview_auto_refresh(sql);
    // R10 speed fix: see try_fast_insert.
    if engine.enforcement_possible() {
        let ident = engine.session_identity_for(None);
        if engine.enforcement_active(&ident) {
            if let Err(e) = engine.require_schema_usage(&ident) {
                return Some(Err(InsertManyFailure {
                    error: e,
                    committed_executes: 0,
                    per_execute_rows: Vec::new(),
                }));
            }
            // N8: explicit target column lists use column-level INSERT
            // grants; a bare INSERT still needs the table-level grant.
            if let Err(e) = engine.require_table_priv(
                &ident,
                &parsed.table,
                super::super::roles::PRIV_INSERT,
                parsed.target_columns.as_deref(),
            ) {
                return Some(Err(InsertManyFailure {
                    error: e,
                    committed_executes: 0,
                    per_execute_rows: Vec::new(),
                }));
            }
        }
    }
    if let Some(e) = fast_write_reject(engine) {
        return Some(Err(InsertManyFailure {
            error: e,
            committed_executes: 0,
            per_execute_rows: Vec::new(),
        }));
    }
    if engine.matview_exists(&parsed.table) {
        return Some(Err(InsertManyFailure {
            error: Error::WrongObjectType(format!(
                "relation {:?} is a materialized view: INSERT/UPDATE/DELETE/TRUNCATE are refused; use REFRESH MATERIALIZED VIEW {} to recompute its contents",
                parsed.table, parsed.table
            )),
            committed_executes: 0,
            per_execute_rows: Vec::new(),
        }));
    }
    // Limits-batch: the coalesced accumulator retains every execute's
    // rows until the single append, so charge the whole batch (the
    // per-execute template estimate repeated per parameter set).
    // Round 2: plus every set's bound-parameter payload (the caller
    // retains all sets until the coalesced append runs).
    let mut batch_estimate = fast_insert_estimate(&parsed).saturating_mul(param_sets.len() as u64);
    for set in param_sets {
        batch_estimate = batch_estimate.saturating_add(fast_param_payload_bytes(set));
    }
    if let Err(e) = check_fast_insert_budget(engine, batch_estimate) {
        return Some(Err(InsertManyFailure {
            error: e,
            committed_executes: 0,
            per_execute_rows: Vec::new(),
        }));
    }
    let rows_per_execute = parsed.rows.len() as u64;
    Some((|| {
        let (handle, mut accumulator, target_types) = match fast_builder(engine, &parsed) {
            Ok(v) => v,
            Err(e) => {
                return Err(InsertManyFailure {
                    error: e,
                    committed_executes: 0,
                    per_execute_rows: Vec::new(),
                })
            }
        };
        if let Err(e) = resolve_fast_numbers(&mut parsed, &target_types) {
            return Err(InsertManyFailure {
                error: e,
                committed_executes: 0,
                per_execute_rows: Vec::new(),
            });
        }
        let mut per_execute_rows: Vec<u64> = Vec::with_capacity(param_sets.len());
        let mut scalars: Vec<RawScalar<'_>> =
            Vec::with_capacity(parsed.rows.first().map_or(0, Vec::len));
        for (s, params) in param_sets.iter().enumerate() {
            // Cancellation gate between executes (every 32 sets):
            // sets built so far live only in the in-memory
            // accumulator. On cancel the already-built prefix is
            // appended exactly as on a build error below (each
            // pipelined execute is its own autocommit statement, so
            // every prefix append is itself a commit point), then
            // the failure is reported for execute `s` with the
            // committed count (#688 F3/F4).
            if s & 31 == 0 {
                insert_many_pause_checkpoint(s);
                if let Err(e) = check_token(cancel) {
                    if !accumulator.is_empty() {
                        if let Err(aerr) =
                            append_partitioned(engine, &handle, accumulator.take_partitions(), None)
                        {
                            // #688 F4: an outcome-unknown append may
                            // have landed the whole built prefix —
                            // never report it as 0 committed, or the
                            // caller may replay the batch.
                            return Err(if matches!(aerr, Error::OutcomeUnknown(_)) {
                                many_failure(aerr, s, per_execute_rows)
                            } else {
                                many_failure(aerr, 0, Vec::new())
                            });
                        }
                    }
                    return Err(many_failure(e, s, per_execute_rows));
                }
            }
            // Build straight into the accumulator (one builder per
            // batch, not per execute — schema clone + target
            // resolution + merge copies dominated at 20k sets).
            // A failing execute rolls back to this checkpoint, so
            // the accumulator holds exactly the committed prefix.
            let cp = accumulator.checkpoint();
            let mut build_err: Option<Error> = None;
            for row in &parsed.rows {
                if let Err(e) = push_fast_row(
                    &mut accumulator,
                    row,
                    &parsed.sql,
                    params,
                    hints,
                    &mut scalars,
                ) {
                    build_err = Some(e);
                    break;
                }
            }
            if let Some(e) = build_err {
                accumulator.rollback(cp);
                if !accumulator.is_empty() {
                    // Prefix commit for executes `< s` (already
                    // accepted): past the cancellation point.
                    if let Err(aerr) =
                        append_partitioned(engine, &handle, accumulator.take_partitions(), None)
                    {
                        // #688 F4: see the cancel path above.
                        return Err(if matches!(aerr, Error::OutcomeUnknown(_)) {
                            many_failure(aerr, s, per_execute_rows)
                        } else {
                            many_failure(aerr, 0, Vec::new())
                        });
                    }
                }
                return Err(many_failure(e, s, per_execute_rows));
            }
            per_execute_rows.push(rows_per_execute);
        }
        let _ = &handle;
        let total_handle = handle.clone();
        if let Err(e) =
            append_partitioned(engine, &total_handle, accumulator.take_partitions(), cancel)
        {
            // #688 F4: an outcome-unknown final append may have
            // landed every execute; report them committed so the
            // caller sends their CommandCompletes and never replays
            // the batch. A clean append failure applied nothing.
            return Err(if matches!(e, Error::OutcomeUnknown(_)) {
                let all = per_execute_rows.len();
                many_failure(e, all, per_execute_rows)
            } else {
                many_failure(e, 0, Vec::new())
            });
        }
        Ok(InsertManyOutcome { per_execute_rows })
    })())
}
