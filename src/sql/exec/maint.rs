use super::*;

/// Seal dates for a `SEAL TABLE` statement: the given date, or every
/// partition date that holds rows, ascending. The empty epoch
/// partition materialised at CREATE is deliberately left out of the
/// unqualified form: it has no rows to seal and must not inflate the
/// partition count reported to users. An explicit `FOR DATE` still
/// targets exactly the requested partition.
fn seal_dates(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
) -> Result<Vec<crate::types::Date>> {
    match date {
        Some(d) => Ok(vec![d]),
        None => Ok(engine.lookup_table(table)?.list_dates_with_rows()?),
    }
}

/// Build the `SealPartition` records for `dates`, fencing each with
/// the physical row count and the next layout epoch observed on
/// this (leader) node. Callers hold the pipeline barrier + repl
/// write lock (manual) or write gate + barrier (Raft) and have
/// drained apply, so no record can land between this capture and
/// the log write; the settle wait additionally ensures no
/// background publish for these partitions is still in flight
/// (a publish landing after the capture would move the epoch and
/// shrink/grow the count under the fenced values). Every node
/// applying the record then builds over exactly `target_rows`
/// rows and publishes exactly `expected_epoch`, even when its
/// on-disk files already contain later tail rows (restart replay
/// past an uncheckpointed publish).
///
/// The auto-seal paths (preflight/post-append) keep this form.
/// The explicit `SEAL TABLE` path (`repl_seal`) captures gate-free
/// via `capture_seal_entries` + `settle_layout_partitions` and
/// rechecks under the gate (#404 F2), so it never waits for a
/// build while holding the gate.
fn seal_entries(
    engine: &crate::Engine,
    handle: &TableHandle,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<Vec<crate::repl::RecordKind>> {
    if let Some(root) = engine.root() {
        let targets: Vec<(String, crate::types::Date)> =
            dates.iter().map(|d| (table_name.to_string(), *d)).collect();
        crate::bg_seal::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
    } else {
        check_token(cancel)?;
    }
    let captures = capture_seal_entries(handle, dates)?;
    Ok(seal_entries_from_captures(table_name, &captures))
}

/// Gate-free seal settle for `dates` (#496): the auto-seal loops
/// call this WITHOUT the gate/barrier/repl lock held, after an
/// under-gate `any_layout_inflight` recheck said a publish for
/// these partitions is still building.
fn settle_seal_targets(
    engine: &crate::Engine,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if let Some(root) = engine.root() {
        let targets: Vec<(String, crate::types::Date)> =
            dates.iter().map(|d| (table_name.to_string(), *d)).collect();
        crate::bg_seal::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
    } else {
        check_token(cancel)?;
    }
    Ok(())
}

/// Replicated `SEAL TABLE` (Phase 7a): one `SealPartition` log entry
/// per date, applied deterministically on every node (background
/// build per node). #404 F2: this statement never waits for a
/// build while holding the write gate/barrier or repl write lock.
/// Each attempt (1) settles prior layout jobs and captures the
/// seal fences gate-free, then (2) under the gate/barrier drains
/// apply, validates sealability, and rechecks that the captured
/// rows/epoch still hold exactly and no layout job for these
/// partitions is in flight; a mismatch drops the gate and retries
/// the whole capture (bounded, then a loud retryable
/// `SchemaChanged`). After logging, the gate is dropped before
/// waiting for this statement's own bg publishes, so leader
/// INSERTs flow during the seal build.
pub(super) fn repl_seal(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let handle = engine.lookup_table(table)?;
    // In-memory tables need table-level CLUSTER BY (no `.attrs`
    // fallback exists) — checked even with zero partitions, where
    // the per-date validation below would vacuously pass.
    if handle.is_in_memory() && handle.cluster_by().is_none() {
        return Err(Error::Unsupported(format!(
            "table {table:?} has no CLUSTER BY column configured"
        )));
    }
    let tname = handle.name().to_string();
    let dates = dates_with_physical_rows(&handle, seal_dates(engine, table, date)?)?;
    if dates.is_empty() {
        return Ok(QueryResult::Command {
            tag: "SEAL TABLE".to_string(),
            rows_affected: 0,
        });
    }
    let capture_changed = || {
        Error::SchemaChanged(format!(
            "table {tname:?} layout changed during SEAL TABLE; retry SEAL TABLE"
        ))
    };
    // Gate-free capture: settle prior builds first (INSERTs flow
    // meanwhile), then snapshot rows/epoch per date.
    let capture = |engine: &crate::Engine| -> Result<Vec<SealCapture>> {
        settle_layout_partitions(engine, &tname, &dates, cancel)?;
        let handle = engine.lookup_table(table)?;
        capture_seal_entries(&handle, &dates)
    };
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        for _attempt in 0..3 {
            check_token(cancel)?;
            let captures = capture(engine)?;
            let mut sealed: Option<u64> = None;
            {
                let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
                let _barrier =
                    rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                // Validate BEFORE proposing (under the gate, against
                // the post-barrier catalog): every date must be
                // sealable — table CLUSTER BY, or a disk partition's
                // own persisted cluster line — exactly what apply
                // will require. An invalid seal must never reach
                // the log (it would wedge replay).
                let handle = engine.lookup_table(table)?;
                for d in &dates {
                    handle.validate_sealable(*d)?;
                }
                // Recheck (no waiting): captured fences must still
                // hold exactly and no layout job may be in flight
                // for these partitions (a publish landing after
                // this point would move epoch/rows under the
                // fenced values; with apply drained and the gate
                // held, no new job can start meanwhile).
                let targets: Vec<(String, crate::types::Date)> =
                    dates.iter().map(|d| (tname.clone(), *d)).collect();
                if !any_layout_inflight(engine, &targets)
                    && capture_seal_entries(&handle, &dates)? == captures
                {
                    check_token(cancel)?;
                    sealed = Some(partitions_with_rows(engine, table, &dates)?);
                    let idx = rt.propose_blocking(seal_entries_from_captures(&tname, &captures))?;
                    wait_applied_after_propose(&state, idx, cancel)?;
                }
            }
            if let Some(sealed) = sealed {
                // Gate released: wait unlocked for the bg publishes
                // this statement's records scheduled.
                wait_bg_seals_cancellable(engine, &tname, &dates, cancel)?;
                return Ok(QueryResult::Command {
                    tag: "SEAL TABLE".to_string(),
                    rows_affected: sealed,
                });
            }
        }
        return Err(capture_changed());
    }
    for _attempt in 0..3 {
        check_token(cancel)?;
        let captures = capture(engine)?;
        let mut sealed: Option<u64> = None;
        {
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            // Validate BEFORE logging (same rule as the Raft path
            // above, and under the write lock so the catalog cannot
            // change under us).
            let handle = engine.lookup_table(table)?;
            for d in &dates {
                handle.validate_sealable(*d)?;
            }
            let targets: Vec<(String, crate::types::Date)> =
                dates.iter().map(|d| (tname.clone(), *d)).collect();
            if !any_layout_inflight(engine, &targets)
                && capture_seal_entries(&handle, &dates)? == captures
            {
                check_token(cancel)?;
                sealed = Some(partitions_with_rows(engine, table, &dates)?);
                let rec = engine
                    .log_and_apply_batch_locked(seal_entries_from_captures(&tname, &captures))?;
                engine.wait_ack_mode(rec.seq)?;
            }
        }
        if let Some(sealed) = sealed {
            // Locks released: wait unlocked for the bg publishes.
            wait_bg_seals_cancellable(engine, &tname, &dates, cancel)?;
            return Ok(QueryResult::Command {
                tag: "SEAL TABLE".to_string(),
                rows_affected: sealed,
            });
        }
    }
    Err(capture_changed())
}

/// Leader-side auto-seal preflight (DELETE design §8.4.3 rule 2).
///
/// On a replicated node `Table::append` does NOT auto-seal — layouts may
/// change only through the log, otherwise a bitmap computed on the leader
/// would name different physical rows on a follower (§1.7). The leader
/// therefore detects the same date roll `append` used to detect, and
/// returns the older partitions a seal round would rewrite. These are
/// logged as `SealPartition` records before the Append batch, so every
/// node applies the same layout event at the same log position.
///
/// `term` is the Raft term (0 in manual mode); a term change clears the
/// leader's seen-date set so a newly elected leader seals older
/// partitions again instead of leaving them unsorted for ever.
fn auto_seal_preflight_targets(
    handle: &TableHandle,
    dates: &[crate::types::Date],
    term: u64,
) -> Result<Option<(crate::types::Date, Vec<crate::types::Date>)>> {
    let Some(before) = handle.leader_auto_seal_trigger(dates, term) else {
        return Ok(None);
    };
    let targets = handle.auto_seal_targets(before);
    for d in &targets {
        handle.validate_sealable(*d)?;
    }
    Ok(Some((before, targets)))
}

/// Manual-WAL leader auto-seal: log+apply the `SealPartition` records a
/// date roll triggers, before the triggering statement reserves or logs
/// anything. Raft parity (`raft_auto_seal_preflight`): the trigger check
/// above is lock-free (the fast path takes NO barrier); only a date roll
/// takes the pipeline barrier + repl write lock. The barrier drains
/// every in-flight pipelined INSERT, so a seal record can never fall
/// between a statement's reservation and its apply — its vacuum would
/// shrink the partition under the reserved `start_row` (LogGap) — and
/// the serial seal apply can never jump ahead of an earlier pipelined
/// record in WAL order. Targets are recomputed from the post-barrier
/// catalog (drained applies have landed), `exclude` drops dates the
/// in-flight COPY itself is landing (those seal at commit, once their
/// rows are live, not over segment-only dirs mid-stream), and
/// `wait_ack_mode` keeps the seal durable before any row lands so even
/// a leader crash between a write and its seal cannot lose the layout
/// event. The caller must hold NO pipeline/repl lock.
pub(super) fn repl_auto_seal_preflight(
    engine: &crate::Engine,
    handle: &TableHandle,
    dates: &[crate::types::Date],
    exclude: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some((before, _)) = auto_seal_preflight_targets(handle, dates, 0)? else {
        return Ok(());
    };
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    // #496: never settle under the barrier+lock. Each attempt
    // recomputes targets post-barrier; a non-blocking inflight
    // recheck drops the locks and settles gate-free (cancellable)
    // before retrying, exactly like `repl_seal` (#404 F2). The
    // capture is taken only once no publish for the targets is in
    // flight, fences exactly like the old `seal_entries` form.
    let tname = handle.name().to_string();
    // The target set is pinned from the first post-barrier attempt
    // (#496 review): the pre-#496 code computed targets once under
    // the barrier, then settled, then captured — recomputing after
    // the gate-free settle would drop targets sealed by the very
    // publish we waited for, changing the logged record sequence.
    let mut fixed_targets: Option<Vec<Date>> = None;
    for _attempt in 0..3 {
        let (logged, attempt_targets) = {
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            let fresh = engine.lookup_table(handle.name())?;
            let targets: Vec<Date> = match &fixed_targets {
                Some(t) => t.clone(),
                None => {
                    let t: Vec<Date> = fresh
                        .auto_seal_targets(before)
                        .into_iter()
                        .filter(|d| !exclude.contains(d))
                        .collect();
                    fixed_targets = Some(t.clone());
                    t
                }
            };
            for d in &targets {
                fresh.validate_sealable(*d)?;
            }
            if targets.is_empty() {
                return Ok(());
            }
            let inflight_targets: Vec<(String, Date)> =
                targets.iter().map(|d| (tname.clone(), *d)).collect();
            if any_layout_inflight(engine, &inflight_targets) {
                (false, targets)
            } else {
                check_token(cancel)?;
                let captures = capture_seal_entries(&fresh, &targets)?;
                let rec = engine.log_and_apply_batch_locked(seal_entries_from_captures(
                    fresh.name(),
                    &captures,
                ))?;
                engine.wait_ack_mode(rec.seq)?;
                (true, Vec::new())
            }
        };
        if logged {
            return Ok(());
        }
        settle_seal_targets(engine, &tname, &attempt_targets, cancel)?;
    }
    Err(Error::SchemaChanged(
        "layout changed during auto-seal; retry the statement".into(),
    ))
}

/// Manual-WAL post-append auto-seal: a batch that itself created the
/// older partition(s) it spans (single multi-date INSERT, fast
/// INSERT, coalesced executemany batch) could not seal them in the
/// preflight — they did not exist yet. Recompute targets AFTER the
/// append (the rows are already logged+applied+acked) and log the
/// seals. A failure here is outcome-unknown (the rows landed);
/// callers map the error.
///
/// This wrapper takes the pipeline barrier + repl write lock itself
/// (Raft parity: `raft_post_append_auto_seal` takes gate + barrier):
/// the barrier drains any statement that reserved rows in those
/// partitions meanwhile, so the logged seal can never fall between
/// its reservation and its apply, nor apply out of WAL order. The
/// caller must hold NO pipeline/repl lock; callers that already hold
/// the barrier + write lock (COPY commit) use
/// `manual_post_append_auto_seal_locked` directly instead.
pub(super) fn manual_post_append_auto_seal(
    engine: &crate::Engine,
    table_name: &str,
    touched: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if !spans_multiple_dates(touched) {
        return Ok(());
    }
    let newest = *touched.iter().max().expect("non-empty touched");
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    // #496 release-and-recheck loop (see `repl_auto_seal_preflight`):
    // settle gate-free between attempts, never under the barrier.
    // Targets are pinned from the first post-barrier attempt,
    // exactly as the pre-#496 code computed them once before its
    // under-barrier settle (see the preflight note).
    let mut fixed_targets: Option<Vec<Date>> = None;
    for _attempt in 0..3 {
        let (logged, attempt_targets) = {
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            let fresh = engine.lookup_table(table_name)?;
            let targets = match &fixed_targets {
                Some(t) => t.clone(),
                None => {
                    let t = fresh.auto_seal_targets(newest);
                    fixed_targets = Some(t.clone());
                    t
                }
            };
            for d in &targets {
                fresh.validate_sealable(*d)?;
            }
            if targets.is_empty() {
                return Ok(());
            }
            let inflight_targets: Vec<(String, Date)> = targets
                .iter()
                .map(|d| (table_name.to_string(), *d))
                .collect();
            if any_layout_inflight(engine, &inflight_targets) {
                (false, targets)
            } else {
                check_token(cancel)?;
                let captures = capture_seal_entries(&fresh, &targets)?;
                let rec = engine.log_and_apply_batch_locked(seal_entries_from_captures(
                    fresh.name(),
                    &captures,
                ))?;
                engine.wait_ack_mode(rec.seq)?;
                (true, Vec::new())
            }
        };
        if logged {
            return Ok(());
        }
        settle_seal_targets(engine, table_name, &attempt_targets, cancel)?;
    }
    Err(Error::SchemaChanged(
        "layout changed during auto-seal; retry the statement".into(),
    ))
}

/// `manual_post_append_auto_seal` core for callers that already hold
/// the pipeline barrier + repl write lock (COPY commit, whose barrier
/// drained the pipeline before the commit marker).
pub(super) fn manual_post_append_auto_seal_locked(
    engine: &crate::Engine,
    table_name: &str,
    touched: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if !spans_multiple_dates(touched) {
        return Ok(());
    }
    let newest = *touched.iter().max().expect("non-empty touched");
    let fresh = engine.lookup_table(table_name)?;
    let targets = fresh.auto_seal_targets(newest);
    for d in &targets {
        fresh.validate_sealable(*d)?;
    }
    if targets.is_empty() {
        return Ok(());
    }
    check_token(cancel)?;
    // #496 residual, by construction: COPY-commit callers already
    // hold the barrier + repl lock at their commit point, so this
    // settle cannot move gate-free without restructuring those
    // commits. It is cancellable (a fired token abandons the
    // post-commit seal round as OutcomeUnknown at the caller, the
    // same mapping as any other failure here).
    let rec = engine.log_and_apply_batch_locked(seal_entries(
        engine,
        &fresh,
        fresh.name(),
        &targets,
        cancel,
    )?)?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(())
}

/// Raft seal round with the write gate + pipeline barrier already
/// held by the caller: re-derive targets from the post-barrier
/// catalog (excluding `exclude`), validate, and propose the
/// `SealPartition` records blocking until applied. Returns
/// `(false, targets)` without logging when a layout publish for
/// the targets is still in flight (#496): the caller drops the
/// gate, settles gate-free, and retries — it never waits for a
/// build while holding the gate.
#[cfg(feature = "server")]
fn raft_seal_targets_now(
    engine: &crate::Engine,
    handle: &TableHandle,
    before: Date,
    exclude: &[Date],
    fixed: Option<&[Date]>,
    cancel: Option<&CancelToken>,
) -> Result<(bool, Vec<Date>)> {
    let rt = engine
        .raft_runtime()
        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
    let fresh = engine.lookup_table(handle.name())?;
    // `fixed` pins the first post-barrier target set across the
    // caller's release-and-recheck retries (#496 review note on
    // `repl_auto_seal_preflight`).
    let targets: Vec<Date> = match fixed {
        Some(t) => t.to_vec(),
        None => fresh
            .auto_seal_targets(before)
            .into_iter()
            .filter(|d| !exclude.contains(d))
            .collect(),
    };
    for d in &targets {
        fresh.validate_sealable(*d)?;
    }
    if targets.is_empty() {
        return Ok((true, targets));
    }
    let inflight_targets: Vec<(String, Date)> = targets
        .iter()
        .map(|d| (fresh.name().to_string(), *d))
        .collect();
    if any_layout_inflight(engine, &inflight_targets) {
        return Ok((false, targets));
    }
    check_token(cancel)?;
    let captures = capture_seal_entries(&fresh, &targets)?;
    let idx = rt.propose_blocking(seal_entries_from_captures(fresh.name(), &captures))?;
    // #522: caller holds gate+barrier; do not release them before
    // the SM applies the seal records (see `wait_applied_after_propose`).
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    wait_applied_after_propose(&state, idx, cancel)?;
    Ok((true, targets))
}

/// Raft leader auto-seal preflight (the `append_partitioned` INSERT
/// path and the COPY `land` path share it): if `touched` contains a
/// first-for-date roll, take the write gate + pipeline barrier, wait
/// for apply, and log the seals for pre-existing older partitions
/// BEFORE any of this statement's rows land. `exclude` drops dates
/// the in-flight COPY itself is landing (see
/// `repl_auto_seal_preflight`).
#[cfg(feature = "server")]
pub(super) fn raft_auto_seal_preflight(
    engine: &crate::Engine,
    handle: &TableHandle,
    touched: &[Date],
    exclude: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let rt = engine
        .raft_runtime()
        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
    rt.ensure_leader_for_write()?;
    check_token(cancel)?;
    let Some((before, _)) = auto_seal_preflight_targets(handle, touched, state.term())? else {
        return Ok(());
    };
    // #496 release-and-recheck loop (see `repl_auto_seal_preflight`).
    let tname = handle.name().to_string();
    let mut fixed_targets: Option<Vec<Date>> = None;
    for _attempt in 0..3 {
        let (logged, attempt_targets) = {
            let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            let r = raft_seal_targets_now(
                engine,
                handle,
                before,
                exclude,
                fixed_targets.as_deref(),
                cancel,
            )?;
            if fixed_targets.is_none() {
                fixed_targets = Some(r.1.clone());
            }
            r
        };
        if logged {
            return Ok(());
        }
        settle_seal_targets(engine, &tname, &attempt_targets, cancel)?;
    }
    Err(Error::SchemaChanged(
        "layout changed during auto-seal; retry the statement".into(),
    ))
}

/// Raft post-append auto-seal: the multi-date counterpart of
/// `manual_post_append_auto_seal`. Runs after the append returned
/// (rows committed + applied on the leader); seals the older
/// partitions the same batch created, through the log.
#[cfg(feature = "server")]
pub(super) fn raft_post_append_auto_seal(
    engine: &crate::Engine,
    handle: &TableHandle,
    touched: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if !spans_multiple_dates(touched) {
        return Ok(());
    }
    let newest = *touched.iter().max().expect("non-empty touched");
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let rt = engine
        .raft_runtime()
        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
    rt.ensure_leader_for_write()?;
    // #496 release-and-recheck loop (see `repl_auto_seal_preflight`).
    let tname = handle.name().to_string();
    let mut fixed_targets: Option<Vec<Date>> = None;
    for _attempt in 0..3 {
        let (logged, attempt_targets) = {
            let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            let r = raft_seal_targets_now(
                engine,
                handle,
                newest,
                &[],
                fixed_targets.as_deref(),
                cancel,
            )?;
            if fixed_targets.is_none() {
                fixed_targets = Some(r.1.clone());
            }
            r
        };
        if logged {
            return Ok(());
        }
        settle_seal_targets(engine, &tname, &attempt_targets, cancel)?;
    }
    Err(Error::SchemaChanged(
        "layout changed during auto-seal; retry the statement".into(),
    ))
}

/// Wait for the background partition-shape publishes (seal and
/// vacuum) in flight at call time on this engine's data root to
/// settle (#366, the replicated form of #348).
///
/// Must be called WITHOUT holding `commit_guard` (a publish needs
/// that guard) and BEFORE revalidating a statement's layout-dependent
/// plan under the transport write gate / repl write lock. The
/// snapshot form (`wait_inflight_settled`) gathers the in-flight set
/// once: a seal/vacuum scheduled *while waiting* (a continuous
/// rollover stream on the leader) cannot extend the wait and starve
/// the write gate, which is exactly the `wait_all_settled` re-gather
/// loop #348 removed from standalone DELETE/UPDATE. Determinism is
/// preserved by the recheck every caller runs immediately after
/// this wait (`recheck()` / `validate_captured_records`): a publish
/// that lands after the snapshot but before the recheck changed the
/// generation/layout the plan was computed against, so the recheck
/// aborts the statement pre-log with a retryable `SchemaChanged` —
/// nothing is logged, so no node can apply a record against a
/// layout the others did not see. Publishes of jobs scheduled after
/// the snapshot that have not landed by the recheck are fenced the
/// same way on the apply side (the record's layout descriptor is
/// checked at apply, before any position is written).
#[allow(dead_code)] // retained for the #366 test choreography
pub(super) fn wait_layout_settled(engine: &crate::Engine) {
    let _ = wait_layout_settled_cancellable(engine, None);
}

/// [`wait_layout_settled`] honouring the statement cancel token
/// (client cancel / `statement_timeout`) between 50 ms settle
/// slices (#382 round 8). Statement callers invoke this BEFORE
/// taking the transport gate/barrier/repl lock (and, for
/// DELETE/UPDATE, before the commit recheck under those locks):
/// the snapshot form gathers only jobs in flight at call time, so
/// a publish landing between this settle and the recheck is
/// caught by the recheck's generation/layout fence exactly as
/// before, while INSERTs and other writers are no longer paused
/// behind the barrier for the whole settle.
pub(super) fn wait_layout_settled_cancellable(
    engine: &crate::Engine,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if let Some(root) = engine.root() {
        crate::bg_seal::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
        crate::bg_vacuum::wait_inflight_settled_cancellable(root, &|| check_token(cancel))?;
    } else {
        check_token(cancel)?;
    }
    Ok(())
}

/// Wait for the background builds that `SealPartition` apply scheduled.
/// Explicit `SEAL TABLE` is a user command (not the INSERT path), so it
/// waits for completion and keeps its historical "sealed on return"
/// contract; INSERT/COPY/SELECT never call this.
fn wait_bg_seals_cancellable(
    engine: &crate::Engine,
    table: &str,
    dates: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(root) = engine.root() else {
        check_token(cancel)?;
        return Ok(());
    };
    for d in dates {
        let date_root = match engine.tier_registry() {
            Some(tiers) => tiers.date_root(*d),
            // #343: persisted-file resolution, never a raw hot join.
            None => crate::tiering::date_root_on_disk(root, *d),
        }?;
        let part = date_root.join(table);
        crate::bg_seal::wait_seal_result_settled_cancellable(&part, *d, &|| check_token(cancel))?;
    }
    Ok(())
}

/// Canonical-coordinate reserve barrier (group commit × bg-seal): if a
/// pending background seal of any touched partition will VACUUM
/// tombstones, its publish shrinks that partition's physical row
/// count, so it must land BEFORE this statement reserves `start_row` s
/// (the seed is read after the wait, and the pipeline counters were
/// cleared by the seal-logging barrier). Non-vacuum seals leave the
/// count unchanged and never block here, so a rollover burst into the
/// new day still never waits on the old day's build. Must be called
/// BEFORE the pipeline submit lock is taken (waiting under it would
/// stall every other partition's reserves behind one partition's
/// build). Mirrors the apply-side barrier in
/// `apply_log_record_inner`.
pub(super) fn wait_vacuum_before_reserve(
    engine: &crate::Engine,
    table: &str,
    dates: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(root) = engine.root() else {
        return Ok(());
    };
    let targets: Vec<(String, Date)> = dates.iter().map(|d| (table.to_string(), *d)).collect();
    crate::bg_seal::wait_pending_vacuum_cancellable(root, &targets, &|| check_token(cancel))?;
    // A pending logged vacuum shrinks the same coordinates (DELETE §9.5).
    crate::bg_vacuum::wait_pending_vacuum_cancellable(root, &targets, &|| check_token(cancel))
}

/// #522: wait (still under the caller's write gate + pipeline
/// barrier) until this leader's SM has APPLIED the just-proposed
/// Raft entry at `raft_index`. The `propose_blocking` reply fires
/// at Raft commit, which can lead SM apply: without this wait the
/// barrier drops while the layout record is committed-but-unapplied,
/// and a queued INSERT then reseeds its `start_row` from the
/// pre-publish physical count (its seed waits only see bg jobs
/// already scheduled by applied records) — the Append applies
/// after the publish and LogGaps on every node. Waiting here makes
/// the submit-lock handoff itself carry the ordering: when the
/// barrier drops, the layout record has applied and scheduled its
/// bg job, which the reserver's seed wait then observes. SM apply
/// needs none of the gate/barrier/submit locks held here.
#[cfg(feature = "server")]
fn wait_applied_after_propose(
    state: &crate::repl::state::ReplState,
    raft_index: u64,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let seq = raft_index.saturating_add(1);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(65);
    loop {
        check_token(cancel)?;
        if state.wait_for_seq(seq, std::time::Duration::from_millis(200)) {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(Error::OutcomeUnknown(format!(
                "raft entry {raft_index} committed but not yet applied on this leader \
                 (applied_seq={}); outcome unknown — retry after re-reading",
                state.applied_seq()
            )));
        }
    }
}

/// Standalone (no WAL) `SEAL TABLE`: schedule the build in the background
/// and wait for its short publish (no INSERT-path lock held).
pub(super) fn execute_seal(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(table)?;
    // In-memory tables need table-level CLUSTER BY even with zero
    // partitions (the per-date validation below would vacuously pass).
    if handle.is_in_memory() && handle.cluster_by().is_none() {
        return Err(Error::Unsupported(format!(
            "table {table:?} has no CLUSTER BY column configured"
        )));
    }
    let dates = dates_with_physical_rows(&handle, seal_dates(engine, table, date)?)?;
    // Layout guard held across build/settle: MOVE must wait until the
    // seal publishes so its copy snapshot is stable (N1/M11 lock
    // order: layout guard before commit guard).
    let _layouts = engine.tier_registry().map(|t| t.begin_layout_dates(&dates));
    // Validate every date before sealing any: in-memory tables need
    // table-level CLUSTER BY (no `.attrs` fallback exists); disk
    // tables may fall back to the partition's persisted cluster
    // line. This mirrors `repl_seal`, so a multi-date seal fails
    // atomically instead of sealing a prefix first.
    for d in &dates {
        handle.validate_sealable(*d)?;
    }
    // Design §2.5: standalone seal serializes against whole-
    // statement writers via the table commit lock (reentrant, so
    // the per-partition seal's own guard composes). The guard is
    // held only while scheduling: the worker's publish re-takes
    // the same lock for the flip + watermark adjustment, so
    // holding it across the settle wait deadlocks (waiter holds
    // commit, worker publish waits for commit). An ALTER swap
    // landing during the build invalidates the job's fence via
    // the retired-handle checks in `bg_seal::publish`.
    let sealed = {
        // #496: cancellable guard wait (pre-scheduling, nothing
        // durable yet) + cancellable completion wait below.
        let _commit = handle.commit_guard_cancellable(cancel)?;
        let sealed = partitions_with_rows(engine, table, &dates)?;
        for d in &dates {
            check_token(cancel)?;
            crate::bg_seal::schedule_handle(Arc::clone(&handle), *d, true)?;
        }
        sealed
    };
    wait_bg_seals_cancellable(engine, handle.name(), &dates, cancel)?;
    Ok(QueryResult::Command {
        tag: "SEAL TABLE".to_string(),
        rows_affected: sealed,
    })
}

/// The plan of one SQL `COMPRESS TABLE` statement, fully validated
/// before anything is closed or compressed (atomic preflight):
/// `to_compress` partitions to encode, `to_close` the subset that is
/// still open and must be closed (locally, or through the log in
/// replicated modes) as part of the same statement first.
struct CompressPlan {
    to_compress: Vec<Date>,
    to_close: Vec<Date>,
}

/// Compute the [`CompressPlan`] for a `COMPRESS TABLE` statement.
///
/// Semantics (COMPRESSION design §6.5): a `FOR DATE` older than the
/// newest date-with-rows auto-closes its partition as part of the
/// command; the newest date-with-rows is the still-open current day,
/// so naming it explicitly while it is open (and not already
/// compressed) is refused — it may still receive rows. The
/// unqualified form skips an open newest day and covers every other
/// eligible day. A newest day that is already closed (library
/// `close_partition`, older WAL replay,...) stays eligible, as do
/// already-compressed days (idempotent no-ops, reported as 0 newly
/// compressed). A live tombstone refuses unless the impending close
/// itself seals-and-vacuums it (valid clustered seal column on an
/// open partition); an open COPY transaction touching any candidate
/// refuses up front, before anything is closed or logged.
fn compress_plan(
    engine: &crate::Engine,
    handle: &TableHandle,
    date: Option<Date>,
) -> Result<CompressPlan> {
    let with_rows = handle.list_dates_with_rows()?;
    let newest = with_rows.iter().max().copied();
    let candidates: Vec<Date> = match date {
        Some(d) => {
            if Some(d) == newest && !handle.is_closed(d) && !handle.partition_is_compressed(d) {
                return Err(Error::Unsupported(format!(
                    "COMPRESS TABLE FOR DATE '{d}' refused: {d} is the newest partition \
                     with rows of table {:?} and is still open; the newest open partition \
                     is never auto-closed by COMPRESS TABLE because it may still receive \
                     rows — compress an older date instead (unqualified COMPRESS TABLE \
                     compresses every older eligible partition), or close this partition \
                     first (library Table::close_partition / Engine::close_partition)",
                    handle.name()
                )));
            }
            vec![d]
        }
        None => with_rows
            .into_iter()
            .filter(|d| {
                Some(*d) != newest || handle.is_closed(*d) || handle.partition_is_compressed(*d)
            })
            .collect(),
    };

    let mut plan = CompressPlan {
        to_compress: Vec::new(),
        to_close: Vec::new(),
    };
    for d in &candidates {
        // #307: no partition / zero physical rows = no-op success
        // (creates nothing, contributes 0 newly compressed).
        if handle.physical_row_count_for_date(*d)? == 0 {
            continue;
        }
        if handle.partition_is_compressed(*d) {
            continue; // idempotent no-op: contributes 0 newly compressed
        }
        let closed = handle.is_closed(*d);
        let has_tombstone = handle.partition_has_live_tombstone(*d)?;
        let seal_col = handle.seal_column_for_date(*d);
        // A clustered close seals first, vacuum-filtering tombstones
        // (§9.1), so a live tombstone on an OPEN clustered partition
        // is cleared by the impending close itself. Every other live
        // tombstone refuses before anything is closed/logged.
        let vacuum_via_close = !closed && seal_col.is_some();
        if has_tombstone && !vacuum_via_close {
            return Err(Error::Unsupported(
                "COMPRESS TABLE over a partition with a live tombstone requires \
                 vacuum/seal first (close a clustered partition to seal-vacuum it, \
                 then retry COMPRESS TABLE)"
                    .into(),
            ));
        }
        match handle.validate_compressible_maybe_open(*d) {
            Ok(_) => {}
            Err(e) if vacuum_via_close && has_tombstone && e.to_string().contains("tombstone") => {}
            Err(e) => return Err(e),
        }
        if !closed {
            // Validate the seal column while still in preflight: on
            // apply, an invalid cluster column silently skips the
            // close, and the following CompressPartition would fence.
            if let Some(col) = &seal_col {
                handle.validate_seal_column(col)?;
            }
            plan.to_close.push(*d);
        }
        plan.to_compress.push(*d);
    }

    // An open COPY tail on a candidate would defer the logged close
    // (and the compress right behind it would fence), so refuse up
    // front instead: finish/abort the COPY, then retry.
    if !plan.to_compress.is_empty() {
        for tx in engine.snapshot_open_txs() {
            if tx.table != handle.name() {
                continue;
            }
            if let Some(part) = tx
                .partitions
                .iter()
                .find(|p| plan.to_compress.iter().any(|d| d.to_string() == p.date))
            {
                return Err(Error::Unsupported(format!(
                    "COMPRESS TABLE refused: open COPY transaction {} is still streaming \
                     rows for partition {} of table {:?}; finish or abort the COPY and \
                     retry COMPRESS TABLE",
                    tx.txid,
                    part.date,
                    handle.name()
                )));
            }
        }
    }
    Ok(plan)
}

/// Standalone (no WAL) `COMPRESS TABLE`: settle pending background
/// seals, auto-close older open partitions, then compress directly,
/// synchronously. Encoding runs lock-free (INSERTs keep flowing);
/// only the close and the publish phase take the commit lock.
pub(super) fn execute_compress(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(table)?;
    if handle.is_in_memory() {
        return Err(Error::Unsupported(
            "COMPRESS TABLE requires a disk-backed table".into(),
        ));
    }
    // Settle pending bg seals first so the preflight sees published
    // layouts/tombstones rather than mid-build fences.
    let settle_dates = seal_dates(engine, table, date)?;
    // Exclude MOVE for all target dates while COMPRESS closes/encodes
    // partitions (layout guard before commit guard).
    let _layouts = engine
        .tier_registry()
        .map(|t| t.begin_layout_dates(&settle_dates));
    wait_bg_seals_cancellable(engine, handle.name(), &settle_dates, cancel)?;
    // Atomic preflight: validate every date before closing any.
    let plan = compress_plan(engine, &handle, date)?;

    // Clustered close seals synchronously under the commit lock;
    // schedule that build in the background first (brief commit lock
    // to schedule only, no lock held during the build/wait, so
    // INSERTs keep flowing) and let the close take the seal's fast
    // path. A row landing during the build invalidates/mends the
    // fence as a tail; the close below still re-seals the final
    // body synchronously if needed, so correctness never depends on
    // the fence surviving.
    let seal_first: Vec<Date> = plan
        .to_close
        .iter()
        .copied()
        .filter(|d| handle.cluster_by().is_some() && handle.seal_column_for_date(*d).is_some())
        .collect();
    if !seal_first.is_empty() {
        {
            let _commit = handle.commit_guard_cancellable(cancel)?;
            for d in &seal_first {
                check_token(cancel)?;
                crate::bg_seal::schedule_handle(Arc::clone(&handle), *d, true)?;
            }
        }
        wait_bg_seals_cancellable(engine, handle.name(), &seal_first, cancel)?;
    }
    for d in &plan.to_close {
        handle.close_partition_date(*d)?;
    }

    let opts = crate::compression::CompressOptions {
        suite: crate::compress::DEFAULT_SUITE,
        require_closed: true,
        publish_lock: Some(handle.commit_lock_arc()),
        expected_codec_crc: None,
    };
    let mut affected: u64 = 0;
    for d in &plan.to_compress {
        // #447: no AccessExclusive lock is held here (see
        // `ddl_lock_tables`), so a write landing during the lock-free
        // encode can make the publish revalidation discard the build
        // with a retryable SchemaChanged. Retry against the new
        // source a bounded number of times instead of surfacing the
        // race to the user (the write itself never waited).
        let mut attempt = 0;
        loop {
            attempt += 1;
            match handle.compress_partition_date(*d, &opts) {
                Ok(outcome) => {
                    if !outcome.already_compressed {
                        affected += 1;
                    }
                    break;
                }
                Err(Error::SchemaChanged(_)) if attempt < 3 => continue,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(QueryResult::Command {
        tag: "COMPRESS TABLE".to_string(),
        rows_affected: affected,
    })
}

#[derive(PartialEq, Eq)]
pub(super) struct CompressFenceState {
    pub(super) rows: u64,
    pub(super) updated_txid: Option<u64>,
    pub(super) updated_crc: u32,
    pub(super) has_tombstone: bool,
}

pub(super) fn compress_fence_state(
    root: &std::path::Path,
    schema: &[crate::types::ColumnDef],
) -> Result<CompressFenceState> {
    let rows = crate::partition::live_partition_rows(root, schema) as u64;
    let has_tombstone = crate::partition::load_deleted_state(root, rows)?.is_some();
    let updated = crate::partition::load_updated_state(root, rows, schema)?;
    Ok(CompressFenceState {
        rows,
        updated_txid: updated.as_ref().map(|u| u.txid),
        updated_crc: updated.as_ref().map_or(0, |u| u.file_crc32c),
        has_tombstone,
    })
}

/// Settle bg seals/vacuums/compresses for `dates`. #496: callers
/// run this **gate-free** (before taking the gate/barrier) and
/// recheck `any_layout_inflight` + the captured fences under the
/// gate; the old form settled under the gate in the log phase.
/// Honours the cancel token between 50 ms slices.
fn settle_compress_targets(
    engine: &crate::Engine,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    wait_bg_seals_cancellable(engine, table_name, dates, cancel)?;
    if let Some(root) = engine.root() {
        let targets: Vec<(String, crate::types::Date)> =
            dates.iter().map(|d| (table_name.to_string(), *d)).collect();
        crate::bg_vacuum::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
        crate::bg_compress::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
    } else {
        check_token(cancel)?;
    }
    Ok(())
}

/// Wait (WITHOUT the write gate/barrier — they are dropped by the
/// caller first) for the background compress publishes this
/// statement's records scheduled, propagating a job's fence error
/// as the statement result.
fn wait_bg_compresses(
    engine: &crate::Engine,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(root) = engine.root() else {
        check_token(cancel)?;
        return Ok(());
    };
    for d in dates {
        let date_root = match engine.tier_registry() {
            Some(tiers) => tiers.date_root(*d),
            None => crate::tiering::date_root_on_disk(root, *d),
        }?;
        let part = date_root.join(table_name);
        crate::bg_compress::wait_result_settled_cancellable(&part, *d, &|| check_token(cancel))?;
    }
    Ok(())
}

/// Replicated `COMPRESS TABLE` (COMPRESSION §8): under the pipeline
/// barrier (+ write gate/lock), first log one `ClosePartition` per
/// still-open older date and wait until the close has landed, then
/// log one `CompressPartition` per date, applied deterministically
/// on every node with a descriptor/codec_crc fence. The close is a
/// logged event like any other, so followers seal+close then
/// compress at the same log positions, and a crash between the two
/// phases is retryable (the retry finds the day already closed and
/// goes straight to the compress phase). `rows_affected` counts the
/// partitions this statement newly compressed.
pub(super) fn repl_compress(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let handle = engine.lookup_table(table)?;
    if handle.is_in_memory() {
        return Err(Error::Unsupported(
            "COMPRESS TABLE requires a disk-backed table".into(),
        ));
    }
    let tname = handle.name().to_string();
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        // Phase A (gate+barrier): plan + logged closes, exactly as
        // before. The prediction encode and the bg-publish wait
        // below run WITHOUT the gate (#447): writes flow during
        // both; the log phase rechecks every captured fence.
        // #496: settle BEFORE the gate (cancellable); under the
        // gate, a non-blocking inflight recheck drops the gate and
        // re-settles gate-free. The plan is computed post-barrier
        // in the successful attempt, so it names published layouts
        // exactly as followers will see them.
        let to_compress: Vec<crate::types::Date> = {
            let mut planned: Option<Vec<crate::types::Date>> = None;
            for _attempt in 0..3 {
                let settle_dates = seal_dates(engine, table, date)?;
                wait_bg_seals_cancellable(engine, &tname, &settle_dates, cancel)?;
                let inflight_targets: Vec<(String, Date)> =
                    settle_dates.iter().map(|d| (tname.clone(), *d)).collect();
                let attempt_plan = {
                    let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
                    let _barrier =
                        rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                    rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                    if any_layout_inflight(engine, &inflight_targets) {
                        None
                    } else {
                        let fresh = engine.lookup_table(table)?;
                        let plan = compress_plan(engine, &fresh, date)?;
                        if !plan.to_close.is_empty() {
                            check_token(cancel)?;
                            let closes: Vec<crate::repl::RecordKind> = plan
                                .to_close
                                .iter()
                                .map(|d| crate::repl::RecordKind::ClosePartition {
                                    table: tname.clone(),
                                    date: *d,
                                })
                                .collect();
                            let idx = rt.propose_blocking(closes)?;
                            // #522: same applied-before-barrier-release
                            // ordering as vacuum/seal (the inline close
                            // publish lands inside apply).
                            wait_applied_after_propose(&state, idx, cancel)?;
                            // The close must actually have landed before we record
                            // descriptors: a deferred/skipped close would otherwise
                            // let the CompressPartition fence on `require_closed`.
                            let fresh = engine.lookup_table(table)?;
                            for d in &plan.to_close {
                                if !fresh.is_closed(*d) {
                                    return Err(Error::Unsupported(format!(
                                        "COMPRESS TABLE: closing partition {d} of table {tname:?} did not \
                                         take effect (the close was deferred or skipped); retry \
                                         COMPRESS TABLE"
                                    )));
                                }
                            }
                        }
                        Some(plan.to_compress)
                    }
                };
                if let Some(tc) = attempt_plan {
                    planned = Some(tc);
                    break;
                }
            }
            match planned {
                Some(tc) => tc,
                None => {
                    return Err(Error::SchemaChanged(
                        "partition layout changed during COMPRESS TABLE; retry COMPRESS TABLE"
                            .into(),
                    ))
                }
            }
        };
        if to_compress.is_empty() {
            return Ok(QueryResult::Command {
                tag: "COMPRESS TABLE".to_string(),
                rows_affected: 0,
            });
        }
        check_token(cancel)?;
        // Prediction encode, gate-free (#447).
        let captures = capture_compress(engine, table, &tname, &to_compress, cancel)?;
        if captures.is_empty() {
            return Ok(QueryResult::Command {
                tag: "COMPRESS TABLE".to_string(),
                rows_affected: 0,
            });
        }
        let capture_dates: Vec<crate::types::Date> = captures.iter().map(|c| c.date).collect();
        let affected = captures.len() as u64;
        // Phase B (gate+barrier): #496 settle gate-free first
        // (cancellable), then under the gate recheck inflight +
        // every captured fence before logging; an inflight job at
        // recheck drops the gate and re-settles.
        {
            let inflight_targets: Vec<(String, Date)> =
                capture_dates.iter().map(|d| (tname.clone(), *d)).collect();
            let mut logged = false;
            for _attempt in 0..3 {
                settle_compress_targets(engine, &tname, &capture_dates, cancel)?;
                {
                    let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
                    let _barrier =
                        rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                    rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                    if !any_layout_inflight(engine, &inflight_targets) {
                        recheck_compress_captures(engine, table, &captures)?;
                        check_token(cancel)?;
                        let entries = compress_entries_from_captures(&tname, &captures);
                        rt.propose_blocking(entries)?;
                        logged = true;
                    }
                }
                if logged {
                    break;
                }
            }
            if !logged {
                return Err(Error::SchemaChanged(
                    "partition layout changed during COMPRESS TABLE; retry COMPRESS TABLE".into(),
                ));
            }
        }
        // Gate released: wait unlocked for the bg publishes the
        // records scheduled on this leader.
        wait_bg_compresses(engine, &tname, &capture_dates, cancel)?;
        return Ok(QueryResult::Command {
            tag: "COMPRESS TABLE".to_string(),
            rows_affected: affected,
        });
    }
    // Phase A (barrier+write lock): plan + logged closes. #496:
    // settle BEFORE the barrier (cancellable) with an under-lock
    // inflight recheck + gate-free re-settle retry, mirroring the
    // Raft arm above.
    let to_compress: Vec<crate::types::Date> = {
        let mut planned: Option<Vec<crate::types::Date>> = None;
        for _attempt in 0..3 {
            let settle_dates = seal_dates(engine, table, date)?;
            wait_bg_seals_cancellable(engine, &tname, &settle_dates, cancel)?;
            let inflight_targets: Vec<(String, Date)> =
                settle_dates.iter().map(|d| (tname.clone(), *d)).collect();
            let attempt_plan = {
                let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
                let _lock = lock_repl_write_cancellable(engine, cancel)?;
                if any_layout_inflight(engine, &inflight_targets) {
                    None
                } else {
                    let fresh = engine.lookup_table(table)?;
                    let plan = compress_plan(engine, &fresh, date)?;
                    if !plan.to_close.is_empty() {
                        check_token(cancel)?;
                        let closes: Vec<crate::repl::RecordKind> = plan
                            .to_close
                            .iter()
                            .map(|d| crate::repl::RecordKind::ClosePartition {
                                table: tname.clone(),
                                date: *d,
                            })
                            .collect();
                        let rec = engine.log_and_apply_batch_locked(closes)?;
                        engine.wait_ack_mode(rec.seq)?;
                        let fresh = engine.lookup_table(table)?;
                        for d in &plan.to_close {
                            if !fresh.is_closed(*d) {
                                return Err(Error::Unsupported(format!(
                                    "COMPRESS TABLE: closing partition {d} of table {tname:?} did not \
                                     take effect (the close was deferred or skipped); retry \
                                     COMPRESS TABLE"
                                )));
                            }
                        }
                    }
                    Some(plan.to_compress)
                }
            };
            if let Some(tc) = attempt_plan {
                planned = Some(tc);
                break;
            }
        }
        match planned {
            Some(tc) => tc,
            None => {
                return Err(Error::SchemaChanged(
                    "partition layout changed during COMPRESS TABLE; retry COMPRESS TABLE".into(),
                ))
            }
        }
    };
    if to_compress.is_empty() {
        return Ok(QueryResult::Command {
            tag: "COMPRESS TABLE".to_string(),
            rows_affected: 0,
        });
    }
    check_token(cancel)?;
    // Prediction encode, gate-free (#447).
    let captures = capture_compress(engine, table, &tname, &to_compress, cancel)?;
    if captures.is_empty() {
        return Ok(QueryResult::Command {
            tag: "COMPRESS TABLE".to_string(),
            rows_affected: 0,
        });
    }
    let capture_dates: Vec<crate::types::Date> = captures.iter().map(|c| c.date).collect();
    let affected = captures.len() as u64;
    // Phase B (barrier+write lock): #496 settle gate-free first
    // (cancellable), then under the lock recheck inflight + every
    // captured fence before logging. The inline apply only
    // schedules the bg compress jobs.
    {
        let inflight_targets: Vec<(String, Date)> =
            capture_dates.iter().map(|d| (tname.clone(), *d)).collect();
        let mut logged = false;
        for _attempt in 0..3 {
            settle_compress_targets(engine, &tname, &capture_dates, cancel)?;
            {
                let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
                let _lock = lock_repl_write_cancellable(engine, cancel)?;
                if !any_layout_inflight(engine, &inflight_targets) {
                    recheck_compress_captures(engine, table, &captures)?;
                    check_token(cancel)?;
                    let entries = compress_entries_from_captures(&tname, &captures);
                    let rec = engine.log_and_apply_batch_locked(entries)?;
                    engine.wait_ack_mode(rec.seq)?;
                    logged = true;
                }
            }
            if logged {
                break;
            }
        }
        if !logged {
            return Err(Error::SchemaChanged(
                "partition layout changed during COMPRESS TABLE; retry COMPRESS TABLE".into(),
            ));
        }
    }
    // Locks released: wait unlocked for the bg publishes.
    wait_bg_compresses(engine, &tname, &capture_dates, cancel)?;
    Ok(QueryResult::Command {
        tag: "COMPRESS TABLE".to_string(),
        rows_affected: affected,
    })
}

/// Resolve VACUUM targets to `(handle, dates)`: empty `tables` = every
/// catalog table. Dates are the explicit one, else every partition date
/// (physical rows included — an all-tombstoned partition is the worst
/// waste and has zero visible rows).
pub(super) fn vacuum_targets(
    engine: &crate::Engine,
    tables: &[String],
    date: Option<Date>,
) -> Result<Vec<(Arc<TableHandle>, Vec<Date>)>> {
    let handles: Vec<Arc<TableHandle>> = if tables.is_empty() {
        let catalog = engine.catalog().read().expect("catalog");
        catalog.values().cloned().collect()
    } else {
        tables
            .iter()
            .map(|t| engine.lookup_table(t))
            .collect::<Result<Vec<_>>>()?
    };
    let mut out = Vec::new();
    for handle in handles {
        let dates = match date {
            Some(d) => vec![d],
            None => handle.list_dates()?,
        };
        out.push((handle, dates));
    }
    Ok(out)
}

fn wait_bg_vacuums(
    engine: &crate::Engine,
    table: &str,
    dates: &[Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(root) = engine.root() else {
        check_token(cancel)?;
        return Ok(());
    };
    for d in dates {
        let date_root = match engine.tier_registry() {
            Some(tiers) => tiers.date_root(*d),
            // #343: persisted-file resolution, never a raw hot join.
            None => crate::tiering::date_root_on_disk(root, *d),
        }?;
        let part = date_root.join(table);
        crate::bg_vacuum::wait_vacuum_result_settled_cancellable(&part, *d, &|| {
            check_token(cancel)
        })?;
    }
    Ok(())
}

/// Standalone `VACUUM`: schedule background builds (commit guard held
/// only while scheduling+fencing), then wait for each publish.
/// In-memory tables are a successful no-op (DELETE reclaims there).
pub(super) fn execute_vacuum(
    engine: &crate::Engine,
    tables: &[String],
    date: Option<Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let targets = vacuum_targets(engine, tables, date)?;
    let layout_dates: Vec<Date> = targets
        .iter()
        .filter(|(h, _)| !h.is_in_memory())
        .flat_map(|(_, dates)| dates.iter().copied())
        .collect();
    let _layouts = engine
        .tier_registry()
        .map(|t| t.begin_layout_dates(&layout_dates));
    let mut scheduled: Vec<(String, Vec<Date>)> = Vec::new();
    for (handle, dates) in &targets {
        if handle.is_in_memory() {
            continue;
        }
        let mut mine = Vec::new();
        {
            let _commit = handle.commit_guard_cancellable(cancel)?;
            for d in dates {
                check_token(cancel)?;
                match handle.vacuum_waste_for_date(*d) {
                    // Schedule on tombstone waste OR a live UPDATE
                    // overlay (the rewrite bakes it; UPDATE §4.5).
                    Some(Ok((_phys, below, _bytes)))
                        if below > 0 || handle.partition_has_live_update(*d).unwrap_or(false) =>
                    {
                        // In-place COPY deferral (standalone mirror of
                        // the replicated apply barrier): an open tail
                        // records positional coordinates a vacuum flip
                        // would scramble. Defer to the pending-vacuum
                        // queue — tx commit/abort drains it exactly —
                        // and do NOT wait for it here (the statement
                        // returns; the drain publishes later, exactly
                        // like a deferred seal). A chunk landing after
                        // this check is caught by the tail hold the
                        // background worker rechecks before its build
                        // and again under the publish guards.
                        if engine.tx_must_defer_seal(handle, *d) {
                            engine.tx_defer_vacuum(handle.name(), *d, 0);
                        } else {
                            crate::bg_vacuum::schedule_handle(Arc::clone(handle), *d, true)?;
                            mine.push(*d);
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e),
                    None => {} // partition does not exist: no-op
                }
            }
        }
        if !mine.is_empty() {
            scheduled.push((handle.name().to_string(), mine));
        }
    }
    for (tname, dates) in &scheduled {
        wait_bg_vacuums(engine, tname, dates, cancel)?;
    }
    Ok(QueryResult::Command {
        tag: "VACUUM".to_string(),
        rows_affected: 0,
    })
}

/// `BACKUP TO '<dir>'`: a node-local online backup of this (running)
/// engine. Deliberately NOT logged/replicated and NOT gated by the
/// replicate-write check above: it is a read of local files (works on
/// followers) whose consistency comes from the replication snapshot
/// cut. Authorization (superuser/admin only) is enforced in the pg
/// layer before dispatch; the library path still requires an
/// on-disk, replication-carrying engine (enforced in `backup_online`).
pub(super) fn execute_backup(
    engine: &crate::Engine,
    dest: &str,
    incremental_from: Option<&str>,
    rate_limit_mb_s: u64,
    allow_corrupt: bool,
    cancel: Option<Arc<CancelToken>>,
) -> Result<QueryResult> {
    // HIGH-4 defence in depth (the `sql/mod.rs` funnel refuses
    // first, before any staging publish): never ship a backup from
    // inside an explicit transaction block.
    if engine.explicit_tx_is_active_current() {
        return Err(Error::InExplicitTransaction(
            "BACKUP cannot run inside a transaction block".to_string(),
        ));
    }
    let opts = crate::ops::OnlineBackupOptions {
        incremental_from: incremental_from.map(std::path::PathBuf::from),
        rate_limit_mb_s,
        allow_corrupt,
        progress: None,
        cancel,
    };
    let report = crate::ops::backup_online(engine, std::path::Path::new(dest), &opts).map_err(
        |e| match e {
            crate::ops::OpsError::Io(ioe) => Error::Io(ioe),
            crate::ops::OpsError::Corrupt(msg) => Error::CorruptLog(msg),
            crate::ops::OpsError::Invalid(msg) => Error::TypeError(msg),
        },
    )?;
    let names = vec![
        "dest".to_string(),
        "wal_seq".to_string(),
        "term".to_string(),
        "files".to_string(),
        "bytes".to_string(),
        "source_corrupt".to_string(),
        "manifest_sha256".to_string(),
    ];
    let types = [
        super::super::value::SqlType::Text,
        super::super::value::SqlType::Long,
        super::super::value::SqlType::Long,
        super::super::value::SqlType::Long,
        super::super::value::SqlType::Long,
        super::super::value::SqlType::Text,
        super::super::value::SqlType::Text,
    ];
    // LOW-2: an ALLOW CORRUPT backup's SQL result must
    // carry a visible corrupt marker, not just the manifest mark.
    // Empty when the source verified clean; otherwise
    // `source_corrupt:<count>` followed by the offending files.
    let corrupt_marker = if report.source_corrupt_files.is_empty() {
        String::new()
    } else {
        format!(
            "source_corrupt:{}:{}",
            report.source_corrupt_files.len(),
            report.source_corrupt_files.join("; ")
        )
    };
    let row = vec![
        super::super::value::Value::Text(report.dest.to_string_lossy().into_owned()),
        report
            .wal_seq
            .map(|v| super::super::value::Value::Long(v as i64))
            .unwrap_or(super::super::value::Value::Null),
        report
            .term
            .map(|v| super::super::value::Value::Long(v as i64))
            .unwrap_or(super::super::value::Value::Null),
        super::super::value::Value::Long(report.files as i64),
        super::super::value::Value::Long(report.bytes as i64),
        super::super::value::Value::Text(corrupt_marker),
        // SHA-256 of the manifest file bytes: pin this outside the
        // backup directory to anchor later verifies (see ops).
        super::super::value::Value::Text(report.manifest_sha256.clone()),
    ];
    Ok(QueryResult::Rows(ResultSet::from_rows(
        names,
        &types,
        vec![row],
    )?))
}

/// Publish `last_vacuum` / `vacuum_count` for every table a VACUUM
/// statement targeted. Called once per successful statement from the
/// dispatch, independent of whether the WAL-backed or in-memory path
/// performed the reclamation, so the statistics stay truthful in both
/// modes (a no-op VACUUM is still a VACUUM).
pub(super) fn publish_vacuum_stats(engine: &crate::Engine, tables: &[String], date: Option<Date>) {
    if let Ok(targets) = vacuum_targets(engine, tables, date) {
        let now_ns = super::super::value::now_ns();
        for (handle, _) in &targets {
            handle.table_stats().note_vacuum(now_ns);
        }
    }
}

/// Replicated `VACUUM` (DELETE design §9): one `VacuumPartition` log
/// entry per reclaimable partition, applied deterministically (bg
/// build; apply fences on source layout + overlay identities,
/// #404 F1) on every node. #404 F2: this statement never waits for
/// a build while holding the write gate/barrier or repl write
/// lock. Each attempt (1) settles prior layout builds and captures
/// the fences gate-free, then (2) under the gate/barrier drains
/// apply and rechecks that the captured fences still hold exactly
/// and no layout job for these partitions is in flight; a mismatch
/// drops the gate and retries the whole capture (bounded, then a
/// loud retryable `SchemaChanged`). After logging, the gate is
/// dropped before waiting for this statement's own bg publishes,
/// so leader INSERTs flow during the vacuum build.
pub(super) fn repl_vacuum(
    engine: &crate::Engine,
    tables: &[String],
    date: Option<Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let capture_changed = || {
        Error::SchemaChanged("layout changed during VACUUM TABLE; retry VACUUM TABLE".to_string())
    };
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        rt.ensure_leader_for_write()?;
        for _attempt in 0..3 {
            check_token(cancel)?;
            let captures = capture_vacuums(engine, tables, date, true)?;
            if captures.is_empty() {
                return Ok(QueryResult::Command {
                    tag: "VACUUM".to_string(),
                    rows_affected: 0,
                });
            }
            let waits: Vec<(String, Date)> =
                captures.iter().map(|c| (c.table.clone(), c.date)).collect();
            let mut logged = false;
            {
                let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
                let _barrier =
                    rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                // Recheck (no waiting): fences must still hold
                // exactly and no layout job may be in flight for
                // these partitions (see `repl_seal`).
                if !any_layout_inflight(engine, &waits)
                    && capture_vacuums(engine, tables, date, false)? == captures
                {
                    check_token(cancel)?;
                    let idx = rt.propose_blocking(vacuum_entries_from_captures(&captures))?;
                    wait_applied_after_propose(&state, idx, cancel)?;
                    logged = true;
                }
            }
            if logged {
                // Gate released: wait unlocked for the bg publishes.
                for (t, d) in &waits {
                    wait_bg_vacuums(engine, t, &[*d], cancel)?;
                }
                return Ok(QueryResult::Command {
                    tag: "VACUUM".to_string(),
                    rows_affected: 0,
                });
            }
        }
        return Err(capture_changed());
    }
    for _attempt in 0..3 {
        check_token(cancel)?;
        let captures = capture_vacuums(engine, tables, date, true)?;
        if captures.is_empty() {
            return Ok(QueryResult::Command {
                tag: "VACUUM".to_string(),
                rows_affected: 0,
            });
        }
        let waits: Vec<(String, Date)> =
            captures.iter().map(|c| (c.table.clone(), c.date)).collect();
        let mut logged = false;
        {
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            if !any_layout_inflight(engine, &waits)
                && capture_vacuums(engine, tables, date, false)? == captures
            {
                let rec =
                    engine.log_and_apply_batch_locked(vacuum_entries_from_captures(&captures))?;
                engine.wait_ack_mode(rec.seq)?;
                logged = true;
            }
        }
        if logged {
            // Locks released: wait unlocked for the bg publishes.
            for (t, d) in &waits {
                wait_bg_vacuums(engine, t, &[*d], cancel)?;
            }
            return Ok(QueryResult::Command {
                tag: "VACUUM".to_string(),
                rows_affected: 0,
            });
        }
    }
    Err(capture_changed())
}

/// Auto-vacuum candidates for one table (thresholds from engine
/// options): dates whose tombstone waste qualifies.
fn auto_vacuum_candidates(engine: &crate::Engine, handle: &TableHandle) -> Vec<Date> {
    if handle.is_in_memory() {
        return Vec::new();
    }
    let opts = engine.options();
    // Opt-in only: the default ratio (1.0) can never be exceeded
    // (deleted/physical <= 1), so the sweep is disabled. Skip the
    // per-partition waste scan entirely instead of paying it
    // synchronously after every DELETE and at engine open.
    if opts.vacuum_min_waste_ratio >= 1.0 {
        return Vec::new();
    }
    let dates = match handle.list_dates() {
        Ok(d) => d,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    for d in dates {
        if let Some(Ok((phys, below, bytes))) = handle.vacuum_waste_for_date(d) {
            if crate::vacuum::meets_thresholds(
                phys,
                below,
                bytes,
                opts.vacuum_min_waste_ratio,
                opts.vacuum_min_waste_bytes,
            ) {
                out.push(d);
            }
        }
    }
    out
}

/// Sweep one table: standalone schedules bg jobs; replicated nodes
/// log `VacuumPartition` records (leader only — layout events are
/// log-driven, never local decisions). Best-effort.
pub(crate) fn run_auto_vacuum_sweep_table(engine: &crate::Engine, table: &str) {
    let Ok(handle) = engine.lookup_table(table) else {
        return;
    };
    let candidates = auto_vacuum_candidates(engine, &handle);
    if candidates.is_empty() {
        return;
    }
    if engine.replication().is_some() {
        // Leader-only: repl_vacuum re-checks leadership (Raft gate /
        // manual write-allowed) and logs; followers never reach it.
        #[cfg(feature = "server")]
        let is_leader = engine
            .raft_runtime()
            .map(|rt| rt.ensure_leader_for_write().is_ok())
            .unwrap_or_else(|| engine.replication().is_some_and(|s| s.is_write_allowed()));
        #[cfg(not(feature = "server"))]
        let is_leader = engine.replication().is_some_and(|s| s.is_write_allowed());
        if !is_leader {
            return;
        }
        let tname = handle.name().to_string();
        for d in candidates {
            let _ = repl_vacuum(engine, std::slice::from_ref(&tname), Some(d), None);
        }
    } else {
        for d in candidates {
            // Same in-place COPY deferral as explicit standalone
            // VACUUM: never flip a generation under an open tail.
            if engine.tx_must_defer_seal(&handle, d) {
                engine.tx_defer_vacuum(table, d, 0);
            } else {
                let _ = crate::bg_vacuum::schedule_handle_auto(Arc::clone(&handle), d);
            }
        }
    }
}

/// Full auto-vacuum sweep (engine open, post-DELETE hook via the
/// per-table variant, periodic timer in `bg_vacuum`).
pub(crate) fn run_auto_vacuum_sweep(engine: &crate::Engine) {
    let tables: Vec<String> = {
        let catalog = engine.catalog().read().expect("catalog");
        catalog.keys().cloned().collect()
    };
    for t in tables {
        run_auto_vacuum_sweep_table(engine, &t);
    }
}

/// Execute a standalone `REPAIR PARTITIONS` plan in replicating
/// modes (kind 16); standalone goes through the same apply
/// directly (per-file fills are atomic and idempotent, §4.5).
pub(super) fn execute_repair(
    engine: &crate::Engine,
    plan: &AlterPlan,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if plan.if_table_exists && !engine.table_exists(&plan.table) {
        return Ok(alter_command());
    }
    // REPAIR fills missing column files in place; it never flips a
    // generation or moves rows, so tombstones stay live (§22.2).
    // The lookup still validates that the table exists.
    let _handle = engine.lookup_table(&plan.table)?;
    let txid = crate::schema_alter::next_alter_txid();
    let kind = crate::repl::RecordKind::RepairPartitions {
        txid,
        table: plan.table.clone(),
        schema_version: plan.expected_version,
    };
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(vec![kind])?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_token(cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![kind])?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    crate::schema_alter::apply_repair_record(
        engine,
        txid,
        &plan.table,
        plan.expected_version,
        u64::MAX, // leader/standalone: preflight already proved the table exists
    )?;
    Ok(alter_command())
}
