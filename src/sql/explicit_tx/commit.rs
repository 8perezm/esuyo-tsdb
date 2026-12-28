use super::*;

impl crate::Engine {
    /// Resolve the catalog handles of every disk table touched by a
    /// transaction's overlay/staged rows, sorted by table name so
    /// commit guards are acquired in a deadlock-free order.
    fn resolve_tx_dml_handles(
        &self,
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
    ) -> Result<Vec<(String, Arc<TableHandle>)>> {
        let mut keys: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for k in tables.keys() {
            keys.insert(k.to_ascii_lowercase());
        }
        for k in disk.keys() {
            keys.insert(k.to_ascii_lowercase());
        }
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            // #364: a table dropped/renamed by another session since
            // this transaction modified it is a retryable schema
            // conflict at COMMIT (40001), not an undefined-table
            // reference (42P01) — same code as the touched-table and
            // staged-rows paths. 42P01 is for a statement naming a
            // table that does not exist; here it existed when the
            // transaction staged its work, so the whole transaction
            // is discarded and the client may retry after re-staging.
            let handle = self.lookup_table(&key).map_err(|e| match e {
                Error::TableNotFound(_) => Error::SchemaChanged(format!(
                    "table {key:?} was dropped or renamed since it was \
                     modified in this transaction; whole transaction \
                     discarded — retry after re-staging"
                )),
                other => other,
            })?;
            if handle.is_in_memory() {
                return Err(Error::TypeError(format!(
                    "internal: disk DML commit for in-memory table {key:?}"
                )));
            }
            out.push((key, handle));
        }
        Ok(out)
    }

    /// Build the one atomic `TxDmlCommit` record for a transaction
    /// after revalidating schema/layout/pointer preconditions under
    /// the mode's serialization locks. Staged inserts take their
    /// `start_row` from the current physical row count at commit
    /// time (INSERTs never hold row locks, so this is computed
    /// here, not at stage time).
    fn build_tx_dml_commit(
        &self,
        handles: &[(String, Arc<TableHandle>)],
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
        dict_snapshot: &Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<(crate::repl::record::TxDmlCommit, u64)> {
        use crate::partition::{
            current_layout_desc, live_generation_name, DeletedPointer, UpdatedPointer,
        };
        use crate::repl::record::{
            TxDmlCommit, TxDmlDeletePartition, TxDmlInsertPartition, TxDmlTableCommit,
            UpdateColumnPatch, UpdatePartitionCommit,
        };

        let root = self
            .root()
            .ok_or_else(|| Error::Unsupported("transactional DML requires a disk engine".into()))?;
        let mut staged_by_key: BTreeMap<String, &StagedTable> = BTreeMap::new();
        for (k, v) in tables {
            staged_by_key.insert(k.to_ascii_lowercase(), v);
        }

        let txid = crate::Engine::new_tx_id();
        let now_ns = crate::sql::value::now_ns();
        let mut out_tables: Vec<TxDmlTableCommit> = Vec::with_capacity(handles.len());
        let mut insert_rows = 0u64;

        for (key, handle) in handles {
            if handle.is_retired()
                || !self
                    .lookup_table(handle.name())
                    .is_ok_and(|h| Arc::ptr_eq(&h, handle))
            {
                return Err(Error::SchemaChanged(format!(
                    "table {:?} changed during transaction COMMIT; retry the transaction",
                    handle.name()
                )));
            }
            let schema_version = handle.schema_version();
            let schema = handle.schema();
            let staged = staged_by_key.get(key).copied();
            let ov = disk.get(key);
            if let Some(s) = staged {
                if s.schema_version != 0 && s.schema_version != schema_version {
                    return Err(Error::SchemaChanged(format!(
                        "table {:?} changed schema since rows were staged in this \
                         transaction (version {} -> {}); whole transaction discarded \
                         — retry after re-staging",
                        handle.name(),
                        s.schema_version,
                        schema_version
                    )));
                }
            }
            if let Some(o) = ov {
                if o.schema_version != 0 && o.schema_version != schema_version {
                    return Err(Error::SchemaChanged(format!(
                        "table {:?} changed schema since this transaction began \
                         (version {} -> {}); whole transaction discarded — retry",
                        handle.name(),
                        o.schema_version,
                        schema_version
                    )));
                }
            }

            let mut deletes: Vec<TxDmlDeletePartition> = Vec::new();
            let mut updates: Vec<UpdatePartitionCommit> = Vec::new();
            let mut inserts: Vec<TxDmlInsertPartition> = Vec::new();

            if let Some(o) = ov {
                for (&date, d) in &o.deleted {
                    // Tier-aware resolution (#339): the partition may
                    // live in a warm/cold tier root after a MOVE; the
                    // hot-root join misses it entirely.
                    let date_root = match handle.tier_registry() {
                        Some(tiers) => tiers.date_root(date),
                        None => crate::tiering::date_root_on_disk(root, date),
                    }?;
                    let part_root = date_root.join(handle.name());
                    if !part_root.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "table {:?} partition {date} not found at {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            part_root.display()
                        )));
                    }
                    if live_generation_name(&part_root) != d.gen_name
                        || current_layout_desc(&part_root)? != d.layout
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} changed layout since this \
                             transaction began; whole transaction discarded — retry",
                            handle.name()
                        )));
                    }
                    let current = DeletedPointer::read_from(&part_root)?;
                    let current_txid = current.as_ref().map(|p| p.txid);
                    if current_txid != d.base_txid
                        || current.as_ref().is_some_and(|p| p.bitmap_len > 0) != d.base_had_bitmap
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} was changed by another \
                             transaction since this once began; retry the transaction",
                            handle.name()
                        )));
                    }
                    deletes.push(TxDmlDeletePartition {
                        date,
                        layout: d.layout,
                        snapshot_end: d.state.snapshot_end as u64,
                        deleted_count: d.state.deleted_count as u64,
                        bitmap: d.state.bitmap.to_vec(),
                    });
                }
                for (&date, u) in &o.updated {
                    let date_root = match handle.tier_registry() {
                        Some(tiers) => tiers.date_root(date),
                        None => crate::tiering::date_root_on_disk(root, date),
                    }?;
                    let part_root = date_root.join(handle.name());
                    if !part_root.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "table {:?} partition {date} not found at {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            part_root.display()
                        )));
                    }
                    if live_generation_name(&part_root) != u.gen_name
                        || current_layout_desc(&part_root)? != u.layout
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} changed layout since this \
                             transaction began; whole transaction discarded — retry",
                            handle.name()
                        )));
                    }
                    let current_txid = UpdatedPointer::read_from(&part_root)?.map(|p| p.txid);
                    if current_txid != u.base_txid {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} was changed by another \
                             transaction since this once began; retry the transaction",
                            handle.name()
                        )));
                    }
                    if u.typed.is_empty() && !u.state.patches.is_empty() {
                        return Err(Error::TypeError(format!(
                            "internal: update overlay for {:?} partition {date} has no \
                             typed successor values for COMMIT",
                            handle.name()
                        )));
                    }
                    let mut patches = Vec::with_capacity(u.typed.len());
                    for (column, positions, values) in &u.typed {
                        if values.len() != positions.len() {
                            return Err(Error::TypeError(format!(
                                "internal: update overlay for {:?} column {column:?} is ragged",
                                handle.name()
                            )));
                        }
                        patches.push(UpdateColumnPatch {
                            column: column.clone(),
                            positions: positions.clone(),
                            values: values.clone(),
                        });
                    }
                    if !patches.is_empty() {
                        updates.push(UpdatePartitionCommit {
                            date,
                            layout: u.layout,
                            snapshot_end: u.state.snapshot_end as u64,
                            patches,
                        });
                    }
                }
            }

            if let Some(s) = staged {
                for (&date, columns) in &s.partitions {
                    let rows = columns.first().map_or(0, ColumnData::len);
                    if rows == 0 {
                        continue;
                    }
                    if columns.len() != schema.len() {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} staged insert has {} columns but schema has {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            columns.len(),
                            schema.len()
                        )));
                    }
                    for (def, col) in schema.iter().zip(columns.iter()) {
                        if col.column_type() != def.ty {
                            return Err(Error::SchemaChanged(format!(
                                "table {:?} staged insert column {:?} type {:?} != schema {:?}",
                                handle.name(),
                                def.name,
                                col.column_type(),
                                def.ty
                            )));
                        }
                        if matches!(col, ColumnData::Symbol(_)) {
                            return Err(Error::TypeError(format!(
                                "internal: staged insert for {:?} carries raw symbol indexes",
                                handle.name()
                            )));
                        }
                    }
                    // Commit-time fence (#358): a partition may have
                    // been closed/compressed after the rows were staged
                    // (concurrent COMPRESS/SEAL). Refuse BEFORE any
                    // journal/WAL/Raft record is built from this commit,
                    // so no unapplyable record ever reaches a log.
                    if handle.is_closed(date) || handle.partition_is_compressed(date) {
                        return Err(Error::PartitionClosed(date));
                    }
                    let start_row = handle.physical_row_count_for_date(date)? as u64;
                    inserts.push(TxDmlInsertPartition {
                        date,
                        start_row,
                        columns: columns.clone(),
                    });
                    insert_rows = insert_rows.saturating_add(rows as u64);
                }
            }

            let has_unique_indexes = self
                .indexes_for_table(handle.name())
                .iter()
                .any(|i| i.def.unique);
            // `tx_dml_validate_unique` early-returns for unkeyed tables
            // without unique indexes; skip its dictionary snapshot too
            // (#230: this runs on every COMMIT).
            if handle.is_keyed() || has_unique_indexes {
                // Staged UPDATE patch cells carry detached-dictionary
                // ids on replicated blocks; validate through the
                // block's merged snapshot so they resolve to the
                // strings this session staged.
                // Dual-space validation: live dictionary
                // for committed cells, the block's merged snapshot
                // for staged patch cells (see the statement-time
                // call in `explicit_tx_stage_with_limit`).
                let live_symbols = self.symbol_snapshot();
                tx_dml_validate_unique(
                    self,
                    handle,
                    schema,
                    &live_symbols,
                    dict_snapshot.as_deref(),
                    staged,
                    ov,
                )?;
            }

            if !deletes.is_empty() || !updates.is_empty() || !inserts.is_empty() {
                out_tables.push(TxDmlTableCommit {
                    table: handle.name().to_string(),
                    schema_version,
                    deletes,
                    updates,
                    inserts,
                });
            }
        }
        if out_tables.is_empty() {
            return Ok((
                TxDmlCommit {
                    txid,
                    now_ns,
                    tables: Vec::new(),
                },
                0,
            ));
        }
        Ok((
            TxDmlCommit {
                txid,
                now_ns,
                tables: out_tables,
            },
            insert_rows,
        ))
    }

    /// Commit all disk DML/insert effects of one explicit transaction
    /// as ONE atomic record/decision across standalone, manual WAL
    /// and Raft modes.
    fn commit_disk_tx_dml(
        &self,
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
        cancel: Option<&CancelToken>,
        dict_snapshot: &Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<u64> {
        if tables.is_empty() && disk.is_empty() {
            return Ok(0);
        }
        let mut handles = self.resolve_tx_dml_handles(tables, disk)?;
        handles.sort_by(|a, b| a.0.cmp(&b.0));
        // #382 remainder (b): plain-table commits whose record carries
        // no inserts may drop the delete guards before apply — no
        // PK/UNIQUE check and no start_row allocation can interleave
        // (delete/update apply touches only pre-snapshot positions,
        // concurrent appends reserve from unchanged physical counts).
        // Keyed/unique tables and insert-carrying commits keep the
        // guards across apply exactly as before.
        let plain_handles = handles.iter().all(|(_, h)| {
            !h.is_keyed()
                && self
                    .indexes_for_table(h.name())
                    .iter()
                    .all(|i| !i.def.unique)
        });
        if handles.is_empty() {
            return Ok(0);
        }
        let mode = crate::sql::exec::copy_tx_mode(self)?;
        // Partitions this commit touches (insert/delete/update
        // dates per table): the replicated arms settle background
        // seal/vacuum work on exactly these BEFORE taking any
        // commit guard (txdml3 deadlock fix — a bg publish needs
        // the commit guard, so settling under it wedges against
        // the settle wait in apply).
        let mut settle_targets: Vec<(String, crate::types::Date)> = Vec::new();
        {
            let mut staged_by_key: BTreeMap<String, &StagedTable> = BTreeMap::new();
            for (k, v) in tables {
                staged_by_key.insert(k.to_ascii_lowercase(), v);
            }
            let mut disk_by_key: BTreeMap<String, &DiskTableOverlay> = BTreeMap::new();
            for (k, v) in disk {
                disk_by_key.insert(k.to_ascii_lowercase(), v);
            }
            for (key, handle) in &handles {
                let name = handle.name().to_string();
                if let Some(s) = staged_by_key.get(key) {
                    for date in s.partitions.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                }
                if let Some(o) = disk_by_key.get(key) {
                    for date in o.deleted.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                    for date in o.updated.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                }
            }
        }
        settle_targets.sort();
        settle_targets.dedup();
        match mode {
            crate::sql::exec::CopyTxMode::Standalone => {
                // Same guard order as the Raft group commit
                // (see the RAFT-COMMIT-GUARDS design notes): per-table
                // delete guards first (serializes the commit-time
                // PK/UNIQUE revalidation in build_tx_dml_commit
                // against concurrent INSERT/COPY check-then-append),
                // then commit guards. Apply is inline on this
                // thread, so both stay held across it.
                let _delete_guards: Vec<_> = handles
                    .iter()
                    .map(|(_, h)| h.delete_guard(cancel))
                    .collect::<Result<Vec<_>>>()?;
                // Cancellable commit-guard waits (#382 round 8).
                let _guards: Vec<_> = handles
                    .iter()
                    .map(|(_, h)| h.commit_guard_cancellable(cancel))
                    .collect::<Result<Vec<_>>>()?;
                let (commit, rows) =
                    self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                if commit.tables.is_empty() {
                    return Ok(0);
                }
                let root = self.root().ok_or_else(|| {
                    Error::Unsupported("transactional DML requires a disk engine".into())
                })?;
                let path = write_txdml_journal(root, &commit)?;
                // Journal durable: on plain delete/update-only
                // commits the guards drop here, before the fanned
                // apply syncs (#382 remainder (b) — see
                // `plain_handles` decl); the apply itself holds
                // tier guards and its Phase-1 validation re-fences
                // layouts. Keyed/unique/insert commits keep both
                // guards across apply + PK rebuild as before.
                if plain_handles && commit.tables.iter().all(|t| t.inserts.is_empty()) {
                    drop(_delete_guards);
                    drop(_guards);
                }
                match self.apply_tx_dml_commit(&commit, 0) {
                    Ok(()) => {
                        self.rebuild_tx_dml_pk_indexes(&commit);
                        // Remove the journal AND sync `.tx` (#249): the
                        // dir sync after the unlink is what makes the
                        // removal durable. Without it a power loss can
                        // resurrect the fsynced journal entry, and
                        // recovery replaying it after later commits
                        // have touched the same rows re-applies stale
                        // DELETE/UPDATE pointers and stale inserts over
                        // newer acked data (the txid-equality / prefix
                        // guards in `apply_tx_dml_commit` do not protect
                        // that case). One dir sync per standalone
                        // explicit commit is the price of a durable
                        // unlink — the same cost autocommit's WAL dir
                        // sync already pays on this path shape.
                        #[cfg(any(test, feature = "fault-inject"))]
                        {
                            if !txdml_unlink_should_defer(&path) {
                                let _ = std::fs::remove_file(&path);
                            }
                        }
                        #[cfg(not(any(test, feature = "fault-inject")))]
                        {
                            let _ = std::fs::remove_file(&path);
                        }
                        finish_txdml_unlink(&root.join(".tx"));
                        Ok(rows)
                    }
                    Err(Error::PartitionClosed(date)) => {
                        // Defence in depth (#358): apply refused a closed
                        // partition in Phase 1, so nothing from this
                        // record was applied and it can never complete.
                        // Drop the journal (the transaction rolls back
                        // whole) and report the clean 55000 instead of
                        // retaining an unbootable journal.
                        #[cfg(any(test, feature = "fault-inject"))]
                        {
                            if !txdml_unlink_should_defer(&path) {
                                let _ = std::fs::remove_file(&path);
                            }
                        }
                        #[cfg(not(any(test, feature = "fault-inject")))]
                        {
                            let _ = std::fs::remove_file(&path);
                        }
                        finish_txdml_unlink(&root.join(".tx"));
                        Err(Error::PartitionClosed(date))
                    }
                    Err(e) => Err(Error::OutcomeUnknown(format!(
                        "transaction {} committed in its durable journal but apply \
                         failed ({e}); recovery will complete it on next open",
                        commit.txid
                    ))),
                }
            }
            crate::sql::exec::CopyTxMode::Manual => {
                let state = self
                    .replication()
                    .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                // Guard order (see the RAFT-COMMIT-GUARDS design notes):
                // targeted bg settle -> delete guards (sorted) ->
                // pipeline barrier -> repl write lock -> commit
                // guards (sorted) -> precheck/submit -> DROP commit
                // guards -> log+apply. Manual apply runs inline on
                // this thread under the repl lock; the delete
                // guards keep the commit-time PK/UNIQUE
                // revalidation atomic against concurrent
                // check-then-append writers, and stay held across
                // the ack wait (apply never takes them).
                //
                // txdml3 deadlock fix: the commit guards must NOT
                // be held across the inline apply's settle wait —
                // a bg-seal/vacuum publish needs the commit guard
                // to signal done, so holding it here wedged the
                // commit against the publish forever (the merge's
                // FOLLOW-UP hang in high4). Dropping the guards
                // before `log_and_apply_locked` lets apply's own
                // targeted settle (apply.rs) complete; the delete
                // guards + repl write lock still exclude every
                // writer that could interleave a layout change.
                //
                // #382 round 8: the settle itself now runs BEFORE
                // the delete guards too (cancellable, holding
                // nothing), with a non-blocking recheck after the
                // guards are taken — a publish scheduled after the
                // settle snapshot drops everything and settles
                // again instead of waiting under the guards.
                let (_delete_guards, _barrier, _lock) = loop {
                    if let Some(root) = self.root() {
                        crate::bg_seal::wait_partitions_settled_cancellable(
                            root,
                            &settle_targets,
                            &|| crate::sql::cancel::check_token(cancel),
                        )?;
                        crate::bg_vacuum::wait_partitions_settled_cancellable(
                            root,
                            &settle_targets,
                            &|| crate::sql::cancel::check_token(cancel),
                        )?;
                        crate::bg_compress::wait_partitions_settled_cancellable(
                            root,
                            &settle_targets,
                            &|| crate::sql::cancel::check_token(cancel),
                        )?;
                    }
                    let delete_guards: Vec<_> = handles
                        .iter()
                        .map(|(_, h)| h.delete_guard(cancel))
                        .collect::<Result<Vec<_>>>()?;
                    let barrier = state.pipeline_barrier_begin_cancellable(&|| {
                        crate::sql::cancel::check_token(cancel)
                    })?;
                    let lock = crate::sql::exec::lock_repl_write_cancellable(self, cancel)?;
                    let inflight = self.root().is_some_and(|root| {
                        crate::bg_seal::any_inflight(root, &settle_targets)
                            || crate::bg_vacuum::any_inflight(root, &settle_targets)
                            || crate::bg_compress::any_inflight(root, &settle_targets)
                    });
                    if !inflight {
                        break (delete_guards, barrier, lock);
                    }
                    drop(lock);
                    drop(barrier);
                    drop(delete_guards);
                };
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                let mut _commit_guards: Vec<_> = handles
                    .iter()
                    .map(|(_, h)| h.commit_guard_cancellable(cancel))
                    .collect::<Result<Vec<_>>>()?;
                let (commit, rows) =
                    self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                if commit.tables.is_empty() {
                    return Ok(0);
                }
                crate::sql::cancel::check_token(cancel)?;
                // Serialization point passed (record built under
                // guards + repl lock): release the commit guards so
                // the inline apply's settle and any racing publish
                // can take them; delete guards stay held — except
                // plain delete/update-only commits (#382 remainder
                // (b), see `plain_handles` decl), which drop them
                // too: barrier + repl lock still serialize the
                // apply against pipeline writers, and no PK/UNIQUE
                // check or insert start_row can interleave.
                drop(_commit_guards);
                if plain_handles && commit.tables.iter().all(|t| t.inserts.is_empty()) {
                    drop(_delete_guards);
                }
                let rec =
                    self.log_and_apply_locked(crate::repl::RecordKind::TxDmlCommit(commit))?;
                self.wait_ack_mode(rec.seq)?;
                Ok(rows)
            }
            crate::sql::exec::CopyTxMode::Raft => {
                #[cfg(feature = "server")]
                {
                    let state = self
                        .replication()
                        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                    let rt = self
                        .raft_runtime()
                        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
                    rt.ensure_leader_for_write()?;
                    // Guard order (see the RAFT-COMMIT-GUARDS design notes): per-table
                    // delete guards (sorted by table name) -> write
                    // gate -> pipeline barrier -> per-table commit
                    // guards (sorted) -> precheck/submit -> drop
                    // commit guards -> await reply -> drop the rest.
                    // The barrier's apply wait runs with no commit
                    // guard held (an earlier TxAbort/TxCommit apply
                    // needing one cannot deadlock against this
                    // proposer); the delete guards stay held across
                    // the reply wait so no concurrent INSERT/COPY
                    // can pass its unique check against pre-apply
                    // state and append duplicates after this commit
                    // applies; the commit guards drop right after
                    // log submit so the SM apply can take them.
                    // Targeted settle BEFORE every guard (#382 round
                    // 8, same as the Manual arm): no bg publish for
                    // a touched partition may be in flight when the
                    // layout fences below are captured, and the
                    // publish needs the commit guard, so settle
                    // first holding nothing (cancellable); after
                    // the guards, a non-blocking recheck drops
                    // everything and settles again if a publish was
                    // scheduled after the snapshot.
                    let (_delete_guards, _gate, _barrier) = loop {
                        if let Some(root) = self.root() {
                            crate::bg_seal::wait_partitions_settled_cancellable(
                                root,
                                &settle_targets,
                                &|| crate::sql::cancel::check_token(cancel),
                            )?;
                            crate::bg_vacuum::wait_partitions_settled_cancellable(
                                root,
                                &settle_targets,
                                &|| crate::sql::cancel::check_token(cancel),
                            )?;
                            crate::bg_compress::wait_partitions_settled_cancellable(
                                root,
                                &settle_targets,
                                &|| crate::sql::cancel::check_token(cancel),
                            )?;
                        }
                        let mut delete_guards = Vec::with_capacity(handles.len());
                        for (_, h) in &handles {
                            delete_guards.push(h.delete_guard(cancel)?);
                        }
                        let gate = rt.lock_write_gate();
                        let barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| {
                            crate::sql::cancel::check_token(cancel)
                        })?;
                        let inflight = self.root().is_some_and(|root| {
                            crate::bg_seal::any_inflight(root, &settle_targets)
                                || crate::bg_vacuum::any_inflight(root, &settle_targets)
                                || crate::bg_compress::any_inflight(root, &settle_targets)
                        });
                        if !inflight {
                            break (delete_guards, gate, barrier);
                        }
                        drop(barrier);
                        drop(gate);
                        drop(delete_guards);
                    };
                    let mut _commit_guards = Vec::with_capacity(handles.len());
                    for (_, h) in &handles {
                        _commit_guards.push(h.commit_guard_cancellable(cancel)?);
                    }
                    let (commit, rows) =
                        self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                    if commit.tables.is_empty() {
                        return Ok(0);
                    }
                    crate::sql::cancel::check_token(cancel)?;
                    let rx =
                        rt.pipeline_submit(vec![crate::repl::RecordKind::TxDmlCommit(commit)])?;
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
                    Ok(rows)
                }
                #[cfg(not(feature = "server"))]
                {
                    let _ = cancel;
                    Err(Error::Repl("raft mode unavailable".into()))
                }
            }
        }
    }

    /// Replay any standalone `TxDmlCommit` journals left behind by a
    /// crash between the durable journal write and its apply/delete.
    /// Runs at Engine open (standalone mode) after table discovery;
    /// apply is idempotent (duplicate pointer txids skip, inserts
    /// overlap-verify through `apply_append`), then the journal is
    /// removed.
    pub(crate) fn recover_txdml_journals(&self) -> Result<()> {
        let Some(root) = self.root() else {
            return Ok(());
        };
        if self.is_read_only() {
            return Ok(());
        }
        let tx_dir = root.join(".tx");
        let Ok(entries) = std::fs::read_dir(&tx_dir) else {
            return Ok(());
        };
        let mut journals: Vec<(u64, std::path::PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(rest) = name.strip_prefix("txdml-") else {
                continue;
            };
            if let Ok(txid) = rest.parse::<u64>() {
                journals.push((txid, entry.path()));
            }
        }
        journals.sort_by_key(|(txid, _)| *txid);
        let mut changed = false;
        for (txid, path) in journals {
            let bytes = std::fs::read(&path)?;
            let Some(payload) = crate::partition::journal_first_payload(&bytes) else {
                // Torn frame: the commit marker never became durable.
                let _ = std::fs::remove_file(&path);
                changed = true;
                continue;
            };
            let commit = match crate::repl::record::decode_payload(
                crate::repl::record::KIND_TX_DML_COMMIT,
                payload,
            )? {
                crate::repl::record::RecordKind::TxDmlCommit(c) => c,
                _ => {
                    return Err(Error::CorruptLog(format!(
                        "TxDml journal for tx {txid} decoded to the wrong record kind"
                    )));
                }
            };
            if commit.txid != txid {
                return Err(Error::CorruptLog(format!(
                    "TxDml journal {txid} carries mismatched txid {}",
                    commit.txid
                )));
            }
            if let Err(e) = self.apply_tx_dml_commit(&commit, 0) {
                if let Error::PartitionClosed(date) = e {
                    // Defence in depth (#358): a journal written by a
                    // pre-fix build whose inserts hit a closed partition
                    // can never apply (closed partitions are immutable).
                    // Refuse the open loudly, naming the txid and the
                    // journal; deleting that one journal file rolls the
                    // never-acknowledged transaction back whole. The
                    // journal is NOT silently skipped: the record is
                    // atomic across tables/partitions, and silently
                    // dropping part of a commit would diverge the tree.
                    return Err(Error::CorruptLog(format!(
                        "standalone TxDml journal txid {txid} refused at open: \
                         insert partition {date} is closed (late rows for a \
                         closed/compressed date are refused); journal retained \
                         at {}; remove that journal file to roll back this \
                         never-applied transaction, then reopen",
                        path.display()
                    )));
                }
                return Err(e);
            }
            self.rebuild_tx_dml_pk_indexes(&commit);
            let _ = std::fs::remove_file(&path);
            changed = true;
        }
        if changed {
            crate::partition::sync_dir_best_effort(&tx_dir);
        }
        Ok(())
    }

    /// Record that an immediate statement in this block touched
    /// `table` against `handle` at `layout_generation` (review round
    /// 2 N2). COMMIT checks the catalog still holds that exact handle
    /// at that generation (and it is not retired).
    pub(crate) fn explicit_tx_record_touched(
        &self,
        session_id: u64,
        table: &str,
        handle: Arc<TableHandle>,
        layout_generation: u64,
    ) {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return;
        }
        let mut map = self.explicit_txs_lock();
        if let Some(st) = map.get_mut(&session_id) {
            if !st.touched.iter().any(|(t, _, _)| t == table) {
                st.touched
                    .push((table.to_string(), handle, layout_generation));
            }
        }
    }

    /// Validate the tables touched by immediate statements in the
    /// block: a DROP+CREATE / CREATE OR REPLACE / ALTER / RENAME /
    /// TRUNCATE since the statement ran makes the COMMIT fail with
    /// retryable `SchemaChanged` (40001) instead of silently
    /// succeeding after losing that statement's effect (N2).
    pub(super) fn explicit_tx_validate_touched(
        &self,
        touched: &[(String, Arc<TableHandle>, u64)],
    ) -> Result<()> {
        for (name, handle, layout_generation) in touched {
            // Merge: compare against the real catalog handle (the
            // recorded touch identity), bypassing any shadow view.
            let current = match self.lookup_table_real(name) {
                Ok(h) => h,
                Err(_) => {
                    return Err(Error::SchemaChanged(format!(
                        "table {name:?} was dropped or renamed since it was \
                         modified in this transaction; whole transaction \
                         discarded — retry after re-staging"
                    )))
                }
            };
            if !Arc::ptr_eq(&current, handle)
                || current.is_retired()
                || current.layout_generation() != *layout_generation
            {
                return Err(Error::SchemaChanged(format!(
                    "table {name:?} was replaced or truncated since it was \
                     modified in this transaction; whole transaction discarded \
                     — retry after re-staging"
                )));
            }
        }
        Ok(())
    }

    /// Standalone apply/recovery bypasses `apply_log_record_inner`'s
    /// post-processing, so rebuild the keyed-table PK index here for
    /// deletes (which free keys) and updates that patch a key column.
    /// Inserts already maintain the index through `apply_append`.
    fn rebuild_tx_dml_pk_indexes(&self, commit: &crate::repl::record::TxDmlCommit) {
        for t in &commit.tables {
            let Ok(handle) = self.lookup_table(&t.table) else {
                continue;
            };
            if !handle.is_keyed() {
                continue;
            }
            let pk_patched = t.updates.iter().any(|u| {
                u.patches
                    .iter()
                    .any(|p| handle.primary_key().iter().any(|pk| pk == &p.column))
            });
            if !t.deletes.is_empty() || pk_patched {
                crate::sql::keyed::rebuild_pk_index(self, &handle);
            }
        }
    }

    /// Split staged insert buffers into disk tables (published by the
    /// transactional `TxDmlCommit` path) and in-memory tables (the
    /// legacy atomic-COPY path used by in-memory tests/COPY). Looks
    /// up every handle first so a table dropped mid-block fails before
    /// anything is landed.
    fn split_staged_tables(
        &self,
        tables: BTreeMap<String, StagedTable>,
    ) -> Result<(BTreeMap<String, StagedTable>, BTreeMap<String, StagedTable>)> {
        let mut disk = BTreeMap::new();
        let mut mem = BTreeMap::new();
        for (name, staged) in tables {
            if staged.rows == 0 {
                continue;
            }
            // #364: see `resolve_tx_dml_handles` — a DROP/RENAME by
            // another session since rows were staged fails COMMIT
            // with retryable SchemaChanged (40001), not 42P01.
            let handle = self.lookup_table(&name).map_err(|e| match e {
                Error::TableNotFound(_) => Error::SchemaChanged(format!(
                    "table {name:?} was dropped or renamed since rows were \
                     staged in this transaction; whole transaction discarded \
                     — retry after re-staging"
                )),
                other => other,
            })?;
            if handle.is_in_memory() {
                mem.insert(name, staged);
            } else {
                disk.insert(name, staged);
            }
        }
        Ok((disk, mem))
    }

    /// Publish one transaction's staged disk DML overlay and staged
    /// inserts together (one `TxDmlCommit` per standalone/WAL/Raft
    /// decision), plus any staged in-memory tables through the legacy
    /// atomic-COPY path. All table handles are resolved up front so a
    /// dropped table fails before anything lands.
    pub(super) fn commit_staged_write_sets(
        &self,
        tables: BTreeMap<String, StagedTable>,
        disk_overlay: BTreeMap<String, DiskTableOverlay>,
        cancel: Option<&CancelToken>,
        dict_snapshot: Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<u64> {
        let (disk_tables, mem_tables) = self.split_staged_tables(tables)?;
        let mut total = 0u64;
        if !disk_tables.is_empty() || !disk_overlay.is_empty() {
            total = total.saturating_add(self.commit_disk_tx_dml(
                &disk_tables,
                &disk_overlay,
                cancel,
                &dict_snapshot,
            )?);
        }
        if !mem_tables.is_empty() {
            total = total.saturating_add(self.explicit_tx_commit_tables(mem_tables, cancel)?);
        }
        Ok(total)
    }

    /// Publish every staged table all-or-nothing through the
    /// atomic-COPY substrate (`commit_copy_txs`): land failures
    /// abort every transaction (nothing published), a single
    /// decision marker commits all tables together.
    fn explicit_tx_commit_tables(
        &self,
        tables: BTreeMap<String, StagedTable>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let total_rows: u64 = tables.values().map(|t| t.rows).sum();
        if total_rows == 0 {
            return Ok(0);
        }
        // Resolve every handle before landing anything: a table
        // dropped mid-block fails the whole COMMIT with nothing
        // logged or published.
        let mut per_table: Vec<(String, Arc<TableHandle>, StagedPartitions)> =
            Vec::with_capacity(tables.len());
        for (name, staged) in tables {
            if staged.rows == 0 {
                continue;
            }
            let handle = match self.lookup_table(&name) {
                Ok(h) => h,
                Err(_) => {
                    return Err(Error::SchemaChanged(format!(
                        "table {name:?} was dropped or renamed since rows were \
                         staged in this transaction; whole transaction discarded \
                         — retry after re-staging"
                    )))
                }
            };
            if let Some(expected) = &staged.handle {
                if !Arc::ptr_eq(&handle, expected)
                    || handle.is_retired()
                    || handle.layout_generation() != staged.layout_generation
                {
                    return Err(Error::SchemaChanged(format!(
                        "table {name:?} was replaced or truncated since rows were \
                         staged in this transaction; whole transaction discarded \
                         — retry after re-staging"
                    )));
                }
            }
            // A concurrent ALTER since staging changed the schema
            // the rows were built against: fail the whole COMMIT
            // with 40001 before landing anything (nothing was
            // logged yet). This session's own ALTER cannot reach
            // here with a mismatch — it publish-firsts the buffer
            // first, so post-ALTER rows record the new version.
            if staged.schema_version != 0 && handle.schema_version() != staged.schema_version {
                return Err(Error::SchemaChanged(format!(
                    "table {name:?} changed schema since rows were staged in \
                     this transaction (version {} -> {}); whole transaction \
                     discarded — retry after re-staging",
                    staged.schema_version,
                    handle.schema_version()
                )));
            }
            per_table.push((name, handle, staged.partitions.into_iter().collect()));
        }
        let total_rows: u64 = per_table
            .iter()
            .map(|(_, _, parts)| {
                parts
                    .iter()
                    .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
                    .sum::<u64>()
            })
            .sum();
        if total_rows == 0 {
            return Ok(0);
        }
        let mut txs: Vec<(CopyTxState, Arc<TableHandle>)> = Vec::with_capacity(per_table.len());
        for (_name, handle, _parts) in &per_table {
            txs.push((CopyTxState::new(self, handle, None)?, Arc::clone(handle)));
        }
        // Land every table invisibly first; any land failure aborts
        // all of them and publishes nothing.
        for (idx, (_name, handle, parts)) in per_table.into_iter().enumerate() {
            let land_result = txs[idx].0.land(self, &handle, parts, cancel);
            if let Err(e) = land_result {
                for (tx2, h2) in txs.iter_mut() {
                    tx2.abort(self, h2);
                }
                return Err(e);
            }
        }
        match commit_copy_txs(self, &mut txs, cancel) {
            Ok(()) => Ok(total_rows),
            Err(e) => {
                for (tx, h) in txs.iter_mut() {
                    if !tx.is_resolved() {
                        tx.abort(self, h);
                    }
                }
                Err(e)
            }
        }
    }

    /// Publish the session's staged rows NOW, keeping the block
    /// open (used before a statement that must run immediately, so
    /// statement order is preserved — the published rows are
    /// visible to it). Savepoint snapshots are reset to the empty
    /// buffer: a later ROLLBACK TO an older savepoint then discards
    /// only rows staged after this publish, never un-publishes.
    /// Returns `(rows_published, table_names)`. On error nothing is
    /// published and the staged buffer is restored intact.
    pub(crate) fn explicit_tx_publish_staged(
        &self,
        session_id: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<(u64, Vec<String>)> {
        let mut st = {
            let mut map = self.explicit_txs_lock();
            let Some(st) = map.remove(&session_id) else {
                // No block (caller checked); put nothing back.
                return Ok((0, Vec::new()));
            };
            st
        };
        let shadow_handles: BTreeMap<String, Arc<TableHandle>> = crate::lock(&st.shadows).clone();
        if st.rows == 0 && shadow_handles.is_empty() && crate::lock(&st.disk).is_empty() {
            let mut map = self.explicit_txs_lock();
            map.insert(session_id, st);
            return Ok((0, Vec::new()));
        }
        let rows = st.rows;
        let mut names: Vec<String> = st.tables.keys().cloned().collect();
        names.extend(crate::lock(&st.disk).keys().cloned());
        names.extend(shadow_handles.keys().cloned());
        let backup: BTreeMap<String, StagedTable> = st.tables.clone();
        let disk_backup = crate::lock(&st.disk).clone();
        let tables = std::mem::take(&mut st.tables);
        let disk_overlay = std::mem::take(&mut *crate::lock(&st.disk));
        // Precheck shadow conflicts before the disk commit lands.
        for (key, shadow) in &shadow_handles {
            let Some(m) = st.shadow_meta.get(key) else {
                continue;
            };
            if let Ok(real) = self.lookup_table_real(key) {
                if !Arc::ptr_eq(&real, &m.base_handle)
                    || real.schema_version() != shadow.schema_version()
                    || real.mem_rewrite_generation().unwrap_or(0) != m.base_gen
                    || real.mem_row_counts().unwrap_or_default() != m.base_counts
                {
                    st.tables = backup;
                    *crate::lock(&st.disk) = disk_backup;
                    let mut map = self.explicit_txs_lock();
                    map.insert(session_id, st);
                    return Err(Error::SchemaChanged(format!(
                        "table {key:?} was changed by another session since this \
                         transaction began; retry"
                    )));
                }
            }
        }
        let (live_shared, live_len) = self.symbol_snapshot_parts();
        let dict_snapshot = st.dict_snapshot(&live_shared, live_len);
        let disk_result = if tables.is_empty() && disk_overlay.is_empty() {
            Ok(0)
        } else {
            self.commit_staged_write_sets(tables, disk_overlay, cancel, dict_snapshot)
        };
        let result = match disk_result {
            Ok(disk_rows) => {
                let mut shadow_rows = 0u64;
                if !shadow_handles.is_empty() {
                    shadow_rows =
                        self.explicit_tx_commit_shadows(shadow_handles, &mut st.shadow_meta)?;
                    crate::lock(&st.shadows).clear();
                    st.shadow_meta.clear();
                }
                Ok(disk_rows.saturating_add(shadow_rows))
            }
            Err(e) => Err(e),
        };
        match result {
            Ok(_) => {
                st.rows = 0;
                st.bytes = 0;
                *crate::lock(&st.disk) = BTreeMap::new();
                for sp in st.savepoints.iter_mut() {
                    sp.staged_tables.clear();
                    sp.shadow_snaps.clear();
                    sp.disk_snaps.clear();
                    sp.rows = 0;
                    sp.bytes = 0;
                }
                // Notifications staged so far (and locks already
                // held) stay queued/held — the block is still open;
                // a later ROLLBACK TO an older savepoint must not
                // un-stage them, only discard what came after.
                let notify_len = self.notify_hub.tx_len(session_id);
                let listen_len = self.notify_hub.tx_listen_len(session_id);
                let locks = self.row_locks.locks_snapshot(session_id);
                for sp in st.savepoints.iter_mut() {
                    sp.notify_len = notify_len;
                    sp.listen_len = listen_len;
                    sp.locks.clone_from(&locks);
                }
                let mut map = self.explicit_txs_lock();
                map.insert(session_id, st);
                Ok((rows, names))
            }
            Err(e) => {
                st.tables = backup;
                *crate::lock(&st.disk) = disk_backup;
                let mut map = self.explicit_txs_lock();
                map.insert(session_id, st);
                Err(e)
            }
        }
    }
}
