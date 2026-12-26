use super::*;

impl crate::Engine {
    pub(super) fn explicit_txs_lock(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<u64, ExplicitTxState>> {
        crate::lock(&self.explicit_txs)
    }

    /// Open an explicit block for `session_id` (idempotent; a second
    /// BEGIN inside a block is a no-op here — the wire layer owns
    /// the “already in progress” notice, as in PostgreSQL).
    pub(crate) fn explicit_tx_begin(&self, session_id: u64) {
        // Replicated engines freeze the dictionary base and open a
        // tx-local overlay arena (see `ExplicitTxState::dict_base`);
        // captured before the tx lock so lock ordering stays simple.
        let dict_init = if self.replication().is_some() {
            Some((
                self.symbol_snapshot_parts(),
                std::sync::Arc::new(crate::symbol::SharedSymbols::new()),
            ))
        } else {
            None
        };
        // Snapshot logical live counts so a later ROLLBACK can restore the
        // estimate even though non-tx UPDATE/DELETE were applied in place.
        // Collect the handles under the catalog lock, then count WITHOUT
        // holding it (an ALTER publish holds the publish gate across
        // `swap_table_handle`, which takes the catalog write lock last;
        // holding the catalog read across a count that takes the publish
        // gate inverted that order and wedged BEGIN against ALTER).
        // The counts come from `live_row_count_fast` (in-memory published
        // watermarks + seeded tombstones): the exact snapshot count
        // (`row_count_total`) opens a snapshot per partition — file
        // stats, CURRENT reads and, after a checkpoint sidecar rewrite,
        // fresh partition construction — which charged every BEGIN at
        // 10M-row scale ~1 ms before any row was staged (#230). This
        // feeds only the ROLLBACK `n_live_tup` estimate correction.
        let handles: Vec<(String, std::sync::Arc<crate::sql::catalog::TableHandle>)> = {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            catalog
                .iter()
                .filter(|(name, _)| !crate::sql::pg_compat::is_virtual_name(name))
                .map(|(name, handle)| (name.clone(), std::sync::Arc::clone(handle)))
                .collect()
        };
        let mut live_at_begin = BTreeMap::new();
        for (name, handle) in handles {
            // A swap racing the count retires the cloned handle, whose
            // publish-gate reads then fail (count 0). Re-resolve the
            // live handle by name and recount on it so the recorded
            // estimate stays the live count; a table dropped in the
            // race keeps the 0. Bounded: three attempts cover a
            // retried swap without pinning BEGIN behind repeated DDL.
            let mut handle = handle;
            let mut count = 0usize;
            for _ in 0..3 {
                if handle.is_retired() {
                    match self.lookup_table(&name) {
                        Ok(fresh) => handle = fresh,
                        Err(_) => break,
                    }
                }
                count = handle.live_row_count_fast();
                if !handle.is_retired() {
                    break;
                }
            }
            live_at_begin.insert(name, count);
        }
        let mut map = self.explicit_txs_lock();
        let st = map.entry(session_id).or_default();
        if st.dict_base.is_none() {
            if let Some((base, arena)) = dict_init {
                st.dict_base = Some(base);
                st.dict_arena = Some(arena);
            }
        }
        if st.live_at_begin.is_empty() {
            st.live_at_begin = live_at_begin;
        }
        drop(map);
        self.role_tx_begin(session_id);
        self.notify_hub.tx_begin(session_id);
        self.explicit_tx_any_active.store(true, Ordering::Relaxed);
    }

    /// Whether `session_id` is inside an explicit block. The
    /// autocommit fast path checks the atomic first, so a statement
    /// on an engine with no open block pays one relaxed load.
    pub(crate) fn explicit_tx_is_active(&self, session_id: u64) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        self.explicit_txs_lock().contains_key(&session_id)
    }

    /// Mark the session's block aborted after a statement error
    /// (review N1). The wire layer reports `idle in transaction
    /// (aborted)` until the block ends (N12), and — as in
    /// PostgreSQL — the failed statement's subtransaction ends
    /// *now*, not at ROLLBACK: locks taken after the innermost
    /// savepoint are released (modes restored to the savepoint
    /// snapshot) and notifications staged after it are discarded,
    /// immediately. Locks/notifications from before the savepoint
    /// survive untouched. With no savepoint, everything is
    /// released/discarded at once. This covers every error path
    /// the wire layer funnels through here: statement/constraint
    /// errors, cancel/timeout (57014), and the deadlock victim
    /// (40P01, marked by the lock layer before the error is
    /// returned so the sessions it blocked wake immediately).
    /// Idempotent: statements rejected with 25P02 while aborted
    /// re-mark without further effect.
    pub(crate) fn explicit_tx_mark_aborted(&self, session_id: u64) {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return;
        }
        let (notify_len, listen_len, keep) = {
            let mut map = self.explicit_txs_lock();
            let Some(tx) = map.get_mut(&session_id) else {
                return;
            };
            tx.aborted = true;
            match tx.savepoints.last() {
                Some(sp) => (sp.notify_len, sp.listen_len, sp.locks.clone()),
                None => (0, 0, Vec::new()),
            }
        };
        // A snapshot entry whose table was dropped meanwhile must
        // not resurrect as an orphan `pg_locks` row.
        let keep: Vec<(String, LockMode)> = keep
            .into_iter()
            .filter(|(t, _)| self.lookup_table(t).is_ok())
            .collect();
        self.notify_hub
            .tx_truncate(session_id, notify_len, listen_len);
        self.row_locks.restore_snapshot(session_id, &keep);
    }

    /// Whether the session's block is in PostgreSQL's aborted state.
    pub(crate) fn explicit_tx_is_aborted(&self, session_id: u64) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        self.explicit_txs_lock()
            .get(&session_id)
            .is_some_and(|tx| tx.aborted)
    }

    /// [`Self::explicit_tx_is_active`] for the calling thread's
    /// session (the `enter_session` thread-local the wire layer
    /// installs around every engine call).
    pub(crate) fn explicit_tx_is_active_current(&self) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        let sid = crate::sql::sequences::current_session_id();
        self.explicit_txs_lock().contains_key(&sid)
    }

    /// WARNING notices queued by engine-side transaction handling
    /// (non-covered statements), drained by the pg layer after the
    /// statement so it can send them before the response.
    pub(crate) fn explicit_tx_drain_notices(&self, session_id: u64) -> Vec<String> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let mut map = self.explicit_txs_lock();
        match map.get_mut(&session_id) {
            Some(st) => std::mem::take(&mut st.notices),
            None => Vec::new(),
        }
    }

    /// The effective staged-bytes bound for this engine/thread: the
    /// running statement's budget when one is installed (it already
    /// honours the session's `SET esuyo_query_memory_limit`), else
    /// the engine default with the same override applied. `0`
    /// disables the bound, exactly as for query memory.
    pub(crate) fn explicit_tx_limit(&self) -> u64 {
        match mem_budget::current_limit() {
            Some(limit) => limit,
            None => mem_budget::effective_limit(self.options.query_memory_limit_bytes),
        }
    }

    pub(crate) fn explicit_tx_savepoint(&self, session_id: u64, raw_name: &str) -> Result<()> {
        let name = normalize_savepoint_name(raw_name);
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let staged_tables = st.tables.clone();
        let notify_len = self.notify_hub.tx_len(session_id);
        let listen_len = self.notify_hub.tx_listen_len(session_id);
        // (Merge: main's full lock snapshot replaces this branch's
        // bare lock count — SavepointSnapshot carries `locks`.)
        let locks = self.row_locks.locks_snapshot(session_id);
        let shadow_snaps: Vec<(String, BTreeMap<Date, Vec<MemColumn>>)> = {
            let shadows = crate::lock(&st.shadows);
            shadows
                .iter()
                .filter_map(|(name, h)| h.mem_partitions_snapshot().map(|p| (name.clone(), p)))
                .collect()
        };
        let disk_snaps = crate::lock(&st.disk).clone();
        let role_snapshot_name = name.clone();
        st.savepoints.push(SavepointSnapshot {
            name,
            staged_tables,
            shadow_snaps,
            disk_snaps,
            rows: st.rows,
            bytes: st.bytes,
            notify_len,
            listen_len,
            locks,
        });
        drop(map);
        self.role_savepoint_push(session_id, &role_snapshot_name);
        Ok(())
    }

    pub(crate) fn explicit_tx_release_savepoint(
        &self,
        session_id: u64,
        raw_name: &str,
    ) -> Result<()> {
        let name = normalize_savepoint_name(raw_name);
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let result = match st.savepoints.iter().rposition(|sp| sp.name == name) {
            // RELEASE destroys the named savepoint and every one
            // established after it (PostgreSQL semantics).
            Some(pos) => {
                st.savepoints.truncate(pos);
                Ok(())
            }
            None => Err(Error::InvalidSavepoint(name.clone())),
        };
        drop(map);
        if result.is_ok() {
            self.role_savepoint_release(session_id, &name);
        }
        result
    }

    pub(crate) fn explicit_tx_rollback_to_savepoint(
        &self,
        session_id: u64,
        raw_name: &str,
    ) -> Result<()> {
        let name = normalize_savepoint_name(raw_name);
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let pos = match st.savepoints.iter().rposition(|sp| sp.name == name) {
            Some(p) => p,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let snap_rows = st.savepoints[pos].rows;
        let snap_bytes = st.savepoints[pos].bytes;
        let staged_tables = st.savepoints[pos].staged_tables.clone();
        let shadow_snaps = st.savepoints[pos].shadow_snaps.clone();
        let disk_snaps = st.savepoints[pos].disk_snaps.clone();
        // Restore the full staged append buffers (in-block UPDATE/DELETE
        // may have rewritten or removed already-staged rows, so lengths
        // alone are not enough).
        st.tables = staged_tables;
        st.rows = snap_rows;
        st.bytes = snap_bytes;
        // Restore in-memory shadows: tables shadowed at savepoint go
        // back to their captured partitions; shadows created after
        // the savepoint are discarded so reads resolve the live table.
        let snap_names: std::collections::HashSet<String> =
            shadow_snaps.iter().map(|(n, _)| n.clone()).collect();
        {
            let mut shadows = crate::lock(&st.shadows);
            shadows.retain(|name, _| snap_names.contains(name));
            for (name, parts) in &shadow_snaps {
                if let Some(h) = shadows.get(name) {
                    h.replace_mem_partitions(parts.clone());
                }
            }
        }
        st.shadow_meta.retain(|name, _| snap_names.contains(name));
        *crate::lock(&st.disk) = disk_snaps;
        let restored_shadows: Vec<Arc<TableHandle>> =
            crate::lock(&st.shadows).values().cloned().collect();
        // (Merge: main recomputes staged row counts from the restored
        // partitions and clears the aborted state, PostgreSQL-style.)
        for staged in st.tables.values_mut() {
            staged.rows = staged
                .partitions
                .values()
                .map(|cols| cols.first().map_or(0, ColumnData::len) as u64)
                .sum();
        }
        st.rows = snap_rows;
        st.bytes = snap_bytes;
        // Rolling back to a savepoint clears the aborted state
        // (PostgreSQL semantics) — the wire layer mirrors this on
        // its transaction status.
        st.aborted = false;
        // Notifications staged and locks taken after the savepoint
        // are discarded/released, and modes upgraded after it are
        // restored to the snapshot (PostgreSQL semantics, N3).
        let (notify_len, listen_len, keep) = {
            let sp = &st.savepoints[pos];
            (sp.notify_len, sp.listen_len, sp.locks.clone())
        };
        // Savepoints established after the target are destroyed;
        // the target itself survives (PostgreSQL semantics).
        st.savepoints.truncate(pos + 1);
        let shadows_map = Arc::clone(&st.shadows);
        drop(map);
        if !restored_shadows.is_empty() {
            // Re-enter the owning session: the rebuild scan installs
            // its shadow view from the thread-local current session,
            // which is the default id on the wire session-command
            // path, so without this the scan reads the LIVE table
            // and the shadow's PK index is rebuilt from committed
            // rows — staged inserts invisible to later PK checks,
            // staged deletes still enforced.
            let _session = crate::sql::sequences::enter_session(session_id);
            let _view = install_shadow_map(Some(shadows_map));
            for h in &restored_shadows {
                if h.is_keyed() {
                    super::super::keyed::rebuild_pk_index(self, h);
                }
            }
        }
        // (Merge: main drops snapshot lock entries whose table was
        // dropped meanwhile, so restore cannot resurrect orphans.)
        let keep: Vec<(String, LockMode)> = keep
            .into_iter()
            .filter(|(t, _)| self.lookup_table(t).is_ok())
            .collect();
        self.notify_hub
            .tx_truncate(session_id, notify_len, listen_len);
        self.row_locks.restore_snapshot(session_id, &keep);
        self.role_savepoint_rollback_to(session_id, &name);
        Ok(())
    }

    /// Discard the session's block and everything staged in it
    /// (ROLLBACK, disconnect, session teardown). Nothing staged was
    /// ever landed, so this is a pure memory drop; statements that
    /// ran immediately inside the block (see
    /// `explicit_tx_non_tx_statement`) stay applied — their effect
    /// descriptions are returned so the wire layer can warn exactly
    /// what a ROLLBACK did not undo.
    pub(crate) fn explicit_tx_rollback(&self, session_id: u64) -> Vec<String> {
        self.role_tx_rollback(session_id);
        let removed = {
            let mut map = self.explicit_txs_lock();
            let removed = map.remove(&session_id);
            if map.is_empty() {
                self.explicit_tx_any_active.store(false, Ordering::Relaxed);
            }
            removed
        };
        // Staged NOTIFYs are dropped and row locks released: the
        // block is over and nothing it staged was ever delivered.
        self.notify_hub.tx_discard(session_id);
        self.row_locks.release_all(session_id);
        let st = match removed {
            Some(st) => st,
            None => return Vec::new(),
        };
        // N16: a rolled-back block must not leave n_live_tup overstating the
        // live rows. UPDATE/DELETE ran immediately (and published staged
        // INSERTs first), so storage still holds their effects; apply a
        // logical correction that restores the pre-block live count.
        for (name, before) in &st.live_at_begin {
            if let Ok(handle) = self.lookup_table(name) {
                let after = handle.row_count_total();
                let delta = *before as i64 - after as i64;
                if delta != 0 {
                    handle.table_stats().add_live_adjust(delta);
                }
            }
        }
        st.non_tx_effects
    }

    /// Publish the session's whole staged buffer atomically and end
    /// the block. On error the block has still ended (nothing is
    /// half-published: land failures abort, post-marker failures
    /// are owned by the substrate's recovery, exactly as for COPY).
    pub(crate) fn explicit_tx_commit(
        &self,
        session_id: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let st = {
            let mut map = self.explicit_txs_lock();
            let taken = map.remove(&session_id);
            if map.is_empty() {
                self.explicit_tx_any_active.store(false, Ordering::Relaxed);
            }
            taken
        };
        let Some(mut st) = st else {
            // COMMIT outside a block (the wire layer has already
            // noticed): a successful no-op, as in PostgreSQL.
            self.notify_hub.tx_discard(session_id);
            self.row_locks.release_all(session_id);
            return Ok(0);
        };
        // The block ends here whichever way the publish goes:
        // staged NOTIFYs publish only on success (below), and row
        // locks are released unconditionally.
        let (notifications, listen_ops) = self.notify_hub.tx_take(session_id);
        let shadow_handles = std::mem::take(&mut *crate::lock(&st.shadows));
        let result = (|| -> Result<u64> {
            // (Merge: main's touched-table validation runs first, so
            // a block whose immediate statements were invalidated by
            // racing DDL fails with 40001 before anything lands —
            // skip main's `st.rows == 0` shortcut because in-memory
            // shadows / disk overlays can still carry effects with
            // zero staged insert rows.)
            self.explicit_tx_validate_touched(&st.touched)?;
            // Precheck and publish in-memory shadows together with any
            // disk staged rows. Prechecking shadows first means a
            // conflict fails before the disk side lands anything.
            let mut shadow_rows = 0u64;
            if !shadow_handles.is_empty() {
                // Precheck without publishing.
                for (key, shadow) in &shadow_handles {
                    let m = st.shadow_meta.get(key).ok_or_else(|| {
                        Error::TypeError("internal: shadow table without metadata".to_string())
                    })?;
                    // #364: a DROP/RENAME under an open shadow block
                    // is the same retryable 40001 conflict, not 42P01.
                    let real = self.lookup_table_real(key).map_err(|e| match e {
                        Error::TableNotFound(_) => Error::SchemaChanged(format!(
                            "table {key:?} was dropped or renamed since this \
                             transaction began; whole transaction discarded — retry"
                        )),
                        other => other,
                    })?;
                    if !Arc::ptr_eq(&real, &m.base_handle)
                        || real.schema_version() != shadow.schema_version()
                        || real.mem_rewrite_generation().unwrap_or(0) != m.base_gen
                        || real.mem_row_counts().unwrap_or_default() != m.base_counts
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {key:?} was changed by another session since this \
                             transaction began; whole transaction discarded — retry"
                        )));
                    }
                }
            }
            let (live_shared, live_len) = self.symbol_snapshot_parts();
            let dict_snapshot = st.dict_snapshot(&live_shared, live_len);
            let disk_overlay = std::mem::take(&mut *crate::lock(&st.disk));
            let tables = std::mem::take(&mut st.tables);
            let disk_rows = if tables.is_empty() && disk_overlay.is_empty() {
                0
            } else {
                self.commit_staged_write_sets(tables, disk_overlay, cancel, dict_snapshot)?
            };
            if !shadow_handles.is_empty() {
                let mut meta = std::mem::take(&mut st.shadow_meta);
                shadow_rows = self.explicit_tx_commit_shadows(shadow_handles, &mut meta)?;
            }
            Ok(disk_rows.saturating_add(shadow_rows))
        })();
        self.row_locks.release_all(session_id);
        match result {
            Ok(rows) => {
                let pid = {
                    let wire = crate::sql::sessions::current_pid();
                    if wire != 0 {
                        wire
                    } else {
                        session_id.min(i32::MAX as u64) as i32
                    }
                };
                self.notify_hub.apply_listen_ops(session_id, &listen_ops);
                self.publish_notifications(pid, &notifications);
                self.role_tx_commit(session_id);
                Ok(rows)
            }
            Err(e) => {
                // A failed COMMIT ends the block with rollback
                // semantics for identity too.
                self.role_tx_rollback(session_id);
                Err(e)
            }
        }
    }

    /// Prepare for a statement that cannot stage (UPDATE, DELETE,
    /// DDL, …) inside a block: publish any staged rows first (so
    /// the statement sees them, preserving order), queue a WARNING
    /// that the statement is not covered by the transaction, and
    /// record the effect so ROLLBACK / a failed COMMIT can list
    /// what remains applied. The statement then executes normally.
    pub(crate) fn explicit_tx_non_tx_statement(
        &self,
        session_id: u64,
        what: &str,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let (published, tables) = self.explicit_tx_publish_staged(session_id, cancel)?;
        let mut effect =
            format!("{what} was applied immediately and is not covered by this transaction");
        if published > 0 {
            effect.push_str(&format!(
                "; {published} staged row(s) for {} published first to preserve \
                 statement order and likewise cannot be rolled back",
                tables.join(", ")
            ));
        }
        let mut map = self.explicit_txs_lock();
        if let Some(st) = map.get_mut(&session_id) {
            st.notices.push(format!("WARNING: {effect}"));
            st.non_tx_effects.push(effect);
        }
        Ok(())
    }
}
