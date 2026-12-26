use super::*;

impl crate::Engine {
    /// Stage a statement's absolute tombstone successors into the
    /// calling session's disk overlay. Statement-atomic: on memory or
    /// schema error nothing is staged.
    pub(crate) fn explicit_tx_stage_disk_deletes(
        &self,
        session_id: u64,
        table: &str,
        schema_version: u64,
        items: Vec<DiskDeleteStage>,
    ) -> Result<()> {
        let key = table.to_ascii_lowercase();
        let limit = self.explicit_tx_limit();
        let mut map = self.explicit_txs_lock();
        let Some(st) = map.get_mut(&session_id) else {
            return Err(Error::TypeError(
                "DELETE inside an explicit transaction without a block (internal)".to_string(),
            ));
        };
        {
            let existing = crate::lock(&st.disk);
            if let Some(e) = existing.get(&key) {
                if e.schema_version != 0
                    && schema_version != 0
                    && e.schema_version != schema_version
                {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed schema since this transaction began; \
                         retry the statement after COMMIT or ROLLBACK"
                    )));
                }
            }
        }
        let mut delta: i64 = 0;
        {
            let disk = crate::lock(&st.disk);
            for item in &items {
                let old = disk
                    .get(&key)
                    .and_then(|e| e.deleted.get(&item.date))
                    .map_or(0, |d| d.state.bitmap.len() as u64);
                let new = item.state.bitmap.len() as u64;
                delta += new as i64 - old as i64;
            }
        }
        let new_bytes = if delta >= 0 {
            st.bytes.saturating_add(delta as u64)
        } else {
            st.bytes.saturating_sub((-delta) as u64)
        };
        if limit > 0 && new_bytes > limit {
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {new_bytes} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged — COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        {
            let mut disk = crate::lock(&st.disk);
            let entry = disk.entry(key).or_default();
            if entry.schema_version == 0 {
                entry.schema_version = schema_version;
            }
            for item in items {
                match entry.deleted.get_mut(&item.date) {
                    Some(existing) => {
                        existing.state = item.state;
                        existing.gen_name = item.gen_name;
                        existing.layout = item.layout;
                    }
                    None => {
                        entry.deleted.insert(
                            item.date,
                            DiskDeletedOverlay {
                                state: item.state,
                                gen_name: item.gen_name,
                                layout: item.layout,
                                base_txid: item.base_txid,
                                base_had_bitmap: item.base_had_bitmap,
                            },
                        );
                    }
                }
            }
        }
        st.bytes = new_bytes;
        Ok(())
    }

    /// Stage a statement's absolute UPDATE successors into the calling
    /// session's disk overlay. Statement-atomic.
    pub(crate) fn explicit_tx_stage_disk_updates(
        &self,
        session_id: u64,
        table: &str,
        schema_version: u64,
        items: Vec<DiskUpdateStage>,
    ) -> Result<()> {
        let key = table.to_ascii_lowercase();
        let limit = self.explicit_tx_limit();
        let mut map = self.explicit_txs_lock();
        let Some(st) = map.get_mut(&session_id) else {
            return Err(Error::TypeError(
                "UPDATE inside an explicit transaction without a block (internal)".to_string(),
            ));
        };
        {
            let existing = crate::lock(&st.disk);
            if let Some(e) = existing.get(&key) {
                if e.schema_version != 0
                    && schema_version != 0
                    && e.schema_version != schema_version
                {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed schema since this transaction began; \
                         retry the statement after COMMIT or ROLLBACK"
                    )));
                }
            }
        }
        let patch_bytes = |s: &UpdatedState| -> u64 {
            s.patches
                .iter()
                .map(|p| (p.positions.len() * 4 + p.cells.len()) as u64)
                .sum()
        };
        let mut delta: i64 = 0;
        {
            let disk = crate::lock(&st.disk);
            for item in &items {
                let old = disk
                    .get(&key)
                    .and_then(|e| e.updated.get(&item.date))
                    .map_or(0, |u| patch_bytes(&u.state));
                let new = patch_bytes(&item.state);
                delta += new as i64 - old as i64;
            }
        }
        let new_bytes = if delta >= 0 {
            st.bytes.saturating_add(delta as u64)
        } else {
            st.bytes.saturating_sub((-delta) as u64)
        };
        if limit > 0 && new_bytes > limit {
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {new_bytes} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged — COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        {
            let mut disk = crate::lock(&st.disk);
            let entry = disk.entry(key).or_default();
            if entry.schema_version == 0 {
                entry.schema_version = schema_version;
            }
            for item in items {
                match entry.updated.get_mut(&item.date) {
                    Some(existing) => {
                        existing.state = item.state;
                        existing.gen_name = item.gen_name;
                        existing.layout = item.layout;
                        existing.typed = item.typed;
                    }
                    None => {
                        entry.updated.insert(
                            item.date,
                            DiskUpdatedOverlay {
                                state: item.state,
                                gen_name: item.gen_name,
                                layout: item.layout,
                                base_txid: item.base_txid,
                                typed: item.typed,
                            },
                        );
                    }
                }
            }
        }
        st.bytes = new_bytes;
        Ok(())
    }

    /// Whether the session's block currently holds staged rows.
    pub(crate) fn explicit_tx_buffer_nonempty(&self, session_id: u64) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        let map = self.explicit_txs_lock();
        let Some(st) = map.get(&session_id) else {
            return false;
        };
        st.rows > 0 || !crate::lock(&st.shadows).is_empty() || !crate::lock(&st.disk).is_empty()
    }

    /// Estimated staged bytes currently held for the session
    /// (0 outside a block). COPY staging checks its per-COPY temp
    /// buffer against the same bound as the session buffer.
    pub(crate) fn explicit_tx_buffer_bytes(&self, session_id: u64) -> u64 {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return 0;
        }
        self.explicit_txs_lock()
            .get(&session_id)
            .map_or(0, |st| st.bytes)
    }

    /// One table the session's block has staged writes for, if any
    /// (the first in name order; blocks may stage several tables).
    pub(crate) fn explicit_tx_table(&self, session_id: u64) -> Option<String> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return None;
        }
        let map = self.explicit_txs_lock();
        let st = map.get(&session_id)?;
        if let Some(t) = st.tables.keys().next() {
            return Some(t.clone());
        }
        if let Some(t) = crate::lock(&st.shadows).keys().next().cloned() {
            return Some(t);
        }
        let disk_first = crate::lock(&st.disk).keys().next().cloned();
        disk_first
    }

    /// Whether the calling thread's session holds staged rows for
    /// `table`. Scan fast paths that cannot merge an overlay
    /// decline (return `None`) on this signal and fall back to the
    /// generic executors, which append the overlay.
    pub(crate) fn explicit_tx_has_staged_current(&self, table: &str) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        let sid = crate::sql::sequences::current_session_id();
        let map = self.explicit_txs_lock();
        let Some(st) = map.get(&sid) else {
            return false;
        };
        if st.tables.get(table).is_some_and(|t| t.rows > 0) {
            return true;
        }
        let key = table.to_ascii_lowercase();
        if crate::lock(&st.shadows).contains_key(&key) {
            return true;
        }
        let in_disk = crate::lock(&st.disk).contains_key(&key);
        in_disk
    }

    /// Whether the calling thread's session holds any staged rows.
    pub(crate) fn explicit_tx_any_staged_current(&self) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        let sid = crate::sql::sequences::current_session_id();
        self.explicit_tx_buffer_nonempty(sid)
    }

    /// Intern every symbol string held in the session's staged
    /// rows into the live dictionary, so a dict snapshot taken
    /// afterwards resolves them (partition pruning must not
    /// short-circuit a scan whose only matching rows are staged).
    /// Interning is append-only; symbols of a rolled-back block
    /// simply stay unused, exactly as for a failed autocommit
    /// INSERT. No-op outside a block.
    pub(crate) fn explicit_tx_preintern_staged(&self, session_id: u64) {
        let Some(pending) = self.explicit_tx_staged_symbol_strings(session_id) else {
            return;
        };
        let mem_symbols = self.mem_symbols();
        for symbol in &pending {
            match &mem_symbols {
                Some(ms) => {
                    let _ = ms.intern(symbol);
                }
                None => {
                    if let Backend::Disk { db } = self.backend() {
                        let _ = db.intern_symbol(symbol);
                    }
                }
            }
        }
    }

    /// Every symbol string held in the session's staged rows, or
    /// `None` outside a block. Shared by the standalone preintern
    /// above and the replicated detached-overlay snapshot below.
    fn explicit_tx_staged_symbol_strings(&self, session_id: u64) -> Option<Vec<String>> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return None;
        }
        let mut pending: Vec<String> = Vec::new();
        {
            let map = self.explicit_txs_lock();
            let st = map.get(&session_id)?;
            for staged in st.tables.values() {
                for cols in staged.partitions.values() {
                    for col in cols {
                        if let ColumnData::SymbolStr(values) = col {
                            for v in values.iter().flatten() {
                                pending.push(v.clone());
                            }
                        }
                    }
                }
            }
        }
        Some(pending)
    }

    /// Dict snapshot resolving this session's staged symbol strings
    /// WITHOUT interning them into the live dictionary: staged
    /// strings missing from the live dictionary ride in a detached
    /// overlay (see `Engine::symbol_snapshot_with_overlay`).
    ///
    /// On a replicated node the leader must never intern at
    /// execution time: followers assign dictionary ids only at apply,
    /// in log order, so an early leader-side intern (ahead of the
    /// commit record's log position) permanently diverges the two
    /// dictionaries and every later seal permutes rows by different
    /// ids, failing the CompressPartition layout fence. The commit
    /// record carries the raw strings, so apply re-interns them in
    /// log order on every node; the overlay ids are read-only and
    /// never reach disk. `None` outside a block.
    pub(crate) fn explicit_tx_staged_snapshot(
        &self,
        session_id: u64,
    ) -> Option<std::sync::Arc<SymSnapshot>> {
        // Preferred: the block's frozen-base merged snapshot (ids
        // stable for the block's life; staged strings were interned
        // into the tx arena at staging time).
        {
            let (live_shared, live_len) = self.symbol_snapshot_parts();
            let map = self.explicit_txs_lock();
            if let Some(snap) = map
                .get(&session_id)
                .and_then(|st| st.dict_snapshot(&live_shared, live_len))
            {
                return Some(snap);
            }
        }
        // Fallback (block begun before replication attached): build
        // a one-shot overlay from the currently staged strings.
        let strings = self.explicit_tx_staged_symbol_strings(session_id)?;
        Some(self.symbol_snapshot_with_overlay(&strings))
    }

    /// Resolve `values` (a successor SymbolStr column being staged
    /// by an explicit-tx UPDATE) to cell ids in this block's
    /// detached dictionary: live-base ids for strings already in
    /// the frozen base, otherwise `ARENA_TAG | arena_index` after
    /// interning into the tx arena. The tagged ids live in a
    /// separate numeric space from live ids, so a staged id cannot
    /// alias a live id assigned after BEGIN. Returns `None` when the block
    /// has no detached dictionary (standalone, or begun before
    /// replication attached) — the caller then interns live, which
    /// is safe exactly on those engines.
    pub(crate) fn explicit_tx_dict_ids(
        &self,
        session_id: u64,
        values: &ColumnData,
    ) -> Result<Option<Vec<u32>>> {
        let ColumnData::SymbolStr(strings) = values else {
            return Ok(None);
        };
        let (base_shared, base_len, arena) = {
            let map = self.explicit_txs_lock();
            let Some(st) = map.get(&session_id) else {
                return Ok(None);
            };
            let (Some((shared, len)), Some(arena)) = (&st.dict_base, &st.dict_arena) else {
                return Ok(None);
            };
            (
                std::sync::Arc::clone(shared),
                *len,
                std::sync::Arc::clone(arena),
            )
        };
        let mut ids = Vec::with_capacity(strings.len());
        for s in strings {
            match s {
                Some(text) => {
                    if let Some(id) = base_shared.resolve_within(text, base_len) {
                        ids.push(id);
                    } else {
                        // Tagged detached id: arena rel
                        // index under ARENA_TAG, so it can never alias
                        // a live id assigned after BEGIN. Decoded only
                        // through a dual snapshot (see `dict_snapshot`).
                        let rel = arena.intern(text)?;
                        ids.push(rel.checked_add(crate::sql::catalog::ARENA_TAG).ok_or_else(
                            || {
                                Error::InvalidSymbol(
                                    "symbol dictionary exceeds u32 indexes".to_string(),
                                )
                            },
                        )?);
                    }
                }
                None => ids.push(SYMBOL_NULL),
            }
        }
        Ok(Some(ids))
    }

    /// Stage already-built `partitions` for `table` into the
    /// session's block. Statement-atomic: on any error nothing is
    /// added. Several tables may stage into one block (COMMIT
    /// publishes them all-or-nothing); the buffer is bounded by
    /// the query memory limit.
    pub(crate) fn explicit_tx_stage(
        &self,
        session_id: u64,
        table: &str,
        partitions: Vec<(Date, Vec<ColumnData>)>,
    ) -> Result<u64> {
        self.explicit_tx_stage_with_limit(session_id, table, partitions, None)
    }

    /// [`Self::explicit_tx_stage`] with the byte bound resolved by
    /// the caller. The COPY IN path runs on a protocol thread with
    /// no statement memory guard installed, so it passes the
    /// session's resolved `esuyo_query_memory_limit` (session `SET`
    /// wins over the server flag) explicitly; the SQL statement
    /// paths pass `None` and resolve it from the installed guard.
    pub(crate) fn explicit_tx_stage_with_limit(
        &self,
        session_id: u64,
        table: &str,
        partitions: Vec<(Date, Vec<ColumnData>)>,
        limit_override: Option<u64>,
    ) -> Result<u64> {
        // The table's current handle, schema version and layout
        // generation, resolved before taking the buffer lock (commit
        // then rejects a stale identity/generation with 40001).
        let current_handle = self.lookup_table(table).ok();
        let current_version = current_handle
            .as_ref()
            .map(|h| h.schema_version())
            .unwrap_or(0);
        let current_layout = current_handle
            .as_ref()
            .map(|h| h.layout_generation())
            .unwrap_or(0);
        let added_rows: u64 = partitions
            .iter()
            .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
            .sum();
        if added_rows == 0 {
            return Ok(0);
        }
        // Statement-time closed-partition refusal (#358): mirror the
        // autocommit `append_partitioned` check so a late row into a
        // closed/compressed partition is refused with 55000 HERE, on
        // the INSERT/COPY statement, before anything is staged — the
        // block then enters the failed state and ROLLBACK discards it,
        // exactly like PostgreSQL. Without this the refusal was only
        // discovered by apply at COMMIT, after the TxDmlCommit record
        // had been journalled/logged, poisoning the node.
        if let Some(handle) = &current_handle {
            if !handle.is_in_memory() {
                for (date, cols) in &partitions {
                    if cols.first().map_or(0, ColumnData::len) > 0
                        && (handle.is_closed(*date) || handle.partition_is_compressed(*date))
                    {
                        return Err(Error::PartitionClosed(*date));
                    }
                }
            }
        }
        let added_bytes: u64 = partitions
            .iter()
            .map(|(_, cols)| estimate_columns_bytes(cols))
            .sum();
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => {
                return Err(Error::TypeError(
                    "INSERT outside an explicit transaction block (internal)".to_string(),
                ))
            }
        };
        // Block snapshot for statement-time validation, taken before
        // `entry` mutably borrows `st.tables` (the arena is interned
        // into only after validation, so the watermark is stable).
        let (live_shared, live_len) = self.symbol_snapshot_parts();
        let block_dict_snapshot = st.dict_snapshot(&live_shared, live_len);
        let limit = limit_override.unwrap_or_else(|| self.explicit_tx_limit());
        let new_bytes = st.bytes.saturating_add(added_bytes);
        if limit > 0 && new_bytes > limit {
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {new_bytes} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged — COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        let entry = st.tables.entry(table.to_string()).or_default();
        if entry.rows == 0 {
            // Nothing live staged for this table (fresh entry, or a
            // savepoint rollback truncated it to zero rows): stale
            // empty partitions from an older schema shape must not
            // merge-zip against new-shape columns — rebase cleanly.
            entry.partitions.clear();
            entry.schema_version = current_version;
            entry.handle = current_handle.clone();
            entry.layout_generation = current_layout;
        } else {
            let same_table = match (&entry.handle, &current_handle) {
                (Some(a), Some(b)) => {
                    Arc::ptr_eq(a, b)
                        && !b.is_retired()
                        && entry.layout_generation == current_layout
                }
                _ => false,
            };
            if !same_table {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} was replaced or truncated since rows were \
                     staged in this transaction; whole transaction discarded — \
                     retry after re-staging"
                )));
            }
            if current_version != 0
                && entry.schema_version != 0
                && entry.schema_version != current_version
            {
                // Rows already staged were built against another schema
                // version (a CONCURRENT ALTER; this session's own ALTER
                // publish-firsts the buffer before bumping). Merging
                // would misalign columns — fail this statement loud;
                // the block enters the failed state and COMMIT/ROLLBACK
                // discards everything staged.
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} changed schema since rows were staged in \
                     this transaction (version {} -> {}); retry the statement \
                     after COMMIT or ROLLBACK",
                    entry.schema_version, current_version
                )));
            } else if entry.schema_version == 0 {
                entry.schema_version = current_version;
            }
        }
        // Replicated blocks: intern the just-staged symbol strings
        // into the tx-local arena NOW (staging time), so every later
        // snapshot/conversion in this block resolves them at stable
        // detached ids without touching the live dictionary.
        let arena_strings: Vec<String> = if st.dict_arena.is_some() {
            let mut v = Vec::new();
            for (_, cols) in &partitions {
                for col in cols {
                    if let ColumnData::SymbolStr(values) = col {
                        for s in values.iter().flatten() {
                            v.push(s.clone());
                        }
                    }
                }
            }
            v
        } else {
            Vec::new()
        };
        // Statement-time PRIMARY KEY / UNIQUE validation (constraints4):
        // PostgreSQL rejects a duplicate key at the INSERT/COPY statement
        // when it can be detected then, not only at COMMIT. Validate a
        // candidate buffer (previously staged rows + this statement's)
        // against committed keys (pk index / effective disk rows with
        // this session's overlay applied) and within itself, BEFORE
        // merging, so a rejected statement stages nothing and the block
        // enters the failed state. The commit-time
        // `tx_dml_validate_unique` in `build_tx_dml_commit` stays as the
        // final guard (it also covers keys committed concurrently).
        let needs_unique_check = current_handle.as_ref().is_some_and(|h| {
            h.is_keyed()
                || self
                    .indexes_for_table(h.name())
                    .iter()
                    .any(|i| i.def.unique)
        });
        if needs_unique_check {
            if let Some(handle) = current_handle.clone() {
                let mut candidate = entry.clone();
                merge_partitions(&mut candidate.partitions, partitions.clone());
                let ov_clone = crate::lock(&st.disk)
                    .get(&table.to_ascii_lowercase())
                    .cloned();
                // Dual-space validation: committed rows
                // resolve through the LIVE dictionary; this block's
                // staged UPDATE patches carry detached arena ids and
                // resolve through the block snapshot (typed overlay
                // values override the patch bytes). Using either
                // snapshot alone aliases the other space (false or
                // missed 23505).
                let live_symbols = self.symbol_snapshot();
                let staged_symbols = block_dict_snapshot.clone();
                tx_dml_validate_unique(
                    self,
                    &handle,
                    handle.schema(),
                    &live_symbols,
                    staged_symbols.as_deref(),
                    Some(&candidate),
                    ov_clone.as_ref(),
                )?;
            }
        }
        merge_partitions(&mut entry.partitions, partitions);
        entry.rows += added_rows;
        st.rows += added_rows;
        st.bytes = new_bytes;
        if let Some(arena) = &st.dict_arena {
            for s in &arena_strings {
                let _ = arena.intern(s);
            }
        }
        Ok(added_rows)
    }

    /// The calling session's staged rows for `table` as in-memory
    /// scan sources (read-your-own-writes): partitions whose date
    /// passes `include`, converted to `MemColumn`s with symbols
    /// interned into the live dictionary. Empty outside a block or
    /// when the block staged nothing for this table — the
    /// autocommit path pays one relaxed atomic load.
    pub(crate) fn explicit_tx_overlay(
        &self,
        handle: &TableHandle,
        include: &dyn Fn(Date) -> bool,
    ) -> Result<Vec<(Date, Vec<MemColumn>)>> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return Ok(Vec::new());
        }
        let sid = crate::sql::sequences::current_session_id();
        let staged: Vec<(Date, Vec<ColumnData>)> = {
            let map = self.explicit_txs_lock();
            let Some(st) = map.get(&sid) else {
                return Ok(Vec::new());
            };
            let Some(table) = st.tables.get(handle.name()) else {
                return Ok(Vec::new());
            };
            table
                .partitions
                .iter()
                .filter(|(date, _)| include(**date))
                .map(|(date, cols)| (*date, cols.clone()))
                .collect()
        };
        let mut out = Vec::with_capacity(staged.len());
        for (date, cols) in staged {
            out.push((date, self.staged_columns_to_mem(handle, cols)?));
        }
        Ok(out)
    }

    /// Current session's staged insert partitions for `table`, keyed by
    /// date (canonical handle name). Used by in-block disk UPDATE/DELETE
    /// so scans see and can mutate the session's own staged inserts.
    pub(crate) fn explicit_tx_staged_columns_current(
        &self,
        table: &str,
    ) -> BTreeMap<Date, Vec<ColumnData>> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return BTreeMap::new();
        }
        let sid = crate::sql::sequences::current_session_id();
        let map = self.explicit_txs_lock();
        map.get(&sid)
            .and_then(|st| st.tables.get(table))
            .map_or_else(BTreeMap::new, |t| t.partitions.clone())
    }

    /// The calling session's staged disk-overlay dirty positions for
    /// `table`: per-partition physical row positions named by the
    /// overlay's ABSOLUTE tombstone bitmaps and UPDATE patch
    /// successors. A superset of the rows this block touched (the
    /// successors merge any committed predecessor overlay), which is
    /// the safe direction for the in-block upsert gate that consumes
    /// it: only a proposed arbiter key whose stored row sits at one
    /// of these positions can see a different answer through the
    /// overlay than through the committed pk index (PRIMARY KEY
    /// columns are immutable, so the key at a position never
    /// changes). Savepoint snapshots clone the whole overlay map, so
    /// ROLLBACK TO a savepoint restores exactly the dirty set that
    /// matches the restored overlay; a publish-first statement
    /// (DDL/RENAME/…) commits and clears the overlay, so no stale
    /// dirty set survives it either.
    ///
    /// Returns `None` when the session staged nothing for the table.
    /// `overflow` is set — and the caller must fall back to scan
    /// classification — when the position count exceeds `limit`
    /// (counted with multiplicity across patch columns), when a
    /// tombstone successor is in whole-partition mode (every row
    /// dirty), or when an UPDATE patch targets a PRIMARY KEY column
    /// (`pk_columns`): the dirty set is then unbounded or not
    /// derivable from stored keys, never silently partial.
    pub(crate) fn explicit_tx_disk_overlay_dirty_current(
        &self,
        table: &str,
        pk_columns: &[String],
        limit: usize,
    ) -> Option<DiskOverlayDirty> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return None;
        }
        let sid = crate::sql::sequences::current_session_id();
        let key = table.to_ascii_lowercase();
        let map = self.explicit_txs_lock();
        let st = map.get(&sid)?;
        let disk = crate::lock(&st.disk);
        let entry = disk.get(&key)?;
        if entry.deleted.is_empty() && entry.updated.is_empty() {
            return None;
        }
        let overflow = DiskOverlayDirty {
            schema_version: entry.schema_version,
            overflow: true,
            positions: Vec::new(),
        };
        let mut total: usize = 0;
        let mut by_date: BTreeMap<Date, Vec<u32>> = BTreeMap::new();
        for (date, d) in &entry.deleted {
            let state = &d.state;
            if state.is_whole_mode() {
                return Some(overflow);
            }
            // Absolute successor bitmap: bits at/beyond snapshot_end
            // are always clear, so a raw popcount is the dirty count.
            let count: usize = state.bitmap.iter().map(|b| b.count_ones() as usize).sum();
            total += count;
            if total > limit {
                return Some(overflow);
            }
            let positions = by_date.entry(*date).or_default();
            for (byte_idx, byte) in state.bitmap.iter().enumerate() {
                let mut bits = *byte;
                while bits != 0 {
                    let bit = bits.trailing_zeros();
                    let pos = (byte_idx * 8 + bit as usize) as u32;
                    if (pos as usize) < state.snapshot_end {
                        positions.push(pos);
                    }
                    bits &= bits - 1;
                }
            }
        }
        for (date, u) in &entry.updated {
            for patch in &u.state.patches {
                if pk_columns.iter().any(|c| c == &patch.name) {
                    return Some(overflow);
                }
                total += patch.positions.len();
                if total > limit {
                    return Some(overflow);
                }
                by_date
                    .entry(*date)
                    .or_default()
                    .extend(patch.positions.iter().copied());
            }
        }
        for positions in by_date.values_mut() {
            positions.sort_unstable();
            positions.dedup();
        }
        Some(DiskOverlayDirty {
            schema_version: entry.schema_version,
            overflow: false,
            positions: by_date.into_iter().filter(|(_, p)| !p.is_empty()).collect(),
        })
    }

    /// Replace/remove staged insert partitions for the current session
    /// (in-block disk UPDATE/DELETE acting on the session's staged rows).
    /// Statement-atomic: validates the memory bound before mutating.
    pub(crate) fn explicit_tx_replace_staged_partitions_current(
        &self,
        table: &str,
        changes: Vec<(Date, Option<Vec<ColumnData>>)>,
    ) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let sid = crate::sql::sequences::current_session_id();
        let limit = self.explicit_tx_limit();
        let mut map = self.explicit_txs_lock();
        let Some(st) = map.get_mut(&sid) else {
            return Err(Error::TypeError(
                "staged-row mutation inside an explicit transaction without a block \
                 (internal)"
                    .to_string(),
            ));
        };
        // Compute the byte delta (replacements/removals) before mutating.
        let mut delta: i64 = 0;
        for (date, new_cols) in &changes {
            let old_bytes = st
                .tables
                .get(table)
                .and_then(|t| t.partitions.get(date))
                .map_or(0, |c| estimate_columns_bytes(c));
            let new_bytes = new_cols.as_ref().map_or(0, |c| estimate_columns_bytes(c));
            delta += new_bytes as i64 - old_bytes as i64;
        }
        let new_total = if delta >= 0 {
            st.bytes.saturating_add(delta as u64)
        } else {
            st.bytes.saturating_sub((-delta) as u64)
        };
        if limit > 0 && new_total > limit {
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {new_total} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged — COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        // Replicated blocks: intern replacement symbol strings into
        // the tx-local arena NOW (mirroring `explicit_tx_stage`), so
        // later in-block snapshots resolve UPDATE-of-staged-row
        // successors at their staged strings. Without this the
        // replacement strings (e.g. `SET sym='UPDNEW'` applied to a
        // row inserted earlier in the same block) are absent from
        // the detached snapshot: `staged_columns_to_mem` then falls
        // through to live interning, whose ids do not exist in the
        // frozen-base snapshot the statement resolves through, and
        // in-block reads show the pre-update value (the post-commit
        // value, carried as strings in the commit record, was
        // correct). Live interning here would also reintroduce the
        // execution-time dictionary divergence.
        let arena_strings: Vec<String> = if st.dict_arena.is_some() {
            let mut v = Vec::new();
            for (_, new_cols) in &changes {
                if let Some(cols) = new_cols {
                    for col in cols {
                        if let ColumnData::SymbolStr(values) = col {
                            for s in values.iter().flatten() {
                                v.push(s.clone());
                            }
                        }
                    }
                }
            }
            v
        } else {
            Vec::new()
        };
        let entry = st.tables.entry(table.to_string()).or_default();
        for (date, new_cols) in changes {
            match new_cols {
                Some(cols) if cols.first().is_some_and(|c| !c.is_empty()) => {
                    entry.partitions.insert(date, cols);
                }
                _ => {
                    entry.partitions.remove(&date);
                }
            }
        }
        entry.rows = entry
            .partitions
            .values()
            .map(|cols| cols.first().map_or(0, ColumnData::len) as u64)
            .sum();
        if entry.partitions.is_empty() {
            st.tables.remove(table);
        }
        st.rows = st.tables.values().map(|t| t.rows).sum::<u64>();
        st.bytes = new_total;
        if let Some(arena) = &st.dict_arena {
            for s in &arena_strings {
                let _ = arena.intern(s);
            }
        }
        Ok(())
    }

    /// Convert staged `ColumnData` to overlay `MemColumn`s. Symbol
    /// strings intern into the engine's live dictionary (memory
    /// backend) or the database dictionary (disk backend), so ids
    /// match the snapshot the executor resolves against.
    pub(crate) fn staged_columns_to_mem(
        &self,
        handle: &TableHandle,
        columns: Vec<ColumnData>,
    ) -> Result<Vec<MemColumn>> {
        let schema = handle.schema();
        // Replicated blocks: resolve staged strings through this
        // block's detached snapshot (frozen base + tx arena) instead
        // of interning into the live dictionary — live interning at
        // scan time assigns ids ahead of the commit's log position
        // and diverges node dictionaries (see `dict_base`). Any
        // string the detached snapshot cannot resolve (a staging
        // path that missed the arena) falls through to the legacy
        // live-intern conversion below, keeping reads correct.
        if self.replication().is_some() {
            let sid = crate::sql::sequences::current_session_id();
            if let Some(snap) = self.explicit_tx_staged_snapshot(sid) {
                let mut converted: Vec<ColumnData> = Vec::with_capacity(columns.len());
                let mut all_resolved = true;
                for col in &columns {
                    match col {
                        ColumnData::SymbolStr(values) => {
                            let mut ids = Vec::with_capacity(values.len());
                            for v in values {
                                match v {
                                    Some(s) => match snap.resolve(s) {
                                        Some(id) => ids.push(id),
                                        None => {
                                            all_resolved = false;
                                            break;
                                        }
                                    },
                                    None => ids.push(SYMBOL_NULL),
                                }
                            }
                            if !all_resolved {
                                break;
                            }
                            converted.push(ColumnData::Symbol(ids));
                        }
                        other => converted.push(other.clone()),
                    }
                }
                if all_resolved {
                    let dummy = MemSymbols::new();
                    return crate::sql::catalog::data_to_mem_columns(schema, converted, &dummy);
                }
            }
        }
        if let Some(ms) = self.mem_symbols() {
            return crate::sql::catalog::data_to_mem_columns(schema, columns, &ms);
        }
        // Disk backend: resolve SymbolStr cells through the
        // database dictionary first; the remaining variants carry
        // ids/values verbatim (the intern step is then unused).
        let db = match self.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => {
                return Err(Error::TypeError(
                    "staged overlay on a memory engine without symbols (internal)".into(),
                ))
            }
        };
        let mut converted: Vec<ColumnData> = Vec::with_capacity(columns.len());
        for col in columns {
            match col {
                ColumnData::SymbolStr(values) => {
                    let mut ids = Vec::with_capacity(values.len());
                    for v in &values {
                        ids.push(match v {
                            Some(s) => db.intern_symbol(s)?,
                            None => SYMBOL_NULL,
                        });
                    }
                    converted.push(ColumnData::Symbol(ids));
                }
                other => converted.push(other),
            }
        }
        let dummy = MemSymbols::new();
        crate::sql::catalog::data_to_mem_columns(schema, converted, &dummy)
    }
}
