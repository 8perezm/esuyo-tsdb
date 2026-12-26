use super::*;

/// Per-partition merged columns handed to
/// [`CopyTxState::land`] at commit time: `(date, columns)` pairs.
pub(super) type StagedPartitions = Vec<(Date, Vec<ColumnData>)>;

/// One table's staged rows inside a block: merged columns per
/// partition date (schema order) plus the row count.
#[derive(Clone, Default)]
pub(crate) struct StagedTable {
    pub(super) partitions: BTreeMap<Date, Vec<ColumnData>>,
    pub(super) rows: u64,
    /// The table's `schema_version` the staged rows were built
    /// against (0 = untracked). A same-session ALTER publish-firsts
    /// the buffer before bumping the version, so rows staged after
    /// it record the new version and commit normally; a CONCURRENT
    /// ALTER leaves a mismatch, which staging/commit reject with
    /// `SchemaChanged` (40001) instead of landing rows shaped for
    /// the wrong schema (review D1).
    pub(super) schema_version: u64,
    /// Target table identity + layout generation captured when rows
    /// were staged (review N2): DROP+CREATE / CREATE OR
    /// REPLACE / ALTER swap the catalog handle and TRUNCATE bumps the
    /// layout generation, so COMMIT rejects the stale buffer with
    /// retryable `SchemaChanged` (40001) instead of silently losing it.
    pub(super) handle: Option<Arc<TableHandle>>,
    pub(super) layout_generation: u64,
}

/// Per-table metadata for an in-memory session shadow: the live
/// catalog handle the shadow was cloned from and the state it was
/// cloned at, used to detect a concurrent commit at COMMIT time
/// (never silently clobber another session's committed writes).
pub(super) struct ShadowMeta {
    pub(super) base_handle: Arc<TableHandle>,
    pub(super) base_gen: u64,
    pub(super) base_counts: BTreeMap<Date, usize>,
}

/// Snapshot of the target shadow table taken before one DML
/// statement runs against it, so a memory-limit rejection or a
/// mid-statement error can restore it statement-atomically.
pub(crate) struct ShadowStmtSnapshot {
    pub(super) shadows: ShadowMap,
    pub(super) table: String,
    parts: BTreeMap<Date, Vec<MemColumn>>,
    old_bytes: u64,
    /// Owning session, re-entered before the PK-index rebuild scan in
    /// [`Engine::restore_shadow_stmt_snapshot`] so the scan resolves
    /// this session's shadow (the scan's own view install keys off
    /// the thread-local current session, which is the default id
    /// when the restore runs outside an entered statement).
    session_id: u64,
}

/// One savepoint's snapshot of the staging buffer: per-(table,
/// partition) column lengths (truncation restores exactly these
/// rows), plus the row/byte counters at capture time.
pub(super) struct SavepointSnapshot {
    pub(super) name: String,
    /// Staged append buffers at capture (full column images; in-block
    /// UPDATE/DELETE can rewrite or remove staged rows, so column
    /// lengths alone cannot restore them).
    pub(super) staged_tables: BTreeMap<String, StagedTable>,
    /// In-memory shadow tables' complete partition images at capture.
    pub(super) shadow_snaps: Vec<(String, BTreeMap<Date, Vec<MemColumn>>)>,
    /// Disk DML overlays (sparse bitmaps / patches) at capture.
    pub(super) disk_snaps: BTreeMap<String, DiskTableOverlay>,
    pub(super) rows: u64,
    pub(super) bytes: u64,
    /// Staged-notification count at capture time (hub side):
    /// ROLLBACK TO truncates the block's staged `NOTIFY`s back to
    /// this length, as in PostgreSQL.
    pub(super) notify_len: usize,
    /// Staged LISTEN/UNLISTEN op count at capture time.
    pub(super) listen_len: usize,
    /// Full row-lock snapshot (`(table, mode)` per held lock) at
    /// capture time: ROLLBACK TO — and the immediate subtransaction
    /// abort on a statement error — restores exactly this set and
    /// these strengths (review N3). A bare entry count cannot
    /// express a mode upgraded after the savepoint.
    pub(super) locks: Vec<(String, LockMode)>,
}

/// Normalise a savepoint name the way PostgreSQL folds identifiers:
/// a double-quoted name keeps its case (with `""` unescaped), an
/// unquoted name folds to lower case.
pub(crate) fn normalize_savepoint_name(raw: &str) -> String {
    let t = raw.trim().trim_end_matches(';').trim();
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        t[1..t.len() - 1].replace("\"\"", "\"")
    } else {
        t.trim_matches('"').to_ascii_lowercase()
    }
}

/// Estimated retained bytes of one partition's typed columns. Used
/// only for the staging bound, so a close over-estimate (per-value
/// overhead for variable-width cells) is the safe direction.
pub(crate) fn estimate_columns_bytes(columns: &[ColumnData]) -> u64 {
    let mut total: u64 = 0;
    for col in columns {
        let n = ColumnData::len(col) as u64;
        total = total.saturating_add(match col {
            ColumnData::Bool(_) => n,
            ColumnData::Short(_) => n * 2,
            ColumnData::Int(_) | ColumnData::Real(_) | ColumnData::Symbol(_) => n * 4,
            ColumnData::Long(_)
            | ColumnData::Float(_)
            | ColumnData::Timestamp(_)
            | ColumnData::Numeric8(_) => n * 8,
            ColumnData::Numeric16(_) | ColumnData::Uuid(_) => n * 16,
            ColumnData::SymbolStr(v) => v
                .iter()
                .map(|s| s.as_ref().map_or(9u64, |s| s.len() as u64 + 9))
                .sum(),
            ColumnData::NumericVar(v) => v
                .iter()
                .map(|d| {
                    d.as_ref()
                        .map_or(8u64, |d| d.to_var_blob().len() as u64 + 8)
                })
                .sum(),
        });
    }
    total
}

/// Rough retained-byte estimate of in-memory partition columns, used
/// to enforce the query memory bound on a session shadow table.
fn estimate_mem_partitions_bytes(parts: &BTreeMap<Date, Vec<MemColumn>>) -> u64 {
    let mut total: u64 = 0;
    for cols in parts.values() {
        for col in cols {
            let n = col.len() as u64;
            total = total.saturating_add(match col {
                MemColumn::Bool(_) => n,
                MemColumn::Short(_) => n * 2,
                MemColumn::Int(_) | MemColumn::Real(_) | MemColumn::Symbol(_) => n * 4,
                MemColumn::Long(_)
                | MemColumn::Float(_)
                | MemColumn::Timestamp(_)
                | MemColumn::Numeric8 { .. } => n * 8,
                MemColumn::Numeric16 { .. } | MemColumn::Uuid(_) => n * 16,
                MemColumn::NumericVar { values, .. } => values
                    .iter()
                    .map(|d| {
                        d.as_ref()
                            .map_or(8u64, |d| d.to_var_blob().len() as u64 + 8)
                    })
                    .sum(),
            });
        }
    }
    total
}

/// Merge `partitions` (date, schema-order columns) into `dst`,
/// appending rows per date. Column counts must already agree (both
/// sides are built from the same table schema).
pub(crate) fn merge_partitions(
    dst: &mut BTreeMap<Date, Vec<ColumnData>>,
    partitions: Vec<(Date, Vec<ColumnData>)>,
) {
    for (date, columns) in partitions {
        match dst.get_mut(&date) {
            Some(existing) => {
                for (d, s) in existing.iter_mut().zip(columns.iter()) {
                    extend_column_data(d, s);
                }
            }
            None => {
                dst.insert(date, columns);
            }
        }
    }
}

/// The message for the one read shape that still cannot include
/// staged rows: COPY TO / SUBSCRIBE streams read committed state
/// only, so while the session holds staged rows they refuse loudly
/// instead of omitting them (the transactions design notes). Plain SELECTs read
/// their own writes through the scan overlay and never see this.
pub(crate) fn read_own_writes_message(table: Option<&str>) -> String {
    match table {
        Some(t) => format!(
            "cannot COPY out of table {t:?} inside this transaction block: it has \
             uncommitted staged rows and COPY TO/SUBSCRIBE reads committed \
             state only; COMMIT or ROLLBACK first"
        ),
        None => "cannot run this COPY inside this transaction block: it has \
             uncommitted staged rows and COPY TO/SUBSCRIBE reads committed \
             state only; COMMIT or ROLLBACK first"
            .to_string(),
    }
}

pub(super) type ShadowMap = Arc<std::sync::Mutex<BTreeMap<String, Arc<TableHandle>>>>;

/// Install `map` as the calling thread's session shadow override.
pub(crate) fn install_shadow_map(map: Option<ShadowMap>) -> ShadowViewGuard {
    let prev = SHADOW_VIEW.with(|cell| {
        let mut slot = cell.borrow_mut();
        std::mem::replace(&mut *slot, map)
    });
    ShadowViewGuard { prev }
}

pub(crate) struct ShadowViewGuard {
    pub(super) prev: Option<ShadowMap>,
}

impl Drop for ShadowViewGuard {
    fn drop(&mut self) {
        SHADOW_VIEW.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

/// Resolve a table name through the calling statement's session shadow
/// map, if one is installed and contains the table.
pub(crate) fn shadow_table_lookup(name: &str) -> Option<Arc<TableHandle>> {
    let key = name.to_ascii_lowercase();
    SHADOW_VIEW.with(|cell| {
        let slot = cell.borrow();
        slot.as_ref()
            .and_then(|map| crate::lock(map).get(&key).cloned())
    })
}

impl crate::Engine {
    /// Install the calling session's shadow + disk overlay maps for
    /// one statement.
    pub(crate) fn explicit_tx_enter_view(&self, session_id: u64) -> ExplicitTxViewGuard {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return ExplicitTxViewGuard {
                _shadow: install_shadow_map(None),
                _disk: install_disk_overlay_map(None),
            };
        }
        let (shadow, disk) = match self.explicit_txs_lock().get(&session_id) {
            Some(st) => (Some(Arc::clone(&st.shadows)), Some(Arc::clone(&st.disk))),
            None => (None, None),
        };
        ExplicitTxViewGuard {
            _shadow: install_shadow_map(shadow),
            _disk: install_disk_overlay_map(disk),
        }
    }

    /// Create the calling session's private in-memory shadow for
    /// `table` if it is an in-memory table and no shadow exists yet.
    /// Returns `true` when a shadow is active for `table` (writes and
    /// reads then execute against it instead of the live table).
    pub(crate) fn explicit_tx_ensure_shadow(&self, session_id: u64, table: &str) -> Result<bool> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let real = self.lookup_table_real(table)?;
        if !real.is_in_memory() {
            return Ok(false);
        }
        let key = real.name().to_ascii_lowercase();
        let shadows = {
            let map = self.explicit_txs_lock();
            let Some(st) = map.get(&session_id) else {
                return Ok(false);
            };
            let already = crate::lock(&st.shadows).get(&key).cloned();
            if let Some(shadow) = already {
                let schema_changed = match st.shadow_meta.get(&key) {
                    Some(m) => {
                        !Arc::ptr_eq(&real, &m.base_handle)
                            || real.schema_version() != shadow.schema_version()
                    }
                    None => false,
                };
                if schema_changed {
                    return Err(Error::SchemaChanged(format!(
                        "table {key:?} changed schema since this transaction began; \
                         retry the statement after COMMIT or ROLLBACK"
                    )));
                }
                return Ok(true);
            }
            Arc::clone(&st.shadows)
        };
        let Some(shadow) = real.clone_mem_shadow() else {
            return Ok(false);
        };
        let bytes: u64 = shadow
            .mem_partitions_snapshot()
            .map(|p| estimate_mem_partitions_bytes(&p))
            .unwrap_or(0);
        let limit = self.explicit_tx_limit();
        {
            let mut map = self.explicit_txs_lock();
            let Some(st) = map.get_mut(&session_id) else {
                return Ok(false);
            };
            if limit > 0 && st.bytes.saturating_add(bytes) > limit {
                return Err(Error::ResultTooLarge(format!(
                    "transactional copy of table {table:?} needs {bytes} bytes, \
                     exceeding the query memory limit of {limit} bytes; \
                     statement did not run — COMMIT or ROLLBACK first, or raise \
                     esuyo_query_memory_limit"
                )));
            }
            if crate::lock(&st.shadows).contains_key(&key) {
                return Ok(true);
            }
            crate::lock(&st.shadows).insert(key.clone(), Arc::clone(&shadow));
            let base_gen = real.mem_rewrite_generation().unwrap_or(0);
            let base_counts = real.mem_row_counts().unwrap_or_default();
            st.shadow_meta.insert(
                key,
                ShadowMeta {
                    base_handle: Arc::clone(&real),
                    base_gen,
                    base_counts,
                },
            );
            st.bytes = st.bytes.saturating_add(bytes);
        }
        // Keyed shadow: build the PK index from the shadow's own rows.
        // Enter the owning session so the rebuild scan's shadow view
        // resolves this session's shadow (see
        // `explicit_tx_rollback_to_savepoint`).
        if shadow.is_keyed() {
            let _session = crate::sql::sequences::enter_session(session_id);
            let _view = install_shadow_map(Some(Arc::clone(&shadows)));
            super::super::keyed::rebuild_pk_index(self, &shadow);
        }
        Ok(true)
    }

    /// Snapshot the target in-memory shadow before one DML statement
    /// executes against it (no-op when no shadow is active).
    pub(crate) fn explicit_tx_shadow_stmt_begin(
        &self,
        session_id: u64,
        table: &str,
    ) -> Option<ShadowStmtSnapshot> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return None;
        }
        let key = table.to_ascii_lowercase();
        let shadows = {
            let map = self.explicit_txs_lock();
            Arc::clone(&map.get(&session_id)?.shadows)
        };
        let handle = crate::lock(&shadows).get(&key).cloned()?;
        let parts = handle.mem_partitions_snapshot()?;
        let old_bytes = estimate_mem_partitions_bytes(&parts);
        Some(ShadowStmtSnapshot {
            shadows,
            table: key,
            parts,
            old_bytes,
            session_id,
        })
    }

    fn restore_shadow_stmt_snapshot(&self, snap: &ShadowStmtSnapshot) {
        let handle = crate::lock(&snap.shadows).get(&snap.table).cloned();
        if let Some(h) = handle {
            h.replace_mem_partitions(snap.parts.clone());
            if h.is_keyed() {
                // The rebuild scan installs its own shadow view keyed
                // by the thread-local current session; without
                // re-entering the owning session it would scan the
                // LIVE table and rebuild the shadow's PK index from
                // committed rows (staged inserts lost, staged deletes
                // resurrected in the index).
                let _session = crate::sql::sequences::enter_session(snap.session_id);
                let _view = install_shadow_map(Some(Arc::clone(&snap.shadows)));
                super::super::keyed::rebuild_pk_index(self, &h);
            }
        }
    }

    /// Finish a shadow DML statement, enforcing the query memory bound
    /// against the shadow's new size. Over-limit statements are
    /// restored to `snap` and fail with 53200 without touching the
    /// live table or the session's byte accounting.
    pub(crate) fn explicit_tx_shadow_stmt_finish(
        &self,
        session_id: u64,
        snap: ShadowStmtSnapshot,
    ) -> Result<()> {
        let new_bytes = {
            let handle = crate::lock(&snap.shadows).get(&snap.table).cloned();
            match handle.and_then(|h| h.mem_partitions_snapshot()) {
                Some(p) => estimate_mem_partitions_bytes(&p),
                None => 0,
            }
        };
        let limit = self.explicit_tx_limit();
        let over_total = {
            let mut map = self.explicit_txs_lock();
            match map.get_mut(&session_id) {
                Some(st) => {
                    let total = st
                        .bytes
                        .saturating_sub(snap.old_bytes)
                        .saturating_add(new_bytes);
                    if limit > 0 && total > limit {
                        Some(total)
                    } else {
                        st.bytes = total;
                        None
                    }
                }
                None => None,
            }
        };
        if let Some(total) = over_total {
            self.restore_shadow_stmt_snapshot(&snap);
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {total} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged - COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        Ok(())
    }

    /// Restore a shadow DML statement's snapshot after an error.
    pub(crate) fn explicit_tx_shadow_stmt_abort(&self, snap: ShadowStmtSnapshot) {
        self.restore_shadow_stmt_snapshot(&snap);
    }

    pub(super) fn explicit_tx_commit_shadows(
        &self,
        shadows: BTreeMap<String, Arc<TableHandle>>,
        meta: &mut BTreeMap<String, ShadowMeta>,
    ) -> Result<u64> {
        if shadows.is_empty() {
            return Ok(0);
        }
        // Precheck every table before publishing any: a concurrent
        // committed write to a table this block shadowed fails the
        // whole COMMIT with 40001 rather than clobbering it.
        let mut ordered: Vec<(String, Arc<TableHandle>, Arc<TableHandle>)> = Vec::new();
        for (key, shadow) in &shadows {
            let m = meta.get(key).ok_or_else(|| {
                Error::TypeError("internal: shadow table without metadata".to_string())
            })?;
            // #364: a DROP/RENAME under an open shadow block is the
            // same retryable 40001 conflict, not 42P01.
            let real = self.lookup_table_real(key).map_err(|e| match e {
                Error::TableNotFound(_) => Error::SchemaChanged(format!(
                    "table {key:?} was dropped or renamed since this \
                     transaction began; whole transaction discarded — retry"
                )),
                other => other,
            })?;
            if !Arc::ptr_eq(&real, &m.base_handle) {
                return Err(Error::SchemaChanged(format!(
                    "table {key:?} changed schema or was replaced since this \
                     transaction began; whole transaction discarded — retry"
                )));
            }
            if real.schema_version() != shadow.schema_version() {
                return Err(Error::SchemaChanged(format!(
                    "table {key:?} changed schema since this transaction began; \
                     whole transaction discarded — retry"
                )));
            }
            if real.mem_rewrite_generation().unwrap_or(0) != m.base_gen
                || real.mem_row_counts().unwrap_or_default() != m.base_counts
            {
                return Err(Error::SchemaChanged(format!(
                    "table {key:?} was changed by another session since this \
                     transaction began; whole transaction discarded — retry"
                )));
            }
            ordered.push((key.clone(), real, Arc::clone(shadow)));
        }
        let mut rows = 0u64;
        for (_key, real, shadow) in ordered {
            let before = real.row_count_total();
            let after = shadow.row_count_total();
            real.publish_mem_shadow(shadow.as_ref())?;
            if real.is_keyed() {
                super::super::keyed::rebuild_pk_index(self, &real);
            }
            rows = rows.saturating_add(before.abs_diff(after) as u64);
        }
        Ok(rows)
    }
}
