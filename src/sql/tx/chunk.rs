use super::*;

impl crate::Engine {
    pub(super) fn tx_registry_lock(&self) -> std::sync::MutexGuard<'_, TxRegistry> {
        crate::lock(&self.tx_registry)
    }

    fn tx_outcomes_lock(&self) -> std::sync::MutexGuard<'_, TxOutcomes> {
        crate::lock(&self.tx_outcomes)
    }

    /// Take (and prune) the recorded outcome of a resolved tx.
    pub fn take_tx_outcome(&self, txid: u64) -> Option<TxOutcome> {
        self.tx_outcomes_lock().map.remove(&txid)
    }

    pub(super) fn tx_outcome_peek(&self, txid: u64) -> Option<TxOutcome> {
        self.tx_outcomes_lock().peek(txid)
    }

    /// Later records of this transaction are ignored.
    pub(crate) fn discard_tx_of_removed_table(&self, txid: u64, table: &str) {
        self.tx_record_outcome(
            txid,
            TxOutcome::SchemaChanged(format!("table {table:?} was dropped or renamed")),
        );
    }

    pub(super) fn tx_record_outcome(&self, txid: u64, outcome: TxOutcome) {
        self.tx_outcomes_lock().record(txid, outcome);
    }

    /// Recompute the blocked watermark from the open-tx set and
    /// push it into `ReplState` (no-op without replication state).
    /// Serialised end-to-end (compute + store under one lock) so
    /// concurrent rebuilds from several threads cannot let a stale
    /// snapshot overwrite a newer watermark.
    pub(super) fn tx_rebuild_blocked(&self) {
        let _serial = crate::lock(&self.tx_rebuild_lock);
        // The blocked watermark is the earliest open COPY tx OR open
        // chunked DELETE: either pins durable-applied below its first
        // record so a restart/snapshot replays it from the log.
        // Lock order: tx_registry then delete_registry (delete staging
        // methods never hold the delete lock while calling this).
        let tx_blocked = self.tx_registry_lock().blocked_before();
        let del_blocked = crate::lock(&self.delete_registry).blocked_before();
        let blocked = match (tx_blocked, del_blocked) {
            (0, b) => b,
            (a, 0) => a,
            (a, b) => a.min(b),
        };
        if let Some(s) = self.replication() {
            s.set_blocked_before(blocked);
        }
    }

    /// Allocate the next transaction id for a COPY frontend
    /// transaction. Process-unique and seeded from time+pid so ids
    /// do not collide across restarts (standalone journal files
    /// are named by txid).
    pub(crate) fn new_tx_id() -> u64 {
        static NEXT: std::sync::OnceLock<std::sync::atomic::AtomicU64> = std::sync::OnceLock::new();
        let counter = NEXT.get_or_init(|| {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0x9e37_79b9_7f4a_7c15);
            let seed = nanos ^ ((std::process::id() as u64) << 32) ^ 0xa076_1d64_78bd_642f;
            std::sync::atomic::AtomicU64::new(seed | 1)
        });
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Sorted ids of currently open transactions (orphan abort on
    /// Raft leadership change).
    pub(crate) fn open_tx_ids_snapshot(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.tx_registry_lock().txs.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Point-in-time copy of every open transaction's staging
    /// state for a snapshot manifest's `open_tx` section (design
    /// §5.4; task A4). Read under the registry lock; the caller
    /// (`create_snapshot`) additionally holds the repl write lock,
    /// so no chunk land/commit/abort can interleave in replicated
    /// modes. Sorted by txid, partitions by date.
    pub(crate) fn snapshot_open_txs(&self) -> Vec<crate::repl::snapshot::SnapshotOpenTx> {
        let reg = self.tx_registry_lock();
        let mut out: Vec<crate::repl::snapshot::SnapshotOpenTx> = reg
            .txs
            .values()
            .map(|tx| crate::repl::snapshot::SnapshotOpenTx {
                txid: tx.txid,
                table: tx.table.clone(),
                schema_version: tx.schema_version,
                first_seq: tx.first_seq,
                next_chunk_seq: tx.next_chunk_seq,
                partitions: tx
                    .partitions
                    .iter()
                    .map(
                        |(date, st)| crate::repl::snapshot::SnapshotOpenTxPartition {
                            date: date.to_string(),
                            placement: st.placement.tag(),
                            start_row: st.start_row,
                            rows_so_far: st.rows_so_far,
                        },
                    )
                    .collect(),
            })
            .collect();
        out.sort_by_key(|t| t.txid);
        out
    }

    /// Register a live COPY frontend for `txid` on this node
    /// (orphan abort skips live frontends; see `TxRegistry`).
    pub(crate) fn tx_frontend_register(&self, txid: u64) {
        self.tx_registry_lock().live_frontends.insert(txid);
    }

    /// Remove a resolved/dropped COPY frontend registration.
    pub(crate) fn tx_frontend_unregister(&self, txid: u64) {
        self.tx_registry_lock().live_frontends.remove(&txid);
    }

    /// Whether `txid` has a live COPY frontend on this node.
    pub(crate) fn tx_has_live_frontend(&self, txid: u64) -> bool {
        self.tx_registry_lock().live_frontends.contains(&txid)
    }

    /// Standalone Segment commit allocation: allocate
    /// `start = visible` and persist it in the segment start meta
    /// file BEFORE the journal COMMIT record is written (journal
    /// recovery merges at the recorded start; apply-time redo
    /// reuses the meta file). The caller holds the table
    /// `commit_guard` across allocation + journal + merge +
    /// publish (reentrant), so no INSERT append can move
    /// `visible` between allocation and merge — INSERTs wait out
    /// only that short commit window, never streaming.
    pub(crate) fn tx_allocate_segment_start(
        &self,
        handle: &TableHandle,
        txid: u64,
        date: Date,
    ) -> Result<u64> {
        let _commit = handle.commit_guard();
        self.tx_allocate_segment_start_locked(handle, txid, date)
    }

    /// [`Self::tx_allocate_segment_start`] without acquiring the
    /// commit guard: for fan-out workers spawned by a caller that
    /// ALREADY holds the commit guard on its own thread across the
    /// whole fan-out scope (#382 remainder (b) standalone COPY
    /// allocation). The guard is thread-reentrant only on the
    /// holding thread — a worker re-acquiring it deadlocks against
    /// the parent waiting in `thread::scope` (gate13 hang,
    /// pid 95809: 4 `esuyo-sync` workers futex-waiting on the
    /// guard held at copy.rs commit). The parent's hold still
    /// serializes `visible` against concurrent INSERT publishes
    /// for every date allocated in the scope.
    pub(crate) fn tx_allocate_segment_start_locked(
        &self,
        handle: &TableHandle,
        txid: u64,
        date: Date,
    ) -> Result<u64> {
        let visible = handle.row_count_for_date(date)? as u64;
        let part_root = self
            .tx_partition_root(handle.name(), date)?
            .ok_or_else(|| {
                Error::Repl("segment allocation on a disk table without a root".into())
            })?;
        partition::create_dir_all_synced(&part_root)?;
        self.seg_start_write(&part_root, txid, visible)?;
        {
            let mut reg = self.tx_registry_lock();
            if let Some(tx) = reg.txs.get_mut(&txid) {
                if let Some(st) = tx.partitions.get_mut(&date) {
                    st.allocated_start = Some(visible);
                }
            }
        }
        Ok(visible)
    }

    /// Drop all staging state (snapshot swap: the WAL/catalog are
    /// rebuilt from the installed tree; replay re-derives the
    /// registry from the log). Outcomes are kept (bounded, pruned
    /// on take) — a redo whose commit re-applies payload-only does
    /// not need them.
    pub(crate) fn clear_tx_registry(&self) {
        let _serial = crate::lock(&self.tx_rebuild_lock);
        self.tx_registry_lock().txs.clear();
        self.delete_registry_lock().txs.clear();
        if let Some(s) = self.replication() {
            s.set_blocked_before(0);
        }
    }

    pub(crate) fn tx_partition_root(&self, table: &str, date: Date) -> Result<Option<PathBuf>> {
        let Some(root) = self.root() else {
            return Ok(None);
        };
        let date_root = match self.tier_registry() {
            Some(tiers) => tiers.date_root(date),
            None => crate::tiering::date_root_on_disk(root, date),
        }?;
        Ok(Some(date_root.join(table)))
    }

    // -----------------------------------------------------------------------
    // TX_BEGIN
    // -----------------------------------------------------------------------

    pub(crate) fn apply_tx_begin(
        &self,
        first_seq: u64,
        txid: u64,
        table: &str,
        schema_version: u64,
        purpose: TxPurpose,
    ) -> Result<()> {
        if self.tx_outcome_peek(txid).is_some() {
            // Already resolved; a re-applied BEGIN is a no-op.
            return Ok(());
        }
        let discard_existing = {
            let reg = self.tx_registry_lock();
            if let Some(existing) = reg.txs.get(&txid) {
                if existing.table == table && existing.schema_version == schema_version {
                    return Ok(()); // duplicate BEGIN (replay): no-op
                }
                true
            } else {
                false
            }
        };
        if discard_existing {
            // Same txid reused with a different table/version:
            // discard the old staging, then fail loud (§5.2).
            self.tx_discard_registered(txid)?;
            return Err(Error::LogGap(format!(
                "TX_BEGIN reuses txid {txid} against a different table/schema_version"
            )));
        }
        let current_version = self
            .lookup_table(table)
            .map(|h| h.schema_version())
            .unwrap_or(CURRENT_SCHEMA_VERSION);
        if schema_version < current_version {
            // The table was altered after this transaction began: it
            // was resolved before the ALTER, which a restart replays
            // over, or it fails at commit anyway. Skip its records.
            self.tx_record_outcome(
                txid,
                TxOutcome::SchemaChanged(format!(
                    "tx {txid} began at schema_version {schema_version}, \
                     current is {current_version}"
                )),
            );
            return Ok(());
        }
        if schema_version != current_version {
            return Err(Error::LogGap(format!(
                "TX_BEGIN schema_version {schema_version} != current {current_version}"
            )));
        }
        self.tx_registry_lock().txs.insert(
            txid,
            StagingTx {
                txid,
                table: table.to_string(),
                schema_version,
                purpose,
                first_seq,
                next_chunk_seq: 0,
                partitions: BTreeMap::new(),
            },
        );
        self.tx_rebuild_blocked();
        Ok(())
    }

    /// Standalone (journal-mode) BEGIN: same registry creation,
    /// anchored at `u64::MAX` so the blocked watermark (a
    /// replicated-mode concept) is never engaged by local txs.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_begin_local(&self, txid: u64, table: &str, schema_version: u64) -> Result<()> {
        self.apply_tx_begin(u64::MAX, txid, table, schema_version, TxPurpose::Copy)
    }

    // -----------------------------------------------------------------------
    // TX_CHUNK landing
    // -----------------------------------------------------------------------

    fn validate_tx_columns(handle: &TableHandle, columns: &[ColumnData]) -> Result<usize> {
        if columns.len() != handle.schema().len() {
            return Err(Error::CorruptLog(format!(
                "TxChunk has {} columns, schema has {}",
                columns.len(),
                handle.schema().len()
            )));
        }
        for (def, col) in handle.schema().iter().zip(columns.iter()) {
            if col.column_type() != def.ty {
                return Err(Error::CorruptLog(format!(
                    "TxChunk column {:?} type {:?} != schema {:?}",
                    def.name,
                    col.column_type(),
                    def.ty
                )));
            }
            if matches!(col, ColumnData::Symbol(_)) {
                return Err(Error::CorruptLog(
                    "TxChunk carries raw symbol indexes; refusing".into(),
                ));
            }
        }
        Ok(crate::repl::record::row_count_of(columns))
    }

    /// Intern symbol strings (dictionary order per §2.1: intern →
    /// flush dictionary → write bytes) and return typed columns
    /// with `Symbol` index vectors for staging-file writes.
    fn intern_typed_columns(
        &self,
        columns: &[ColumnData],
        schema: &[crate::types::ColumnDef],
    ) -> Result<Vec<Option<Vec<u32>>>> {
        // Overrides only: `Some(ids)` for interned SYMBOL columns,
        // `None` to write the borrowed column as-is. (Cloning the
        // whole batch here used to deep-copy every string per chunk
        // — on text-var columns that dominated COPY time.)
        let interned = self.intern_record_symbols(columns, schema)?;
        self.flush_replayed_symbols()?;
        Ok(interned)
    }

    /// Unlink `path` when another name still links its inode
    /// (segment files hardlinked into a published generation,
    /// #556): the other name keeps the bytes, the next create makes
    /// a fresh inode. No-op when missing or singly linked.
    fn unlink_if_hardlinked(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if std::fs::metadata(path)
                .map(|m| m.nlink() > 1)
                .unwrap_or(false)
            {
                let _ = std::fs::remove_file(path);
            }
        }
        #[cfg(not(unix))]
        {
            let _ = path;
        }
    }

    /// Append one chunk's typed bytes to a staging/segment file,
    /// redo-truncating to `prior_rows × width` first (§3.2 redo:
    /// a crash mid-append leaves a longer file; the next land of
    /// the same chunk cuts it back before appending). A shorter
    /// file is a gap.
    fn append_typed_file(
        path: &Path,
        width: usize,
        prior_rows: u64,
        col: &ColumnData,
        sync: bool,
    ) -> Result<()> {
        if !matches!(col, ColumnData::NumericVar(_) | ColumnData::SymbolStr(_)) {
            let want = prior_rows.saturating_mul(width as u64);
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(path)?;
            let len = f.metadata()?.len();
            if len < want {
                return Err(Error::LogGap(format!(
                    "staging file {} short: {len} bytes < {want} for {prior_rows} prior rows",
                    path.display()
                )));
            }
            if len > want {
                f.set_len(want)?;
            }
        }
        let mut bytes: Vec<u8> = Vec::new();
        match col {
            ColumnData::Bool(v) => bytes.extend_from_slice(v.as_slice()),
            ColumnData::Short(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Int(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Long(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Float(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
            ColumnData::Real(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
            ColumnData::Symbol(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Timestamp(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Numeric8(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Numeric16(v) => {
                for x in v {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::NumericVar(values) => {
                // Variable tier stages a file *pair* (design §5.4):
                // `path` holds u64 offsets, `path~var` the blob. Read
                // the committed blob length from the offsets file's
                // entry at `prior_rows` before redo-truncating both.
                let blob_path = crate::types::var_blob_path(path);
                let prior_blob_len = match std::fs::read(path) {
                    Ok(offsets) => {
                        let at = (prior_rows as usize).saturating_mul(8);
                        let Some(slice) = offsets.get(at..at + 8) else {
                            return Err(Error::LogGap(format!(
                                "numeric-var staging offsets {} short for {prior_rows} prior rows",
                                path.display()
                            )));
                        };
                        u64::from_le_bytes(slice.try_into().expect("8-byte offset"))
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && prior_rows == 0 => 0,
                    Err(e) => return Err(Error::Io(e)),
                };
                // Redo-truncate both files to the committed prefix.
                // `set_len` grows a fresh offsets file with the single
                // leading 0 entry (row 0's start) as needed.
                let of = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(path)?;
                of.set_len((prior_rows + 1).saturating_mul(8))?;
                let bf = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(&blob_path)?;
                if bf.metadata()?.len() > prior_blob_len {
                    bf.set_len(prior_blob_len)?;
                }
                drop(of);
                drop(bf);
                // Append blob records first, then offsets (crash-safety
                // write order, §5.4). A NULL appends only the current
                // blob length, producing a zero-length span.
                let mut blob = std::io::BufWriter::with_capacity(
                    256 * 1024,
                    OpenOptions::new().append(true).open(&blob_path)?,
                );
                let mut off = OpenOptions::new().append(true).open(path)?;
                let mut cur = prior_blob_len;
                let mut off_buf: Vec<u8> = Vec::with_capacity(values.len().saturating_mul(8));
                for value in values {
                    if let Some(d) = value {
                        let record = d.to_var_blob();
                        blob.write_all(&record)?;
                        cur += record.len() as u64;
                    }
                    off_buf.extend_from_slice(&cur.to_le_bytes());
                }
                blob.flush()?;
                off.write_all(&off_buf)?;
                if sync {
                    blob.get_mut().sync_all()?;
                    off.sync_all()?;
                }
                return Ok(());
            }
            ColumnData::SymbolStr(values) => {
                // Text-var staging (issue #226): only declared
                // TEXT/VARCHAR columns reach here uninterned; they
                // stage as a tagged offsets+blob pair, mirroring
                // the numeric-var arm above.
                let blob_path = crate::types::var_blob_path(path);
                let prior_blob_len = if prior_rows == 0 {
                    0
                } else {
                    // Seek-read the single prior offset (round 2: the
                    // whole-file read cost O(segment) per chunk).
                    use std::io::{Read as _, Seek as _, SeekFrom};
                    let mut f = OpenOptions::new().read(true).open(path)?;
                    f.seek(SeekFrom::Start(prior_rows.saturating_mul(8)))?;
                    let mut buf = [0u8; 8];
                    f.read_exact(&mut buf).map_err(|_| {
                        Error::LogGap(format!(
                            "text-var staging offsets {} short for {prior_rows} prior rows",
                            path.display()
                        ))
                    })?;
                    u64::from_le_bytes(buf)
                };
                let of = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(path)?;
                of.set_len((prior_rows + 1).saturating_mul(8))?;
                let bf = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(&blob_path)?;
                if bf.metadata()?.len() > prior_blob_len {
                    bf.set_len(prior_blob_len)?;
                }
                drop(of);
                drop(bf);
                // Buffered staging writes (round 2, #226): round 1
                // issued one `write_all` syscall per record and per
                // offset (2M syscalls per 1M-row COPY, +72% measured).
                // Blob records stream through a BufWriter; offsets
                // accumulate in one byte buffer written once.
                let mut blob = std::io::BufWriter::with_capacity(
                    256 * 1024,
                    OpenOptions::new().append(true).open(&blob_path)?,
                );
                let mut off = OpenOptions::new().append(true).open(path)?;
                let mut cur = prior_blob_len;
                let mut record: Vec<u8> = Vec::new();
                let mut off_buf: Vec<u8> = Vec::with_capacity(values.len().saturating_mul(8));
                for value in values {
                    if value.is_some() {
                        record.clear();
                        crate::types::text_var_encode(value.as_deref(), &mut record);
                        blob.write_all(&record)?;
                        cur += record.len() as u64;
                    }
                    off_buf.extend_from_slice(&cur.to_le_bytes());
                }
                blob.flush()?;
                off.write_all(&off_buf)?;
                if sync {
                    blob.get_mut().sync_all()?;
                    off.sync_all()?;
                }
                return Ok(());
            }
            ColumnData::Uuid(v) => {
                for u in v {
                    bytes.extend_from_slice(u.as_bytes());
                }
            }
        }
        let mut f = OpenOptions::new().create(true).append(true).open(path)?;
        f.write_all(&bytes)?;
        if sync {
            f.sync_all()?;
        }
        Ok(())
    }

    pub(super) fn ensure_schema_file(&self, dir: &Path, handle: &TableHandle) -> Result<()> {
        let path = dir.join(".schema");
        if !path.exists() || crate::types::schema_file_is_empty(&path) {
            partition::create_dir_all_synced(dir)?;
            crate::types::write_schema_file_with_header(
                &path,
                handle.schema(),
                handle.table_id(),
                handle.schema_version(),
            )?;
        }
        Ok(())
    }

    fn truncate_mem_columns(state: &mut TxPartitionState, to: usize) {
        for col in state.mem_columns.iter_mut() {
            match col {
                ColumnData::Bool(v) => v.truncate(to),
                ColumnData::Short(v) => v.truncate(to),
                ColumnData::Int(v) => v.truncate(to),
                ColumnData::Long(v) => v.truncate(to),
                ColumnData::Real(v) => v.truncate(to),
                ColumnData::Float(v) => v.truncate(to),
                ColumnData::Symbol(v) => v.truncate(to),
                ColumnData::SymbolStr(v) => v.truncate(to),
                ColumnData::Timestamp(v) => v.truncate(to),
                ColumnData::Numeric8(v) => v.truncate(to),
                ColumnData::Numeric16(v) => v.truncate(to),
                ColumnData::NumericVar(v) => v.truncate(to),
                ColumnData::Uuid(v) => v.truncate(to),
            }
        }
    }

    fn land_mem_partition_chunk(
        state: &mut TxPartitionState,
        handle: &TableHandle,
        columns: &[ColumnData],
        prior_rows: u64,
    ) -> Result<()> {
        if state.mem_columns.is_empty() {
            state.mem_columns = handle
                .schema()
                .iter()
                .map(|def| match def.ty {
                    ColumnType::Bool => ColumnData::Bool(Vec::new()),
                    ColumnType::Short => ColumnData::Short(Vec::new()),
                    ColumnType::Int => ColumnData::Int(Vec::new()),
                    ColumnType::Long => ColumnData::Long(Vec::new()),
                    ColumnType::Real => ColumnData::Real(Vec::new()),
                    ColumnType::Float => ColumnData::Float(Vec::new()),
                    ColumnType::Symbol => ColumnData::SymbolStr(Vec::new()),
                    ColumnType::Timestamp => ColumnData::Timestamp(Vec::new()),
                    ColumnType::Numeric => match def.precision() {
                        Some(p) if p >= 19 => ColumnData::Numeric16(Vec::new()),
                        _ => ColumnData::Numeric8(Vec::new()),
                    },
                    ColumnType::Uuid => ColumnData::Uuid(Vec::new()),
                })
                .collect();
        }
        if state.mem_columns.len() != columns.len() {
            return Err(Error::CorruptLog(
                "TxChunk mem staging column count mismatch".into(),
            ));
        }
        // Redo-truncate to the acknowledged prior length: a prior
        // land that faulted before Phase C acknowledgement may have
        // extended these vectors; cutting back makes re-land exact.
        Self::truncate_mem_columns(state, prior_rows as usize);
        for (dst, src) in state.mem_columns.iter_mut().zip(columns.iter()) {
            match (dst, src) {
                (ColumnData::Bool(a), ColumnData::Bool(b)) => a.extend_from_slice(b),
                (ColumnData::Short(a), ColumnData::Short(b)) => a.extend_from_slice(b),
                (ColumnData::Int(a), ColumnData::Int(b)) => a.extend_from_slice(b),
                (ColumnData::Long(a), ColumnData::Long(b)) => a.extend_from_slice(b),
                (ColumnData::Real(a), ColumnData::Real(b)) => a.extend_from_slice(b),
                (ColumnData::Float(a), ColumnData::Float(b)) => a.extend_from_slice(b),
                (ColumnData::SymbolStr(a), ColumnData::SymbolStr(b)) => a.extend_from_slice(b),
                (ColumnData::Timestamp(a), ColumnData::Timestamp(b)) => a.extend_from_slice(b),
                (ColumnData::Numeric8(a), ColumnData::Numeric8(b)) => a.extend_from_slice(b),
                (ColumnData::Numeric16(a), ColumnData::Numeric16(b)) => a.extend_from_slice(b),
                (ColumnData::Uuid(a), ColumnData::Uuid(b)) => a.extend_from_slice(b),
                _ => {
                    return Err(Error::CorruptLog(
                        "TxChunk mem staging column type mismatch".into(),
                    ))
                }
            }
        }
        Ok(())
    }

    fn land_disk_partition_chunk(
        &self,
        handle: &TableHandle,
        txid: u64,
        date: Date,
        part: &TxPartitionChunk,
        prior_rows: u64,
    ) -> Result<()> {
        let part_root = self
            .tx_partition_root(handle.name(), date)?
            .ok_or_else(|| Error::Repl("tx landing on a disk table without a root".into()))?;
        match part.placement {
            TxPlacement::InPlace => {
                // Positional land beyond the watermark, reusing the
                // legacy Append overlap/verify machinery; the
                // publish target is deliberately dropped (invisible
                // until TX_COMMIT, §3.2).
                self.apply_append(handle.name(), date, part.start_row, &part.columns, u64::MAX)?;
                Ok(())
            }
            TxPlacement::NewPartition => {
                let staging = part_root.join(partition::copy_tmp_dir_name(txid));
                partition::create_dir_all_synced(&staging)?;
                self.ensure_schema_file(&part_root, handle)?;
                self.ensure_schema_file(&staging, handle)?;
                let typed = self.intern_typed_columns(&part.columns, handle.schema())?;
                for (idx, def) in handle.schema().iter().enumerate() {
                    let override_tmp;
                    let col: &ColumnData = match typed.get(idx).and_then(|o| o.as_ref()) {
                        Some(idxs) => {
                            override_tmp = ColumnData::Symbol(idxs.clone());
                            &override_tmp
                        }
                        None => &part.columns[idx],
                    };
                    Self::append_typed_file(
                        &staging.join(crate::types::column_file_name(&def.name)),
                        def.fixed_width().unwrap_or(0),
                        prior_rows,
                        col,
                        false,
                    )?;
                }
                Ok(())
            }
            TxPlacement::Segment => {
                // No `.schema` at land (issue #303): partition
                // metadata is written only at commit publish (see
                // the Segment branch of `apply_tx_commit_inner`).
                // A kill -9 mid-COPY then leaves a directory holding
                // only `.seg-*` staging — not a live partition
                // (discovery and verify-data key on `.schema`) — so
                // recovery discarding the staging strands nothing.
                // An existing partition's `.schema` is untouched.
                partition::create_dir_all_synced(&part_root)?;
                let typed = self.intern_typed_columns(&part.columns, handle.schema())?;
                for (idx, def) in handle.schema().iter().enumerate() {
                    // Hardlink hazard (#556): a start-0 publish hardlinks
                    // segment files into the live generation and unlinks
                    // the segment names only at publish completion. A
                    // WAL replay that re-lands chunks after a crash in
                    // that window must unlink (never redo-truncate) a
                    // still-linked segment name first — truncating it
                    // would truncate the live generation's inode.
                    if prior_rows == 0 {
                        let seg_path = part_root.join(partition::seg_file_name(
                            txid,
                            &crate::types::column_file_name(&def.name),
                        ));
                        Self::unlink_if_hardlinked(&seg_path);
                        let seg_blob = crate::types::var_blob_path(&seg_path);
                        Self::unlink_if_hardlinked(&seg_blob);
                    }
                    // Segment files are derived state: the WAL chunk
                    // records (durable) re-create them on replay, and
                    // the standalone journal COMMIT is written only
                    // after a once-at-commit fsync of every segment
                    // file. No per-chunk fsync needed.
                    let override_tmp;
                    let col: &ColumnData = match typed.get(idx).and_then(|o| o.as_ref()) {
                        Some(idxs) => {
                            override_tmp = ColumnData::Symbol(idxs.clone());
                            &override_tmp
                        }
                        None => &part.columns[idx],
                    };
                    Self::append_typed_file(
                        &part_root.join(partition::seg_file_name(
                            txid,
                            &crate::types::column_file_name(&def.name),
                        )),
                        def.fixed_width().unwrap_or(0),
                        prior_rows,
                        col,
                        false,
                    )?;
                }
                Ok(())
            }
        }
    }

    pub(crate) fn apply_tx_chunk(
        &self,
        txid: u64,
        chunk_seq: u64,
        partitions: &[TxPartitionChunk],
    ) -> Result<()> {
        if self.tx_outcome_peek(txid).is_some() {
            // Resolved tx: chunk re-apply (tiered-commit replay /
            // restart redo) skips the bytes (§5.2).
            return Ok(());
        }
        // Phase A: validate + plan under the registry lock. No bytes
        // land here; `prior_rows` snapshots are the redo-truncate
        // anchors for Phase B.
        let (handle, plan): (Arc<TableHandle>, ChunkPlan) = {
            let reg = self.tx_registry_lock();
            if !reg.txs.contains_key(&txid) {
                // #338: a chunk whose BEGIN is not in the replayed
                // set (begin pruned below the replay floor, or the
                // resolved-outcome cache evicted the discard record
                // during a long replay) must never fail-stop restart.
                // Abort/commit apply already tolerate unknown txs
                // (§5.2: abort deletes staging anywhere, commit
                // poison-skips); only this path used to LogGap. Skip
                // the bytes and record the outcome so later
                // chunks/commit/abort for this tx skip via the
                // outcome peek above — the whole tx is discarded,
                // exactly as a schema-changed discard at BEGIN.
                drop(reg);
                crate::log_line!(
                    "[esuyo] skipping TxChunk for unknown tx {txid} \
                     (chunk_seq={chunk_seq}): BEGIN not replayed; discarding tx"
                );
                self.tx_record_outcome(
                    txid,
                    TxOutcome::Failed(format!("TxChunk for unknown tx {txid} skipped at replay")),
                );
                return Ok(());
            }
            let tx = reg.txs.get(&txid).expect("checked above");
            if chunk_seq < tx.next_chunk_seq {
                return Ok(()); // duplicate: skip the bytes
            }
            if chunk_seq > tx.next_chunk_seq {
                return Err(Error::LogGap(format!(
                    "TxChunk gap for tx {txid}: chunk_seq={chunk_seq}, next expected {}",
                    tx.next_chunk_seq
                )));
            }
            let handle = self.lookup_table(&tx.table).map_err(|_| {
                Error::LogGap(format!(
                    "TxChunk for tx {txid} against unknown table {:?}",
                    tx.table
                ))
            })?;
            // Token discipline (§5.2): an InPlace placement for a date
            // whose token is held by a different open tx is corrupt.
            for part in partitions {
                if part.placement == TxPlacement::InPlace {
                    for other in reg.txs.values() {
                        if other.txid != txid && other.table == tx.table {
                            if let Some(st) = other.partitions.get(&part.date) {
                                if st.placement == TxPlacement::InPlace {
                                    return Err(Error::CorruptLog(format!(
                                        "TxChunk tx {txid} claims InPlace on {} already \
                                         token-held by open tx {}",
                                        part.date, other.txid
                                    )));
                                }
                            }
                        }
                    }
                }
                if let Some(st) = tx.partitions.get(&part.date) {
                    if st.placement != part.placement {
                        return Err(Error::CorruptLog(format!(
                            "TxChunk tx {txid} partition {} placement changed mid-tx",
                            part.date
                        )));
                    }
                }
            }
            let mut plan = Vec::with_capacity(partitions.len());
            for part in partitions {
                let rows = Self::validate_tx_columns(&handle, &part.columns)?;
                let prior = tx
                    .partitions
                    .get(&part.date)
                    .map(|st| st.rows_so_far)
                    .unwrap_or(0);
                // A restart can replay a chunk onto a partition that
                // was sealed afterwards. Its rows are there already;
                // a live chunk for a sealed partition is refused here
                // or at commit. That refusal is InPlace-only: segment
                // and new-partition chunks land staging bytes beside
                // (never into) the live generation, so they redo
                // safely onto a since-closed partition — the abort
                // deletes the staging, and the commit discards the
                // whole tx with a PartitionClosed outcome. Refusing
                // here instead wedged restart replay of an aborted
                // COPY whose date was closed+compressed after the
                // abort (the replay reaches the chunks before the
                // abort record, against final on-disk state).
                let mut landed = false;
                if !handle.is_in_memory()
                    && part.placement == TxPlacement::InPlace
                    && handle.is_closed(part.date)
                {
                    let end = part.start_row + prior + rows as u64;
                    landed = handle.row_count_for_date(part.date)? as u64 >= end;
                    if !landed {
                        return Err(Error::PartitionClosed(part.date));
                    }
                }
                plan.push((
                    part.date,
                    part.placement,
                    part.start_row,
                    prior,
                    rows as u64,
                    landed,
                ));
            }
            (handle, plan)
        };
        // N2: disk chunk landing writes per-partition files (segments /
        // new-partition staging / InPlace tails) directly. Guard every
        // touched date for the land phase so a concurrent MOVE cannot
        // switch the tier or delete the directory under these files.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(partitions.iter().map(|p| p.date))?
        };
        // Phase B: land bytes unlocked (disk) / under lock (mem
        // vectors live in the registry). Redo-safe: InPlace lands
        // positionally via apply_append overlap-verify; staging /
        // segment files are truncated to `prior_rows × width`
        // before appending; mem vectors truncate to `prior_rows`.
        if handle.is_in_memory() {
            let mut reg = self.tx_registry_lock();
            let tx = reg
                .txs
                .get_mut(&txid)
                .ok_or_else(|| Error::LogGap(format!("tx {txid} vanished mid-chunk-land")))?;
            for (part, &(date, _pl, _start, prior, _rows, _)) in partitions.iter().zip(plan.iter())
            {
                let st = tx
                    .partitions
                    .entry(date)
                    .or_insert_with(|| TxPartitionState {
                        placement: part.placement,
                        start_row: part.start_row,
                        rows_so_far: 0,
                        allocated_start: None,
                        mem_columns: Vec::new(),
                    });
                Self::land_mem_partition_chunk(st, &handle, &part.columns, prior)?;
            }
        } else {
            // Hold auto-seal on every in-place partition BEFORE any
            // bytes land: a later append to a newer partition (in
            // this chunk or a following record) would otherwise
            // auto-seal — permuting — a partition whose invisible
            // tail a later abort truncates positionally. Released
            // on abort/discard (after the truncate) and at commit.
            for (part, _) in partitions
                .iter()
                .zip(plan.iter())
                .filter(|(p, entry)| p.placement == TxPlacement::InPlace && !entry.5)
            {
                handle.set_auto_seal_hold(part.date, true);
            }
            for (part, &(_date, _pl, _start, prior, _rows, landed)) in
                partitions.iter().zip(plan.iter())
            {
                if !landed {
                    self.land_disk_partition_chunk(&handle, txid, part.date, part, prior)?;
                }
            }
        }
        // Fault point 1 sits between land and acknowledgement: a
        // crash here replays this chunk; Phase B redo-truncation /
        // overlap-verify makes the re-land exact.
        tx_fault_checkpoint(TX_FAULT_AFTER_CHUNK_LAND)?;
        // Phase C: acknowledge under the lock.
        {
            let mut reg = self.tx_registry_lock();
            let tx = reg
                .txs
                .get_mut(&txid)
                .ok_or_else(|| Error::LogGap(format!("tx {txid} vanished mid-chunk-land")))?;
            // A concurrent abort during the unlocked disk land is a
            // gap; a duplicate acknowledgement (redo after fault)
            // re-checks sequence here.
            if chunk_seq < tx.next_chunk_seq {
                return Ok(());
            }
            if chunk_seq > tx.next_chunk_seq {
                return Err(Error::LogGap(format!(
                    "TxChunk tx {txid} acknowledgement gap: chunk_seq={chunk_seq}, next {}",
                    tx.next_chunk_seq
                )));
            }
            for &(date, placement, start_row, _prior, rows, _) in plan.iter() {
                let st = tx
                    .partitions
                    .entry(date)
                    .or_insert_with(|| TxPartitionState {
                        placement,
                        start_row,
                        rows_so_far: 0,
                        allocated_start: None,
                        mem_columns: Vec::new(),
                    });
                st.rows_so_far += rows;
            }
            tx.next_chunk_seq += 1;
        }
        // Refresh blocked watermark + auto-seal deferral now that
        // this chunk's placements are registered.
        self.tx_rebuild_blocked();
        Ok(())
    }

    /// Standalone (journal-mode) chunk landing: same path as
    /// replicated apply minus the WAL record.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_land_local_chunk(
        &self,
        txid: u64,
        chunk_seq: u64,
        partitions: &[TxPartitionChunk],
    ) -> Result<()> {
        self.apply_tx_chunk(txid, chunk_seq, partitions)
    }
}
