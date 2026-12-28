use super::*;

/// Reject a COPY column list that names a generated column
/// (PostgreSQL `42P10`: "column g is a generated column"). Omitted
/// generated columns are filled by the builder's generated pass.
pub(crate) fn reject_generated_copy_targets(
    handle: &TableHandle,
    schema: &[ColumnDef],
    target_indexes: &[usize],
) -> Result<()> {
    let state = handle.enforcement();
    if state.generated.is_empty() {
        return Ok(());
    }
    for &idx in target_indexes {
        let def = &schema[idx];
        if state.generated.iter().any(|(id, _)| *id == def.id) {
            return Err(Error::InvalidColumnReference(format!(
                "column {} is a generated column",
                def.name
            )));
        }
    }
    Ok(())
}

/// Which commit-marker transport a COPY transaction uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyTxMode {
    Standalone,
    Manual,
    Raft,
}

/// Synchronous mode + role gate for a new COPY transaction (design
/// §3.4: fail before `CopyInResponse`, not at the first chunk).
pub(crate) fn copy_tx_mode(engine: &crate::Engine) -> Result<CopyTxMode> {
    if engine.is_read_only() {
        return Err(Error::ReadOnlyReplica(
            "writes rejected: engine opened read-only".into(),
        ));
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            rt.ensure_leader_for_write()?;
            return Ok(CopyTxMode::Raft);
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        Ok(CopyTxMode::Manual)
    } else {
        Ok(CopyTxMode::Standalone)
    }
}

pub(super) struct CopyTxTrack {
    pub(super) placement: TxPlacement,
    pub(super) start_row: u64,
    pub(super) rows: u64,
}

/// Standalone COPY live-row retention (server feature only). Rows are
/// decoded and held only while a subscriber is attached from the
/// COPY's first chunk; see `land_subchunk_standalone` for the state
/// machine. `gap` = a subscriber attached (or re-attached) after some
/// chunks were not retained; `overflow` = a retention cap was hit.
/// Either publishes a marker tick at commit (never a partial feed)
/// while the COPY itself succeeds unchanged.
#[cfg(feature = "server")]
#[derive(Default)]
pub(super) struct LiveCopyRetention {
    pub(super) rows: Option<Vec<crate::sql::subscription::TickRow>>,
    pub(super) bytes: usize,
    pub(super) overflow: bool,
    pub(super) gap: bool,
}

/// Frontend state for one atomic COPY transaction. Owned by
/// `CopyInState`; every method runs on the COPY feed thread except
/// `abort_on_drop`'s detached replicated abort.
pub(crate) struct CopyTxState {
    pub(super) txid: u64,
    pub(super) mode: CopyTxMode,
    pub(super) table: String,
    /// The table's schema version captured when this frontend was
    /// created. Every record this transaction writes (journal
    /// BEGIN/COMMIT, `TxBegin`/`TxCommit`) carries it, and apply
    /// compares it against the handle's then-current version: a
    /// mismatch means the table was ALTERed between BEGIN and
    /// COMMIT, so the transaction discards with `SchemaChanged`
    /// (40001) instead of publishing rows shaped for another
    /// schema. Capturing the handle's real version (instead of
    /// assuming 1) is what lets a COPY — or an explicit block whose
    /// own session ALTERed the table before staging — commit rows
    /// against an ALTERed table (review D1).
    pub(super) schema_version: u64,
    pub(super) chunk_seq: u64,
    pub(super) begun: bool,
    pub(super) resolved: bool,
    pub(super) journal: Option<CopyJournal>,
    pub(super) tracks: BTreeMap<Date, CopyTxTrack>,
    pub(super) landed_rows: u64,
    /// UNIQUE index definitions captured at `new` (COPY into a
    /// unique-indexed table is enforced here, since TxChunk apply
    /// bypasses `append_partitioned`): `unique_seen[i]` holds the
    /// order-encoded keys landed so far for `unique_defs[i]` (one
    /// hash insert per landed key, no per-chunk sort), so duplicates
    /// within the transaction fail at `land` and duplicates against
    /// committed data fail at commit after one sort of the set.
    pub(super) unique_defs: Vec<super::super::indexes::IndexDef>,
    pub(super) unique_seen: Vec<std::collections::HashSet<Vec<u8>>>,
    /// Per-COPY query-memory limit captured at `new` (the COPY data
    /// path runs with no statement guard installed across its
    /// spawn_blocking chunks, so the limit is resolved by the wire
    /// layer / `explicit_tx` and carried here; `0` = disabled).
    pub(super) unique_limit: u64,
    /// Cumulative estimated bytes retained by `unique_seen` across
    /// all `land` calls, charged against `unique_limit` as keys
    /// land (MED-1) so an oversized UNIQUE COPY fails with 53200
    /// while streaming instead of growing without bound.
    pub(super) unique_bytes: u64,
    /// Standalone-mode live-row retention for the commit tick (no WAL
    /// to re-read rows from). Unused in WAL modes.
    #[cfg(feature = "server")]
    pub(super) live_retention: LiveCopyRetention,
}

/// Exact encoded size of one value in a `TX_CHUNK` column block
/// (mirrors `record::encode_columns`).
fn copy_row_bytes(columns: &[ColumnData], row: usize) -> usize {
    let mut total = 0usize;
    for col in columns {
        total += match col {
            ColumnData::Bool(_) => 1,
            ColumnData::Short(_) => 2,
            ColumnData::Long(_)
            | ColumnData::Float(_)
            | ColumnData::Timestamp(_)
            | ColumnData::Numeric8(_) => 8,
            ColumnData::Numeric16(_) => 16,
            // WAL tag (1) + blob length (4) + var-blob bytes; 0 means
            // NULL (a real record is at least one byte).
            ColumnData::NumericVar(v) => {
                5 + v
                    .get(row)
                    .and_then(|d| d.as_ref())
                    .map_or(0, |d| d.to_var_blob().len())
            }
            ColumnData::Int(_) | ColumnData::Real(_) | ColumnData::Symbol(_) => 4,
            ColumnData::SymbolStr(v) => match v.get(row) {
                Some(Some(s)) => 5 + s.len(),
                _ => 1,
            },
            ColumnData::Uuid(_) => 16,
        };
    }
    total
}

struct CopyLandWork {
    pub(super) date: Date,
    pub(super) columns: Vec<ColumnData>,
    pub(super) offset: usize,
    pub(super) rows: usize,
}

/// Fault-inject barrier for the concurrent-COPY UNIQUE race
/// regression test (review HIGH-1): when armed, the FIRST COPY
/// commit to reach [`copy_commit_pause_checkpoint`] blocks until
/// released, letting the test land a competing writer in the exact
/// window between commits deterministically. Test-only; compiled
/// out of production builds.
#[cfg(any(test, feature = "fault-inject"))]
static COPY_COMMIT_PAUSE_STATE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static COPY_COMMIT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// Tx that the armed pause applies to (`0` = any committer, the
/// legacy global behaviour). Scoping the one-shot pause to the
/// intended transaction keeps an unrelated COPY commit running
/// concurrently in the same test binary (the full lib suite runs
/// tests on multiple threads) from consuming the pause and
/// parking its own thread instead of the intended committer —
/// that steal made the deterministic race test nondeterministic
/// under suite load.
#[cfg(any(test, feature = "fault-inject"))]
static COPY_COMMIT_PAUSE_TXID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test-only surface; unused in fault-inject lib builds
pub(crate) fn fault_copy_commit_pause_arm() {
    fault_copy_commit_pause_arm_for_txid(0);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test-only surface; unused in fault-inject lib builds
pub(crate) fn fault_copy_commit_pause_arm_for_txid(txid: u64) {
    COPY_COMMIT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    COPY_COMMIT_PAUSE_TXID.store(txid, std::sync::atomic::Ordering::SeqCst);
    COPY_COMMIT_PAUSE_STATE.store(1, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test-only surface; unused in fault-inject lib builds
pub(crate) fn fault_copy_commit_pause_wait_reached(timeout: std::time::Duration) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if COPY_COMMIT_PAUSE_STATE.load(std::sync::atomic::Ordering::SeqCst) == 2 {
            return true;
        }
        std::thread::yield_now();
    }
    false
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test-only surface; unused in fault-inject lib builds
pub(crate) fn fault_copy_commit_pause_release() {
    COPY_COMMIT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn copy_commit_pause_checkpoint(txid: u64) {
    use std::sync::atomic::Ordering;
    let armed_txid = COPY_COMMIT_PAUSE_TXID.load(Ordering::SeqCst);
    if (armed_txid == 0 || armed_txid == txid)
        && COPY_COMMIT_PAUSE_STATE
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    {
        let start = std::time::Instant::now();
        while !COPY_COMMIT_PAUSE_RELEASE.load(Ordering::SeqCst) {
            if start.elapsed() > std::time::Duration::from_secs(120) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        COPY_COMMIT_PAUSE_STATE.store(0, Ordering::SeqCst);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn copy_commit_pause_checkpoint(_txid: u64) {}

impl CopyTxState {
    /// `memory_limit`: the resolved per-statement query-memory
    /// limit for this COPY when the caller runs outside a statement
    /// guard (pgwire COPY, where the handler resolves the session
    /// limit and passes it in); `None` captures the installing
    /// guard's limit, else the engine default (explicit-tx commit
    /// land, library callers).
    pub(crate) fn new(
        engine: &crate::Engine,
        handle: &TableHandle,
        memory_limit: Option<u64>,
    ) -> Result<Self> {
        engine.check_writes_allowed()?;
        // COPY lands through TxChunk apply, which bypasses the
        // `append_partitioned` key-enforcement seam; refuse loudly
        // instead of silently admitting duplicate keys.
        if handle.is_keyed() {
            return Err(Error::Unsupported(format!(
                "COPY into keyed table {:?} is not supported (PRIMARY KEY enforcement does not cover COPY); use INSERT ... ON CONFLICT",
                handle.name()
            )));
        }
        let unique_defs: Vec<super::super::indexes::IndexDef> = engine
            .indexes_for_table(handle.name())
            .iter()
            .filter(|i| i.def.unique)
            .map(|i| i.def.clone())
            .collect();
        let unique_seen: Vec<std::collections::HashSet<Vec<u8>>> =
            vec![std::collections::HashSet::new(); unique_defs.len()];
        let unique_limit = match memory_limit {
            Some(l) => l,
            None => crate::sql::mem_budget::current_limit().unwrap_or_else(|| {
                crate::sql::mem_budget::effective_limit(engine.options.query_memory_limit_bytes)
            }),
        };
        let state = CopyTxState {
            txid: crate::Engine::new_tx_id(),
            mode: copy_tx_mode(engine)?,
            table: handle.name().to_string(),
            schema_version: handle.schema_version(),
            chunk_seq: 0,
            begun: false,
            resolved: false,
            journal: None,
            tracks: BTreeMap::new(),
            landed_rows: 0,
            unique_defs,
            unique_seen,
            unique_limit,
            unique_bytes: 0,
            #[cfg(feature = "server")]
            live_retention: LiveCopyRetention::default(),
        };
        // Live-frontend registration: the Raft orphan abort skips
        // txids with a live frontend on this node (removed on
        // resolve/drop).
        engine.tx_frontend_register(state.txid);
        Ok(state)
    }

    pub(crate) fn landed_rows(&self) -> u64 {
        self.landed_rows
    }

    pub(crate) fn is_resolved(&self) -> bool {
        self.resolved
    }

    /// Propose/create the transaction's BEGIN marker once, lazily at
    /// the first landed chunk (the synchronous leader check already
    /// ran in `new`). `begun` is set up front: a failed proposal may
    /// still have logged, and aborting an unknown txid is a safe
    /// no-op, so `abort` stays correct on every error path.
    fn ensure_begun(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if self.begun {
            return Ok(());
        }
        self.begun = true;
        match self.mode {
            CopyTxMode::Standalone => {
                if !handle.is_in_memory() {
                    if let Some(root) = engine.root() {
                        self.journal = Some(CopyJournal::create(
                            root,
                            self.txid,
                            &self.table,
                            self.schema_version,
                        )?);
                    }
                }
                engine.tx_begin_local(self.txid, &self.table, self.schema_version)
            }
            CopyTxMode::Manual => {
                let state = engine
                    .replication()
                    .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
                let _lock = lock_repl_write_cancellable(engine, cancel)?;
                check_token(cancel)?;
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxBegin {
                    txid: self.txid,
                    table: self.table.clone(),
                    schema_version: self.schema_version,
                    purpose: TxPurpose::Copy,
                }])?;
                engine.wait_ack_mode(rec.seq)
            }
            CopyTxMode::Raft => {
                #[cfg(feature = "server")]
                {
                    let state = engine
                        .replication()
                        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                    let rt = engine
                        .raft_runtime()
                        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
                    raft_propose_one(
                        &rt,
                        &state,
                        vec![RecordKind::TxBegin {
                            txid: self.txid,
                            table: self.table.clone(),
                            schema_version: self.schema_version,
                            purpose: TxPurpose::Copy,
                        }],
                    )?;
                    Ok(())
                }
                #[cfg(not(feature = "server"))]
                {
                    let _ = (engine, handle, cancel);
                    Err(Error::Repl("raft mode unavailable".into()))
                }
            }
        }
    }

    /// Logged auto-seal preflight for one landed flush (design
    /// §8.4.3 rule 2): a COPY rolling the date seals PRE-EXISTING
    /// older partitions before `TxBegin`, exactly like
    /// `append_partitioned`. Dates this transaction is itself
    /// landing (this flush plus everything tracked so far) are
    /// excluded — their partition dirs may hold only segment files
    /// at this point; they seal in the post-commit round once their
    /// rows are live. Standalone COPYs keep the local Table-level
    /// auto-seal at merge time.
    fn copy_auto_seal_preflight(
        &self,
        engine: &crate::Engine,
        handle: &TableHandle,
        partitions: &[(Date, Vec<ColumnData>)],
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if handle.cluster_by().is_none() {
            return Ok(());
        }
        let batch_dates: Vec<Date> = partitions.iter().map(|(d, _)| *d).collect();
        let mut exclude = batch_dates.clone();
        exclude.extend(self.tracks.keys().copied());
        match self.mode {
            CopyTxMode::Standalone => Ok(()),
            CopyTxMode::Manual => {
                repl_auto_seal_preflight(engine, handle, &batch_dates, &exclude, cancel)
            }
            CopyTxMode::Raft => {
                #[cfg(feature = "server")]
                {
                    raft_auto_seal_preflight(engine, handle, &batch_dates, &exclude, cancel)
                }
                #[cfg(not(feature = "server"))]
                {
                    let _ = (engine, handle, &batch_dates, &exclude, cancel);
                    Err(Error::Repl("raft mode unavailable".into()))
                }
            }
        }
    }

    /// Land one builder flush invisibly, splitting into `TX_CHUNK`
    /// payloads within `TX_CHUNK_MAX_PAYLOAD`. Returns rows landed.
    pub(crate) fn land(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        partitions: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let total: usize = partitions
            .iter()
            .map(|(_, cols)| cols.first().map_or(0, ColumnData::len))
            .sum();
        if total == 0 {
            return Ok(0);
        }
        // UNIQUE accumulation (before the transaction begins, so a
        // failure leaves no BEGIN behind): duplicates within the
        // landed rows fail here; duplicates against committed
        // data fail at commit (`check_unique_vs_existing`). One
        // ordered encoding per key and one hash insert, no per-chunk
        // sort or merge.
        if !self.unique_defs.is_empty() {
            let schema = handle.schema();
            let symbols = engine.symbol_snapshot();
            for (_, columns) in &partitions {
                for (di, def) in self.unique_defs.iter().enumerate() {
                    let Some(idxs) = def.column_indexes(schema) else {
                        continue;
                    };
                    let keys = super::super::indexes::ordered_keys_of_columns(
                        schema, columns, &idxs, &symbols,
                    )?;
                    if keys.is_empty() {
                        continue;
                    }
                    // Charge the retained key set incrementally
                    // (MED-1): projected accumulated bytes (key
                    // bytes + per-key ownership overhead) against
                    // this COPY's captured limit, with the same
                    // 53200 error shape as `mem_budget::charge`.
                    // The charge also lands on an installed
                    // statement guard/total budget when one exists
                    // (explicit-tx commit land).
                    let added: u64 = keys
                        .iter()
                        .map(|k| k.len() as u64 + super::super::indexes::UNIQUE_KEY_OVERHEAD_BYTES)
                        .sum();
                    let projected = self.unique_bytes.saturating_add(added);
                    if self.unique_limit > 0 && projected > self.unique_limit {
                        return Err(Error::ResultTooLarge(format!(
                            "query requires at least {projected} bytes of memory, exceeding \
                             the per-query limit of {} bytes",
                            self.unique_limit
                        )));
                    }
                    crate::sql::mem_budget::charge(added)?;
                    self.unique_bytes = projected;
                    let seen = &mut self.unique_seen[di];
                    seen.reserve(keys.len());
                    for key in keys {
                        if !seen.insert(key) {
                            return Err(super::super::indexes::unique_violation_index(def));
                        }
                    }
                }
            }
        }
        // Early validation exactly as `append_partitioned` does
        // today (authoritative re-checks run at commit apply).
        for (date, _) in &partitions {
            if handle.is_closed(*date) {
                return Err(Error::PartitionClosed(*date));
            }
        }
        for (_, columns) in &partitions {
            for col in columns {
                if let ColumnData::SymbolStr(values) = col {
                    if let Some(bad) = values.iter().flatten().find(|s| s.contains('\0')) {
                        return Err(Error::InvalidSymbol(bad.clone()));
                    }
                }
            }
        }
        // NOT NULL / CHECK: fail the whole COPY before any chunk is
        // landed (constraint-free tables pay one empty-state check).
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
        // Seal pre-existing older partitions this flush's date roll
        // triggers, before the transaction begins (same order as an
        // INSERT's preflight-before-Append).
        self.copy_auto_seal_preflight(engine, handle, &partitions, cancel)?;
        self.ensure_begun(engine, handle, cancel)?;
        let mut queue: std::collections::VecDeque<CopyLandWork> = partitions
            .into_iter()
            .filter_map(|(date, columns)| {
                let rows = columns.first().map_or(0, ColumnData::len);
                (rows > 0).then_some(CopyLandWork {
                    date,
                    columns,
                    offset: 0,
                    rows,
                })
            })
            .collect();
        let mut landed_this: u64 = 0;
        while !queue.is_empty() {
            // Greedy pack: exact encoded sizes (20 B chunk header;
            // per partition 23 B + 8 B column-block header + 1 B
            // per column tag + value bytes).
            let mut slices: Vec<(Date, Vec<ColumnData>)> = Vec::new();
            let mut est: usize = 20;
            while let Some(mut item) = queue.pop_front() {
                let remaining = item.rows - item.offset;
                if remaining == 0 {
                    continue;
                }
                let overhead = 23 + 8 + item.columns.len();
                if !slices.is_empty() && est.saturating_add(overhead) >= TX_CHUNK_MAX_PAYLOAD {
                    queue.push_front(item);
                    break;
                }
                let budget = TX_CHUNK_MAX_PAYLOAD
                    .saturating_sub(est)
                    .saturating_sub(overhead);
                let mut take = 0usize;
                let mut acc = 0usize;
                while take < remaining {
                    let c = copy_row_bytes(&item.columns, item.offset + take);
                    if take > 0 && acc.saturating_add(c) > budget {
                        break;
                    }
                    acc += c;
                    take += 1;
                }
                // Fast path: a whole-item slice moves the columns
                // instead of cloning every value (symbol strings
                // included) — the common case for one builder flush.
                let sliced = if item.offset == 0 && take == remaining {
                    std::mem::take(&mut item.columns)
                } else {
                    slice_columns_range(&item.columns, item.offset, item.offset + take)
                };
                slices.push((item.date, sliced));
                est += overhead + acc;
                item.offset += take;
                if item.offset < item.rows {
                    queue.push_front(item);
                    break;
                }
            }
            if slices.is_empty() {
                return Err(Error::Repl(
                    "COPY land produced an empty chunk (internal)".into(),
                ));
            }
            check_token(cancel)?;
            landed_this += self.land_subchunk(engine, handle, slices, cancel)?;
        }
        Ok(landed_this)
    }

    fn land_subchunk(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        match self.mode {
            CopyTxMode::Standalone => self.land_subchunk_standalone(engine, handle, slices, cancel),
            CopyTxMode::Manual => self.land_subchunk_manual(engine, handle, slices, cancel),
            CopyTxMode::Raft => self.land_subchunk_raft(engine, handle, slices, cancel),
        }
    }

    fn slice_rows(slices: &[(Date, Vec<ColumnData>)]) -> Vec<(Date, u64)> {
        slices
            .iter()
            .map(|(d, cols)| (*d, cols.first().map_or(0, ColumnData::len) as u64))
            .collect()
    }

    fn apply_landed(&mut self, slice_rows: &[(Date, u64)]) {
        let total: u64 = slice_rows.iter().map(|(_, n)| *n).sum();
        for (date, n) in slice_rows {
            if let Some(track) = self.tracks.get_mut(date) {
                track.rows += n;
            }
        }
        self.landed_rows += total;
        self.chunk_seq += 1;
    }

    fn land_subchunk_standalone(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let slice_rows = Self::slice_rows(&slices);
        // Retain decoded rows for the live-only subscription tick at
        // commit: standalone mode has no WAL for a producer to re-read.
        // Retention is subscriber-gated per chunk and all-or-nothing:
        // * no subscriber now -> decode nothing, retain nothing (any
        //   previously retained rows are dropped, costing no memory
        //   while nobody listens);
        // * subscriber present but earlier chunks were skipped ->
        //   `gap` (commit publishes a marker, never a partial feed);
        // * subscriber present from the first chunk -> retain, until
        //   a retention cap trips (`overflow`, also a marker).
        #[cfg(feature = "server")]
        {
            use crate::sql::subscription::{LIVE_COPY_MAX_BYTES, LIVE_COPY_MAX_ROWS};
            let st = &mut self.live_retention;
            if !st.overflow && !st.gap {
                if handle.has_live_subscribers() {
                    if st.rows.is_none() && self.landed_rows > 0 {
                        st.gap = true;
                    } else {
                        let base = st.rows.as_ref().map_or(0, Vec::len);
                        let mut fresh: Vec<crate::sql::subscription::TickRow> = Vec::new();
                        let mut fresh_bytes = 0usize;
                        for (_, columns) in &slices {
                            for values in crate::sql::subscription::columns_to_rows_defs(
                                columns,
                                Some(handle.schema()),
                            ) {
                                fresh_bytes += tick_row_estimate(&values);
                                fresh.push(crate::sql::subscription::TickRow {
                                    ordinal: (base + fresh.len()) as u64,
                                    values,
                                });
                            }
                        }
                        if base as u64 + fresh.len() as u64 > LIVE_COPY_MAX_ROWS
                            || st.bytes + fresh_bytes > LIVE_COPY_MAX_BYTES
                        {
                            st.overflow = true;
                            st.rows = None;
                            st.bytes = 0;
                        } else {
                            st.bytes += fresh_bytes;
                            st.rows.get_or_insert_with(Vec::new).extend(fresh);
                        }
                    }
                } else {
                    // Nobody listening: retain nothing from here on.
                    st.rows = None;
                    st.bytes = 0;
                }
            }
        }
        // N2: landing segments / in-place staging is a direct partition
        // write. Hold tier write guards for every touched date across
        // the chunk land + the immediate segment fdatasync so a MOVE
        // cannot switch the tier or delete files underneath them.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            engine.tier_write_guards(slices.iter().map(|(d, _)| *d))?
        };
        let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
        for (date, columns) in slices {
            // Segment-only on disk (owner decision): the chunk
            // lands in `.seg-<txid>--*` files; live files and
            // INSERTs are untouched while streaming. Mem tables
            // keep the substrate's in-memory staging.
            use std::collections::btree_map::Entry;
            if let Entry::Vacant(entry) = self.tracks.entry(date) {
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                entry.insert(CopyTxTrack {
                    placement,
                    start_row,
                    rows: 0,
                });
                // Journal Touch (with fsync) before the first chunk
                // lands on a newly touched partition.
                if let Some(journal) = &mut self.journal {
                    journal.touch(date, placement, start_row)?;
                }
            }
            let track = self.tracks.get(&date).expect("track just inserted");
            parts.push(TxPartitionChunk {
                date,
                placement: track.placement,
                start_row: track.start_row + track.rows,
                columns,
            });
        }
        check_token(cancel)?;
        engine.tx_land_local_chunk(self.txid, self.chunk_seq, &parts)?;
        // Fdatasync the just-landed segment files NOW, while
        // streaming holds no lock INSERTs wait on: the commit-time
        // fsync then finds clean pages instead of flushing the
        // whole COPY under the commit lock (commit-pause budget,
        // design §10). Still outside any lock — INSERT latency is
        // unaffected; throughput pays one fdatasync per chunk.
        if !handle.is_in_memory() {
            if let Some(root) = engine.root() {
                // #382 round 10: every (partition, column) segment file
                // is independent, so their fdatasyncs run side by side
                // instead of paying one journal-commit wait per file.
                let mut files: Vec<std::path::PathBuf> = Vec::new();
                for part in &parts {
                    if part.placement != TxPlacement::Segment {
                        continue;
                    }
                    // M10: the partition may be tiered; resolve the
                    // live tier-aware partition root for the fsync.
                    let date_root = match handle.tier_registry() {
                        Some(tiers) => tiers.date_root(part.date),
                        None => crate::tiering::date_root_on_disk(root, part.date),
                    }?;
                    let part_root = date_root.join(&self.table);
                    for def in handle.schema() {
                        files.push(
                            part_root.join(crate::partition::seg_file_name(self.txid, &def.name)),
                        );
                    }
                }
                crate::partition::fan_out(
                    crate::partition::PARTITION_WIDTH,
                    files,
                    |path: std::path::PathBuf| {
                        let file = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&path)
                            .map_err(|e| crate::error::io_path(e, &path))?;
                        #[cfg(any(test, feature = "fault-inject"))]
                        crate::partition::slow_fsync_hook();
                        file.sync_data()
                            .map_err(|e| crate::error::io_path(e, &path))
                    },
                )?;
            }
        }
        self.apply_landed(&slice_rows);
        Ok(slice_rows.iter().map(|(_, n)| *n).sum())
    }

    fn land_subchunk_manual(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let slice_rows = Self::slice_rows(&slices);
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_token(cancel)?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
        for (date, columns) in slices {
            // Segment-only on disk: no claim and no positional
            // reservation while streaming (the start allocates
            // at commit apply, deterministically under the repl
            // write lock). Mem tables keep in-memory staging.
            use std::collections::btree_map::Entry;
            if let Entry::Vacant(entry) = self.tracks.entry(date) {
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                entry.insert(CopyTxTrack {
                    placement,
                    start_row,
                    rows: 0,
                });
            }
            let track = self.tracks.get(&date).expect("track just inserted");
            parts.push(TxPartitionChunk {
                date,
                placement: track.placement,
                start_row: track.start_row + track.rows,
                columns,
            });
        }
        let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxChunk {
            txid: self.txid,
            chunk_seq: self.chunk_seq,
            partitions: parts,
        }])?;
        engine.wait_ack_mode(rec.seq)?;
        self.apply_landed(&slice_rows);
        Ok(slice_rows.iter().map(|(_, n)| *n).sum())
    }

    fn land_subchunk_raft(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        #[cfg(feature = "server")]
        {
            let slice_rows = Self::slice_rows(&slices);
            let state = engine
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            let rt = engine
                .raft_runtime()
                .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
            rt.ensure_leader_for_write()?;
            // Segment-only on disk: no token claim and no
            // positional reservation while streaming — INSERTs
            // reserve freely against live files this chunk never
            // touches, and the Segment start allocates at commit
            // apply. Mem tables keep in-memory staging.
            for (date, _) in &slices {
                if self.tracks.contains_key(date) {
                    continue;
                }
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(*date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                self.tracks.insert(
                    *date,
                    CopyTxTrack {
                        placement,
                        start_row,
                        rows: 0,
                    },
                );
            }
            let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
            for (date, columns) in slices {
                let track = self.tracks.get(&date).expect("track just inserted");
                parts.push(TxPartitionChunk {
                    date,
                    placement: track.placement,
                    start_row: track.start_row + track.rows,
                    columns,
                });
            }
            // Enqueue under the submit lock so the chunk cannot slip
            // into the log after a concurrent commit barrier has
            // begun (the barrier holds the same lock): log order
            // stays chunk-before-commit for this transaction. No
            // reservation is taken, so there is nothing to complete.
            let rx = {
                let _submit = rt.lock_pipeline_submit();
                check_token(cancel)?;
                rt.ensure_leader_for_write()?;
                rt.pipeline_submit(vec![RecordKind::TxChunk {
                    txid: self.txid,
                    chunk_seq: self.chunk_seq,
                    partitions: parts,
                }])?
            };
            let log_idx = rt.await_pipeline_reply(rx)?;
            if !state.wait_for_seq(log_idx + 1, std::time::Duration::from_secs(65)) {
                return Err(Error::OutcomeUnknown(format!(
                    "raft entry {log_idx} committed but not yet applied on this leader; \
                     COPY outcome unknown — re-read the row count before retrying"
                )));
            }
            self.apply_landed(&slice_rows);
            Ok(slice_rows.iter().map(|(_, n)| *n).sum())
        }
        #[cfg(not(feature = "server"))]
        {
            let _ = (engine, handle, slices, cancel);
            Err(Error::Repl("raft mode unavailable".into()))
        }
    }

    /// Build the commit record. For disk `Segment` placements the
    /// allocated live start is recorded here, while the mode's commit
    /// serialization is held (manual `repl_write_lock`; Raft write
    /// gate + pipeline barrier), so `visible` cannot move between this
    /// and apply. Carrying the start in the WAL record is what makes
    /// a replay after restart idempotent: the registry and the
    /// `.seg-*--start` meta are garbage-collected before replay, so
    /// without it apply would re-allocate at the *current* visible
    /// count and merge the rows a second time (duplicate rows, then
    /// a divergent-overlap fail-stop on a sealed partition).
    pub(super) fn commit_parts(&self, handle: &TableHandle) -> Result<Vec<TxPartitionCommit>> {
        self.tracks
            .iter()
            .map(|(date, track)| {
                let start_row = if !handle.is_in_memory() && track.placement == TxPlacement::Segment
                {
                    handle.row_count_for_date(*date)? as u64
                } else {
                    track.start_row
                };
                Ok(TxPartitionCommit {
                    date: *date,
                    placement: track.placement,
                    start_row,
                    row_count: track.rows,
                })
            })
            .collect()
    }

    /// Fsync every landed segment file (and its partition dir) at
    /// commit (standalone journal mode only — the WAL modes skip
    /// this; see `commit_manual`). Runs BEFORE any commit lock/gate
    /// is taken so the INSERT pause stays down to the merge+publish
    /// window itself; per-chunk fdatasyncs during streaming mean
    /// this pass finds clean pages. In standalone mode the journal
    /// COMMIT written right after is the marker that makes these
    /// bytes the recovery source of truth.
    pub(super) fn fsync_segment_files(
        &self,
        engine: &crate::Engine,
        handle: &TableHandle,
    ) -> Result<()> {
        if handle.is_in_memory() {
            return Ok(());
        }
        let Some(root) = engine.root() else {
            return Ok(());
        };
        // #382 round 10: segment files and partition dirs are
        // independent; sync them side by side instead of one
        // journal-commit wait per file (the F5 ordering against the
        // journal COMMIT below is unchanged: all of this completes
        // before it is written).
        let mut files: Vec<std::path::PathBuf> = Vec::new();
        let mut dirs: Vec<std::path::PathBuf> = Vec::new();
        for (date, track) in &self.tracks {
            if track.placement != TxPlacement::Segment {
                continue;
            }
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(*date),
                None => crate::tiering::date_root_on_disk(root, *date),
            }?;
            let part_root = date_root.join(&self.table);
            for def in handle.schema() {
                files.push(part_root.join(crate::partition::seg_file_name(self.txid, &def.name)));
            }
            dirs.push(part_root);
        }
        crate::partition::fan_out(
            crate::partition::PARTITION_WIDTH,
            files,
            |path: std::path::PathBuf| {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(|e| crate::error::io_path(e, &path))?;
                #[cfg(any(test, feature = "fault-inject"))]
                crate::partition::slow_fsync_hook();
                file.sync_all().map_err(|e| crate::error::io_path(e, &path))
            },
        )?;
        // F5: strict — segment entries must be durable before
        // the journal COMMIT that makes them the redo source.
        crate::partition::fan_out(
            crate::partition::PARTITION_WIDTH,
            dirs,
            |dir: std::path::PathBuf| crate::partition::sync_dir(&dir),
        )?;
        Ok(())
    }

    pub(super) fn map_outcome(outcome: Option<TxOutcome>) -> Result<()> {
        match outcome {
            Some(TxOutcome::Committed) => Ok(()),
            Some(TxOutcome::SchemaChanged(msg)) => Err(Error::SchemaChanged(msg)),
            Some(TxOutcome::PartitionClosed(date)) => Err(Error::PartitionClosed(date)),
            Some(TxOutcome::Failed(msg)) => {
                Err(Error::Repl(format!("COPY transaction discarded: {msg}")))
            }
            Some(TxOutcome::Aborted) => Err(Error::Repl("COPY transaction aborted".into())),
            None => Err(Error::OutcomeUnknown(
                "COPY commit applied but no outcome was recorded; outcome unknown \
                 — re-read the row count before retrying"
                    .into(),
            )),
        }
    }

    /// Publish the whole transaction at its single commit marker.
    /// On success `landed_rows` becomes the client's committed
    /// count. Post-marker failures set `resolved` (recovery owns
    /// roll-forward; aborting would contradict the durable marker).
    pub(crate) fn commit(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if self.resolved {
            return Ok(());
        }
        if self.tracks.is_empty() && !self.begun {
            self.resolved = true;
            engine.tx_frontend_unregister(self.txid);
            return Ok(());
        }
        // UNIQUE verification against committed data runs inside
        // each mode's commit, AFTER its serialization point (table
        // commit guard / repl write lock / Raft gate+barrier) and
        // before its decision record — check + publish are atomic
        // w.r.t. every other writer (HIGH-1). Only the landed-key
        // sort is prepared beforehand, outside the serialization;
        // parse/convert/land are never serialized. Group commits
        // verify in `precheck_tx_group` under their guards.
        let result = match self.mode {
            CopyTxMode::Standalone => self.commit_standalone(engine, handle, cancel),
            CopyTxMode::Manual => self.commit_manual(engine, handle, cancel),
            CopyTxMode::Raft => self.commit_raft(engine, handle, cancel),
        };
        // The frontend is done either way (a failed pre-marker
        // commit is followed by `abort`; a post-marker failure is
        // owned by recovery) — the live-frontend registration must
        // not outlive it or the orphan abort would skip a dead tx.
        engine.tx_frontend_unregister(self.txid);
        result
    }

    /// Prepare the landed unique keys for verification: per unique
    /// definition, the landed key set as sorted references (one
    /// sort, outside any commit serialization), or `None` when the
    /// sort is unnecessary at prepare time (no landed key, inert
    /// definition, or the table currently has no committed rows —
    /// the common COPY into a fresh UNIQUE-indexed table).
    /// [`Self::verify_unique_prepared`] re-derives emptiness under
    /// the caller's commit serialization, so a concurrent writer
    /// filling the table between prepare and verify is still
    /// checked (sorting then, inside the guard — the rare race
    /// path only).
    fn prepare_unique_sorted(
        &self,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Option<Vec<&Vec<u8>>>>> {
        let mut prepared: Vec<Option<Vec<&Vec<u8>>>> = Vec::with_capacity(self.unique_defs.len());
        if self.unique_defs.is_empty() {
            return Ok(prepared);
        }
        check_token(cancel)?;
        let schema = handle.schema();
        let table_empty = handle.list_dates_with_rows()?.is_empty();
        for (di, def) in self.unique_defs.iter().enumerate() {
            let seen = &self.unique_seen[di];
            if seen.is_empty() || def.column_indexes(schema).is_none() || table_empty {
                prepared.push(None);
                continue;
            }
            let mut sorted: Vec<&Vec<u8>> = seen.iter().collect();
            sort_unique_key_refs(&mut sorted, cancel)?;
            prepared.push(Some(sorted));
        }
        Ok(prepared)
    }

    /// Verify this transaction's landed keys against the committed
    /// live keys. MUST be called under the mode's commit
    /// serialization (table commit guard / repl write lock / Raft
    /// gate+barrier) so check + publish are atomic w.r.t. INSERT,
    /// COPY, UPSERT and UPDATE writers — there is no re-check
    /// window between this and the decision record/publish that
    /// follows under the same hold. A violation discards the whole
    /// transaction unpublished.
    fn verify_unique_prepared(
        &self,
        engine: &crate::Engine,
        handle: &TableHandle,
        prepared: &[Option<Vec<&Vec<u8>>>],
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if self.unique_defs.is_empty() {
            return Ok(());
        }
        check_token(cancel)?;
        let schema = handle.schema();
        // Re-derived here, under the caller's guard: the prepare
        // time emptiness answer is stale by the time we verify.
        let table_empty = handle.list_dates_with_rows()?.is_empty();
        for (di, def) in self.unique_defs.iter().enumerate() {
            let seen = &self.unique_seen[di];
            if seen.is_empty() || def.column_indexes(schema).is_none() {
                continue;
            }
            // Sorted references: prepared outside the guard in the
            // common case; sorted here only when the table was
            // empty at prepare but a concurrent writer filled it
            // before the guard was taken.
            let mut fallback: Vec<&Vec<u8>>;
            let sorted: &[&Vec<u8>] = match prepared.get(di).and_then(Option::as_ref) {
                Some(s) => s,
                None => {
                    if table_empty {
                        continue;
                    }
                    fallback = seen.iter().collect();
                    sort_unique_key_refs(&mut fallback, cancel)?;
                    &fallback
                }
            };
            check_token(cancel)?;
            // Index-accelerated membership when built; scan
            // fallback while building (sorted merge against live
            // ordered keys).
            match super::super::indexes::index_contains_any(engine, handle, def, sorted, cancel) {
                Some(true) => return Err(super::super::indexes::unique_violation_index(def)),
                Some(false) => continue,
                None => {}
            }
            check_token(cancel)?;
            let existing =
                super::super::indexes::existing_ordered_keys(engine, handle.name(), def)?;
            // The scan materialisation is charged to a statement
            // guard inside `existing_ordered_keys`; on the COPY
            // path (no guard installed) enforce this COPY's
            // captured limit against the same estimate (MED-1).
            let existing_bytes: u64 = existing
                .iter()
                .map(|k| k.len() as u64 + super::super::indexes::UNIQUE_KEY_OVERHEAD_BYTES)
                .sum();
            let projected = self.unique_bytes.saturating_add(existing_bytes);
            if self.unique_limit > 0 && projected > self.unique_limit {
                return Err(Error::ResultTooLarge(format!(
                    "query requires at least {projected} bytes of memory, exceeding \
                     the per-query limit of {} bytes",
                    self.unique_limit
                )));
            }
            if super::super::indexes::sorted_sets_intersect_cancel(sorted, &existing, cancel)? {
                return Err(super::super::indexes::unique_violation_index(def));
            }
        }
        Ok(())
    }

    /// UNIQUE check of this transaction's landed keys against the
    /// committed live keys (group-commit precheck; the single
    /// commit paths call prepare/verify directly around their
    /// serialization point). Caller holds the mode's guards.
    fn check_unique_vs_existing(
        &self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let prepared = self.prepare_unique_sorted(handle, cancel)?;
        self.verify_unique_prepared(engine, handle, &prepared, cancel)
    }

    /// Precheck a group commit before its single decision point:
    /// every table must still be at the transaction's schema
    /// version with no closed target partition, so the decision
    /// (Batch record / journal group) can never publish one table
    /// and discard another. Runs under the mode's write gates.
    pub(super) fn precheck_tx_group(
        tx: &CopyTxState,
        handle: &TableHandle,
        engine: &crate::Engine,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        tx.check_unique_vs_existing(engine, handle, cancel)?;
        if handle.schema_version() != tx.schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {:?} changed schema since the transaction staged \
                 (version {} -> {}); whole transaction discarded",
                handle.name(),
                tx.schema_version,
                handle.schema_version()
            )));
        }
        if !handle.is_in_memory() {
            for date in tx.tracks.keys() {
                if handle.is_closed(*date) {
                    return Err(Error::PartitionClosed(*date));
                }
            }
        }
        Ok(())
    }

    fn commit_standalone(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let timing = crate::sql::tx::commit_timing_enabled();
        let t_all = std::time::Instant::now();
        check_token(cancel)?;
        // N2: hold tier write guards for every tracked date across the
        // whole standalone commit (flush, segment fsyncs, journal,
        // allocation, merge/publish and deferred live fsync) so a MOVE
        // cannot switch locations mid-commit. Released before the
        // best-effort auto-seal round below.
        let tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            engine.tier_write_guards(self.tracks.keys().copied())?
        };
        // Lock order: tier write guards are held from here through the
        // deferred live sync. Pending seal/close drain needs a layout
        // guard, which must not be taken under a write guard, so the
        // commit body runs in a closure and the outer guards are
        // dropped before the single trailing `tx_drain_pending` call
        // (including on error/discard paths).
        let result: Result<()> = (|| -> Result<()> {
            handle.flush_disk()?;
            // Segment bytes durable BEFORE any lock is taken (per-chunk
            // fdatasyncs during streaming already flushed them; this
            // pass is then a cheap belt-and-braces), so the INSERT
            // pause below is only allocation + journal + merge +
            // publish — live-file fsyncs are deferred past unlock.
            self.fsync_segment_files(engine, handle)?;
            copy_commit_pause_checkpoint(self.txid);
            // Prepare the landed-key sort OUTSIDE the commit guard so
            // the serialized window is only membership + publish
            // (HIGH-1; parse/convert/land were never serialized).
            let prepared = self.prepare_unique_sorted(handle, cancel)?;
            if timing {
                crate::log_line!(
                    "[commit-timing] standalone tx {} pre-lock (flush+segment fsync) {:?}",
                    self.txid,
                    t_all.elapsed()
                );
            }
            check_token(cancel)?;
            // Hold the (reentrant) commit lock across verification,
            // allocation, journal COMMIT, merge and publish: standalone
            // INSERTs take the same lock for their whole statement, so
            // none can move `visible` between allocation and publish
            // (an INSERT publishing over unmerged-but-allocated rows
            // would hide them), and no writer (INSERT/COPY/UPSERT/
            // UPDATE) can land a duplicate unique key between the
            // verification below and the publish (HIGH-1). INSERTs
            // wait out only this window — never streaming, which held
            // no token at all.
            let t_lock_wait = std::time::Instant::now();
            // Global lock order (HIGH-1 deadlock fix, ): the
            // table delete -> commit guards ALWAYS come before any
            // pipeline barrier / repl write lock / Raft gate. INSERT
            // takes delete -> commit first and holds them across its
            // unique check and its pipeline submit/finish, while the
            // TxCommit apply below needs the commit guard
            // (`apply_tx_commit_inner`): taking barrier/repl first and
            // commit second (the old order) is an ABBA cycle against a
            // concurrent unique INSERT (COPY holds barrier+repl, wants
            // commit; INSERT holds commit, wants barrier/submit/repl).
            let _delete = handle.delete_guard(cancel)?;
            // Cancellable commit-guard wait (#382 round 8).
            let _commit = handle.commit_guard_cancellable(cancel)?;
            self.verify_unique_prepared(engine, handle, &prepared, cancel)?;
            drop(prepared);
            if timing {
                crate::log_line!(
                    "[commit-timing] standalone tx {} commit-lock wait {:?}, total so far {:?}",
                    self.txid,
                    t_lock_wait.elapsed(),
                    t_all.elapsed()
                );
            }
            let t_alloc = std::time::Instant::now();
            // Segment starts allocate (and persist their meta)
            // BEFORE the journal COMMIT record; journal recovery
            // merges at the recorded start. #382 remainder (b):
            // the per-partition meta fsyncs are independent — fan
            // them out instead of one serial journal-commit wait
            // per partition under the delete+commit guards.
            let alloc_items: Vec<(Date, TxPlacement, u64, u64)> = self
                .tracks
                .iter()
                .map(|(date, track)| (*date, track.placement, track.start_row, track.rows))
                .collect();
            let alloc_meta = alloc_items.clone();
            let starts = crate::partition::fan_out(
                crate::partition::PARTITION_WIDTH,
                alloc_items,
                |(date, placement, track_start, _rows)| {
                    if placement == TxPlacement::Segment {
                        // The delete+commit guards above are held by
                        // THIS thread across the fan-out scope, so
                        // workers must use the locked variant: the
                        // commit guard is thread-reentrant only here,
                        // and a worker re-acquiring it deadlocks
                        // against this thread waiting in the scope
                        // join (gate13 hang, pid 95809).
                        engine.tx_allocate_segment_start_locked(handle, self.txid, date)
                    } else {
                        Ok(track_start)
                    }
                },
            )?;
            let mut parts: Vec<TxPartitionCommit> = alloc_meta
                .into_iter()
                .zip(starts)
                .map(
                    |((date, placement, _s, rows), start_row)| TxPartitionCommit {
                        date,
                        placement,
                        start_row,
                        row_count: rows,
                    },
                )
                .collect();
            parts.sort_by_key(|p| p.date);
            if let Some(journal) = &mut self.journal {
                journal.commit(&self.table, self.schema_version, &parts)?;
            }
            if timing {
                crate::log_line!(
                    "[commit-timing] standalone tx {} allocate+journal {:?}, {} partitions",
                    self.txid,
                    t_alloc.elapsed(),
                    parts.len()
                );
            }
            let t_apply = std::time::Instant::now();
            let targets =
                match engine.tx_commit_local(self.txid, &self.table, self.schema_version, &parts) {
                    Ok(t) => t,
                    Err(e) => {
                        if engine.writes_banned() {
                            // Rollback failed inside apply: physical
                            // state is uncertain and writes are banned.
                            // Keep the journal COMMIT durable — restart
                            // recovery redoes the merge from segments
                            // (or surfaces the damage); never abort over
                            // possibly-published bytes.
                            self.resolved = true;
                            return Err(e);
                        }
                        // Rollback succeeded (or nothing moved): the
                        // COPY fails cleanly. Durably delete the journal
                        // COMMIT and discard the tx NOW, still holding
                        // the commit lock, so no INSERT can interleave
                        // and a restart can never redo rows the client
                        // was told failed. INSERTs continue normally.
                        if let Some(journal) = self.journal.take() {
                            if let Err(je) = journal.discard() {
                                // A durable COMMIT we failed to remove would
                                // be replayed at restart, surfacing rows the
                                // client was told failed. The physical state
                                // is now uncertain: stop accepting writes.
                                engine.ban_writes(format!(
                                    "failed COPY tx {} rollback: journal discard failed: {je}",
                                    self.txid
                                ));
                                self.resolved = true;
                                return Err(e);
                            }
                        }
                        if let Err(ae) = engine.tx_abort_local(self.txid) {
                            engine.ban_writes(format!(
                                "failed COPY tx {} rollback: abort cleanup failed: {ae}",
                                self.txid
                            ));
                            self.resolved = true;
                            return Err(e);
                        }
                        self.resolved = true;
                        return Err(e);
                    }
                };
            if timing {
                crate::log_line!(
                    "[commit-timing] standalone tx {} apply (merge, deferred sync) {:?}",
                    self.txid,
                    t_apply.elapsed()
                );
            }
            // A discard outcome (PartitionClosed / SchemaChanged /
            // Failed) applies as Ok(empty) with the reason recorded —
            // the client must still fail, with the journal COMMIT
            // deleted under the commit lock so a restart can never
            // redo rows the client was told failed (same discipline
            // as the Err rollback arm above; manual/Raft modes map
            // the outcome via `map_outcome`).
            match engine.take_tx_outcome(self.txid) {
                Some(TxOutcome::Committed) | None => {}
                Some(discard) => {
                    if let Some(journal) = self.journal.take() {
                        if let Err(je) = journal.discard() {
                            engine.ban_writes(format!(
                                "failed COPY tx {} rollback: journal discard failed: {je}",
                                self.txid
                            ));
                        }
                    }
                    self.resolved = true;
                    return Self::map_outcome(Some(discard));
                }
            }
            let batch: Vec<(Date, usize)> = targets.iter().map(|(_, d, r)| (*d, *r)).collect();
            #[cfg(not(feature = "server"))]
            if !batch.is_empty() {
                handle.publish_visible_batch(&batch);
            }
            // Live-only tick for standalone subscribers (discard outcomes
            // returned above, so only committed rows are ever published).
            // The live seq advances inside the visibility publish (same
            // gate hold, still under the commit lock); the tick is the
            // retained rows, or a marker when retention was impossible:
            // seq-only for a gap / zero-subscriber COPY (a crossing
            // subscriber errors clearly), Overflow past the caps.
            #[cfg(feature = "server")]
            if !batch.is_empty() {
                let seq = handle.publish_visible_batch_live(&batch);
                let hub = &handle.subscription_hub;
                if self.live_retention.gap {
                    hub.publish(seq);
                } else if self.live_retention.overflow {
                    hub.publish_kind(
                        seq,
                        crate::sql::subscription::TickKind::Overflow,
                        Vec::new(),
                    );
                } else {
                    match self.live_retention.rows.take() {
                        Some(rows) if !rows.is_empty() => {
                            hub.publish_kind(seq, crate::sql::subscription::TickKind::Rows, rows)
                        }
                        _ => hub.publish(seq),
                    }
                }
            }
            drop(_commit);
            let _ = engine.take_tx_outcome(self.txid);
            // Deferred live fsync AFTER unlock: INSERTs are free again;
            // segments + journal stay on disk until this completes, so
            // a crash here redoes the merge from the journal at restart.
            // Failure bans writes (journal retained for recovery redo).
            //
            // F2 (durability audit): the rows are already PUBLISHED
            // (visible above, under the commit lock) and the journal
            // COMMIT + segments were fsynced before publish, so the
            // outcome is already decided COMMITTED — a crash redoes
            // the merge from the journal and the rows are present.
            // Returning Err here told the client the COPY failed while
            // the rows survived in-process and after restart
            // (outcome-unknown without the error kind). Deterministic
            // fix: ban writes (nothing new is acked until a restart
            // reconciles from the journal), KEEP the journal, and
            // report success — committed and acked, or redo-committed
            // after any crash, never absent-after-ack.
            let t_sync = std::time::Instant::now();
            let mut deferred_failed = false;
            if let Err(e) = engine.tx_finish_deferred_sync(handle, self.txid, &parts) {
                engine.ban_writes(format!(
                    "deferred live fsync for tx {} failed: {e}",
                    self.txid
                ));
                crate::log_line!(
                    "[repl] standalone COPY tx {} committed; deferred live fsync failed ({e}); \
                 journal retained for recovery redo, writes banned until restart",
                    self.txid
                );
                deferred_failed = true;
            }
            if timing {
                crate::log_line!(
                "[commit-timing] standalone tx {} deferred live fsync+staging-delete {:?}, total {:?}",
                self.txid,
                t_sync.elapsed(),
                t_all.elapsed()
            );
            }
            if !deferred_failed {
                if let Some(journal) = self.journal.take() {
                    // Discard failure after a successful commit sync:
                    // a resurrected journal redoes this same committed
                    // merge idempotently at restart, so the outcome
                    // stays COMMITTED (acked Ok); ban writes because
                    // the on-disk journal state is uncertain.
                    if let Err(je) = journal.discard() {
                        engine.ban_writes(format!(
                            "COPY tx {} journal discard failed after commit: {je}",
                            self.txid
                        ));
                    }
                }
            }
            Ok(())
        })();
        drop(tier_guards);
        let drain_result = engine.tx_drain_pending();
        result?;
        drain_result?;
        // Standalone multi-date COPY: seal the older partition(s)
        // this transaction created (best-effort local seal, exactly
        // like the standalone append tail in `append_partitioned`).
        // The merge-time Table-level trigger usually beat us to it;
        // `auto_seal_older` then finds only sealed partitions.
        if self.tracks.len() > 1 {
            if let Some(newest) = self.tracks.keys().max() {
                engine
                    .lookup_table(handle.name())
                    .expect("table still in catalog")
                    .auto_seal_older_bg(*newest);
            }
        }
        self.resolved = true;
        Ok(())
    }
    fn commit_manual(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        // No commit-time segment fsync in WAL modes (Raft never had
        // one): the chunk records are already durable in the WAL
        // (fsynced before their ack), and replay re-lands the segment
        // files from them, so crash redo never depends on the leader's
        // segment files being flushed. (Standalone journal mode DOES
        // fsync at commit — there the segments are the only copy.)
        // The allocated start is recorded in the commit record under
        // the write lock (`commit_parts`), so no reservation is
        // needed here either.
        let timing = crate::sql::tx::commit_timing_enabled();
        check_token(cancel)?;
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        copy_commit_pause_checkpoint(self.txid);
        // Landed-key sort prepared before the barrier (outside the
        // serialization); membership verification runs under the
        // repl write lock below, before the TxCommit record
        // (HIGH-1).
        let prepared = self.prepare_unique_sorted(handle, cancel)?;
        let t_lock_wait = std::time::Instant::now();
        // Global lock order (HIGH-1 deadlock fix): table delete ->
        // commit guards FIRST (the INSERT guard order), only then
        // the pipeline barrier + repl write lock. The old order
        // (barrier -> repl -> verify -> TxCommit apply wants the
        // commit guard) wedges against a concurrent unique INSERT
        // holding delete+commit while waiting for the submit lock /
        // repl write lock this path holds. Locks are reentrant for
        // the same-thread apply below.
        // Targeted settle BEFORE every guard (#382 round 8;
        // txdml3 deadlock fix extended): the old order settled
        // with delete+barrier+repl held (commit free), so a
        // minutes-long publish under IO contention paused every
        // INSERT behind the barrier and queued DELETE/UPDATE
        // behind this COPY's delete guard for the whole wait
        // (the retest-397 hog wedge). A bg-seal/vacuum publish
        // needs the commit guard to settle, so settling first —
        // holding nothing — lets publishes finish while writers
        // keep flowing; the wait honours the cancel token. After
        // the guards are taken, a non-blocking recheck catches a
        // publish scheduled after the settle snapshot (explicit
        // SEAL racing us): drop everything and settle again
        // rather than waiting under the guards. Verify +
        // `commit_parts` then run under the commit guard, which
        // drops before log+apply (apply re-takes it itself; the
        // delete guard still excludes interleaving writers).
        let targets: Vec<(String, Date)> = self
            .tracks
            .keys()
            .map(|d| (handle.name().to_string(), *d))
            .collect();
        let (_delete, _barrier, _lock) = loop {
            if let Some(root) = engine.root() {
                crate::bg_seal::wait_partitions_settled_cancellable(root, &targets, &|| {
                    check_token(cancel)
                })?;
                crate::bg_vacuum::wait_partitions_settled_cancellable(root, &targets, &|| {
                    check_token(cancel)
                })?;
            }
            // Global order: delete guard, then barrier + repl lock.
            let _delete = handle.delete_guard(cancel)?;
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            let inflight = engine.root().is_some_and(|root| {
                crate::bg_seal::any_inflight(root, &targets)
                    || crate::bg_vacuum::any_inflight(root, &targets)
            });
            if !inflight {
                break (_delete, _barrier, _lock);
            }
            drop(_lock);
            drop(_barrier);
            drop(_delete);
        };
        if timing {
            crate::log_line!(
                "[commit-timing] manual tx {} repl-lock wait {:?} (INSERTs pause from here)",
                self.txid,
                t_lock_wait.elapsed()
            );
        }
        let t_held = std::time::Instant::now();
        check_token(cancel)?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _commit = handle.commit_guard_cancellable(cancel)?;
        self.verify_unique_prepared(engine, handle, &prepared, cancel)?;
        drop(prepared);
        let partitions = self.commit_parts(handle)?;
        drop(_commit);
        let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxCommit {
            txid: self.txid,
            table: self.table.clone(),
            schema_version: self.schema_version,
            partitions,
        }])?;
        if timing {
            crate::log_line!(
                "[commit-timing] manual tx {} lock-held log+apply {:?}",
                self.txid,
                t_held.elapsed()
            );
        }
        // The record is logged and applied locally; an ack-mode
        // timeout leaves the COPY committed locally (outcome
        // unknown to the client, exactly like a statement ack
        // timeout today).
        let ack = engine.wait_ack_mode(rec.seq);
        let outcome = engine.take_tx_outcome(self.txid);
        self.resolved = true;
        ack?;
        Self::map_outcome(outcome)?;
        // Post-commit seal round (still under the barrier + repl write lock that serialised the commit):
        // a multi-date COPY created its own older partition(s) only
        // segments ago — seal them now that their rows are live, so
        // every node's layout changes through the log at a known
        // position. The transaction already committed, so a seal
        // failure is outcome-unknown.
        let touched: Vec<Date> = self.tracks.keys().copied().collect();
        manual_post_append_auto_seal_locked(engine, &self.table, &touched, cancel).map_err(
            |e| {
                Error::OutcomeUnknown(format!(
                    "COPY tx {} committed but the multi-date auto-seal of older \
                 partitions failed: {e}",
                    self.txid
                ))
            },
        )?;
        Ok(())
    }

    fn commit_raft(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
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
            // Commit under the write gate + pipeline barrier
            // (owner decision): the barrier drains in-flight
            // pipelined INSERTs, waits for apply, and clears
            // reservation counters before the commit proposes, so
            // Segment starts allocate at apply against a fully
            // applied log with no INSERT able to interleave
            // between allocation and merge. INSERTs wait only for
            // this short window — streaming held nothing.
            copy_commit_pause_checkpoint(self.txid);
            // Landed-key sort prepared before the write gate;
            // membership verification under gate+barrier, before
            // the TxCommit proposal (HIGH-1).
            let prepared = self.prepare_unique_sorted(handle, cancel)?;
            let timing = crate::sql::tx::commit_timing_enabled();
            let t_gate = std::time::Instant::now();
            // Global lock order (HIGH-1 deadlock fix): table
            // delete guard FIRST (the INSERT guard order), then
            // the write gate + pipeline barrier, and only THEN
            // the commit guard. The barrier's
            // `wait_applied_through_log` waits for the SM apply of
            // earlier entries, and SM apply of `TxAbort` /
            // `TxCommit` (and background seal/vacuum publishes)
            // takes the table commit guard - holding it across
            // that wait deadlocks apply <-> proposer. The commit
            // guard is still held across the unique precheck,
            // segment-start allocation, and log submit, then
            // dropped before awaiting this entry's reply (whose
            // SM apply needs it too). Submit-before-drop makes log
            // order the serialization point; the delete guard
            // stays held across the reply wait (apply never takes
            // it) so a concurrent INSERT/COPY cannot pass its
            // unique check against pre-apply state and append
            // duplicates after this commit applies.
            let _delete = handle.delete_guard(cancel)?;
            let _gate = rt.lock_write_gate();
            let t_barrier = std::time::Instant::now();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            // Cancellable commit-guard wait (#382 round 8).
            let _commit = handle.commit_guard_cancellable(cancel)?;
            if timing {
                crate::log_line!(
                    "[commit-timing] raft tx {} gate wait {:?}, barrier {:?} (INSERTs pause from gate)",
                    self.txid,
                    t_barrier.duration_since(t_gate),
                    t_barrier.elapsed()
                );
            }
            self.verify_unique_prepared(engine, handle, &prepared, cancel)?;
            drop(prepared);
            let t_prop = std::time::Instant::now();
            let rx = rt.pipeline_submit(vec![RecordKind::TxCommit {
                txid: self.txid,
                table: self.table.clone(),
                schema_version: self.schema_version,
                partitions: self.commit_parts(handle)?,
            }])?;
            // The leader's SM apply of TxCommit
            // (`apply_tx_commit_inner`) takes this table's commit
            // guard to produce the bridge's write confirmation.
            // Release the table guards immediately AFTER the log
            // submit but BEFORE awaiting the reply — the previous
            // code dropped them after the reply, so the apply could
            // never acquire the guard and every Raft COPY commit
            // timed out after 10s (E40001 outcome unknown).
            // Log order is the serialization point; gate + barrier
            // still hold off new writers until the apply wait ends.
            drop(_commit);
            let idx = rt.await_pipeline_reply(rx)?;
            // Keep the delete guard held across the reply wait so a
            // concurrent INSERT/COPY cannot pass its unique check
            // against pre-apply state and then append duplicates after
            // this commit applies. The apply path does not take the
            // delete guard (only the commit guard dropped above).
            drop(_delete);
            // Release gate+barrier BEFORE waiting for SM apply,
            // then wait off-lock.
            drop(_barrier);
            drop(_gate);
            if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
                return Err(Error::OutcomeUnknown(format!(
                    "raft entry {idx} committed but not yet applied on this leader; \
                     outcome unknown — re-read the row count before retrying"
                )));
            }
            if timing {
                crate::log_line!(
                    "[commit-timing] raft tx {} proposal+apply {:?}",
                    self.txid,
                    t_prop.elapsed()
                );
            }
            let outcome = engine.take_tx_outcome(self.txid);
            self.resolved = true;
            Self::map_outcome(outcome)?;
            // Post-commit seal round (takes gate + barrier itself):
            // a multi-date COPY created its own older partition(s) —
            // seal them now that their rows are live, through the
            // log. The transaction already committed, so a seal
            // failure is outcome-unknown.
            let touched: Vec<Date> = self.tracks.keys().copied().collect();
            raft_post_append_auto_seal(engine, handle, &touched, cancel).map_err(|e| {
                Error::OutcomeUnknown(format!(
                    "COPY tx {} committed but the multi-date auto-seal of \
                     older partitions failed: {e}",
                    self.txid
                ))
            })?;
            Ok(())
        }
        #[cfg(not(feature = "server"))]
        {
            let _ = (engine, handle, cancel);
            Err(Error::Repl("raft mode unavailable".into()))
        }
    }

    /// Best-effort synchronous abort: discard landed bytes (locally
    /// in standalone mode, via a `TX_ABORT` record in replicated
    /// modes — gate+barrier in Raft mode, like the commit), delete
    /// the standalone journal, drop the live-frontend registration.
    /// Idempotent and safe for never-begun transactions.
    pub(crate) fn abort(&mut self, engine: &crate::Engine, _handle: &TableHandle) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        if self.begun {
            match self.mode {
                CopyTxMode::Standalone => {
                    let _ = engine.tx_abort_local(self.txid);
                }
                CopyTxMode::Manual => {
                    manual_abort_tx(engine, &self.table, self.txid);
                }
                CopyTxMode::Raft => {
                    #[cfg(feature = "server")]
                    {
                        let _ = raft_abort_tx(engine, self.txid);
                    }
                }
            }
        }
        if let Some(journal) = self.journal.take() {
            let _ = journal.discard();
        }
        engine.tx_frontend_unregister(self.txid);
    }

    /// `CopyInState::drop` cleanup: standalone aborts are local and
    /// fast (truncate + journal delete inline); replicated aborts
    /// propose `TX_ABORT` from a detached thread so the dropper
    /// (possibly an async task) never blocks on the log. The
    /// live-frontend registration drops immediately either way. A
    /// crash before the detached abort lands is covered by
    /// recovery/orphan-abort.
    pub(crate) fn abort_on_drop(&mut self, engine: &Arc<crate::Engine>, _handle: &TableHandle) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        engine.tx_frontend_unregister(self.txid);
        match self.mode {
            CopyTxMode::Standalone => {
                if self.begun {
                    let _ = engine.tx_abort_local(self.txid);
                }
                if let Some(journal) = self.journal.take() {
                    let _ = journal.discard();
                }
            }
            CopyTxMode::Manual | CopyTxMode::Raft => {
                if self.begun {
                    let engine = Arc::clone(engine);
                    let txid = self.txid;
                    let mode = self.mode;
                    let table = self.table.clone();
                    let _ = std::thread::spawn(move || match mode {
                        CopyTxMode::Manual => {
                            manual_abort_tx(&engine, &table, txid);
                        }
                        #[cfg(feature = "server")]
                        CopyTxMode::Raft => {
                            let _ = &table;
                            let _ = raft_abort_tx(&engine, txid);
                        }
                        _ => {
                            let _ = &table;
                        }
                    });
                }
            }
        }
    }
}

/// Commit a set of already-landed COPY transactions (one explicit
/// transaction block spanning several tables) behind ONE decision
/// point, so the tables publish all-or-nothing: a single-table set
/// takes the ordinary `commit` path; a multi-table set takes the
/// group paths below (`Batch` decision record in WAL modes, a
/// journal group with intent/decided files in standalone mode).
/// On a pre-decision error every transaction is left unresolved
/// and the caller aborts them (nothing was published).
pub(crate) fn commit_copy_txs(
    engine: &crate::Engine,
    txs: &mut [(CopyTxState, Arc<TableHandle>)],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if txs.len() == 1 {
        let handle = Arc::clone(&txs[0].1);
        return txs[0].0.commit(engine, &handle, cancel);
    }
    match txs[0].0.mode {
        CopyTxMode::Standalone => commit_txs_group_standalone(engine, txs, cancel),
        CopyTxMode::Manual => commit_txs_group_manual(engine, txs, cancel),
        CopyTxMode::Raft => commit_txs_group_raft(engine, txs, cancel),
    }
}

// ---------------------------------------------------------------------------
// COPY TO STDOUT streaming scan (bounded memory)
// ---------------------------------------------------------------------------

/// Bounded-memory, partition-by-partition scanner for the simple
/// single-table SELECT shape used by `COPY... TO STDOUT`.
///
/// The constructor acquires one consistent snapshot of every scanned
/// partition (published watermark + tombstone bitmap) under a single
/// publish-read hold, exactly like the normal SELECT path. The returned
/// `Arc<Partition>`s are immutable generations: they pin the *view*
/// without holding a publish lock, so a slow COPY consumer never blocks
/// INSERT/DELETE/SEAL/ALTER. `next_chunk` runs the same projection and
/// filter kernels as `run_select` over one bounded row range and returns
/// an owned `ResultSet` for just that range.
pub struct CopyOutScanner {
    pub(super) plan: SelectPlan,
    pub(super) dict: Arc<SymSnapshot>,
    pub(super) now_ns: i64,
    /// Statement context captured at construction on the wire
    /// thread (#252): the producer thread running `next_chunk`
    /// never saw statement entry, so chunks re-enter this instead
    /// of evaluating with producer-thread defaults.
    pub(super) stmt_ctx: super::super::stmt_context::StmtContext,
    pub(super) token: Option<Arc<CancelToken>>,
    pub(super) chunk_rows: usize,
    /// Disk snapshots, all acquired up front (one consistent view).
    pub(super) snapshots: Vec<super::super::catalog::DiskSnapshot>,
    part_idx: usize,
    row_start: usize,
}

impl CopyOutScanner {
    /// Only the simple single-table, projection + WHERE shape can be
    /// streamed. Everything that needs the whole relation (ORDER BY,
    /// GROUP BY, DISTINCT, LIMIT/OFFSET, aggregates, joins, windows,
    /// SAMPLE BY, LATEST ON) goes through the existing materialised
    /// SELECT path instead.
    pub fn supports(plan: &SelectPlan) -> bool {
        plan.source.is_none()
            && plan.table.is_some()
            && !plan.is_aggregate
            && plan.group_by.is_empty()
            && plan.having.is_none()
            && plan.aggregates.is_empty()
            && !plan.distinct
            && plan.order_by.is_empty()
            && plan.limit.is_none()
            && plan.offset == 0
            && plan.windows.is_empty()
            && plan.sample_by.is_none()
            && plan.latest_on.is_none()
    }

    pub fn new(
        engine: Arc<crate::Engine>,
        plan: SelectPlan,
        dict: Arc<SymSnapshot>,
        now_ns: i64,
        token: Option<Arc<CancelToken>>,
        chunk_rows: usize,
    ) -> Result<Self> {
        if !Self::supports(&plan) {
            return Err(Error::Unsupported(
                "COPY TO STDOUT cannot stream this query".to_string(),
            ));
        }
        let handle = engine.lookup_table(plan.table.as_deref().unwrap_or(""))?;
        let all_dates = handle.list_dates()?;
        let pruning = prune_partitions(&plan, handle.designated_ts_index(), dict.as_ref(), now_ns);
        let scanned_dates: Vec<Date> = if pruning.unknown_symbol {
            Vec::new()
        } else {
            all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect()
        };
        // An in-memory table has no snapshot that could be held across
        // network waits, and materialising it is consistent.
        if handle.is_in_memory() {
            return Err(Error::Unsupported(
                "COPY TO STDOUT cannot stream an in-memory table".to_string(),
            ));
        }
        let mut snapshots = Vec::with_capacity(scanned_dates.len());
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            // Map the columns now: ALTER, SEAL or DROP may remove a
            // partition's files before the scan reaches it.
            for &idx in &plan.referenced_columns {
                if let Some(column) = plan.schema.get(idx) {
                    snap.partition.column(&column.name)?;
                }
            }
            snapshots.push(snap);
        }
        Ok(Self {
            plan,
            dict,
            now_ns,
            stmt_ctx: super::super::stmt_context::StmtContext::capture(),
            token,
            chunk_rows: chunk_rows.max(1),
            snapshots,
            part_idx: 0,
            row_start: 0,
        })
    }

    /// Next bounded result chunk, or `None` when the scan is complete.
    /// Statement timeout / CancelRequest is checked between chunks.
    pub fn next_chunk(&mut self) -> Result<Option<ResultSet>> {
        let _ctx_guard = self.stmt_ctx.enter();
        check_token(self.token.as_deref())?;
        loop {
            if self.part_idx >= self.snapshots.len() {
                return Ok(None);
            }
            let (next_row, rs) = {
                let mut stats = ExecStats {
                    cancel_token: self.token.clone(),
                    ..ExecStats::default()
                };
                stats.check_cancel()?;
                let snap = &self.snapshots[self.part_idx];
                let rc = snap.row_count;
                if self.row_start >= rc {
                    self.part_idx += 1;
                    self.row_start = 0;
                    continue;
                }
                let end = (self.row_start + self.chunk_rows).min(rc);
                let source = PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: rc,
                    deleted: snap.deleted.clone(),
                };
                let sources = [source];
                let sels = [SourceSelection::Range(self.row_start..end)];
                let rs = run_select(
                    &self.plan,
                    &sources,
                    Some(&sels),
                    &self.dict,
                    self.now_ns,
                    &mut stats,
                )?;
                (end, rs)
            };
            self.row_start = next_row;
            if rs.row_count() == 0 {
                // WHERE filtered every row of this range; try the next.
                continue;
            }
            return Ok(Some(rs));
        }
    }
}
