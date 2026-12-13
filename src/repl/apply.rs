//! Positional apply of ordered log records to an [`crate::Engine`].
//!
//! Apply is idempotent and positional: an `Append` at `start_row` appends
//! only the rows beyond what the partition already holds, skips entirely
//! when fully overlapping, and fails with [`crate::Error::LogGap`] when
//! `start_row` is ahead of the store (a gap is never guessed across).

use super::record::{row_count_of, slice_columns_tail, LogRecord, RecordKind};
use crate::error::{Error, Result};
use crate::types::{ColumnData, ColumnType, Date};

impl crate::Engine {
    /// Apply one WAL record (acquires the engine repl write lock and the
    /// snapshot gate), then advance `applied_seq`.
    pub fn apply_log_record(&self, record: &LogRecord) -> Result<()> {
        let _lock = self
            .repl_write_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.apply_log_record_locked(record)
    }

    pub(crate) fn apply_log_record_locked(&self, record: &LogRecord) -> Result<()> {
        self.apply_log_record_inner(record, false)
    }

    /// Apply with an explicit leader-write flag: leader writes advance
    /// `last_write_seq` together with `applied_seq` in the same
    /// in-memory update (one state update per record, no per-record
    /// state-file fsync — see `ReplState::set_applied`).
    pub(crate) fn apply_log_record_inner(
        &self,
        record: &LogRecord,
        leader_write: bool,
    ) -> Result<()> {
        let state = self.replication();
        let _gate = state.as_ref().map(|s| s.snapshot_gate_read());
        match &record.kind {
            RecordKind::Batch { entries } => {
                // One statement, one log record: entries apply in order
                // under the caller's write lock. Atomicity note: the
                // WAL frame is all-or-nothing (one CRC, torn tail
                // truncated), but readers do not take the repl write
                // lock, so a concurrent reader can observe a prefix of
                // the statement's partitions for the brief apply window
                // (per-partition watermarks bound what it can see).
                // After this call returns the statement is whole.
                for entry in entries {
                    self.apply_kind_locked(entry, record.term)?;
                }
            }
            kind => self.apply_kind_locked(kind, record.term)?,
        }
        if let Some(s) = &state {
            s.set_term(record.term).ok();
            if record.seq > s.applied_seq() {
                if leader_write {
                    s.set_applied_and_last_write(record.seq)?;
                } else {
                    s.set_applied(record.seq)?;
                }
                // The record is now shippable by the manual streamer
                // (it gates on `seq <= applied_seq`); wake it, since
                // advancing applied does not append to the WAL.
                if let Some(w) = s.wal() {
                    w.wake_streamers();
                }
            }
        }
        Ok(())
    }

    fn apply_kind_locked(&self, kind: &RecordKind, _record_term: u64) -> Result<()> {
        let state = self.replication();
        match kind {
            RecordKind::Noop => {}
            RecordKind::TermStart { term } => {
                if let Some(s) = &state {
                    s.set_term(*term)?;
                }
            }
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
            } => {
                if self.table_exists(name) {
                    let handle = self.lookup_table(name)?;
                    if handle.schema() != schema.as_slice() {
                        return Err(Error::CorruptLog(format!(
                            "CreateTable for {name:?} with a different schema than exists"
                        )));
                    }
                    if handle.cluster_by() != cluster_by.as_deref() {
                        return Err(Error::CorruptLog(format!(
                            "CreateTable for {name:?} with a different CLUSTER BY than exists"
                        )));
                    }
                    // Idempotent re-apply.
                } else {
                    let handle = self.make_table_handle_cluster(
                        name.clone(),
                        schema.clone(),
                        cluster_by.clone(),
                    )?;
                    if !self.register_table(handle) {
                        // Lost a race with a concurrent create; verify.
                        let existing = self.lookup_table(name)?;
                        if existing.schema() != schema.as_slice() {
                            return Err(Error::CorruptLog(format!(
                                "CreateTable for {name:?} conflicts with existing schema"
                            )));
                        }
                    } else {
                        let handle = self.lookup_table(name)?;
                        handle.ensure_epoch_partition()?;
                    }
                }
            }
            RecordKind::DropTable { name } => {
                if let Ok(handle) = self.lookup_table(name) {
                    if !handle.is_in_memory() {
                        if let Some(root) = self.root() {
                            let root = root.to_path_buf();
                            handle.remove_disk_partitions(&root)?;
                        }
                    }
                    self.remove_table(name);
                }
                // Missing table: idempotent no-op.
            }
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } => {
                self.apply_append(table, *date, *start_row, columns)?;
            }
            RecordKind::ClosePartition { table, date } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // Closing a clustered disk partition seals it
                    // first; an invalid effective cluster column
                    // (config or persisted `.attrs` line) would fail
                    // there deterministically on every replay. Skip
                    // such an already-logged record as a warned
                    // no-op instead of wedging the node (mirrors
                    // SealPartition below).
                    let invalid_seal = !handle.is_in_memory()
                        && handle
                            .seal_column_for_date(*date)
                            .is_some_and(|col| handle.validate_seal_column(&col).is_err());
                    if invalid_seal {
                        eprintln!(
                            "[repl] skipping ClosePartition for {table:?} at {date}: invalid cluster column"
                        );
                    } else {
                        handle.close_partition_date(*date)?;
                    }
                }
                // Missing table: idempotent no-op (close of a dropped table).
            }
            RecordKind::SealPartition { table, date } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // Deterministic + idempotent: every node rewrites
                    // the same rows into byte-identical files.
                    // Poison-record guard: builds before leader-side
                    // seal validation logged seals for unclustered
                    // tables, and every replay then failed — bricking
                    // the directory. An invalid seal (no usable
                    // cluster column on this node) is a deterministic
                    // warned no-op so replay, followers and Raft state
                    // machines advance past it.
                    match handle.validate_sealable(*date) {
                        Ok(()) => {
                            handle.seal_partition_date(*date)?;
                        }
                        Err(e) => eprintln!(
                            "[repl] skipping invalid SealPartition for {table:?} at {date}: {e}"
                        ),
                    }
                }
                // Missing table: idempotent no-op (seal of a dropped table).
            }
            RecordKind::Batch { .. } => {
                return Err(Error::CorruptLog("nested Batch entry reached apply".into()));
            }
            RecordKind::RaftMembership { .. } => {
                // Raft-mode membership log entry: column-store no-op
                // (membership is tracked by the Raft state machine).
            }
        }
        Ok(())
    }

    fn apply_append(
        &self,
        table: &str,
        date: Date,
        start_row: u64,
        columns: &[ColumnData],
    ) -> Result<()> {
        let handle = self.lookup_table(table).map_err(|_| {
            Error::LogGap(format!(
                "Append to unknown table {table:?} at {date} start_row={start_row}"
            ))
        })?;
        // Validate column count/types against the schema.
        if columns.len() != handle.schema().len() {
            return Err(Error::CorruptLog(format!(
                "Append to {table:?} has {} columns, schema has {}",
                columns.len(),
                handle.schema().len()
            )));
        }
        for (def, col) in handle.schema().iter().zip(columns.iter()) {
            if col.column_type() != def.ty {
                return Err(Error::CorruptLog(format!(
                    "Append to {table:?} column {:?} type {:?} != schema {:?}",
                    def.name,
                    col.column_type(),
                    def.ty
                )));
            }
            match col {
                ColumnData::SymbolStr(_)
                | ColumnData::Bool(_)
                | ColumnData::Long(_)
                | ColumnData::Float(_)
                | ColumnData::Timestamp(_) => {}
                ColumnData::Symbol(_) => {
                    return Err(Error::CorruptLog(
                        "Append carries raw symbol indexes; refusing".into(),
                    ))
                }
            }
        }
        let n = row_count_of(columns) as u64;
        let current = handle.row_count_for_date(date)? as u64;
        if start_row > current {
            return Err(Error::LogGap(format!(
                "Append to {table:?} partition {date} start_row={start_row} ahead of current rows={current}"
            )));
        }
        if start_row + n <= current {
            return Ok(()); // fully overlapping: idempotent skip
        }
        let skip = (current - start_row) as usize;
        let to_append: Vec<ColumnData> = if skip == 0 {
            columns.to_vec()
        } else {
            slice_columns_tail(columns, skip)
        };
        if to_append.is_empty() || row_count_of(&to_append) == 0 {
            return Ok(());
        }
        let mem_symbols = self.mem_symbols();
        handle.append_columns_data(date, to_append, mem_symbols.as_deref())?;
        Ok(())
    }

    /// Replay WAL records with seq > applied_seq (startup recovery).
    /// Returns the number of records applied.
    pub fn replay_wal(&self) -> Result<usize> {
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(0),
        };
        let wal = match state.wal() {
            Some(w) => w,
            None => return Ok(0),
        };
        let _lock = self
            .repl_write_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut applied = state.applied_seq();
        // Snapshot base / compacted prefix: if the retained WAL starts
        // beyond the persisted applied seq, adopt the base. This also
        // covers a lazily-persisted applied_seq (see
        // `ReplState::set_applied`): replay from the first retained seq
        // is positional/idempotent against the column files.
        let first = wal.first_seq();
        if first > applied + 1 {
            applied = first - 1;
            state.set_applied(applied)?;
        }
        let mut count = 0usize;
        loop {
            let next = applied + 1;
            if next > wal.last_seq() {
                break;
            }
            let record = match wal.read_at(next)? {
                Some(r) => r,
                None => {
                    return Err(Error::LogGap(format!(
                        "WAL replay missing seq {next} (first={}, last={})",
                        wal.first_seq(),
                        wal.last_seq()
                    )))
                }
            };
            self.apply_log_record_locked(&record)?;
            applied = record.seq;
            count += 1;
            if count > 10_000_000 {
                break;
            }
        }
        if count > 0 {
            // One persisted-state fsync per startup replay, not per record.
            let _ = state.persist_state();
        }
        Ok(count)
    }

    /// Log and apply one record as leader. Assumes the repl write lock is
    /// held by the caller (see `engine.log_and_apply`).
    ///
    /// # Leader atomicity guarantee (manual replication mode)
    ///
    /// A statement that returns an error is **not applied on any
    /// node** — not locally, not on replicas, and not by WAL replay
    /// after a restart — unless it returns
    /// [`Error::OutcomeUnknown`]. Three layers enforce this:
    ///
    /// 1. *Preflight* (all-`Append` statements): schema validation
    ///    identical to apply, plus opening every touched partition's
    ///    writers, run *before* the WAL append. Deterministic
    ///    failures (`EMFILE` opening a new partition, closed
    ///    partition, schema mismatch) therefore surface before
    ///    anything is logged or shipped; positional validity is
    ///    rechecked by apply itself before it writes (layer 3). The
    ///    preflight reuses each entry's `start_row` as the
    ///    pre-statement count instead of recounting (see
    ///    `preflight_appends`).
    /// 2. *Append failure*: if `wal.append` fails without indexing a
    ///    record, nothing happened. If the record was indexed but not
    ///    synced (fsync failure), it is truncated from the WAL tail;
    ///    local apply never ran and the streamer only ships records
    ///    at or below `applied_seq`, so it never reaches a replica.
    /// 3. *Apply failure*: all-`Append` statements are rolled back by
    ///    truncating every touched partition to its pre-statement row
    ///    count and truncating the WAL record; the original error is
    ///    returned and the statement may be retried. A single
    ///    `CreateTable` is rolled back by removing the new table.
    ///    Any other kind (Seal/Close/Drop/mixed batches) cannot be
    ///    rolled back safely: the node is apply-poisoned (further
    ///    leader writes refused until restart), the record is kept
    ///    in the WAL unshipped, and [`Error::OutcomeUnknown`] is
    ///    returned. If any rollback step itself fails, the same
    ///    poison + `OutcomeUnknown` outcome applies — after a restart
    ///    the retained record may then apply during replay, which is
    ///    exactly the "outcome unknown" contract: the client must
    ///    re-read and reconcile instead of assuming rejection.
    ///
    /// Raft mode never reaches this function for writes (proposals go
    /// through the Raft runtime, whose committed entries cannot be
    /// truncated); the guard below keeps the legacy
    /// append-then-apply behaviour if it ever did.
    pub(crate) fn log_and_apply_locked(&self, kind: RecordKind) -> Result<LogRecord> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        if let Some(reason) = state.apply_poison() {
            return Err(Error::OutcomeUnknown(format!(
                "statement not attempted: leader apply state poisoned ({reason}); \
                 restart required"
            )));
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let term = state.term();
        let raft_mode = state.is_raft_mode();
        // Layer 1: preflight (manual mode only; see doc comment).
        let pre_rows = if raft_mode {
            Vec::new()
        } else {
            self.preflight_appends(&kind)?
        };
        let prev_last = wal.last_seq();
        let record = match wal.append(kind, term) {
            Ok(record) => record,
            Err(e) => {
                if raft_mode {
                    return Err(e);
                }
                // Layer 2: undo an indexed-but-unsynced record. Local
                // apply has not run, and the streamer gate
                // (`seq <= applied_seq`) keeps it unshipped.
                let now_last = wal.last_seq();
                if now_last == prev_last {
                    return Err(e);
                }
                if now_last == prev_last + 1 {
                    return match wal.truncate_after(prev_last) {
                        Ok(()) => Err(e),
                        Err(rb) => {
                            state.poison_apply(format!(
                                "wal append failed ({e}); rollback truncate failed ({rb})"
                            ));
                            Err(Error::OutcomeUnknown(format!(
                                "wal append failed ({e}); outcome unknown: record seq {} \
                                 could not be truncated from the WAL tail ({rb}); node \
                                 poisoned until restart",
                                prev_last + 1
                            )))
                        }
                    };
                }
                state.poison_apply(format!(
                    "wal append failed ({e}) with unexpected wal advance {prev_last} -> {now_last}"
                ));
                return Err(Error::OutcomeUnknown(format!(
                    "wal append failed ({e}); outcome unknown: wal advanced unexpectedly \
                     ({prev_last} -> {now_last}); node poisoned until restart"
                )));
            }
        };
        // Apply (positional, idempotent); leader_write advances
        // last_write_seq together with applied_seq.
        match self.apply_log_record_inner(&record, true) {
            Ok(()) => Ok(record),
            Err(e) => {
                if raft_mode {
                    return Err(e);
                }
                // Layer 3: roll the statement back everywhere it landed.
                self.rollback_failed_leader_record(&state, &wal, &record, &pre_rows, e)
            }
        }
    }

    /// Validate every `Append` entry of a leader statement exactly as
    /// apply would (deterministic parts only) and open the writers of
    /// every partition the statement will extend. Returns the
    /// pre-statement row count per distinct `(table, date)` touched,
    /// in first-touch order, for rollback. Appends to a table created
    /// *earlier in the same statement* are skipped (no handle exists
    /// yet; such mixed statements are not all-`Append`, so apply
    /// failures there take the poison path instead of rollback).
    ///
    /// The pre-statement count is the entry's `start_row`, not a fresh
    /// recount: the caller holds the repl write lock (see
    /// `log_and_apply_locked`) and exec computed `start_row` from the
    /// live row count under that same lock, with no apply in between,
    /// so `start_row` *is* the count. Recounting via
    /// `row_count_for_date` (re-reads `.schema`/`CURRENT`, stats every
    /// column file) doubled the per-statement metadata syscalls on the
    /// ingest hot path for zero extra safety: `apply_append`
    /// revalidates the position against the true count before writing
    /// anything (`LogGap`), and rollback truncates to `start_row`, so
    /// a hypothetical caller violating the invariant still fails
    /// atomically (apply error + WAL/partition rollback) instead of
    /// shipping. Closed partitions are likewise rechecked by
    /// `ensure_partition_writer` (and by `Table::append` at apply), so
    /// the only explicit preflight closed check kept is the `n == 0`
    /// case, where no writer is opened.
    fn preflight_appends(&self, kind: &RecordKind) -> Result<Vec<(String, Date, u64)>> {
        use std::collections::HashSet;
        let entries: Vec<&RecordKind> = match kind {
            RecordKind::Batch { entries } => entries.iter().collect(),
            other => vec![other],
        };
        let mut created: HashSet<String> = HashSet::new();
        let mut seen: HashSet<(String, Date)> = HashSet::new();
        let mut pre_rows: Vec<(String, Date, u64)> = Vec::new();
        for entry in entries {
            match entry {
                RecordKind::CreateTable { name, .. } => {
                    created.insert(name.clone());
                }
                RecordKind::Append {
                    table,
                    date,
                    start_row,
                    columns,
                } => {
                    if created.contains(table) {
                        continue;
                    }
                    let handle = self.lookup_table(table).map_err(|_| {
                        Error::LogGap(format!(
                            "Append to unknown table {table:?} at {date} start_row={start_row}"
                        ))
                    })?;
                    if columns.len() != handle.schema().len() {
                        return Err(Error::CorruptLog(format!(
                            "Append to {table:?} has {} columns, schema has {}",
                            columns.len(),
                            handle.schema().len()
                        )));
                    }
                    for (def, col) in handle.schema().iter().zip(columns.iter()) {
                        if col.column_type() != def.ty {
                            return Err(Error::CorruptLog(format!(
                                "Append to {table:?} column {:?} type {:?} != schema {:?}",
                                def.name,
                                col.column_type(),
                                def.ty
                            )));
                        }
                        if matches!(col, ColumnData::Symbol(_)) {
                            return Err(Error::CorruptLog(
                                "Append carries raw symbol indexes; refusing".into(),
                            ));
                        }
                    }
                    let n = row_count_of(columns) as u64;
                    // Pre-statement count (see fn doc): `start_row` was
                    // computed by exec under the repl write lock this
                    // caller still holds; apply revalidates positionally.
                    let current = *start_row;
                    let key = (handle.name().to_string(), *date);
                    if seen.insert(key.clone()) {
                        pre_rows.push((key.0.clone(), key.1, current));
                    }
                    if n == 0 {
                        // No writer is opened for an empty append, so
                        // keep the closed-partition refusal explicit.
                        if handle.is_closed(*date) {
                            return Err(Error::PartitionClosed(*date));
                        }
                    } else {
                        // Opens the writer (surfacing EMFILE/ENOSPC and
                        // closed partitions before the WAL append).
                        handle.ensure_partition_writer(*date)?;
                    }
                }
                _ => {}
            }
        }
        Ok(pre_rows)
    }

    /// Undo a leader record whose apply failed (layer 3 above).
    /// Always returns `Err`: the original apply error when rollback
    /// fully succeeded (statement applied nowhere, retryable), or
    /// [`Error::OutcomeUnknown`] after poisoning the node when it
    /// could not.
    fn rollback_failed_leader_record(
        &self,
        state: &std::sync::Arc<crate::repl::state::ReplState>,
        wal: &std::sync::Arc<crate::repl::log::Wal>,
        record: &LogRecord,
        pre_rows: &[(String, Date, u64)],
        orig: Error,
    ) -> Result<LogRecord> {
        let all_append = match &record.kind {
            RecordKind::Append { .. } => true,
            RecordKind::Batch { entries } => entries
                .iter()
                .all(|e| matches!(e, RecordKind::Append { .. })),
            _ => false,
        };
        let poison = |state: &std::sync::Arc<crate::repl::state::ReplState>,
                      reason: String,
                      msg: String|
         -> Result<LogRecord> {
            state.poison_apply(reason);
            Err(Error::OutcomeUnknown(msg))
        };
        if all_append {
            // Roll partitions back first (reverse touch order), then
            // drop the WAL record. Either step failing leaves the
            // outcome unknown: the retained record may apply on
            // restart replay, and the streamer gate meanwhile keeps
            // it off replicas (`seq > applied_seq`).
            let mut rollback_err: Option<Error> = None;
            for (table, date, keep) in pre_rows.iter().rev() {
                let res = self
                    .lookup_table(table)
                    .and_then(|h| h.truncate_partition_date(*date, *keep))
                    .map(|_| ());
                if let Err(e) = res {
                    if rollback_err.is_none() {
                        rollback_err = Some(e);
                    }
                }
            }
            if let Some(rb) = rollback_err {
                return poison(
                    state,
                    format!("apply failed ({orig}); partition rollback failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: partition rollback \
                         failed ({rb}); WAL record seq {} retained unshipped; node \
                         poisoned until restart",
                        record.seq
                    ),
                );
            }
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); record seq {} retained unshipped; node poisoned \
                         until restart",
                        record.seq
                    ),
                ),
            };
        }
        if let RecordKind::CreateTable { name, .. } = &record.kind {
            // Single-table create: remove the half-created table,
            // then drop the WAL record.
            let mut remove_err: Option<Error> = None;
            if let Ok(handle) = self.lookup_table(name) {
                if !handle.is_in_memory() {
                    if let Some(root) = self.root() {
                        let root = root.to_path_buf();
                        if let Err(e) = handle.remove_disk_partitions(&root) {
                            remove_err = Some(e);
                        }
                    }
                }
            }
            self.remove_table(name);
            if let Some(rb) = remove_err {
                return poison(
                    state,
                    format!("apply failed ({orig}); create rollback failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: CreateTable rollback \
                         failed ({rb}); node poisoned until restart"
                    ),
                );
            }
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); node poisoned until restart"
                    ),
                ),
            };
        }
        poison(
            state,
            format!(
                "apply failed ({orig}); kind {} is not rollback-able",
                record.kind_byte()
            ),
            format!(
                "apply failed ({orig}); outcome unknown: statement kind {} cannot be \
                 rolled back; WAL record seq {} retained unshipped; node poisoned \
                 until restart",
                record.kind_byte(),
                record.seq
            ),
        )
    }

    /// Log and apply a whole statement as ONE `Batch` record (atomic in
    /// the log: one frame, one CRC). Assumes the repl write lock held.
    pub(crate) fn log_and_apply_batch_locked(&self, entries: Vec<RecordKind>) -> Result<LogRecord> {
        if entries.len() == 1 {
            let kind = entries.into_iter().next().unwrap_or(RecordKind::Noop);
            return self.log_and_apply_locked(kind);
        }
        self.log_and_apply_locked(RecordKind::Batch { entries })
    }

    /// Log and apply with the write lock taken (admin/promote paths).
    pub fn log_and_apply(&self, kind: RecordKind) -> Result<LogRecord> {
        let _lock = self
            .repl_write_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.log_and_apply_locked(kind)
    }

    /// Wait for the configured ack mode for `seq` (leader write path).
    pub(crate) fn wait_ack_mode(&self, seq: u64) -> Result<()> {
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(()),
        };
        match state.config().ack_mode {
            super::state::AckMode::Local => Ok(()),
            super::state::AckMode::Replicas(n) => {
                let timeout =
                    std::time::Duration::from_millis(state.config().ack_timeout_ms.max(1));
                if state.wait_for_replica_acks(seq, n, timeout) {
                    Ok(())
                } else {
                    Err(Error::Repl(format!(
                        "ack-mode replicas={n} timeout after {}ms waiting for seq {seq}; \
                         the record is logged and applied locally but was not acknowledged \
                         by enough replicas",
                        state.config().ack_timeout_ms
                    )))
                }
            }
        }
    }

    /// Promote this node to leader: bump persisted term and log TermStart.
    pub fn promote(&self) -> Result<u64> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        if state.is_raft_mode() {
            return Err(Error::Repl(
                "manual promote is disabled in raft mode; leader election is automatic".into(),
            ));
        }
        let _lock = self
            .repl_write_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let term = state.bump_term()?;
        state.set_role(crate::repl::Role::Leader)?;
        if state.wal().is_some() {
            let record = state
                .wal()
                .ok_or_else(|| Error::Repl("wal missing".into()))?
                .append(RecordKind::TermStart { term }, term)?;
            self.apply_log_record_inner(&record, true)?;
        }
        Ok(term)
    }

    /// Demote this node to replica following `leader_addr` (persisted).
    pub fn demote(&self, leader_addr: Option<String>) -> Result<()> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        if state.is_raft_mode() {
            return Err(Error::Repl(
                "manual demote is disabled in raft mode; leader election is automatic".into(),
            ));
        }
        let _lock = self
            .repl_write_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(a) = leader_addr {
            state.set_leader_addr(Some(a))?;
        }
        state.set_role(crate::repl::Role::Replica)?;
        Ok(())
    }

    /// Close one partition through the log (leader) or directly (standalone).
    pub fn close_partition(&self, table: &str, date: Date) -> Result<()> {
        // Validate BEFORE logging/proposing: the table must exist,
        // and a clustered disk partition's effective cluster column
        // must be usable (close seals first). Otherwise the record
        // would be logged and then fail on every apply/replay.
        let handle = self.lookup_table(table)?;
        if !handle.is_in_memory() {
            if let Some(col) = handle.seal_column_for_date(date) {
                handle.validate_seal_column(&col)?;
            }
        }
        #[cfg(feature = "server")]
        if let Some(rt) = self.raft_runtime() {
            let _gate = rt.lock_write_gate();
            // Drain pipelined appends + clear positional counters
            // before the serial close proposes (Phase 7b barrier).
            let state = self
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            rt.propose_blocking(vec![RecordKind::ClosePartition {
                table: table.to_string(),
                date,
            }])?;
            return Ok(());
        }
        if let Some(state) = self.replication() {
            if state.wal().is_some() {
                let _lock = self
                    .repl_write_lock()
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                let record = self.log_and_apply_locked(RecordKind::ClosePartition {
                    table: table.to_string(),
                    date,
                })?;
                self.wait_ack_mode(record.seq)?;
                return Ok(());
            }
        }
        let handle = self.lookup_table(table)?;
        handle.close_partition_date(date)
    }

    /// Type helper retained for schema validation in apply.
    #[allow(dead_code)]
    fn _schema_types(&self, schema: &[crate::types::ColumnDef]) -> Vec<ColumnType> {
        schema.iter().map(|c| c.ty).collect()
    }
}
