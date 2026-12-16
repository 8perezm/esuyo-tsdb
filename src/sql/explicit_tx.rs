//! Explicit transaction blocks (`BEGIN` … `COMMIT`/`ROLLBACK`).
//!
//! Design: `docs/design/TRANSACTIONS.md`. Rows written inside an
//! explicit block are *staged* in memory, keyed by the pgwire
//! session id, and never touch the column store, WAL, or other
//! sessions until `COMMIT`. The commit publishes the whole buffer
//! through the atomic-COPY transaction substrate
//! ([`crate::sql::exec::CopyTxState`]: `TxBegin`/`TxChunk`/
//! `TxCommit` log records, one durable commit marker, one in-memory
//! publish) — the same machinery a COPY FROM uses, so standalone,
//! manual-replication, and Raft modes all get their existing
//! all-or-nothing, crash-recoverable semantics for free, and no new
//! log record kinds are introduced (older binaries replay a
//! transaction commit exactly like a COPY commit).
//!
//! `ROLLBACK`, a dropped connection, and a server crash before the
//! commit marker discard the buffer: nothing was ever landed, so
//! there is nothing to undo.
//!
//! A block may stage writes for several tables; COMMIT publishes
//! them all-or-nothing (one `Batch` decision record in WAL modes, a
//! journal-group decision in standalone mode — see
//! [`crate::sql::exec::commit_copy_txs`]). The owning session reads
//! its own staged rows back through an in-memory overlay appended
//! to its scans; other sessions see nothing until COMMIT.
//!
//! Statements that cannot stage (UPDATE/DELETE/DDL/…) run
//! immediately instead of being refused: any staged rows are
//! published first (preserving statement order), a WARNING says the
//! statement is not covered by the transaction, and the effect is
//! recorded so a later ROLLBACK — or a COMMIT of a failed block —
//! can list exactly which changes remain applied.
//!
//! The autocommit path never touches this module: every entry point
//! first checks the `explicit_tx_any_active` atomic, which is false
//! unless some session is inside an explicit block right now.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::sql::catalog::{Backend, MemColumn, MemSymbols, TableHandle};
use crate::sql::exec::{commit_copy_txs, extend_column_data, truncate_column, CopyTxState};
use crate::sql::locks::LockMode;
use crate::sql::mem_budget;
use crate::types::{ColumnData, Date, SYMBOL_NULL};
use crate::CancelToken;

/// Per-partition merged columns handed to
/// [`CopyTxState::land`] at commit time: `(date, columns)` pairs.
type StagedPartitions = Vec<(Date, Vec<ColumnData>)>;

/// One table's staged rows inside a block: merged columns per
/// partition date (schema order) plus the row count.
#[derive(Clone, Default)]
pub(crate) struct StagedTable {
    partitions: BTreeMap<Date, Vec<ColumnData>>,
    rows: u64,
    /// The table's `schema_version` the staged rows were built
    /// against (0 = untracked). A same-session ALTER publish-firsts
    /// the buffer before bumping the version, so rows staged after
    /// it record the new version and commit normally; a CONCURRENT
    /// ALTER leaves a mismatch, which staging/commit reject with
    /// `SchemaChanged` (40001) instead of landing rows shaped for
    /// the wrong schema (review D1).
    schema_version: u64,
    /// Target table identity + layout generation captured when rows
    /// were staged (review round 2 N2): DROP+CREATE / CREATE OR
    /// REPLACE / ALTER swap the catalog handle and TRUNCATE bumps the
    /// layout generation, so COMMIT rejects the stale buffer with
    /// retryable `SchemaChanged` (40001) instead of silently losing it.
    handle: Option<Arc<TableHandle>>,
    layout_generation: u64,
}

/// One savepoint's snapshot of the staging buffer: per-(table,
/// partition) column lengths (truncation restores exactly these
/// rows), plus the row/byte counters at capture time.
struct SavepointSnapshot {
    name: String,
    lens: Vec<(String, Date, Vec<usize>)>,
    rows: u64,
    bytes: u64,
    /// Staged-notification count at capture time (hub side):
    /// ROLLBACK TO truncates the block's staged `NOTIFY`s back to
    /// this length, as in PostgreSQL.
    notify_len: usize,
    /// Staged LISTEN/UNLISTEN op count at capture time.
    listen_len: usize,
    /// Full row-lock snapshot (`(table, mode)` per held lock) at
    /// capture time: ROLLBACK TO — and the immediate subtransaction
    /// abort on a statement error — restores exactly this set and
    /// these strengths (review N3). A bare entry count cannot
    /// express a mode upgraded after the savepoint.
    locks: Vec<(String, LockMode)>,
}

/// Staged state of one session's open explicit transaction.
#[derive(Default)]
pub(crate) struct ExplicitTxState {
    /// Staged writes per table (canonical table name).
    tables: BTreeMap<String, StagedTable>,
    rows: u64,
    bytes: u64,
    savepoints: Vec<SavepointSnapshot>,
    /// Descriptions of statements that ran immediately inside this
    /// block (UPDATE/DELETE/DDL/…, plus any staged rows published
    /// early in front of them). A ROLLBACK or a COMMIT of a failed
    /// block reports these as still applied.
    non_tx_effects: Vec<String>,
    /// WARNING notices queued for the wire layer to send after the
    /// current statement (drained by the pg layer).
    notices: Vec<String>,
    /// A statement failed inside this block: PostgreSQL then reports
    /// `idle in transaction (aborted)` until COMMIT/ROLLBACK (N12).
    aborted: bool,
    /// Live row count of every user table when the block began. A
    /// ROLLBACK uses this to correct `n_live_tup` for UPDATE/DELETE that
    /// ran immediately (they published staged rows and cannot be undone
    /// in storage, but must not overstate the estimate — review N16).
    live_at_begin: BTreeMap<String, usize>,
    /// Tables touched by immediate statements (UPDATE/DELETE/keyed
    /// INSERT) in this block, with the table handle identity and
    /// layout generation captured at statement start. COMMIT validates
    /// they still match the catalog (review round 2 N2).
    touched: Vec<(String, Arc<TableHandle>, u64)>,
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
/// instead of omitting them (TRANSACTIONS.md). Plain SELECTs read
/// their own writes through the scan overlay and never see this.
pub(crate) fn read_own_writes_message(table: Option<&str>) -> String {
    match table {
        Some(t) => format!(
            "cannot COPY out of table {t:?} inside this transaction block: it has \
             uncommitted staged rows and COPY TO/SUBSCRIBE reads committed \
             state only; COMMIT or ROLLBACK first \
             (see docs/design/TRANSACTIONS.md)"
        ),
        None => "cannot run this COPY inside this transaction block: it has \
             uncommitted staged rows and COPY TO/SUBSCRIBE reads committed \
             state only; COMMIT or ROLLBACK first \
             (see docs/design/TRANSACTIONS.md)"
            .to_string(),
    }
}

impl crate::Engine {
    fn explicit_txs_lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, ExplicitTxState>> {
        crate::lock(&self.explicit_txs)
    }

    /// Open an explicit block for `session_id` (idempotent; a second
    /// BEGIN inside a block is a no-op here — the wire layer owns
    /// the “already in progress” notice, as in PostgreSQL).
    pub(crate) fn explicit_tx_begin(&self, session_id: u64) {
        // Snapshot logical live counts so a later ROLLBACK can restore the
        // estimate even though non-tx UPDATE/DELETE were applied in place.
        let mut live_at_begin = BTreeMap::new();
        {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (name, handle) in catalog.iter() {
                if !crate::sql::pg_compat::is_virtual_name(name) {
                    live_at_begin.insert(name.clone(), handle.row_count_total());
                }
            }
        }
        let mut map = self.explicit_txs_lock();
        let st = map.entry(session_id).or_default();
        if st.live_at_begin.is_empty() {
            st.live_at_begin = live_at_begin;
        }
        drop(map);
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

    /// Whether the session's block currently holds staged rows.
    pub(crate) fn explicit_tx_buffer_nonempty(&self, session_id: u64) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        self.explicit_txs_lock()
            .get(&session_id)
            .is_some_and(|st| st.rows > 0)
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
        self.explicit_txs_lock()
            .get(&session_id)
            .and_then(|st| st.tables.keys().next().cloned())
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
        self.explicit_txs_lock()
            .get(&sid)
            .and_then(|st| st.tables.get(table))
            .is_some_and(|t| t.rows > 0)
    }

    /// Whether the calling thread's session holds any staged rows.
    pub(crate) fn explicit_tx_any_staged_current(&self) -> bool {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return false;
        }
        let sid = crate::sql::sequences::current_session_id();
        self.explicit_tx_buffer_nonempty(sid)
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

    /// Intern every symbol string held in the session's staged
    /// rows into the live dictionary, so a dict snapshot taken
    /// afterwards resolves them (partition pruning must not
    /// short-circuit a scan whose only matching rows are staged).
    /// Interning is append-only; symbols of a rolled-back block
    /// simply stay unused, exactly as for a failed autocommit
    /// INSERT. No-op outside a block.
    pub(crate) fn explicit_tx_preintern_staged(&self, session_id: u64) {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return;
        }
        // Collect the strings under the lock, intern outside it.
        let mut pending: Vec<(String, String)> = Vec::new();
        {
            let map = self.explicit_txs_lock();
            let Some(st) = map.get(&session_id) else {
                return;
            };
            for (table, staged) in &st.tables {
                for cols in staged.partitions.values() {
                    for col in cols {
                        if let ColumnData::SymbolStr(values) = col {
                            for v in values.iter().flatten() {
                                pending.push((table.clone(), v.clone()));
                            }
                        }
                    }
                }
            }
        }
        let mem_symbols = self.mem_symbols();
        for (table, symbol) in &pending {
            match &mem_symbols {
                Some(ms) => {
                    let _ = ms.intern(symbol);
                }
                None => {
                    if let Backend::Disk { db } = self.backend() {
                        let _ = db.intern_symbol(symbol);
                    }
                    let _ = table;
                }
            }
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
        merge_partitions(&mut entry.partitions, partitions);
        entry.rows += added_rows;
        st.rows += added_rows;
        st.bytes = new_bytes;
        Ok(added_rows)
    }

    pub(crate) fn explicit_tx_savepoint(&self, session_id: u64, raw_name: &str) -> Result<()> {
        let name = normalize_savepoint_name(raw_name);
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let mut lens = Vec::new();
        for (table, staged) in &st.tables {
            for (date, cols) in &staged.partitions {
                lens.push((
                    table.clone(),
                    *date,
                    cols.iter().map(ColumnData::len).collect::<Vec<_>>(),
                ));
            }
        }
        let notify_len = self.notify_hub.tx_len(session_id);
        let listen_len = self.notify_hub.tx_listen_len(session_id);
        let locks = self.row_locks.locks_snapshot(session_id);
        st.savepoints.push(SavepointSnapshot {
            name,
            lens,
            rows: st.rows,
            bytes: st.bytes,
            notify_len,
            listen_len,
            locks,
        });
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
        match st.savepoints.iter().rposition(|sp| sp.name == name) {
            // RELEASE destroys the named savepoint and every one
            // established after it (PostgreSQL semantics).
            Some(pos) => {
                st.savepoints.truncate(pos);
                Ok(())
            }
            None => Err(Error::InvalidSavepoint(name)),
        }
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
        let lens = &st.savepoints[pos].lens;
        // Drop partitions first staged after the savepoint, then
        // truncate every surviving partition back to its snapshot
        // column lengths.
        let keep: std::collections::HashSet<(String, Date)> =
            lens.iter().map(|(t, d, _)| (t.clone(), *d)).collect();
        for (table, staged) in st.tables.iter_mut() {
            staged
                .partitions
                .retain(|date, _| keep.contains(&(table.clone(), *date)));
        }
        st.tables.retain(|_, staged| !staged.partitions.is_empty());
        for (table, date, col_lens) in lens {
            if let Some(cols) = st
                .tables
                .get_mut(table)
                .and_then(|staged| staged.partitions.get_mut(date))
            {
                for (col, len) in cols.iter_mut().zip(col_lens.iter()) {
                    truncate_column(col, *len);
                }
            }
        }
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
        drop(map);
        let keep: Vec<(String, LockMode)> = keep
            .into_iter()
            .filter(|(t, _)| self.lookup_table(t).is_ok())
            .collect();
        self.notify_hub
            .tx_truncate(session_id, notify_len, listen_len);
        self.row_locks.restore_snapshot(session_id, &keep);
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
    fn explicit_tx_validate_touched(
        &self,
        touched: &[(String, Arc<TableHandle>, u64)],
    ) -> Result<()> {
        for (name, handle, layout_generation) in touched {
            let current = match self.lookup_table(name) {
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
            txs.push((CopyTxState::new(self, handle)?, Arc::clone(handle)));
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
        let Some(st) = st else {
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
        let result = match self.explicit_tx_validate_touched(&st.touched) {
            Err(e) => Err(e),
            Ok(()) if st.rows == 0 => Ok(0),
            Ok(()) => self.explicit_tx_commit_tables(st.tables, cancel),
        };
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
                Ok(rows)
            }
            Err(e) => Err(e),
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
        if st.rows == 0 {
            let mut map = self.explicit_txs_lock();
            map.insert(session_id, st);
            return Ok((0, Vec::new()));
        }
        let rows = st.rows;
        let names: Vec<String> = st.tables.keys().cloned().collect();
        let backup: BTreeMap<String, StagedTable> = st.tables.clone();
        let tables = std::mem::take(&mut st.tables);
        match self.explicit_tx_commit_tables(tables, cancel) {
            Ok(_) => {
                st.rows = 0;
                st.bytes = 0;
                for sp in st.savepoints.iter_mut() {
                    sp.lens.clear();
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
                let mut map = self.explicit_txs_lock();
                map.insert(session_id, st);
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

    /// Convert staged `ColumnData` to overlay `MemColumn`s. Symbol
    /// strings intern into the engine's live dictionary (memory
    /// backend) or the database dictionary (disk backend), so ids
    /// match the snapshot the executor resolves against.
    fn staged_columns_to_mem(
        &self,
        handle: &TableHandle,
        columns: Vec<ColumnData>,
    ) -> Result<Vec<MemColumn>> {
        let schema = handle.schema();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ColumnType;

    fn test_engine() -> Arc<crate::Engine> {
        let engine = crate::Engine::in_memory();
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create t");
        engine
            .execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create u");
        Arc::new(engine)
    }

    fn two_rows(date_a: &str) -> Vec<(Date, Vec<ColumnData>)> {
        vec![(
            Date::parse(date_a).expect("date"),
            vec![
                ColumnData::Timestamp(vec![1, 2]),
                ColumnData::SymbolStr(vec![Some("AAPL".into()), Some("MSFT".into())]),
                ColumnData::Float(vec![10.0, 20.0]),
                ColumnData::Long(vec![100, 200]),
            ],
        )]
    }

    fn count(engine: &crate::Engine, table: &str) -> i64 {
        match engine
            .execute(&format!("SELECT count(*) FROM {table}"))
            .expect("count")
        {
            crate::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
                crate::Value::Long(n) => *n,
                other => panic!("count has unexpected value {other:?}"),
            },
            other => panic!("count returned {other:?}"),
        }
    }

    #[test]
    fn staged_rows_invisible_until_commit_then_atomic() {
        let engine = test_engine();
        let sid = 77;
        engine.explicit_tx_begin(sid);
        let staged = engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect("stage");
        assert_eq!(staged, 2);
        // Other sessions (session 0 here) see nothing yet.
        assert_eq!(count(&engine, "t"), 0);
        let committed = engine.explicit_tx_commit(sid, None).expect("commit");
        assert_eq!(committed, 2);
        assert_eq!(count(&engine, "t"), 2);
    }

    #[test]
    fn rollback_and_savepoints_discard_exactly() {
        let engine = test_engine();
        let sid = 78;
        engine.explicit_tx_begin(sid);
        engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect("stage 1");
        engine.explicit_tx_savepoint(sid, "s1").expect("savepoint");
        // Stage a second partition after the savepoint.
        engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.12"))
            .expect("stage 2");
        engine
            .explicit_tx_rollback_to_savepoint(sid, "S1")
            .expect("rollback to s1 (case-folded)");
        // Only the first partition's rows remain staged.
        assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 2);
        assert_eq!(count(&engine, "t"), 2);

        // Full rollback discards everything.
        engine.explicit_tx_begin(sid);
        engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect("stage again");
        engine.explicit_tx_rollback(sid);
        assert_eq!(count(&engine, "t"), 2, "rollback must not add rows");
    }

    #[test]
    fn release_unknown_savepoint_and_second_table_stages_atomically() {
        let engine = test_engine();
        let sid = 79;
        engine.explicit_tx_begin(sid);
        assert!(matches!(
            engine.explicit_tx_release_savepoint(sid, "nope"),
            Err(Error::InvalidSavepoint(_))
        ));
        engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect("stage t");
        // A second table stages into the same block and commits
        // together with the first.
        engine
            .explicit_tx_stage(sid, "u", two_rows("2026.12.11"))
            .expect("stage u");
        assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 4);
        assert_eq!(count(&engine, "t"), 2);
        assert_eq!(count(&engine, "u"), 2);

        // Rollback returns the recorded non-transactional effects.
        engine.explicit_tx_begin(sid);
        let effects = engine.explicit_tx_rollback(sid);
        assert!(effects.is_empty(), "no effects expected: {effects:?}");
    }

    #[test]
    fn non_tx_statement_records_effect_and_notice() {
        let engine = test_engine();
        let sid = 81;
        engine.explicit_tx_begin(sid);
        engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect("stage t");
        // The staged rows publish first (order preserved), the
        // effect is recorded and a WARNING queued for the wire.
        engine
            .explicit_tx_non_tx_statement(sid, "DELETE", None)
            .expect("non-tx statement prep");
        assert_eq!(count(&engine, "t"), 2, "staged rows publish first");
        let notices = engine.explicit_tx_drain_notices(sid);
        assert_eq!(notices.len(), 1, "one warning queued: {notices:?}");
        assert!(notices[0].contains("DELETE"), "notice: {notices:?}");
        assert!(
            notices[0].contains("published first"),
            "notice: {notices:?}"
        );
        let effects = engine.explicit_tx_rollback(sid);
        assert_eq!(
            effects.len(),
            1,
            "effect recorded for rollback: {effects:?}"
        );
        assert!(effects[0].contains("DELETE"), "effect: {effects:?}");
    }

    #[test]
    fn staged_bytes_bounded_by_query_memory_limit() {
        let engine = test_engine();
        let sid = 80;
        engine.explicit_tx_begin(sid);
        let _limit = mem_budget::LimitOverride::new(16);
        let err = engine
            .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
            .expect_err("two rows exceed a 16-byte staging bound");
        assert!(matches!(err, Error::ResultTooLarge(_)), "got {err:?}");
        // Nothing was staged by the refused statement.
        assert!(!engine.explicit_tx_buffer_nonempty(sid));
        engine.explicit_tx_rollback(sid);
        let _ = ColumnType::Long;
    }

    #[test]
    fn mark_aborted_releases_only_post_savepoint_locks() {
        // Review N1/N3 (engine level): a statement error inside a
        // savepoint immediately releases locks taken after it and
        // restores pre-savepoint strengths; without a savepoint
        // everything goes at once. ROLLBACK TO then clears the
        // aborted flag and keeps the pre-savepoint lock.
        use crate::sql::locks::{LockMode, LockWait};
        let engine = test_engine();
        let sid = 91;
        engine.explicit_tx_begin(sid);
        engine
            .row_locks
            .acquire(sid, 91, "t", LockMode::Share, LockWait::Wait, None)
            .expect("pre-savepoint share");
        engine.explicit_tx_savepoint(sid, "s1").expect("savepoint");
        engine
            .row_locks
            .acquire(sid, 91, "t", LockMode::Update, LockWait::Wait, None)
            .expect("post-savepoint upgrade");
        engine
            .row_locks
            .acquire(sid, 91, "u", LockMode::Update, LockWait::Wait, None)
            .expect("post-savepoint u");
        engine.explicit_tx_mark_aborted(sid);
        assert!(engine.explicit_tx_is_aborted(sid));
        assert_eq!(
            engine.row_locks.locks_snapshot(sid),
            vec![("t".to_string(), LockMode::Share)],
            "only the pre-savepoint lock at its original strength survives"
        );
        engine
            .explicit_tx_rollback_to_savepoint(sid, "s1")
            .expect("rollback to");
        assert!(!engine.explicit_tx_is_aborted(sid), "aborted clears");
        assert_eq!(engine.row_locks.locks_snapshot(sid).len(), 1);
        engine.explicit_tx_rollback(sid);

        // No savepoint: everything released at the error.
        engine.explicit_tx_begin(sid);
        engine
            .row_locks
            .acquire(sid, 91, "t", LockMode::Update, LockWait::Wait, None)
            .expect("lock");
        engine.explicit_tx_mark_aborted(sid);
        assert!(
            engine.row_locks.locks_snapshot(sid).is_empty(),
            "no-savepoint abort releases all locks immediately"
        );
        engine.explicit_tx_rollback(sid);
    }

    #[test]
    fn savepoint_name_normalisation() {
        assert_eq!(normalize_savepoint_name("S1"), "s1");
        assert_eq!(normalize_savepoint_name("\"MySp\""), "MySp");
        assert_eq!(normalize_savepoint_name("sp2;"), "sp2");
    }
}
