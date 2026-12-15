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
//! The autocommit path never touches this module: every entry point
//! first checks the `explicit_tx_any_active` atomic, which is false
//! unless some session is inside an explicit block right now.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::sql::catalog::TableHandle;
use crate::sql::exec::{extend_column_data, truncate_column, CopyTxState};
use crate::sql::mem_budget;
use crate::types::{ColumnData, Date};
use crate::CancelToken;

/// One savepoint's snapshot of the staging buffer: per-partition
/// column lengths (truncation restores exactly these rows), plus the
/// row/byte counters at capture time.
struct SavepointSnapshot {
    name: String,
    lens: Vec<(Date, Vec<usize>)>,
    rows: u64,
    bytes: u64,
}

/// Staged state of one session's open explicit transaction.
#[derive(Default)]
pub(crate) struct ExplicitTxState {
    /// The single table this block may write (see the module docs:
    /// multi-table blocks are refused, never partially applied).
    table: Option<String>,
    /// Merged staged columns per partition date, schema order.
    partitions: BTreeMap<Date, Vec<ColumnData>>,
    rows: u64,
    bytes: u64,
    savepoints: Vec<SavepointSnapshot>,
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

/// The error a read returns while its own session holds staged rows:
/// the engine cannot merge pending rows into an arbitrary SELECT
/// correctly, so it refuses loudly instead of omitting them
/// (TRANSACTIONS.md §“read-your-own-writes”).
pub(crate) fn read_own_writes_message(table: Option<&str>) -> String {
    match table {
        Some(t) => format!(
            "cannot query table {t:?} inside this transaction block: it has \
             uncommitted staged rows and read-your-own-writes is not supported \
             for this query; COMMIT or ROLLBACK first \
             (see docs/design/TRANSACTIONS.md)"
        ),
        None => "cannot run this query inside this transaction block: it has \
             uncommitted staged rows and read-your-own-writes is not supported \
             for this query; COMMIT or ROLLBACK first \
             (see docs/design/TRANSACTIONS.md)"
            .to_string(),
    }
}

pub(crate) fn read_own_writes_error(table: Option<&str>) -> Error {
    Error::Unsupported(read_own_writes_message(table))
}

/// The error a non-staging statement (UPDATE/DELETE/DDL/…) returns
/// inside an explicit block: applying it immediately would make a
/// later ROLLBACK a silent lie, so it is refused instead.
pub(crate) fn refused_in_tx_error(what: &str) -> Error {
    Error::Unsupported(format!(
        "{what} is not supported inside an explicit transaction block \
         (BEGIN ... COMMIT): it would apply immediately and could not be \
         rolled back; run it in autocommit mode instead \
         (see docs/design/TRANSACTIONS.md)"
    ))
}

impl crate::Engine {
    fn explicit_txs_lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, ExplicitTxState>> {
        crate::lock(&self.explicit_txs)
    }

    /// Open an explicit block for `session_id` (idempotent; a second
    /// BEGIN inside a block is a no-op here — the wire layer owns
    /// the “already in progress” notice, as in PostgreSQL).
    pub(crate) fn explicit_tx_begin(&self, session_id: u64) {
        let mut map = self.explicit_txs_lock();
        map.entry(session_id).or_default();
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

    /// The table the session's block has staged writes for, if any.
    pub(crate) fn explicit_tx_table(&self, session_id: u64) -> Option<String> {
        if !self.explicit_tx_any_active.load(Ordering::Relaxed) {
            return None;
        }
        self.explicit_txs_lock()
            .get(&session_id)
            .and_then(|st| st.table.clone())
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
    /// added. Refuses a second table and any buffer that would
    /// exceed the query memory limit.
    pub(crate) fn explicit_tx_stage(
        &self,
        session_id: u64,
        table: &str,
        partitions: Vec<(Date, Vec<ColumnData>)>,
    ) -> Result<u64> {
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
        if let Some(existing) = &st.table {
            if existing != table {
                return Err(Error::Unsupported(format!(
                    "explicit transaction blocks currently stage writes for a \
                     single table ({existing:?}); refusing to also write \
                     {table:?} — COMMIT or ROLLBACK first, then retry \
                     (see docs/design/TRANSACTIONS.md)"
                )));
            }
        }
        let limit = self.explicit_tx_limit();
        let new_bytes = st.bytes.saturating_add(added_bytes);
        if limit > 0 && new_bytes > limit {
            return Err(Error::ResultTooLarge(format!(
                "staged transaction data needs {new_bytes} bytes, exceeding \
                 the query memory limit of {limit} bytes; nothing from this \
                 statement was staged — COMMIT or ROLLBACK first, or raise \
                 esuyo_query_memory_limit"
            )));
        }
        st.table = Some(table.to_string());
        merge_partitions(&mut st.partitions, partitions);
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
        let lens = st
            .partitions
            .iter()
            .map(|(date, cols)| (*date, cols.iter().map(ColumnData::len).collect::<Vec<_>>()))
            .collect();
        st.savepoints.push(SavepointSnapshot {
            name,
            lens,
            rows: st.rows,
            bytes: st.bytes,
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
        let keep: std::collections::HashSet<Date> = lens.iter().map(|(d, _)| *d).collect();
        st.partitions.retain(|date, _| keep.contains(date));
        for (date, col_lens) in lens {
            if let Some(cols) = st.partitions.get_mut(date) {
                for (col, len) in cols.iter_mut().zip(col_lens.iter()) {
                    truncate_column(col, *len);
                }
            }
        }
        if st.partitions.is_empty() {
            st.table = None;
        }
        st.rows = snap_rows;
        st.bytes = snap_bytes;
        // Savepoints established after the target are destroyed;
        // the target itself survives (PostgreSQL semantics).
        st.savepoints.truncate(pos + 1);
        Ok(())
    }

    /// Discard the session's block and everything staged in it
    /// (ROLLBACK, disconnect, session teardown). Nothing was ever
    /// landed, so this is a pure memory drop.
    pub(crate) fn explicit_tx_rollback(&self, session_id: u64) {
        let mut map = self.explicit_txs_lock();
        map.remove(&session_id);
        if map.is_empty() {
            self.explicit_tx_any_active.store(false, Ordering::Relaxed);
        }
    }

    /// Publish the session's whole staged buffer atomically through
    /// the atomic-COPY substrate and end the block. On error the
    /// block has still ended (nothing is half-published: land
    /// failures abort, post-marker failures are owned by the
    /// substrate's recovery, exactly as for COPY).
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
            return Ok(0);
        };
        if st.rows == 0 {
            return Ok(0);
        }
        let table = st
            .table
            .clone()
            .ok_or_else(|| Error::TypeError("staged rows without a table (internal)".into()))?;
        let handle: Arc<TableHandle> = self.lookup_table(&table)?;
        let partitions: Vec<(Date, Vec<ColumnData>)> = st.partitions.into_iter().collect();
        let rows = st.rows;
        let mut tx = CopyTxState::new(self, &handle)?;
        tx.land(self, &handle, partitions, cancel)
            .inspect_err(|_e| {
                tx.abort(self, &handle);
            })?;
        match tx.commit(self, &handle, cancel) {
            Ok(()) => Ok(rows),
            Err(e) => {
                if !tx.is_resolved() {
                    tx.abort(self, &handle);
                }
                Err(e)
            }
        }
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
    fn release_unknown_savepoint_and_second_table_refused() {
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
        let err = engine
            .explicit_tx_stage(sid, "u", two_rows("2026.12.11"))
            .expect_err("second table must be refused");
        assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
        engine.explicit_tx_rollback(sid);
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
    fn savepoint_name_normalisation() {
        assert_eq!(normalize_savepoint_name("S1"), "s1");
        assert_eq!(normalize_savepoint_name("\"MySp\""), "MySp");
        assert_eq!(normalize_savepoint_name("sp2;"), "sp2");
    }
}
