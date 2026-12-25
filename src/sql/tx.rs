//! Atomic-COPY transaction substrate (design §§2–3, 5; task A2).
//!
//! A [`StagingTx`] lands row bytes *invisibly* per placement
//! ([`TxPlacement::InPlace`] beyond the visible watermark,
//! [`TxPlacement::NewPartition`] in a `.copy-tmp-<txid>` staging
//! generation, [`TxPlacement::Segment`] in `.seg-<txid>--*` files,
//! or a staging map for in-memory tables), and exactly one durable
//! commit marker (`TX_COMMIT` in WAL/Raft modes, the standalone
//! journal `COMMIT` record) decides publish-vs-discard at apply:
//! publish per §3.2, or truncate/delete everything and record the
//! client outcome. Apply is positional and redo-safe (§5.2):
//! duplicate chunks skip, gaps fail-stop with `LogGap`, commit redo
//! re-derives state from physical lengths / flips / the segment
//! start meta file.
//!
//! The replicated dispatch (`apply_tx_*`) is driven from
//! `repl::apply` under the engine repl write lock; the standalone
//! COPY frontend (task A3) drives the `*_local` entry points after
//! fsyncing its journal records.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
#[cfg(any(test, feature = "fault-inject"))]
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::partition;
use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use crate::sql::catalog::TableHandle;
use crate::types::{ColumnData, ColumnType, Date};

/// Fallback schema version for TX records naming a table with no
/// catalog handle (task B1): known tables compare against their
/// handle's `schema_version`; unknown tables keep the pre-ALTER
/// expectation of version 1 (§5.2).
pub const CURRENT_SCHEMA_VERSION: u64 = 1;

/// Client-visible outcome of a resolved transaction (design §5.3),
/// recorded by apply into `Engine`'s outcome map and collected by
/// the leader thread that proposed the commit. Pruned on take,
/// capped with oldest-evict for dead clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxOutcome {
    /// Published (§3.2 per placement).
    Committed,
    /// Discarded by `TX_ABORT` / local abort.
    Aborted,
    /// Discarded: schema changed between BEGIN and COMMIT (§3.5).
    SchemaChanged(String),
    /// Discarded: a touched partition was closed/sealed (§3.5).
    PartitionClosed(Date),
    /// Discarded: the commit could not be applied (e.g. table
    /// dropped mid-transaction).
    Failed(String),
}

// ---------------------------------------------------------------------------
// Fault-injection hooks (design §9; mirrors `cluster::set_seal_fault`)
// ---------------------------------------------------------------------------

/// Arm point 1: after a chunk's bytes landed, before the registry
/// acknowledges the chunk (crash-mid-land redo).
pub const TX_FAULT_AFTER_CHUNK_LAND: u32 = 1;
/// Arm point 2: after commit verification, before any byte move.
pub const TX_FAULT_AFTER_COMMIT_VERIFY: u32 = 2;
/// Arm point 3: mid-publish, after the first partition's byte move
/// (segment merge / generation flip), before the remaining ones.
pub const TX_FAULT_MID_PUBLISH: u32 = 3;
/// Arm point 4: after all byte moves, before staging cleanup and
/// the outcome record (crash-after-publish redo, §3.3 A8).
pub const TX_FAULT_AFTER_PUBLISH_MOVES: u32 = 4;
/// Arm point 5: inside a zero-copy segment publish, after a
/// column's segment file was renamed into place (crash with only
/// some columns renamed; redo must finish the rest).
pub const TX_FAULT_MID_SEGMENT_RENAME: u32 = 5;
/// Arm point 6: inside a segment merge-append publish, after a
/// column's segment bytes were copied into the live file (I/O
/// failure with only some columns merged; the commit must roll
/// every touched partition back to its allocated start).
pub const TX_FAULT_MID_MERGE_COLUMN: u32 = 6;

#[cfg(any(test, feature = "fault-inject"))]
static TX_FAULT_POINT: AtomicU32 = AtomicU32::new(0);

/// Arm a one-shot TX fault (0 = disarm). Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_tx_fault(point: u32) {
    TX_FAULT_POINT.store(point, Ordering::SeqCst);
}

/// Whether a TX fault is currently armed (test-only).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn tx_fault_armed() -> bool {
    TX_FAULT_POINT.load(Ordering::SeqCst) != 0
}

/// Commit-phase timing (env-gated diagnostics, `ESUYO_COMMIT_TIMING`):
/// prints verify/move phase durations to stderr so the commit pause
/// can be attributed (see design §10) without affecting behaviour.
pub(crate) fn commit_timing_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_COMMIT_TIMING").is_some())
}

/// A partition whose live bytes a commit byte-move may have touched,
/// recorded BEFORE the move so a later failure rolls it back to its
/// allocated start (segments/generation staging retained for redo).
struct TxTouchedPart {
    date: Date,
    placement: TxPlacement,
    start_row: u64,
    /// Segment only: the allocated start exactly as carried by the
    /// commit record (`TxPartitionCommit::start_row`). The replicated
    /// rollback legitimizes a missing live column with this record
    /// value (#287 round 4), never with a `--start` meta file.
    commit_start_row: Option<u64>,
    row_count: u64,
    /// `CURRENT` content before a `NewPartition` flip (rollback target).
    prev_current: Option<String>,
}

fn tx_fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if TX_FAULT_POINT.load(Ordering::SeqCst) == point {
            TX_FAULT_POINT.store(0, Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected tx fault at checkpoint {point}"),
            )));
        }
    }
    let _ = point;
    Ok(())
}

// ---------------------------------------------------------------------------
// Registry state
// ---------------------------------------------------------------------------

/// Per-partition staging state inside a [`StagingTx`].
pub(crate) struct TxPartitionState {
    placement: TxPlacement,
    /// Leader-recorded start (authoritative anchor for `InPlace`;
    /// first-touch value kept for abort truncation).
    start_row: u64,
    /// Logical rows this tx has landed here so far (chunk payloads,
    /// whether or not a redo overlap skipped the bytes).
    rows_so_far: u64,
    /// Segment merge allocation chosen at commit apply (also
    /// persisted in the segment start meta file so crash-mid-merge
    /// redo truncates to the same start, §3.2).
    allocated_start: Option<u64>,
    /// In-memory staging columns (in-memory tables only).
    mem_columns: Vec<ColumnData>,
}

/// One open transaction's staging state (design §5.2).
pub(crate) struct StagingTx {
    txid: u64,
    table: String,
    schema_version: u64,
    #[allow(dead_code)] // only Copy until Phase B; recorded for §5.1 completeness
    purpose: TxPurpose,
    /// Seq of the record that opened the tx (`TX_BEGIN`, or the
    /// first chunk for payload-only rebuilds): the blocked
    /// watermark's anchor (§5.2).
    first_seq: u64,
    next_chunk_seq: u64,
    partitions: BTreeMap<Date, TxPartitionState>,
}

/// A `SealPartition` record deferred while an in-place tx is open,
/// carrying the record's fence: the drained build must reproduce
/// the log-position build, not seal whatever rows are live when
/// the tx resolves.
struct PendingSeal {
    table: String,
    date: Date,
    target_rows: Option<u64>,
    expected_epoch: Option<u64>,
    record_seq: u64,
}

/// Open-transaction registry plus seals/closes deferred while an
/// in-place tx is open on their partition (see
/// `Engine::tx_drain_pending`).
#[derive(Default)]
pub(crate) struct TxRegistry {
    txs: HashMap<u64, StagingTx>,
    pending_seals: Vec<PendingSeal>,
    /// `(table, date, record_seq)` — the seq rides along so the
    /// seal watermark stays clamped below this close until it has
    /// actually run (see `ReplState::note_seal_pending`).
    pending_closes: Vec<(String, Date, u64)>,
    /// Deferred vacuums: `(table, date, expected_desc, record_seq)`
    /// held while an in-place COPY tx is open on the partition
    /// (a vacuum rewrite would scramble the invisible tail).
    pending_vacuums: Vec<(String, Date, Option<crate::partition::LayoutDesc>, u64)>,
    /// Txids with a live COPY frontend on this node (registered by
    /// `CopyTxState::new`, removed on resolve/drop). The Raft
    /// orphan abort skips these: a transaction this node's own
    /// client is still streaming is not an orphan.
    live_frontends: HashSet<u64>,
}

impl TxRegistry {
    fn blocked_before(&self) -> u64 {
        self.txs.values().map(|tx| tx.first_seq).min().unwrap_or(0)
    }

    fn inplace_open_on(&self, table: &str, date: Date) -> bool {
        self.txs.values().any(|tx| {
            tx.table == table
                && tx
                    .partitions
                    .get(&date)
                    .is_some_and(|p| p.placement == TxPlacement::InPlace)
        })
    }
}

// ---------------------------------------------------------------------------
// Chunked replicated DELETE staging (DeleteBegin/DeleteChunk records)
// ---------------------------------------------------------------------------

/// Per-partition staged bitmap for an open chunked DELETE. `received`
/// grows by `DeleteChunk` slices in offset order; it must reach
/// exactly `bitmap_len` bytes before the commit marker may apply.
#[derive(Clone)]
pub(crate) struct DeleteStagingPart {
    pub(crate) layout: crate::partition::LayoutDesc,
    pub(crate) snapshot_end: u64,
    pub(crate) deleted_count: u64,
    pub(crate) bitmap_len: u64,
    pub(crate) received: Vec<u8>,
}

/// One open chunked DELETE's staging state. Invisible: no tombstone
/// lands until `DeleteCommitMarker` applies, so INSERTs (including to
/// the same partitions, past `snapshot_end`) flow throughout shipping.
#[derive(Clone)]
pub(crate) struct DeleteStaging {
    pub(crate) table: String,
    pub(crate) schema_version: u64,
    /// Seq of the `DeleteBegin` record: the blocked watermark anchor.
    pub(crate) first_seq: u64,
    pub(crate) partitions: std::collections::BTreeMap<Date, DeleteStagingPart>,
}

/// Open chunked DELETEs plus resolved txids (so late/duplicate
/// Begin/Chunk records of a settled delete are no-ops, mirroring the
/// COPY outcome cache) and live local DELETE frontends (the Raft
/// orphan abort must never abort a delete this node is shipping).
#[derive(Default)]
pub(crate) struct DeleteRegistry {
    txs: HashMap<u64, DeleteStaging>,
    resolved: HashSet<u64>,
    resolved_order: VecDeque<u64>,
    live_frontends: HashSet<u64>,
}

impl DeleteRegistry {
    fn blocked_before(&self) -> u64 {
        self.txs.values().map(|tx| tx.first_seq).min().unwrap_or(0)
    }

    fn mark_resolved(&mut self, txid: u64) {
        if self.resolved.insert(txid) {
            self.resolved_order.push_back(txid);
        }
        while self.resolved.len() > 4096 {
            let Some(oldest) = self.resolved_order.pop_front() else {
                break;
            };
            if oldest != txid {
                self.resolved.remove(&oldest);
            }
        }
    }
}

/// Resolved-transaction outcomes with bounded retention (design
/// §5.3): pruned when the waiting client collects, oldest-evict
/// beyond the cap for dead clients. Doubles as the resolved-tx
/// cache that makes commit/abort/chunk re-applies no-ops (§5.2).
#[derive(Default)]
pub(crate) struct TxOutcomes {
    map: HashMap<u64, TxOutcome>,
    order: VecDeque<u64>,
}

impl TxOutcomes {
    const CAP: usize = 4096;

    fn record(&mut self, txid: u64, outcome: TxOutcome) {
        if self.map.insert(txid, outcome).is_none() {
            self.order.push_back(txid);
        }
        while self.map.len() > Self::CAP {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if oldest != txid {
                self.map.remove(&oldest);
            }
        }
    }

    fn peek(&self, txid: u64) -> Option<TxOutcome> {
        self.map.get(&txid).cloned()
    }
}

pub(crate) type PublishTarget = (Arc<TableHandle>, Date, usize);

/// Per-partition chunk plan from Phase A: `(date, placement,
/// start_row, prior_rows, chunk_rows, already_landed)`.
type ChunkPlan = Vec<(Date, TxPlacement, u64, u64, u64, bool)>;

/// One still-open tx found by the Raft startup WAL scan.
struct WalScanOpenTx {
    table: String,
    dates: Vec<Date>,
    inplace: Vec<(Date, u64)>,
}

impl crate::Engine {
    fn tx_registry_lock(&self) -> std::sync::MutexGuard<'_, TxRegistry> {
        crate::lock(&self.tx_registry)
    }

    fn tx_outcomes_lock(&self) -> std::sync::MutexGuard<'_, TxOutcomes> {
        crate::lock(&self.tx_outcomes)
    }

    /// Take (and prune) the recorded outcome of a resolved tx.
    pub fn take_tx_outcome(&self, txid: u64) -> Option<TxOutcome> {
        self.tx_outcomes_lock().map.remove(&txid)
    }

    fn tx_outcome_peek(&self, txid: u64) -> Option<TxOutcome> {
        self.tx_outcomes_lock().peek(txid)
    }

    /// Later records of this transaction are ignored.
    pub(crate) fn discard_tx_of_removed_table(&self, txid: u64, table: &str) {
        self.tx_record_outcome(
            txid,
            TxOutcome::SchemaChanged(format!("table {table:?} was dropped or renamed")),
        );
    }

    fn tx_record_outcome(&self, txid: u64, outcome: TxOutcome) {
        self.tx_outcomes_lock().record(txid, outcome);
    }

    /// Recompute the blocked watermark from the open-tx set and
    /// push it into `ReplState` (no-op without replication state).
    /// Serialised end-to-end (compute + store under one lock) so
    /// concurrent rebuilds from several threads cannot let a stale
    /// snapshot overwrite a newer watermark.
    fn tx_rebuild_blocked(&self) {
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

    // --- Chunked DELETE staging -------------------------------------

    fn delete_registry_lock(&self) -> std::sync::MutexGuard<'_, DeleteRegistry> {
        crate::lock(&self.delete_registry)
    }

    /// Register a live DELETE frontend for `txid` on this node (the
    /// Raft orphan abort skips these).
    pub(crate) fn delete_frontend_register(&self, txid: u64) {
        self.delete_registry_lock().live_frontends.insert(txid);
    }

    pub(crate) fn delete_frontend_unregister(&self, txid: u64) {
        self.delete_registry_lock().live_frontends.remove(&txid);
    }

    pub(crate) fn delete_has_live_frontend(&self, txid: u64) -> bool {
        self.delete_registry_lock().live_frontends.contains(&txid)
    }

    /// Sorted ids of currently open chunked DELETEs.
    pub(crate) fn open_delete_ids_snapshot(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.delete_registry_lock().txs.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// `DeleteBegin` apply: register staging (idempotent on replay).
    pub(crate) fn apply_delete_begin(
        &self,
        first_seq: u64,
        txid: u64,
        table: &str,
        schema_version: u64,
        _now_ns: i64,
        partitions: &[crate::repl::record::DeletePartitionMeta],
    ) -> Result<()> {
        {
            let mut reg = self.delete_registry_lock();
            if reg.resolved.contains(&txid) || reg.txs.contains_key(&txid) {
                return Ok(());
            }
            // Schema moved since the plan: the delete discards whole
            // (legacy DeleteCommit poison-skip parity) — resolve it so
            // its chunks are no-ops instead of a gap.
            let stale = self
                .lookup_table(table)
                .is_ok_and(|h| h.schema_version() != schema_version);
            if stale {
                reg.mark_resolved(txid);
                drop(reg);
                self.tx_rebuild_blocked();
                return Ok(());
            }
            let mut parts = std::collections::BTreeMap::new();
            for p in partitions {
                parts.insert(
                    p.date,
                    DeleteStagingPart {
                        layout: p.layout,
                        snapshot_end: p.snapshot_end,
                        deleted_count: p.deleted_count,
                        bitmap_len: p.bitmap_len,
                        received: Vec::with_capacity(p.bitmap_len.min(1 << 20) as usize),
                    },
                );
            }
            reg.txs.insert(
                txid,
                DeleteStaging {
                    table: table.to_string(),
                    schema_version,
                    first_seq,
                    partitions: parts,
                },
            );
        }
        self.tx_rebuild_blocked();
        Ok(())
    }

    /// `DeleteChunk` apply: append one bitmap slice to staging.
    pub(crate) fn apply_delete_chunk(
        &self,
        record_seq: u64,
        txid: u64,
        date: Date,
        offset: u64,
        bytes: &[u8],
    ) -> Result<()> {
        let mut reg = self.delete_registry_lock();
        if reg.resolved.contains(&txid) {
            return Ok(());
        }
        let Some(staging) = reg.txs.get_mut(&txid) else {
            // No staging. A chunk carries no table name, so the
            // record-level stale-generation skip (`record_is_stale`)
            // cannot skip it when its `DeleteBegin` was skipped:
            // during stale replay (this seq is already applied) the
            // delete belongs to a wiped/settled generation and the
            // slice is a no-op — resolve the txid so its remaining
            // chunks short-circuit too. A genuine in-order gap
            // (seq ahead of applied) stays a hard `LogGap`.
            let already_applied = self
                .replication()
                .is_some_and(|s| record_seq <= s.applied_seq());
            if already_applied {
                reg.mark_resolved(txid);
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "DeleteChunk for tx {txid} at {date} without a DeleteBegin"
            )));
        };
        let part = staging.partitions.get_mut(&date).ok_or_else(|| {
            Error::CorruptLog(format!(
                "DeleteChunk for tx {txid} at unbegun partition {date}"
            ))
        })?;
        let off = offset as usize;
        let end = off.checked_add(bytes.len()).ok_or_else(|| {
            Error::CorruptLog(format!("DeleteChunk offset overflow for tx {txid}"))
        })?;
        if end > part.bitmap_len as usize {
            return Err(Error::CorruptLog(format!(
                "DeleteChunk for tx {txid} at {date} ends at {end} beyond bitmap_len {}",
                part.bitmap_len
            )));
        }
        if off == part.received.len() {
            part.received.extend_from_slice(bytes);
        } else if end <= part.received.len() && part.received[off..end] == *bytes {
            // Exact re-delivery of an already-staged slice: no-op.
        } else {
            return Err(Error::CorruptLog(format!(
                "DeleteChunk for tx {txid} at {date} offset {offset} != staged {} (gap/overlap)",
                part.received.len()
            )));
        }
        Ok(())
    }

    /// Clone of an open delete's staging for marker assembly (`None`
    /// when unknown or already resolved).
    pub(crate) fn peek_delete_staging(&self, txid: u64) -> Option<DeleteStaging> {
        self.delete_registry_lock().txs.get(&txid).cloned()
    }

    /// Install staging rebuilt from the WAL by startup recovery (used
    /// when replay starts at the `DeleteCommitMarker` because the
    /// persisted watermark split `DeleteBegin`/`DeleteChunk` below the
    /// replay floor). Keeps the blocked watermark pinned to the
    /// original `DeleteBegin` seq until the marker's checkpoint lands.
    pub(crate) fn install_reconstructed_delete_staging(&self, txid: u64, staging: DeleteStaging) {
        {
            let mut reg = self.delete_registry_lock();
            if reg.resolved.contains(&txid) || reg.txs.contains_key(&txid) {
                return;
            }
            reg.txs.insert(txid, staging);
        }
        self.tx_rebuild_blocked();
    }

    pub(crate) fn delete_is_resolved(&self, txid: u64) -> bool {
        self.delete_registry_lock().resolved.contains(&txid)
    }

    /// Remove staging and resolve after a marker/abort applied.
    pub(crate) fn finish_delete_staging(&self, txid: u64) {
        {
            let mut reg = self.delete_registry_lock();
            reg.txs.remove(&txid);
            reg.mark_resolved(txid);
        }
        self.tx_rebuild_blocked();
    }

    /// `DeleteAbort` apply: discard staging. Idempotent.
    pub(crate) fn apply_delete_abort(&self, txid: u64) -> Result<()> {
        self.finish_delete_staging(txid);
        Ok(())
    }

    /// Discard a delete staging whose table was removed (replay-scope).
    pub(crate) fn discard_delete_of_removed_table(&self, txid: u64) {
        self.finish_delete_staging(txid);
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
                let blob_path =
                    PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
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
                let blob_path =
                    PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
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

    fn ensure_schema_file(&self, dir: &Path, handle: &TableHandle) -> Result<()> {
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
                        &staging.join(&def.name),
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
                        &part_root.join(partition::seg_file_name(txid, &def.name)),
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
                eprintln!(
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

    // -----------------------------------------------------------------------
    // Discard / abort cleanup
    // -----------------------------------------------------------------------

    /// Whether every partition already shows the rows this commit would
    /// publish. A restart replays the log over newer state, where the
    /// transaction was merged long ago and later writes added rows after
    /// it. A first apply has at most the rows before the transaction
    /// visible, so it never matches; neither does a half-done merge,
    /// which leaves some column short.
    fn tx_already_merged(
        &self,
        handle: &TableHandle,
        partitions: &[TxPartitionCommit],
    ) -> Result<bool> {
        for part in partitions {
            let end = part.start_row.saturating_add(part.row_count);
            let Some(part_root) = self.tx_partition_root(handle.name(), part.date)? else {
                return Ok(false);
            };
            let storage = partition::resolve_storage_dir(&part_root);
            for def in handle.schema() {
                let file = storage.join(&def.name);
                let want = if def.is_var_blob_storage() {
                    // Offsets carry rows+1 entries (design §5.4).
                    end.saturating_add(1).saturating_mul(8)
                } else {
                    end.saturating_mul(def.require_fixed_width()? as u64)
                };
                if !std::fs::metadata(&file).is_ok_and(|m| m.len() >= want) {
                    return Ok(false);
                }
                if def.is_var_blob_storage() {
                    let blob =
                        PathBuf::from(crate::types::var_blob_file_name(&file.to_string_lossy()));
                    if !blob.exists() {
                        return Ok(false);
                    }
                }
            }
            if part.row_count == 0 || (handle.row_count_for_date(part.date)? as u64) < end {
                return Ok(false);
            }
        }
        Ok(!partitions.is_empty())
    }

    fn delete_staging_files_for(&self, handle: &TableHandle, txid: u64, date: Date) {
        if let Ok(Some(root)) = self.tx_partition_root(handle.name(), date) {
            partition::delete_tx_staging_in_partition(&root, txid);
        }
    }

    /// Remove a registered tx's staging: truncate in-place tails to
    /// their recorded starts, delete segment/staging files, drop
    /// registry state. Caller holds NO registry lock. The tail is
    /// truncated and staging deleted BEFORE the registry entry is
    /// removed (and the blocked watermark rebuilt), so no
    /// concurrent observer can see the tx gone while its bytes are
    /// still physically present. The table-gone branch deletes
    /// staging under the (missing) table's partition roots the
    /// same way.
    fn tx_discard_registered(&self, txid: u64) -> Result<()> {
        #[allow(clippy::type_complexity)]
        let snapshot: Option<(String, Vec<(Date, TxPlacement, u64)>)> = {
            let reg = self.tx_registry_lock();
            reg.txs.get(&txid).map(|tx| {
                (
                    tx.table.clone(),
                    tx.partitions
                        .iter()
                        .map(|(d, st)| (*d, st.placement, st.start_row))
                        .collect(),
                )
            })
        };
        let Some((table, partitions)) = snapshot else {
            return Ok(());
        };
        // N2: truncating in-place tails / deleting staging is a direct
        // partition write; exclude concurrent MOVE for those dates and
        // acquire the guards before the commit guard (total lock order).
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|(d, _, _)| *d))?;
        // #414 review residual (tx.rs discard): a failing live cut
        // (or a dropped-table root resolution) must NOT skip the
        // remaining partitions' cleanup or the registry removal
        // below — the error is collected and returned only AFTER
        // every partition was attempted and the registry entry was
        // dropped + the blocked watermark rebuilt. In serialized
        // operation `start_row` is the pre-tx watermark so the cut
        // cannot be refused; if it ever were, the tx is still fully
        // discarded and the caller sees the loud error.
        let mut first_err: Option<Error> = None;
        let mut note_err = |e: Error| {
            if first_err.is_none() {
                first_err = Some(e);
            }
        };
        if let Ok(handle) = self.lookup_table(&table) {
            let _commit = handle.commit_guard();
            for (date, placement, start_row) in &partitions {
                if *placement == TxPlacement::InPlace && !handle.is_in_memory() {
                    // Truncate first, then release the auto-seal hold
                    // taken at chunk land, even if the truncate fails.
                    let discarded = handle.truncate_partition_date(*date, *start_row);
                    handle.set_auto_seal_hold(*date, false);
                    if let Err(e) = discarded {
                        note_err(e);
                    }
                }
                self.delete_staging_files_for(&handle, txid, *date);
            }
        } else if let Some(root) = self.root() {
            for (date, _, _) in &partitions {
                // M10: tier-aware root cleanup for a dropped table.
                let date_root = match self.tier_registry() {
                    Some(tiers) => tiers.date_root(*date),
                    None => crate::tiering::date_root_on_disk(root, *date),
                };
                match date_root {
                    Ok(date_root) => {
                        let part_root = date_root.join(&table);
                        partition::delete_tx_staging_in_partition(&part_root, txid);
                    }
                    Err(e) => note_err(e),
                }
            }
        }
        self.tx_registry_lock().txs.remove(&txid);
        self.tx_rebuild_blocked();
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Best-effort removal of same-txid staging files anywhere under
    /// the root (abort of an unknown tx, §5.2).
    fn tx_delete_staging_anywhere(&self, txid: u64) {
        let Some(root) = self.root() else { return };
        // M10: sweep every tier root (hot + warm/cold), not just hot.
        let mut roots = vec![root.to_path_buf()];
        let _layouts = if let Some(tiers) = self.tier_registry() {
            roots = tiers.all_roots();
            let dates: Vec<Date> = tiers.live_date_dirs().into_keys().collect();
            // Best-effort staging GC: do not block a MOVE (and never
            // deadlock under an outer TierWriteGuard); a date whose
            // MOVE is in flight is skipped and its orphan staging is
            // collected by startup recovery.
            Some(
                dates
                    .into_iter()
                    .filter_map(|d| tiers.try_begin_layout(d))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        for root in roots {
            let Ok(dates) = std::fs::read_dir(&root) else {
                continue;
            };
            for date_dir in dates.flatten() {
                if !date_dir.path().is_dir() {
                    continue;
                }
                // Skip tiering state dirs (`.tier-staging`, etc.).
                if date_dir.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let Ok(tables) = std::fs::read_dir(date_dir.path()) else {
                    continue;
                };
                for table in tables.flatten() {
                    if table.path().is_dir() {
                        partition::delete_tx_staging_in_partition(&table.path(), txid);
                    }
                }
            }
        }
    }

    pub(crate) fn apply_tx_abort(&self, txid: u64) -> Result<()> {
        if self.tx_outcome_peek(txid).is_some() {
            return Ok(());
        }
        let known = self.tx_registry_lock().txs.contains_key(&txid);
        if known {
            self.tx_discard_registered(txid)?;
        } else {
            self.tx_delete_staging_anywhere(txid);
        }
        self.tx_record_outcome(txid, TxOutcome::Aborted);
        self.tx_rebuild_blocked();
        self.tx_drain_pending()?;
        Ok(())
    }

    /// Standalone (journal-mode) abort.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_abort_local(&self, txid: u64) -> Result<()> {
        self.apply_tx_abort(txid)
    }

    // -----------------------------------------------------------------------
    // TX_COMMIT publish (§3.2)
    // -----------------------------------------------------------------------

    fn seg_start_read(&self, part_root: &Path, txid: u64) -> Option<u64> {
        let path = part_root.join(partition::seg_start_file_name(txid));
        let text = std::fs::read_to_string(path).ok()?;
        text.trim().parse().ok()
    }

    fn seg_start_write(&self, part_root: &Path, txid: u64, start: u64) -> Result<()> {
        let path = part_root.join(partition::seg_start_file_name(txid));
        {
            let mut f = File::create(&path)?;
            f.write_all(start.to_string().as_bytes())?;
            f.sync_all()?;
        }
        partition::sync_dir(part_root)?;
        Ok(())
    }

    pub(crate) fn apply_tx_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        self.apply_tx_commit_inner(txid, table, schema_version, partitions, false, record_seq)
    }

    /// Commit apply. With `defer_live_sync` (standalone journal
    /// mode only) segment merges skip their per-column fsync and
    /// staging files are retained; the caller fsyncs live files
    /// after publish/unlock and only then deletes staging + the
    /// journal (crash before that redoes from segments + journal).
    ///
    /// Any byte-move failure rolls every touched partition back to
    /// its allocated start (segments/registry retained for WAL or
    /// journal redo) while still holding the commit lock; if the
    /// rollback itself fails, writes are banned engine-wide until
    /// restart instead of serving uncertain physical state.
    fn apply_tx_commit_inner(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
        defer_live_sync: bool,
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        if self.tx_outcome_peek(txid).is_some() {
            // Already resolved (redo): physical state / flips are
            // at end; nothing to re-publish (§5.2 idempotent-complete).
            return Ok(Vec::new());
        }
        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => {
                // Table dropped mid-tx: discard staging state,
                // record the outcome, poison-skip (never fail-stop
                // the SM on a legitimate log sequence).
                let _ = self.tx_discard_registered(txid);
                self.tx_record_outcome(
                    txid,
                    TxOutcome::Failed(format!("table {table:?} not found at commit")),
                );
                self.tx_rebuild_blocked();
                return Ok(Vec::new());
            }
        };
        if schema_version != handle.schema_version() {
            let current = handle.schema_version();
            self.tx_discard_registered(txid)?;
            self.tx_record_outcome(
                txid,
                TxOutcome::SchemaChanged(format!(
                    "tx {txid} committed at schema_version {schema_version}, \
                     current is {current}"
                )),
            );
            self.tx_rebuild_blocked();
            self.tx_drain_pending()?;
            return Ok(Vec::new());
        }
        // #397 Step 1c piece-skip (§5.2 step 5): a TxCommit piece at or
        // below its partition's certified manifest lsn is already
        // reflected in the named generation (the boot cut truncated
        // the files to the certified lengths) — skip those pieces
        // whole, before any placement guard consults them. Live
        // records always carry seq > lsn, so this only fires on
        // replay/redo.
        let manifest_covered = |part: &TxPartitionCommit| -> bool {
            if record_seq == 0 || handle.is_in_memory() {
                return false;
            }
            let Ok(Some(part_root)) = self.tx_partition_root(table, part.date) else {
                return false;
            };
            // Physically-present guard (mirrors the Append piece-skip):
            // a covered piece whose certified end rows are not on disk
            // falls through to the placement guards, which refuse
            // loudly, instead of being skipped into silent loss.
            let end = part.start_row.saturating_add(part.row_count);
            crate::manifest_recovery::cached_manifest_lsn(&part_root, handle.table_id())
                .is_some_and(|(lsn, rows)| {
                    record_seq <= lsn
                        && end <= rows
                        && handle
                            .physical_row_count_for_date(part.date)
                            .map(|cur| (cur as u64) >= end)
                            .unwrap_or(false)
                })
        };
        let original_partitions = partitions;
        let all_manifest_covered = !partitions.is_empty()
            && !handle.is_in_memory()
            && partitions.iter().all(manifest_covered);
        let filtered_partitions: Vec<TxPartitionCommit>;
        let partitions: &[TxPartitionCommit] = if !all_manifest_covered
            && !handle.is_in_memory()
            && partitions.iter().any(manifest_covered)
        {
            filtered_partitions = partitions
                .iter()
                .filter(|p| !manifest_covered(p))
                .cloned()
                .collect();
            eprintln!(
                "[bootcut] TxCommit tx {txid} seq {record_seq}: skipping {} \
                 manifest-covered piece(s)",
                original_partitions.len() - filtered_partitions.len()
            );
            &filtered_partitions
        } else {
            partitions
        };
        // N2: explicit/COPY transaction commit is a direct partition
        // writer (segment merges / new-partition publish / staging
        // deletes / rollback). Hold tier write guards for every touched
        // date, acquired BEFORE the table commit guard.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(partitions.iter().map(|p| p.date))?
        };
        if !handle.is_in_memory()
            && (all_manifest_covered || self.tx_already_merged(&handle, original_partitions)?)
        {
            // Nothing to move. Drop the staging and the registry entry
            // without the truncation an abort would do.
            self.tx_registry_lock().txs.remove(&txid);
            for part in original_partitions {
                if part.placement == TxPlacement::InPlace {
                    handle.set_auto_seal_hold(part.date, false);
                }
                self.delete_staging_files_for(&handle, txid, part.date);
            }
            self.tx_record_outcome(txid, TxOutcome::Committed);
            self.tx_rebuild_blocked();
            drop(_tier_guards);
            self.tx_drain_pending()?;
            return Ok(Vec::new());
        }
        if !handle.is_in_memory() {
            for part in partitions {
                if handle.is_closed(part.date) {
                    self.tx_discard_registered(txid)?;
                    self.tx_record_outcome(txid, TxOutcome::PartitionClosed(part.date));
                    self.tx_rebuild_blocked();
                    drop(_tier_guards);
                    self.tx_drain_pending()?;
                    return Ok(Vec::new());
                }
            }
        }
        let is_mem = handle.is_in_memory();
        let mut targets: Vec<PublishTarget> = Vec::new();
        let mut touched: Vec<TxTouchedPart> = Vec::new();
        let move_result: Result<()> = {
            let _commit = handle.commit_guard();
            let mut reg = self.tx_registry_lock();
            let timing = commit_timing_enabled();
            let t_verify = std::time::Instant::now();
            let r: Result<()> = (|| {
                // Verification pass (§3.2): every partition must be in a
                // publishable or already-published state before any byte
                // moves.
                for part in partitions {
                    let st = reg
                        .txs
                        .get(&txid)
                        .and_then(|tx| tx.partitions.get(&part.date));
                    if let Some(st) = st {
                        if st.placement != part.placement {
                            return Err(Error::CorruptLog(format!(
                                "TxCommit tx {txid} partition {} placement {:?} != landed {:?}",
                                part.date, part.placement, st.placement
                            )));
                        }
                        if st.rows_so_far != part.row_count {
                            return Err(Error::CorruptLog(format!(
                                "TxCommit tx {txid} partition {} row_count {} != landed {}",
                                part.date, part.row_count, st.rows_so_far
                            )));
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::InPlace {
                        let visible = handle.row_count_for_date(part.date)? as u64;
                        let physical = handle.physical_row_count_for_date(part.date)? as u64;
                        let end = part.start_row.saturating_add(part.row_count);
                        let ok = (visible == part.start_row && physical == end)
                            || (visible == end && physical == end);
                        if !ok {
                            return Err(Error::LogGap(format!(
                                "TxCommit InPlace tx {txid} partition {}: visible={visible} \
                             physical={physical}, expected start={} end={end}",
                                part.date, part.start_row
                            )));
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::NewPartition {
                        // The staging generation must still be staged
                        // (redo after a completed flip has no staging
                        // dir and passes via the row-count check in the
                        // byte-move pass). Staged + any live rows —
                        // visible, or physical-but-unpublished (an
                        // open InPlace tail) — means a concurrent
                        // writer (or a second NewPartition transaction)
                        // owns this partition: flip-replacing them
                        // would lose those rows.
                        let part_root = self
                            .tx_partition_root(handle.name(), part.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx commit on a disk table without a root".into())
                            })?;
                        let staging_exists =
                            part_root.join(partition::copy_tmp_dir_name(txid)).is_dir();
                        if staging_exists {
                            let visible = handle.row_count_for_date(part.date)? as u64;
                            // Physical rows matter too, not just the
                            // watermark: an open InPlace tx's tail is
                            // physical-but-invisible (visible == 0), and
                            // flipping CURRENT would silently discard
                            // rows whose only copy is the live files.
                            let physical = handle.physical_row_count_for_date(part.date)? as u64;
                            if visible != 0 || physical != 0 {
                                return Err(Error::LogGap(format!(
                                    "TxCommit NewPartition tx {txid} partition {}: \
                                 staging present but visible rows = {visible}, \
                                 physical rows = {physical} \
                                 (concurrent writer owns this partition)",
                                    part.date
                                )));
                            }
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::Segment {
                        let part_root = self
                            .tx_partition_root(handle.name(), part.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx commit on a disk table without a root".into())
                            })?;
                        for def in handle.schema() {
                            let seg = part_root.join(partition::seg_file_name(txid, &def.name));
                            let want = if def.is_var_blob_storage() {
                                part.row_count.saturating_add(1).saturating_mul(8)
                            } else {
                                part.row_count
                                    .saturating_mul(def.require_fixed_width()? as u64)
                            };
                            match std::fs::metadata(&seg) {
                                Ok(m) if m.len() == want => {
                                    if def.is_var_blob_storage() {
                                        let blob = PathBuf::from(crate::types::var_blob_file_name(
                                            &seg.to_string_lossy(),
                                        ));
                                        if !blob.exists() {
                                            return Err(Error::CorruptColumnFile(format!(
                                                "TxCommit tx {txid} segment {} missing var blob",
                                                seg.display()
                                            )));
                                        }
                                    }
                                }
                                Ok(m) => {
                                    return Err(Error::CorruptColumnFile(format!(
                                    "TxCommit tx {txid} segment {} has {} bytes, expected {want}",
                                    seg.display(),
                                    m.len()
                                )));
                                }
                                Err(e) => {
                                    // Zero-copy publish may already have
                                    // renamed this column into place (or a
                                    // start-0 merge completed before a
                                    // crash): the live file holding the
                                    // full expected width is the renamed
                                    // segment. Standalone journal redo
                                    // (recorded start > 0, merged end in
                                    // place) lands here too.
                                    let storage = partition::resolve_storage_dir(&part_root);
                                    let live_len = std::fs::metadata(storage.join(&def.name))
                                        .map(|m| m.len())
                                        .unwrap_or(0);
                                    let end_row = part.start_row.saturating_add(part.row_count);
                                    let merged_end = if def.is_var_blob_storage() {
                                        end_row.saturating_add(1).saturating_mul(8)
                                    } else {
                                        end_row.saturating_mul(def.require_fixed_width()? as u64)
                                    };
                                    if live_len != want && live_len != merged_end {
                                        return Err(Error::CorruptColumnFile(format!(
                                            "TxCommit tx {txid} segment {} missing: {e}",
                                            seg.display()
                                        )));
                                    }
                                }
                            }
                        }
                    }
                }
                tx_fault_checkpoint(TX_FAULT_AFTER_COMMIT_VERIFY)?;
                if timing {
                    eprintln!(
                    "[commit-timing] tx {txid} verify+alloc-check {:?} ({} partitions, defer_sync={defer_live_sync})",
                    t_verify.elapsed(),
                    partitions.len()
                );
                }
                let t_moves = std::time::Instant::now();
                // Byte-move + target pass.
                let mem_symbols = self.mem_symbols();
                for (idx, part) in partitions.iter().enumerate() {
                    let end_visible: usize = match (is_mem, part.placement) {
                        (true, _) => {
                            // Append the staged columns now (mem
                            // visibility is physical until B5).
                            let staged = {
                                let tx = reg.txs.get(&txid).ok_or_else(|| {
                                    Error::LogGap(format!(
                                        "TxCommit tx {txid} on mem table without staging state \
                                     (chunk records not replayed)"
                                    ))
                                })?;
                                let st = tx.partitions.get(&part.date).ok_or_else(|| {
                                    Error::LogGap(format!(
                                        "TxCommit tx {txid} partition {} has no mem staging",
                                        part.date
                                    ))
                                })?;
                                if st.mem_columns.is_empty() {
                                    Vec::new()
                                } else {
                                    st.mem_columns.clone()
                                }
                            };
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            if !staged.is_empty() {
                                handle.append_columns_data(
                                    part.date,
                                    staged,
                                    mem_symbols.as_deref(),
                                )?;
                            }
                            handle.row_count_for_date(part.date)?
                        }
                        (false, TxPlacement::InPlace) => {
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            (part.start_row.saturating_add(part.row_count)) as usize
                        }
                        (false, TxPlacement::Segment) => {
                            let part_root = self
                                .tx_partition_root(handle.name(), part.date)?
                                .ok_or_else(|| {
                                    Error::Repl("tx commit on a disk table without a root".into())
                                })?;
                            let registry_start = reg
                                .txs
                                .get(&txid)
                                .and_then(|tx| tx.partitions.get(&part.date))
                                .and_then(|st| st.allocated_start);
                            // The commit record carries the allocated start
                            // (recorded by the frontend under the mode's
                            // commit serialization: `commit_parts` for the
                            // WAL modes, `tx_allocate_segment_start`'s
                            // return for standalone). It is the durable
                            // source of the ORIGINAL start — on a replay
                            // after restart the registry is gone, and
                            // re-allocating from the current visible count
                            // would merge the rows twice. The registry's
                            // standalone allocation, when present, must
                            // agree with it exactly.
                            if let Some(registry_start) = registry_start {
                                if registry_start != part.start_row {
                                    return Err(Error::CorruptLog(format!(
                                        "TxCommit Segment tx {txid} partition {}: \
                                         registry allocated start {registry_start} != \
                                         commit-record start_row {}",
                                        part.date, part.start_row
                                    )));
                                }
                            }
                            let start = part.start_row;
                            // The allocated-start META is written only on
                            // the standalone (journal, deferred-sync) path,
                            // whose frontend already persisted it at
                            // allocation (`tx_allocate_segment_start`) —
                            // this read-compare rewrite only repairs a
                            // missing/torn meta before the merge whose
                            // rollback legitimizes through it. The
                            // replicated apply path writes NO meta and
                            // reads none (#287 round 4): its rollback
                            // legitimizes through the commit record's
                            // `start_row` carried in
                            // `TxTouchedPart::commit_start_row`, so a
                            // clean replicated commit pays no per-commit
                            // meta fsync (round 3's replicated write was
                            // a reproducible COPY regression).
                            if defer_live_sync
                                && self.seg_start_read(&part_root, txid) != Some(start)
                            {
                                self.seg_start_write(&part_root, txid, start)?;
                            }
                            let end = start.saturating_add(part.row_count);
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: start,
                                commit_start_row: Some(part.start_row),
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            // Publish point for the partition metadata
                            // (issue #303): segment landing deliberately
                            // writes no `.schema`, so a commit that is
                            // about to merge live bytes in is where a
                            // brand-new partition gains one. The WAL
                            // TxCommit record is already durable before
                            // apply runs, so a crash after this write
                            // replays the commit and redoes the merge.
                            self.ensure_schema_file(&part_root, &handle)?;
                            // Zero-copy states (clean, torn mid-rename,
                            // or fully renamed): every live column is
                            // empty or exactly the segment width, and
                            // every segment is either intact or already
                            // renamed (live at full width). The strict
                            // visible/physical counts below cannot run
                            // here — a torn live generation fails their
                            // column-length consistency check — and the
                            // merge itself is idempotent over exactly
                            // these states. Sound because start==0 was
                            // allocated against an empty partition and
                            // log/journal order prevents any append from
                            // applying between allocation and this merge.
                            let zero_copy_state = start == 0
                                && part.row_count > 0
                                && handle.schema().iter().all(|def| {
                                    let want = part.row_count.saturating_mul(def.width() as u64);
                                    let seg =
                                        part_root.join(partition::seg_file_name(txid, &def.name));
                                    let seg_full =
                                        std::fs::metadata(&seg).is_ok_and(|m| m.len() == want);
                                    let storage = partition::resolve_storage_dir(&part_root);
                                    let live_len = std::fs::metadata(storage.join(&def.name))
                                        .map(|m| m.len())
                                        .unwrap_or(0);
                                    (live_len == 0 || live_len == want)
                                        && (seg_full || live_len == want)
                                });
                            if zero_copy_state {
                                handle.drop_partition_writer(part.date)?;
                                let mut on_renamed =
                                    || tx_fault_checkpoint(TX_FAULT_MID_SEGMENT_RENAME);
                                partition::merge_segment_into_live(
                                    &part_root,
                                    handle.schema(),
                                    txid,
                                    start,
                                    part.row_count,
                                    !defer_live_sync,
                                    &mut on_renamed,
                                )?;
                                end as usize
                            } else {
                                let visible = handle.row_count_for_date(part.date)? as u64;
                                let physical =
                                    handle.physical_row_count_for_date(part.date)? as u64;
                                let already = visible == end && physical == end;
                                if !already {
                                    let mut surplus_done = false;
                                    if visible != start {
                                        if visible < start {
                                            return Err(Error::LogGap(format!(
                                    "TxCommit Segment tx {txid} partition {}: visible={visible} \
                                     != allocated start={start} (predecessor commit missing?)",
                                    part.date
                                )));
                                        }
                                        // #397 Step 1c surplus (#424 seeds
                                        // 3007/3016/3017): visible > start
                                        // at boot replay means the live
                                        // files already hold this commit's
                                        // window (and possibly later
                                        // records' rows) — the power-loss
                                        // frontier persisted merge writes
                                        // whose WAL commit record also
                                        // survived. The manifest boot cut
                                        // removes the surplus where a
                                        // manifest exists; where none does
                                        // (no checkpoint yet), verify the
                                        // [start, end) window against the
                                        // durable segment: on match the
                                        // rows are live exactly once and
                                        // the merge is skipped; on mismatch
                                        // truncate to `start` and merge
                                        // from the segment — the segment +
                                        // this commit record are the
                                        // authority, and every later record
                                        // replays after them in WAL order.
                                        // Never a bare guard loosening:
                                        // unverified surplus is not blessed.
                                        let storage = partition::resolve_storage_dir(&part_root);
                                        let window_matches = visible >= end
                                            && (partition::segment_window_matches(
                                                &part_root,
                                                &storage,
                                                handle.schema(),
                                                txid,
                                                start,
                                                part.row_count,
                                            ) || partition::segment_rows_present(
                                                &part_root,
                                                &storage,
                                                handle.schema(),
                                                txid,
                                                part.row_count,
                                            ));
                                        if window_matches {
                                            eprintln!(
                                                "[bootcut] TxCommit Segment tx {txid} partition {}: \
                                                 surplus visible={visible} verified against segment \
                                                 window [{start},{end}); skipping merge",
                                                part.date
                                            );
                                            surplus_done = true;
                                        } else {
                                            eprintln!(
                                                "[bootcut] TxCommit Segment tx {txid} partition {}: \
                                                 surplus visible={visible} NOT verified against \
                                                 segment window [{start},{end}); truncating to \
                                                 start and re-merging from segment",
                                                part.date
                                            );
                                            handle.drop_partition_writer(part.date)?;
                                            // #454: the cut to `start` is
                                            // proven by this commit record
                                            // itself (the allocated pre-tx
                                            // watermark the segment merge
                                            // below re-lands from the
                                            // durable segment), so it must
                                            // not go through the strict
                                            // live cut: at boot replay the
                                            // visible watermark was seeded
                                            // from the torn column files
                                            // (599000 of 600000 in #454),
                                            // and the #414 live guard then
                                            // refused the whole boot. Cut
                                            // boot-only during WAL replay
                                            // (no reader of this incarnation
                                            // exists yet); off replay use the
                                            // tx-exempt variants, exactly as
                                            // `tx_rollback_touched` cuts a
                                            // failed Segment commit back to
                                            // its allocated start.
                                            let replaying = self
                                                .replication()
                                                .is_some_and(|s| s.replay_in_progress());
                                            if replaying {
                                                handle.truncate_partition_date_at_boot(
                                                    part.date, start,
                                                )?;
                                            } else if defer_live_sync {
                                                handle.truncate_partition_date_for_txid(
                                                    part.date,
                                                    start,
                                                    Some(txid),
                                                )?;
                                            } else {
                                                handle.truncate_partition_date_for_commit_record(
                                                    part.date, start, txid, start,
                                                )?;
                                            }
                                            let mut on_renamed =
                                                || tx_fault_checkpoint(TX_FAULT_MID_MERGE_COLUMN);
                                            partition::merge_segment_into_live(
                                                &part_root,
                                                handle.schema(),
                                                txid,
                                                start,
                                                part.row_count,
                                                !defer_live_sync,
                                                &mut on_renamed,
                                            )?;
                                            surplus_done = true;
                                        }
                                    }
                                    if !surplus_done {
                                        // Drop the cached writer BEFORE the
                                        // merge in every case: (a) a zero-copy
                                        // rename inside the merge would strand
                                        // the writer on an unlinked inode, and
                                        // (b) a surviving writer's cached
                                        // ts_sorted/last_ts (and its `.attrs`
                                        // persist on eviction) would go stale
                                        // across the merged rows. Dropping
                                        // flushes buffers without persisting
                                        // the flag; the merge writes the final
                                        // `.attrs` itself, and the next writer
                                        // re-reads it.
                                        handle.drop_partition_writer(part.date)?;
                                        let mut on_renamed =
                                            || tx_fault_checkpoint(TX_FAULT_MID_MERGE_COLUMN);
                                        partition::merge_segment_into_live(
                                            &part_root,
                                            handle.schema(),
                                            txid,
                                            start,
                                            part.row_count,
                                            !defer_live_sync,
                                            &mut on_renamed,
                                        )?;
                                    }
                                }
                                end as usize
                            }
                        }
                        (false, TxPlacement::NewPartition) => {
                            let part_root = self
                                .tx_partition_root(handle.name(), part.date)?
                                .ok_or_else(|| {
                                    Error::Repl("tx commit on a disk table without a root".into())
                                })?;
                            let prev_current =
                                std::fs::read_to_string(part_root.join(partition::CURRENT_FILE))
                                    .ok()
                                    .map(|t| t.trim().to_string())
                                    .filter(|t| partition::is_generation_name(t));
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current,
                            });
                            // Drop any cached writer BEFORE the flip,
                            // mirroring both Segment branches above and
                            // the NewPartition rollback: the writer's
                            // file paths point into the superseded
                            // generation, so a surviving writer would
                            // append into the orphaned generation and
                            // its cached physical row count (seeded for
                            // the old files) would mis-seed positional
                            // replication. The next append reopens on
                            // the published generation.
                            handle.drop_partition_writer(part.date)?;
                            let rows = partition::publish_new_partition(
                                &part_root,
                                txid,
                                handle.schema(),
                                part.row_count,
                            )?;
                            if rows as u64 != part.row_count {
                                return Err(Error::CorruptColumnFile(format!(
                                    "TxCommit NewPartition tx {txid} partition {}: \
                                 live rows {rows} != committed {}",
                                    part.date, part.row_count
                                )));
                            }
                            part.row_count as usize
                        }
                    };
                    targets.push((Arc::clone(&handle), part.date, end_visible));
                    if idx == 0 {
                        tx_fault_checkpoint(TX_FAULT_MID_PUBLISH)?;
                    }
                }
                tx_fault_checkpoint(TX_FAULT_AFTER_PUBLISH_MOVES)?;
                if timing {
                    eprintln!(
                        "[commit-timing] tx {txid} byte-moves {:?} ({} touched)",
                        t_moves.elapsed(),
                        touched.len()
                    );
                }
                // Cleanup: staging retained until publish completes
                // (above), deleted now; registry entry dropped. With a
                // deferred live sync (standalone) staging FILES stay on
                // disk as the redo source until the caller's post-publish
                // fsync finishes; only the registry entry goes.
                if !defer_live_sync {
                    for part in partitions {
                        self.delete_staging_files_for(&handle, txid, part.date);
                    }
                }
                reg.txs.remove(&txid);
                Ok(())
            })();
            r
        };
        if let Err(e) = move_result {
            // Roll back every touched partition to its allocated
            // start (still under a fresh commit hold; the registry
            // lock is released, segments/staging retained so a WAL
            // or journal redo can re-apply this commit exactly).
            // If rollback itself fails the physical state is
            // uncertain: ban writes until restart.
            if !touched.is_empty() {
                if let Err(rb) = self.tx_rollback_touched(&handle, txid, &touched, defer_live_sync)
                {
                    self.ban_writes(format!(
                        "rollback of tx {txid} after commit failure ({e}) failed: {rb}"
                    ));
                }
            }
            return Err(e);
        }
        drop(_tier_guards);
        // Release the auto-seal holds taken at chunk land for this
        // tx's in-place partitions (the tail is published now, so
        // sealing it — including by the deferred-seal drain below —
        // is safe). Abort/discard paths release in
        // `tx_discard_registered`; failure returns above keep the
        // hold because the tx stays open.
        if !is_mem {
            for part in partitions
                .iter()
                .filter(|p| p.placement == TxPlacement::InPlace)
            {
                handle.set_auto_seal_hold(part.date, false);
            }
        }
        // Disk COPY lands through TxChunk/TxCommit records and its
        // commit path uses segment merges / new-partition publish —
        // never `append_columns_data*` — so `n_tup_ins` was never
        // advanced. (In-memory COPY already goes through
        // `append_columns_data` above, which counts it.) Count the
        // committed rows once on the first successful disk apply
        // (already-resolved / already-merged redo paths return
        // above). Shared by standalone, manual and Raft modes.
        if !is_mem {
            let copied_rows: usize = partitions.iter().map(|p| p.row_count as usize).sum();
            if copied_rows > 0 {
                handle.table_stats().record_inserts(copied_rows);
            }
        }
        self.tx_record_outcome(txid, TxOutcome::Committed);
        self.tx_rebuild_blocked();
        self.tx_drain_pending()?;
        Ok(targets)
    }

    /// Standalone (journal-mode) commit: the caller fsynced the
    /// journal COMMIT record first, then publishes the returned
    /// targets under one publish hold. Live-file fsyncs are
    /// DEFERRED ([`Self::apply_tx_commit_inner`] with
    /// `defer_live_sync`): the caller publishes, releases the
    /// commit lock, fsyncs live files via
    /// [`Self::tx_finish_deferred_sync`], and only then deletes
    /// staging + journal — shrinking the INSERT pause to the
    /// copy+publish window while a crash mid-sync redoes from the
    /// retained segments + journal COMMIT.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_commit_local(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<Vec<PublishTarget>> {
        self.apply_tx_commit_inner(txid, table, schema_version, partitions, true, 0)
    }

    /// Deferred-sync completion for standalone commits: fsync every
    /// live partition file of the committed partitions, THEN delete
    /// the retained staging files. On any failure the caller bans
    /// writes and keeps the journal (recovery redoes the merge).
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_finish_deferred_sync(
        &self,
        handle: &TableHandle,
        txid: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<()> {
        // N2: fsyncing live files + deleting staging/segments resolves
        // the live partition root; guard the dates against a MOVE.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(partitions.iter().map(|p| p.date))?
        };
        if !handle.is_in_memory() {
            for part in partitions {
                let Some(part_root) = self.tx_partition_root(handle.name(), part.date)? else {
                    continue;
                };
                partition::sync_live_partition(&part_root, handle.schema())?;
            }
        }
        for part in partitions {
            self.delete_staging_files_for(handle, txid, part.date);
        }
        Ok(())
    }

    /// Roll every touched partition back to its allocated start, in
    /// reverse touch order, under the commit hold. Segments and
    /// staging generation files are RETAINED (the redo source);
    /// only live bytes are cut/renamed back. Any failure aborts the
    /// rollback (the caller bans writes).
    fn tx_rollback_touched(
        &self,
        handle: &TableHandle,
        txid: u64,
        touched: &[TxTouchedPart],
        defer_live_sync: bool,
    ) -> Result<()> {
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(touched.iter().map(|t| t.date))?
        };
        let _commit = handle.commit_guard();
        for t in touched.iter().rev() {
            if handle.is_in_memory() {
                handle.truncate_partition_date(t.date, t.start_row)?;
                continue;
            }
            match t.placement {
                TxPlacement::Segment => {
                    let part_root =
                        self.tx_partition_root(handle.name(), t.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx rollback on a disk table without a root".into())
                            })?;
                    // Renamed-back zero-copy columns first, then cut
                    // any copy-merged bytes to the allocated start.
                    // (Segments stay: rename-back only moves columns
                    // whose segment name is currently free.)
                    partition::rollback_segment_rename(
                        &part_root,
                        handle.schema(),
                        txid,
                        t.row_count,
                    )?;
                    // Thread the rolling-back txid down (#287 round
                    // 3, evidence source split round 4): at
                    // start_row == 0 a missing live column is
                    // legitimized only by THIS txid's complete
                    // segments plus allocation evidence for THIS
                    // partition — the `.seg-<txid>--start` meta on the
                    // standalone (deferred-sync) path, or the commit
                    // record's recorded start on the replicated path
                    // (no meta is written or read there), never by
                    // stale/mixed segments of any other txid.
                    if defer_live_sync {
                        handle.truncate_partition_date_for_txid(t.date, t.start_row, Some(txid))?;
                    } else {
                        let committed_start = t.commit_start_row.ok_or_else(|| {
                            Error::CorruptLog(format!(
                                "TxCommit Segment tx {txid} partition {}: \
                                     replicated rollback without a commit-record start",
                                t.date
                            ))
                        })?;
                        handle.truncate_partition_date_for_commit_record(
                            t.date,
                            t.start_row,
                            txid,
                            committed_start,
                        )?;
                    }
                }
                TxPlacement::InPlace => {
                    // No-op on disk: landed in-place bytes sit
                    // beyond the visible watermark (invisible) and
                    // are the ONLY copy of the chunk rows — cutting
                    // them would make the commit un-redoable. Abort
                    // (`tx_discard_registered`) and commit redo both
                    // reconcile the tail positionally (§5.2), which
                    // is the pre-existing discipline for this
                    // placement. (Mem InPlace is handled above:
                    // staged columns stay retained in the registry,
                    // so cutting the live vectors is redo-safe.
                    // The standalone frontend never emits disk
                    // InPlace — Segment only.)
                }
                TxPlacement::NewPartition => {
                    let part_root =
                        self.tx_partition_root(handle.name(), t.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx rollback on a disk table without a root".into())
                            })?;
                    handle.drop_partition_writer(t.date)?;
                    partition::rollback_new_partition_publish(
                        &part_root,
                        txid,
                        t.prev_current.as_deref(),
                    )?;
                }
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Deferred seals/closes (in-place tail vs seal permutation)
    // -----------------------------------------------------------------------

    /// Whether a disk seal/close of `(table, date)` must defer: an
    /// open tx holds an `InPlace` tail on that partition, and a seal
    /// permuting physical rows would scramble the invisible tail
    /// (abort-truncate would then cut the wrong rows). Mem tables
    /// never defer (staging is separate from live vectors).
    pub(crate) fn tx_must_defer_seal(&self, handle: &TableHandle, date: Date) -> bool {
        !handle.is_in_memory() && self.tx_registry_lock().inplace_open_on(handle.name(), date)
    }

    pub(crate) fn tx_defer_seal(
        &self,
        table: &str,
        date: Date,
        target_rows: Option<u64>,
        expected_epoch: Option<u64>,
        record_seq: u64,
    ) {
        self.tx_registry_lock().pending_seals.push(PendingSeal {
            table: table.to_string(),
            date,
            target_rows,
            expected_epoch,
            record_seq,
        });
        // Hold the seal watermark below this record until the
        // drained publish lands (or settles as a no-op).
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    pub(crate) fn tx_defer_close(&self, table: &str, date: Date, record_seq: u64) {
        self.tx_registry_lock()
            .pending_closes
            .push((table.to_string(), date, record_seq));
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    pub(crate) fn tx_defer_vacuum(
        &self,
        table: &str,
        date: Date,
        expected_desc: Option<crate::partition::LayoutDesc>,
        record_seq: u64,
    ) {
        self.tx_registry_lock().pending_vacuums.push((
            table.to_string(),
            date,
            expected_desc,
            record_seq,
        ));
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    /// Execute deferred seals/closes whose partition no longer has
    /// an open in-place tx. Seals run first (a close may itself
    /// seal), then closes, repeating until no progress. Errors
    /// propagate (fail-stop: a seal IO error mid-drain is damage,
    /// and the records are durable in the log for redo). Deferred
    /// seals drain through the background-seal path carrying the
    /// record's fence — never an inline seal over whatever rows
    /// are live now, which would sort a later tail into the body
    /// on this node only.
    pub(crate) fn tx_drain_pending(&self) -> Result<()> {
        // Lock order: layout guard (needed by close/schedule below)
        // must never be acquired while this thread already holds a
        // TierWriteGuard — a concurrent MOVE finalization would wait
        // on our active count while we wait on its move fence. Callers
        // holding write guards re-invoke drain after releasing them.
        if self.tier_write_guard_held_any() {
            return Ok(());
        }
        // Release the seal-watermark clamp for entries that settle
        // here (close ran, or a deterministic no-op). Seal/vacuum
        // entries stay clamped until their bg publish lands — the
        // schedule re-registers the same seq and the worker
        // releases it.
        let unpend = |seq: u64| {
            if let Some(state) = self.replication() {
                state.note_seal_published(seq);
            }
        };
        loop {
            // (kind, table, date, target_rows, expected_epoch, seq,
            //  vacuum_expected_desc, vacuum_seq); seal entries carry
            //  the record fence, vacuum entries the layout fence.
            let next = {
                let mut reg = self.tx_registry_lock();
                let seal = reg.pending_seals.iter().position(|s| {
                    !reg.txs.values().any(|tx| {
                        tx.table == s.table
                            && tx
                                .partitions
                                .get(&s.date)
                                .is_some_and(|p| p.placement == TxPlacement::InPlace)
                    })
                });
                // kind: 2 = seal, 1 = close, 0 = vacuum.
                match seal {
                    Some(i) => {
                        let s = reg.pending_seals.remove(i);
                        Some((
                            2u8,
                            s.table,
                            s.date,
                            s.target_rows,
                            s.expected_epoch,
                            s.record_seq,
                            None,
                            0,
                        ))
                    }
                    None => {
                        let close =
                            reg.pending_closes
                                .iter()
                                .position(|(t, d, _)| {
                                    !reg.txs.values().any(|tx| {
                                        tx.table == *t
                                            && tx.partitions.get(d).is_some_and(|p| {
                                                p.placement == TxPlacement::InPlace
                                            })
                                    })
                                })
                                .map(|i| {
                                    let (t, d, s) = reg.pending_closes.remove(i);
                                    (1u8, t, d, None, None, s, None, 0)
                                });
                        match close {
                            Some(c) => Some(c),
                            None => reg
                                .pending_vacuums
                                .iter()
                                .position(|(t, d, _, _)| {
                                    !reg.txs.values().any(|tx| {
                                        tx.table == *t
                                            && tx.partitions.get(d).is_some_and(|p| {
                                                p.placement == TxPlacement::InPlace
                                            })
                                    })
                                })
                                .map(|i| {
                                    let (t, d, e, s) = reg.pending_vacuums.remove(i);
                                    (0u8, t, d, None, None, 0, e, s)
                                }),
                        }
                    }
                }
            };
            let Some((
                kind,
                table,
                date,
                target_rows,
                expected_epoch,
                record_seq,
                expected_desc,
                vac_seq,
            )) = next
            else {
                return Ok(());
            };
            let Ok(handle) = self.lookup_table(&table) else {
                unpend(if kind == 0 { vac_seq } else { record_seq });
                continue; // table dropped meanwhile: seal/close is moot
            };
            if kind == 0 {
                let _ = crate::bg_vacuum::schedule_handle_at(
                    Arc::clone(&handle),
                    date,
                    false,
                    vac_seq,
                    expected_desc,
                );
                if handle.is_in_memory() {
                    // Mem scheduling is a synchronous no-op (no
                    // worker pass will ever release the clamp the
                    // deferral registered).
                    unpend(vac_seq);
                }
                continue;
            }
            if kind == 2 {
                match handle.validate_sealable(date) {
                    Ok(()) => {
                        crate::bg_seal::schedule_handle_at(
                            std::sync::Arc::clone(&handle),
                            date,
                            false,
                            record_seq,
                            target_rows,
                            expected_epoch,
                        )?;
                        if handle.is_in_memory() {
                            // Mem seals run synchronously inside
                            // the schedule call; no bg worker will
                            // release the deferral's clamp.
                            unpend(record_seq);
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[repl] skipping deferred SealPartition for {table:?} at {date}: {e}"
                        );
                        unpend(record_seq);
                    }
                }
            } else {
                let invalid_seal = !handle.is_in_memory()
                    && handle
                        .seal_column_for_date(date)
                        .is_some_and(|col| handle.validate_seal_column(&col).is_err());
                if invalid_seal {
                    eprintln!(
                        "[repl] skipping deferred ClosePartition for {table:?} at {date}: \
                         invalid cluster column"
                    );
                    unpend(record_seq);
                } else {
                    // Layout guard: close writes `.closed`/seal state
                    // into the partition directory; exclude MOVE.
                    let _layout = self.tier_registry().map(|t| t.begin_layout(date));
                    handle.close_partition_date(date)?;
                    unpend(record_seq);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Recovery: open txs after restart or promotion (§2.4 step 4)
    // -----------------------------------------------------------------------

    /// Log `TX_ABORT` for every open transaction, so this node and its
    /// followers discard them. Only for a node that takes writes and
    /// whose clients for those transactions are gone (restart,
    /// promotion). The caller holds the replication write lock.
    pub(crate) fn abort_open_txs(&self) -> Result<()> {
        let mut open: Vec<u64> = self.tx_registry_lock().txs.keys().copied().collect();
        open.sort_unstable();
        for txid in open {
            self.log_and_apply_locked(crate::repl::record::RecordKind::TxAbort { txid })?;
        }
        // Chunked DELETEs left open by a dead client/leader discard the
        // same way: a logged DeleteAbort so followers drop staging too.
        for txid in self.open_delete_ids_snapshot() {
            self.log_and_apply_locked(crate::repl::record::RecordKind::DeleteAbort { txid })?;
        }
        if let Some(root) = self.root() {
            partition::cleanup_tx_staging(root, &self.open_tx_ids())?;
        }
        Ok(())
    }

    fn open_tx_ids(&self) -> HashSet<u64> {
        self.tx_registry_lock().txs.keys().copied().collect()
    }

    /// Startup scan, before replay (design §2.4 step 4): decode
    /// (but do not apply) TX records above the persisted blocked
    /// `applied_seq`, truncate still-open txs' in-place tails and
    /// delete their staging so visible seeding cannot leak them,
    /// then pin the blocked watermark at `applied_seq + 1` until
    /// the state machine's re-apply rebuilds the registry.
    /// Resolved-by-commit/abort txs are left entirely to SM
    /// re-apply (chunk redo re-lands bytes positionally).
    pub(crate) fn recover_open_txs_from_wal(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        let from = state.applied_seq().saturating_add(1);
        let last = wal.last_seq();
        if from > last {
            return Ok(());
        }
        // #213: the retained WAL may start above `from` when an
        // older binary (or a Raft purge / snapshot base) compacted
        // past the lazily-persisted `applied_seq`. `replay_wal`
        // already adopts the retained head in exactly this shape
        // (`first > applied + 1` -> `applied = first - 1`, because
        // replay is positional/idempotent against the column
        // files); refusing to open here stranded such a data dir
        // forever even though every record below `first` had
        // already landed on disk. Adopt the same head: scan from
        // the first retained seq. Records still needed for
        // open-tx cleanup cannot be below `first` under correct
        // retention — the blocked-before clamp (earliest open tx
        // seq) keeps the segment carrying every open tx's begin —
        // and a torn mid-range hole still fails below on the
        // visited-count check.
        let scan_from = from.max(wal.first_seq());
        if scan_from > from {
            eprintln!(
                "[repl] startup tx scan: WAL head truncated above persisted applied_seq {} \
                 (first={}, last={last}); adopting retained head at seq {scan_from}",
                from.saturating_sub(1),
                wal.first_seq()
            );
        }
        // txid → scan state (table, touched dates, in-place first-touch starts)
        let mut open: HashMap<u64, WalScanOpenTx> = HashMap::new();
        let mut saw_tx = false;
        let replay_floor = state.replay_floor();
        let mut visited: u64 = 0;
        // Batched scan: `for_each_in_range` reads each WAL segment once
        // instead of reopening it per record (`read_at`). The tail
        // above the persisted applied watermark can be thousands of
        // records after a hard stop, and the per-record open+seek+
        // read dominated restart-to-listening on a loaded host (the
        // same cost `scan_membership` was batched for). The visitor
        // only folds scan state, so holding the WAL lock for the
        // visit is safe; all file surgery below runs after the scan.
        wal.for_each_in_range(scan_from, last, |record| {
            visited += 1;
            let mut kinds: Vec<&crate::repl::record::RecordKind> = Vec::new();
            match &record.kind {
                crate::repl::record::RecordKind::Batch { entries } => {
                    kinds.extend(entries.iter());
                }
                other => kinds.push(other),
            }
            for kind in kinds {
                // A table dropped or renamed away before the on-disk
                // floor took its transactions' rows with it; the name
                // may now be another table's.
                if record.seq <= replay_floor {
                    if let Some(name) = crate::repl::apply::removed_table_name(kind) {
                        open.retain(|_, tx| tx.table != name);
                    }
                }
                match kind {
                    crate::repl::record::RecordKind::TxBegin { txid, table, .. } => {
                        saw_tx = true;
                        open.entry(*txid).or_insert_with(|| WalScanOpenTx {
                            table: table.clone(),
                            dates: Vec::new(),
                            inplace: Vec::new(),
                        });
                    }
                    crate::repl::record::RecordKind::TxChunk {
                        txid, partitions, ..
                    } => {
                        saw_tx = true;
                        if let Some(entry) = open.get_mut(txid) {
                            for part in partitions {
                                if !entry.dates.contains(&part.date) {
                                    entry.dates.push(part.date);
                                }
                                if part.placement == TxPlacement::InPlace
                                    && !entry.inplace.iter().any(|(d, _)| *d == part.date)
                                {
                                    entry.inplace.push((part.date, part.start_row));
                                }
                            }
                        }
                    }
                    crate::repl::record::RecordKind::TxCommit { txid, .. }
                    | crate::repl::record::RecordKind::TxAbort { txid } => {
                        saw_tx = true;
                        open.remove(txid);
                    }
                    // Chunked DELETEs need no file surgery (staging is
                    // in-memory and invisible), but they pin the same
                    // watermark: saw_tx stops durable-applied from
                    // advancing until replay rebuilds their staging.
                    crate::repl::record::RecordKind::DeleteBegin { txid, table, .. } => {
                        saw_tx = true;
                        open.entry(*txid).or_insert_with(|| WalScanOpenTx {
                            table: table.clone(),
                            dates: Vec::new(),
                            inplace: Vec::new(),
                        });
                    }
                    crate::repl::record::RecordKind::DeleteChunk { .. } => {
                        saw_tx = true;
                    }
                    crate::repl::record::RecordKind::DeleteCommitMarker { txid, .. }
                    | crate::repl::record::RecordKind::DeleteAbort { txid } => {
                        saw_tx = true;
                        open.remove(txid);
                    }
                    _ => {}
                }
            }
        })?;
        if visited != last - scan_from + 1 {
            return Err(Error::LogGap(format!(
                "raft startup tx scan missing seq {} (first={}, last={last})",
                scan_from + visited,
                wal.first_seq()
            )));
        }
        for (txid, scan) in &open {
            if let Ok(handle) = self.lookup_table(&scan.table) {
                let _commit = handle.commit_guard();
                for (date, start) in &scan.inplace {
                    if !handle.is_in_memory() {
                        // Startup tx scan (#414 boot-shaped): runs
                        // at engine open before this incarnation
                        // serves readers; the visible map may have
                        // seeded from physical lengths including
                        // the open tx's tail, so cutting to the
                        // tx start goes through the boot variant.
                        handle.truncate_partition_date_at_boot(*date, *start)?;
                    }
                }
                for date in &scan.dates {
                    self.delete_staging_files_for(&handle, *txid, *date);
                }
            } else {
                self.tx_delete_staging_anywhere(*txid);
            }
        }
        if saw_tx {
            // Pin: nothing may advance applied_seq until SM
            // re-apply rebuilds the registry and recomputes the
            // watermark from live open txs.
            state.set_blocked_before(state.applied_seq().saturating_add(1));
        }
        if let Some(root) = self.root() {
            partition::cleanup_tx_staging(root, &HashSet::new())?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Standalone COPY journal writer (design §2.2; recovery lives in
// `partition::recover_copy_journals`, run by `Database::recover_all`)
// ---------------------------------------------------------------------------

/// Path of a standalone COPY journal: `<root>/.tx/copy-<txid>`.
#[allow(dead_code)] // used by the A3 standalone COPY frontend
pub(crate) fn copy_journal_path(root: &Path, txid: u64) -> PathBuf {
    root.join(".tx").join(format!("copy-{txid}"))
}

/// Append-mode writer for one standalone COPY journal. `BEGIN` is
/// fsynced at creation; per-partition `Touch` records are appended
/// and fsynced before the first in-place chunk to a newly touched
/// partition; `COMMIT` is appended and fsynced after column
/// fsyncs. Abort deletes the file (a crash between truncate and
/// delete replays the same truncation idempotently, §2.6).
#[allow(dead_code)] // constructed by the A3 standalone COPY frontend
pub struct CopyJournal {
    file: File,
    path: PathBuf,
    txid: u64,
}

#[allow(dead_code)] // driven by the A3 standalone COPY frontend
impl CopyJournal {
    pub fn create(root: &Path, txid: u64, table: &str, schema_version: u64) -> Result<Self> {
        let dir = root.join(".tx");
        partition::create_dir_all_synced(&dir)?;
        let path = copy_journal_path(root, txid);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        partition::journal_append_record(
            &mut file,
            &partition::journal_encode_begin(txid, table, schema_version),
        )?;
        file.sync_all()?;
        partition::sync_dir(&dir)?;
        Ok(CopyJournal { file, path, txid })
    }

    pub fn touch(&mut self, date: Date, placement: TxPlacement, start_row: u64) -> Result<()> {
        partition::journal_append_record(
            &mut self.file,
            &partition::journal_encode_touch(self.txid, date, placement.tag(), start_row),
        )?;
        self.file.sync_all()?;
        Ok(())
    }

    pub fn commit(
        &mut self,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<()> {
        let parts: Vec<(Date, u8, u64, u64)> = partitions
            .iter()
            .map(|p| (p.date, p.placement.tag(), p.start_row, p.row_count))
            .collect();
        partition::journal_append_record(
            &mut self.file,
            &partition::journal_encode_commit(self.txid, table, schema_version, &parts),
        )?;
        self.file.sync_all()?;
        Ok(())
    }

    /// Abort: delete the journal file (staging/tail cleanup is the
    /// caller's `tx_abort_local` job). The removal is dir-synced so
    /// a rolled-back COMMIT cannot reappear after a crash and be
    /// redone over the rollback.
    pub fn discard(self) -> Result<()> {
        let CopyJournal { file, path, .. } = self;
        drop(file);
        std::fs::remove_file(&path)?;
        // F2 (durability audit): STRICT dir sync (was best-effort,
        // contradicting this fn's own contract). If the unlink is
        // lost in a power failure, a discarded journal resurrects
        // and its COMMIT redoes over the rollback the client was
        // told about — the outcome must be decided by this sync.
        if let Some(dir) = path.parent() {
            partition::sync_dir(dir)?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Multi-table standalone commit groups (explicit transactions):
// per-table journals above decide nothing on their own when the
// transactions belong to a group. The commit writes an INTENT file
// (`txg-<gid>`, one txid per line) and fsyncs it BEFORE any journal
// COMMIT; after every journal COMMIT is fsynced it writes the
// DECIDED marker (`txg-<gid>.decided`). Recovery
// (`partition::recover_copy_journals`) rolls grouped journals
// forward only when the decided marker exists, and discards them
// (even with a journal COMMIT present) when it does not — so a
// crash at any point publishes all tables or none. Ungrouped
// journals (COPY) are unaffected.
// ---------------------------------------------------------------------------

/// Path of a commit-group intent file: `<root>/.tx/txg-<gid>`.
pub(crate) fn tx_group_intent_path(root: &Path, gid: u64) -> PathBuf {
    root.join(".tx").join(format!("txg-{gid}"))
}

/// Path of a commit-group decided marker: `<root>/.tx/txg-<gid>.decided`.
pub(crate) fn tx_group_decided_path(root: &Path, gid: u64) -> PathBuf {
    root.join(".tx").join(format!("txg-{gid}.decided"))
}

/// Write one group file (intent or decided marker) listing `txids`,
/// one per line, fsynced with its directory.
pub(crate) fn write_tx_group(root: &Path, gid: u64, txids: &[u64], decided: bool) -> Result<()> {
    use std::io::Write as _;
    let dir = root.join(".tx");
    partition::create_dir_all_synced(&dir)?;
    let path = if decided {
        tx_group_decided_path(root, gid)
    } else {
        tx_group_intent_path(root, gid)
    };
    let mut content = String::new();
    for txid in txids {
        content.push_str(&txid.to_string());
        content.push('\n');
    }
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&path)?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    partition::sync_dir(&dir)?;
    Ok(())
}

/// Delete a group's intent + decided files (best effort, dir-synced).
pub(crate) fn remove_tx_group_files(root: &Path, gid: u64) {
    for path in [
        tx_group_intent_path(root, gid),
        tx_group_decided_path(root, gid),
    ] {
        let _ = std::fs::remove_file(&path);
    }
    partition::sync_dir_best_effort(&root.join(".tx"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition::{journal_parse, CopyJournalRecord};

    /// F2 (durability audit): `discard` must STRICT-sync the journal
    /// dir. Best-effort let a discarded COMMIT resurrect after power
    /// loss and redo over the rollback; the injected dir-sync fault
    /// must now surface as an Err (before the fix it was swallowed).
    #[test]
    fn copy_journal_discard_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let journal = CopyJournal::create(dir.path(), 99, "trades", 1).expect("create");
        crate::partition::set_sync_dir_fault(true);
        let res = journal.discard();
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "discard must fail when the strict dir sync fails, got {res:?}"
        );
        assert!(
            !copy_journal_path(dir.path(), 99).exists(),
            "unlink happens before the dir sync"
        );
    }

    #[test]
    fn copy_journal_writer_roundtrip_and_discard() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::parse("2026.12.11").expect("date");
        let mut journal = CopyJournal::create(dir.path(), 42, "trades", 1).expect("create");
        journal.touch(date, TxPlacement::InPlace, 5).expect("touch");
        journal
            .commit(
                "trades",
                1,
                &[TxPartitionCommit {
                    date,
                    placement: TxPlacement::InPlace,
                    start_row: 5,
                    row_count: 3,
                }],
            )
            .expect("commit");

        let bytes = std::fs::read(copy_journal_path(dir.path(), 42)).expect("read journal");
        let records = journal_parse(&bytes);
        assert_eq!(
            records,
            vec![
                CopyJournalRecord::Begin {
                    txid: 42,
                    table: "trades".to_string(),
                    schema_version: 1,
                },
                CopyJournalRecord::Touch {
                    txid: 42,
                    date,
                    placement: 0,
                    start_row: 5,
                },
                CopyJournalRecord::Commit {
                    txid: 42,
                    table: "trades".to_string(),
                    schema_version: 1,
                    partitions: vec![(date, 0, 5, 3)],
                },
            ]
        );

        journal.discard().expect("discard");
        assert!(
            !copy_journal_path(dir.path(), 42).exists(),
            "discard deletes the journal file"
        );
    }

    fn tx_test_engine(dir: &Path) -> Arc<crate::Engine> {
        let engine = Arc::new(crate::Engine::open(dir).expect("engine"));
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.0), \
                 ('2026-12-11 10:00:01', 'MSFT', 2.0)",
            )
            .expect("seed");
        engine
    }

    /// Residual risk from review-drain-400 (A3): if the live-cut
    /// refusal ever fires inside `tx_discard_registered` (its
    /// `start_row` is normally the pre-tx watermark, so it cannot
    /// in serialized operation), the discard must STILL finish its
    /// cleanup — registry entry removed, blocked watermark rebuilt
    /// — and only then surface the error. Crafted here by
    /// registering an InPlace partition at start_row 0 over a
    /// partition whose published watermark is 2 (seed), so the
    /// discard's live cut to 0 is refused. Pre-fix: the `?` after
    /// the truncate returned early, the registry entry survived,
    /// and a second discard failed the same way.
    #[test]
    fn tx_discard_registered_cleans_registry_when_live_cut_refused_414() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = tx_test_engine(dir.path());
        let date = Date::parse("2026.12.11").expect("date");
        let version = engine
            .lookup_table("trades")
            .expect("lookup trades")
            .schema_version();
        let txid = 777_001u64;
        engine
            .tx_begin_local(txid, "trades", version)
            .expect("tx begin local");
        {
            let mut reg = engine.tx_registry_lock();
            let tx = reg.txs.get_mut(&txid).expect("registered tx");
            tx.partitions.insert(
                date,
                TxPartitionState {
                    placement: TxPlacement::InPlace,
                    start_row: 0,
                    rows_so_far: 0,
                    allocated_start: None,
                    mem_columns: Vec::new(),
                },
            );
        }
        let first = engine.tx_discard_registered(txid);
        let err = first.expect_err("live cut below published watermark must be refused");
        assert!(
            err.to_string().contains("#414"),
            "refusal must name #414, got: {err}"
        );
        // Published rows intact (refusal happens before any cut).
        let counted = engine
            .execute("SELECT COUNT(*) FROM trades")
            .expect("count after refused discard");
        let crate::QueryResult::Rows(rs) = counted else {
            panic!("expected rows, got {counted:?}");
        };
        let got: Vec<i64> = rs
            .rows()
            .iter()
            .map(|row| match &row[0] {
                crate::Value::Long(v) => *v,
                other => panic!("expected Long count, got {other:?}"),
            })
            .collect();
        assert_eq!(got, vec![2], "seed rows must survive the refused cut");
        // Cleanup ran despite the error: the registry entry is gone,
        // so a second discard is an idempotent no-op, not a retry
        // of the same refusal.
        assert!(
            !engine.tx_registry_lock().txs.contains_key(&txid),
            "registry entry must be removed even when the live cut is refused"
        );
        engine
            .tx_discard_registered(txid)
            .expect("second discard after cleanup must be Ok");
    }

    fn tx_test_chunk(date: Date, start_row: u64, rows: usize) -> TxPartitionChunk {
        TxPartitionChunk {
            date,
            placement: TxPlacement::InPlace,
            start_row,
            columns: vec![
                ColumnData::Timestamp(
                    (0..rows)
                        .map(|i| 1_765_440_000_000_000_000 + i as i64)
                        .collect(),
                ),
                ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
                ColumnData::Float(vec![9.0; rows]),
            ],
        }
    }

    /// #338: a TxChunk whose BEGIN never reached the replayed
    /// registry (pruned below the replay floor, or its discard
    /// outcome evicted from the bounded cache) is skipped with a
    /// recorded outcome — never a restart-fatal LogGap. Later
    /// chunks and the commit skip via the outcome peek. A sequence
    /// gap for a KNOWN tx still fails loud.
    #[test]
    fn tx_chunk_unknown_tx_skipped_at_replay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");

        engine
            .apply_tx_chunk(9999, 0, &[tx_test_chunk(date, 2, 2)])
            .expect("unknown-tx chunk 0 skipped, not LogGap");
        engine
            .apply_tx_chunk(9999, 1, &[tx_test_chunk(date, 4, 2)])
            .expect("unknown-tx chunk 1 skipped via recorded outcome");
        let published = engine
            .apply_tx_commit(9999, "trades", 1, &[], 0)
            .expect("unknown-tx commit poison-skips");
        assert!(published.is_empty(), "discarded tx publishes nothing");
        match engine.take_tx_outcome(9999) {
            Some(TxOutcome::Failed(msg)) => {
                assert!(msg.contains("unknown tx"), "outcome names the cause: {msg}");
            }
            other => panic!("expected Failed outcome, got {other:?}"),
        }

        engine.tx_begin_local(7003, "trades", 1).expect("begin");
        let gap = engine.apply_tx_chunk(7003, 5, &[tx_test_chunk(date, 2, 1)]);
        assert!(
            matches!(gap, Err(crate::Error::LogGap(_))),
            "known-tx sequence gap still fails loud: {gap:?}"
        );
    }

    fn tx_test_segment_chunk(date: Date, rows: usize) -> TxPartitionChunk {
        TxPartitionChunk {
            date,
            placement: TxPlacement::Segment,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(
                    (0..rows)
                        .map(|i| 1_765_440_000_000_000_000 + i as i64)
                        .collect(),
                ),
                ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
                ColumnData::Float(vec![9.0; rows]),
            ],
        }
    }

    /// Issue #418: landing the first COPY segment into a brand-new
    /// date partition creates `<root>/<date>/trades`; the new entries
    /// (table in date dir, date in root) must be journaled with a
    /// strict parent sync before the land can count as durable. With
    /// the dir-sync fault armed the land must FAIL — on the pre-fix
    /// tree no parent sync was attempted at all and it succeeded,
    /// leaving acked rows in a partition a power loss could drop
    /// wholesale. Issue #426: a RETRY with the fault still armed must
    /// also fail — the failed first attempt must not leave leftover
    /// directories a retry can ack into without syncing (rollback +
    /// unproven registry). N=3 cases (fault, armed retry, clean).
    #[test]
    fn segment_land_new_date_syncs_parent_dirs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 3, 9).expect("date");
        assert!(
            !root.join(date.to_string()).exists(),
            "test premise: the date dir must not exist yet"
        );
        engine.tx_begin_local(7301, "trades", 1).expect("begin");
        crate::partition::set_sync_dir_fault(true);
        let res = engine.tx_land_local_chunk(7301, 0, &[tx_test_segment_chunk(date, 2)]);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "segment land into a NEW date must sync its parent dirs; \
             a dir-sync failure must fail the land, got {res:?}"
        );
        // #426: the failed attempt rolled its created chain back
        // (empty-only removal), so no unsynced leftover partition
        // remains for a retry to ack into.
        assert!(
            !root.join(date.to_string()).join("trades").is_dir(),
            "failed land must not leave the created partition dir behind"
        );
        // #426: retry with the fault STILL armed must fail again —
        // it must re-attempt the parent syncs (recreating the
        // chain), never ack rows into leftover directories.
        engine
            .tx_begin_local(7302, "trades", 1)
            .expect("begin armed retry");
        crate::partition::set_sync_dir_fault(true);
        let res2 = engine.tx_land_local_chunk(7302, 0, &[tx_test_segment_chunk(date, 2)]);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res2.is_err(),
            "retry with dir-sync fault armed must re-sync parents and fail, got {res2:?}"
        );
        // Clean retry under a fresh tx lands and creates the partition.
        engine
            .tx_begin_local(7304, "trades", 1)
            .expect("begin clean retry");
        engine
            .tx_land_local_chunk(7304, 0, &[tx_test_segment_chunk(date, 2)])
            .expect("clean segment land into the new date");
        assert!(
            root.join(date.to_string()).join("trades").is_dir(),
            "partition dir created by the clean land"
        );
    }

    /// Issue #418 (fewest syncs): landing a segment into a partition
    /// that already exists needs no parent-dir sync — with the
    /// dir-sync fault armed the land still succeeds, so the hot
    /// existing-partition path pays no extra fsync.
    #[test]
    fn segment_land_existing_date_needs_no_parent_sync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");
        assert!(
            root.join(date.to_string()).join("trades").is_dir(),
            "test premise: the seeded partition exists"
        );
        engine.tx_begin_local(7303, "trades", 1).expect("begin");
        crate::partition::set_sync_dir_fault(true);
        let res = engine.tx_land_local_chunk(7303, 0, &[tx_test_segment_chunk(date, 2)]);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_ok(),
            "segment land into an EXISTING partition must not sync parents, got {res:?}"
        );
    }

    /// Review item 2: discard must truncate the in-place tail (under
    /// `commit_guard`) BEFORE removing the tx from the registry, so
    /// a concurrent rebuild can never drop the registry hold while
    /// the tail is still physically present. With the commit lock
    /// held externally, the abort thread must block and the tx must
    /// stay registered until truncation happens.
    #[test]
    fn tx_discard_truncates_before_deregistering() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");
        engine.tx_begin_local(7001, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(7001, 0, &[tx_test_chunk(date, 2, 2)])
            .expect("land");
        let handle = engine.lookup_table("trades").expect("handle");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            4,
            "seed 2 + invisible tail 2"
        );

        let held = handle.commit_guard();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        {
            let eng = Arc::clone(&engine);
            std::thread::spawn(move || {
                let _ = eng.tx_abort_local(7001);
                let _ = tx.send(());
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
        let still_registered = engine.open_tx_ids_snapshot().contains(&7001);
        let abort_blocked = rx.try_recv().is_err();
        drop(held);
        rx.recv_timeout(std::time::Duration::from_secs(15))
            .expect("abort completes after commit lock release");
        assert!(
            still_registered,
            "tx deregistered before its tail was truncated"
        );
        assert!(
            abort_blocked,
            "discard did not wait for the commit lock to truncate"
        );
        assert!(!engine.open_tx_ids_snapshot().contains(&7001));
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            2,
            "tail truncated back to seed"
        );
    }

    /// Review item 2 (table-gone branch): discarding a tx whose
    /// table was dropped cleans its staging files and registry
    /// state instead of stranding them.
    #[test]
    fn tx_discard_table_gone_cleans_up() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");
        engine.tx_begin_local(7002, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(7002, 0, &[tx_test_chunk(date, 2, 1)])
            .expect("land");

        engine.execute("DROP TABLE trades").expect("drop");
        engine.tx_abort_local(7002).expect("abort table-gone tx");
        assert!(
            !engine.open_tx_ids_snapshot().contains(&7002),
            "table-gone tx deregistered"
        );
        let part_root = root.join(date.to_string()).join("trades");
        let staging_left = std::fs::read_dir(&part_root)
            .map(|rd| {
                rd.flatten()
                    .filter(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| n.starts_with(".seg-7002--"))
                    })
                    .count()
            })
            .unwrap_or(0);
        assert_eq!(staging_left, 0, "table-gone discard deletes staging");
    }

    /// Issue #303: a Segment COPY chunk landing in a brand-new
    /// partition must write NO `.schema` (metadata is a commit-publish
    /// act), so a tx aborted before commit leaves no skeleton for
    /// verify-data to flag; committing the same shape writes the
    /// `.schema` and merges the rows; and aborting a second tx
    /// against the now-committed day leaves committed rows untouched.
    #[test]
    fn segment_land_writes_no_schema_until_commit_and_abort_leaves_no_skeleton() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2024, 1, 1).expect("date");
        let part_root = root.join(date.to_string()).join("trades");
        let seg_chunk = |rows: usize| TxPartitionChunk {
            date,
            placement: TxPlacement::Segment,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(
                    (0..rows)
                        .map(|i| 1_704_067_200_000_000_000 + i as i64)
                        .collect(),
                ),
                ColumnData::SymbolStr(vec![Some("NVDA".to_string()); rows]),
                ColumnData::Float(vec![9.0; rows]),
            ],
        };

        // Land into the new day, then abort: no `.schema`, no staging.
        engine.tx_begin_local(7101, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(7101, 0, &[seg_chunk(2)])
            .expect("segment land");
        assert!(
            part_root.join(".seg-7101--ts").exists(),
            "segment bytes landed invisibly"
        );
        assert!(
            !part_root.join(".schema").exists(),
            "land must not write partition metadata before commit (#303)"
        );
        engine.tx_abort_local(7101).expect("abort");
        assert!(
            !part_root.join(".seg-7101--ts").exists(),
            "abort deletes segment staging"
        );
        assert!(
            !part_root.join(".schema").exists(),
            "abort of an uncommitted new-day COPY leaves no skeleton"
        );

        // Land again and commit: `.schema` appears at publish and the
        // rows merge into live files.
        engine.tx_begin_local(7102, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(7102, 0, &[seg_chunk(2)])
            .expect("segment land");
        engine
            .apply_tx_commit(
                7102,
                "trades",
                1,
                &[crate::repl::record::TxPartitionCommit {
                    date,
                    placement: TxPlacement::Segment,
                    start_row: 0,
                    row_count: 2,
                }],
                0,
            )
            .expect("segment commit");
        assert!(part_root.join(".schema").exists(), "commit writes .schema");
        let handle = engine.lookup_table("trades").expect("handle");
        assert_eq!(handle.row_count_for_date(date).expect("rows"), 2);

        // Mixed case: a second tx lands in the same (now committed)
        // day and aborts; committed rows are never touched.
        engine.tx_begin_local(7103, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(7103, 0, &[seg_chunk(1)])
            .expect("segment land same day");
        engine.tx_abort_local(7103).expect("abort second tx");
        assert_eq!(
            handle.row_count_for_date(date).expect("rows"),
            2,
            "committed rows survive a rolled-back same-day COPY"
        );
        assert_eq!(
            std::fs::metadata(part_root.join("ts"))
                .expect("live ts")
                .len(),
            16,
            "live column bytes untouched by same-day abort"
        );

        // Whole-tree verify (the verify-data walk) is clean.
        let reports = crate::partition::verify_data_dir(&root).expect("verify walk");
        assert!(!reports.is_empty());
        for (path, report) in &reports {
            assert!(
                report.corruption().is_none(),
                "verify-data must be clean after segment aborts, corruption at {}",
                path.display()
            );
        }
        eprintln!("segment skeleton cases examined: N=3");
    }

    /// KNOWN BUG (DELETE design §1.7, task 5b owns the fix — do not
    /// "fix" this by editing the abort path here): TX-abort
    /// truncation cuts the wrong rows when a seal runs while an
    /// in-place TX tail is open. `tx_discard_registered` truncates
    /// the partition to the recorded `start_row`, assuming nothing
    /// permuted it since; the append-triggered auto-seal now holds
    /// off such partitions (`set_auto_seal_hold`, taken at chunk
    /// land), but the standalone explicit seal path does not: it
    /// consults neither the hold nor `tx_must_defer_seal` (only
    /// replicated apply defers), so `SEAL TABLE` permutes the
    /// partition *including the invisible TX tail*, and the abort
    /// cut then lands in sealed order — tail rows survive, pre-TX
    /// rows are discarded, silently.
    ///
    /// Expected (correct) behaviour after the task-5b fix
    /// (standalone seal defers/discards while an InPlace tail is
    /// open, §8.4.3 / §12): abort restores exactly the pre-TX row
    /// set {101..=106}. Today this test fails with the
    /// sealed-prefix set {101,103,105,201,202,203} — that failure
    /// is the bug report. Remove `#[ignore]` when 5b lands the
    /// deferral.
    #[test]
    #[ignore = "known bug (DELETE §1.7): TX abort truncates wrong rows after a standalone seal permutes an open InPlace tail; fix owned by task 5b"]
    fn tx_abort_after_auto_seal_keeps_exactly_pre_tx_rows() {
        use crate::sql::value::parse_timestamp_ns;
        use crate::Value;

        let dir = tempfile::tempdir().expect("tempdir");
        let engine = crate::Engine::open(dir.path()).expect("disk engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            .expect("create clustered");
        let date = Date::parse("2026.12.01").expect("date");
        // Pre-TX rows: BBB interned first (id 0), AAA second (id 1),
        // so a seal sorts BBB before AAA regardless of append order.
        for (ts, sym, n) in [
            ("2026-12-01 10:00:00", "BBB", 101),
            ("2026-12-01 10:01:00", "AAA", 102),
            ("2026-12-01 10:02:00", "BBB", 103),
            ("2026-12-01 10:03:00", "AAA", 104),
            ("2026-12-01 10:04:00", "BBB", 105),
            ("2026-12-01 10:05:00", "AAA", 106),
        ] {
            engine
                .execute(&format!("INSERT INTO t VALUES ('{ts}', '{sym}', {n})"))
                .expect("pre-TX insert");
        }
        // In-place TX tail at start_row 6: BBB rows with earlier
        // timestamps (09:00) and marker values 201..=203. Sealed,
        // they sort into the prefix — exactly what makes a blind
        // truncate-to-6 abort keep the wrong rows.
        let txid = 99;
        engine.tx_begin_local(txid, "t", 1).expect("tx begin");
        let tail_ts: Vec<i64> = [
            "2026-12-01 09:00:00",
            "2026-12-01 09:01:00",
            "2026-12-01 09:02:00",
        ]
        .iter()
        .map(|s| parse_timestamp_ns(s).expect("ts"))
        .collect();
        engine
            .apply_tx_chunk(
                txid,
                0,
                &[TxPartitionChunk {
                    date,
                    placement: TxPlacement::InPlace,
                    start_row: 6,
                    columns: vec![
                        ColumnData::Timestamp(tail_ts),
                        ColumnData::SymbolStr(vec![
                            Some("BBB".to_string()),
                            Some("BBB".to_string()),
                            Some("BBB".to_string()),
                        ]),
                        ColumnData::Long(vec![201, 202, 203]),
                    ],
                }],
            )
            .expect("tx chunk lands invisibly");
        // Seal trigger: the append-triggered auto-seal is held off
        // this partition (chunk land took the hold; a newer-date
        // INSERT would defer), but the standalone explicit SEAL
        // path consults neither the hold nor the TX registry, so
        // it permutes D1 including its invisible TX tail.
        engine
            .execute("SEAL TABLE t FOR DATE '2026-12-01'")
            .expect("explicit seal permutes the open-tail partition");
        let part_root = dir.path().join("2026.12.01").join("t");
        assert!(
            part_root.join(crate::partition::CURRENT_FILE).exists(),
            "explicit seal must have flipped CURRENT for the bug to engage"
        );
        // Abort: must restore exactly the pre-TX rows.
        engine.apply_tx_abort(txid).expect("tx abort");
        let result = engine
            .execute("SELECT n FROM t WHERE ts >= '2026-12-01' AND ts < '2026-12-02' ORDER BY n")
            .expect("select after abort");
        let crate::QueryResult::Rows(rs) = result else {
            panic!("expected rows, got {result:?}");
        };
        let got: Vec<i64> = rs
            .rows()
            .iter()
            .map(|row| match &row[0] {
                Value::Long(v) => *v,
                other => panic!("expected Long n, got {other:?}"),
            })
            .collect();
        assert_eq!(
            got,
            vec![101, 102, 103, 104, 105, 106],
            "abort after standalone seal must keep exactly the pre-TX rows \
             (bug: sealed-prefix truncation keeps TX tail 201..=203 \
             and drops pre-TX AAA rows)"
        );
    }

    // -----------------------------------------------------------------
    // Standalone VACUUM deferral under an open in-place COPY tail
    // (mirror of the replicated VacuumPartition barrier in apply):
    // a vacuum flip permutes physical rows, which would scramble
    // the tail's recorded start_row — commit would publish against
    // shifted rows and abort-truncate would cut the wrong rows.
    // Standalone VACUUM must defer to the pending-vacuum queue and
    // drain exactly on tx resolution.
    // -----------------------------------------------------------------

    fn standalone_vacuum_defer_setup(
        txid: u64,
    ) -> (tempfile::TempDir, Arc<crate::Engine>, Date, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");
        // One tombstone (px 1.0): a vacuum has reclaimable waste.
        engine
            .execute("DELETE FROM trades WHERE px < 2.0")
            .expect("delete");
        engine.tx_begin_local(txid, "trades", 1).expect("begin");
        engine
            .tx_land_local_chunk(txid, 0, &[tx_test_chunk(date, 2, 2)])
            .expect("land in-place tail");
        let part_root = root.join(date.to_string()).join("trades");
        (dir, engine, date, part_root)
    }

    fn select_px(engine: &crate::Engine) -> Vec<f64> {
        let result = engine
            .execute("SELECT px FROM trades ORDER BY px")
            .expect("select px");
        let crate::QueryResult::Rows(rs) = result else {
            panic!("expected rows, got {result:?}");
        };
        rs.rows()
            .iter()
            .map(|row| match &row[0] {
                crate::Value::Float(v) => *v,
                other => panic!("expected Float px, got {other:?}"),
            })
            .collect()
    }

    fn wait_standalone_vacuum_drained(part_root: &Path) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while part_root.join(".deleted").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "deferred standalone vacuum did not drain after tx resolution"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[test]
    fn standalone_vacuum_defers_under_inplace_tail_abort_exact() {
        let (_dir, engine, date, part_root) = standalone_vacuum_defer_setup(7201);
        assert_eq!(select_px(&engine), vec![2.0], "tail invisible pre-vacuum");
        let handle = engine.lookup_table("trades").expect("handle");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            4,
            "seed 2 + invisible tail 2"
        );

        // VACUUM must defer (pending queue), not flip under the tail.
        engine
            .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
            .expect("vacuum defers");
        assert!(
            part_root.join(".deleted").exists(),
            "vacuum must not publish while the in-place tail is open"
        );
        assert_eq!(select_px(&engine), vec![2.0]);

        // Abort truncates the tail, then drains the deferred vacuum.
        engine.tx_abort_local(7201).expect("abort");
        wait_standalone_vacuum_drained(&part_root);
        assert_eq!(
            select_px(&engine),
            vec![2.0],
            "survivor exact after abort + drained vacuum"
        );
        // Post-abort INSERT lands exactly after the survivors: no
        // resurrected tail bytes, no phantom row.
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'AAPL', 7.0)")
            .expect("post-abort insert");
        assert_eq!(select_px(&engine), vec![2.0, 7.0]);
    }

    #[test]
    fn standalone_vacuum_defers_under_inplace_tail_commit_exact() {
        let (_dir, engine, date, part_root) = standalone_vacuum_defer_setup(7202);
        engine
            .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
            .expect("vacuum defers");
        assert!(
            part_root.join(".deleted").exists(),
            "vacuum must not publish while the in-place tail is open"
        );

        // Standalone commit exactly as the COPY frontend sequences
        // it: reentrant commit lock across merge + visibility
        // publish (so the drained vacuum's publish, which takes the
        // same lock, adjusts an already-published watermark), then
        // the deferred live fsync completion.
        let parts = [TxPartitionCommit {
            date,
            placement: TxPlacement::InPlace,
            start_row: 2,
            row_count: 2,
        }];
        let handle = engine.lookup_table("trades").expect("handle");
        let targets = {
            let _commit = handle.commit_guard();
            let targets = engine
                .tx_commit_local(7202, "trades", 1, &parts)
                .expect("commit");
            let batch: Vec<(Date, usize)> = targets.iter().map(|(_, d, r)| (*d, *r)).collect();
            handle.publish_visible_batch(&batch);
            targets
        };
        assert_eq!(targets.len(), 1, "one published partition target");
        engine
            .tx_finish_deferred_sync(&handle, 7202, &parts)
            .expect("deferred sync");
        wait_standalone_vacuum_drained(&part_root);
        assert_eq!(
            select_px(&engine),
            vec![2.0, 9.0, 9.0],
            "survivor + committed tail exact after drained vacuum"
        );
    }

    fn tx_test_var_engine(dir: &Path) -> Arc<crate::Engine> {
        let engine = Arc::new(crate::Engine::open(dir).expect("engine"));
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n NUMERIC)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1), \
                 ('2026-12-11 10:00:01', 'MSFT', 2)",
            )
            .expect("seed");
        engine
    }

    /// A TX abort must cut back BOTH files of a variable numeric
    /// column: no offsets or blob residue from the invisible tail may
    /// survive (design §5.4, task N6 proving test).
    #[test]
    fn tx_abort_truncates_numeric_var_pair() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = tx_test_var_engine(&root);
        let date = Date::new(2026, 12, 11).expect("date");
        let part_root = root.join(date.to_string()).join("trades");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let offsets_path = storage.join("n");
        let blob_path = PathBuf::from(crate::types::var_blob_file_name(
            &offsets_path.to_string_lossy(),
        ));
        let committed_offsets = std::fs::read(&offsets_path).expect("committed offsets");
        let committed_blob = std::fs::read(&blob_path).expect("committed blob");

        engine.tx_begin_local(7120, "trades", 1).expect("begin");
        let chunk = TxPartitionChunk {
            date,
            placement: TxPlacement::InPlace,
            start_row: 2,
            columns: vec![
                ColumnData::Timestamp((0..2).map(|i| 1_765_440_000_000_000_000 + i).collect()),
                ColumnData::SymbolStr(vec![Some("NVDA".to_string()); 2]),
                ColumnData::NumericVar(vec![Some(crate::Decimal::from_i64(99)); 2]),
            ],
        };
        engine
            .tx_land_local_chunk(7120, 0, &[chunk])
            .expect("land var tail");
        let handle = engine.lookup_table("trades").expect("handle");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            4,
            "invisible var tail is physically present before abort"
        );

        engine.tx_abort_local(7120).expect("abort");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            2,
            "abort restores the committed row count"
        );
        assert_eq!(
            std::fs::read(&offsets_path).expect("offsets after abort"),
            committed_offsets,
            "no offsets residue"
        );
        assert_eq!(
            std::fs::read(&blob_path).expect("blob after abort"),
            committed_blob,
            "no blob residue"
        );
    }

    /// The chunked-DELETE blocked watermark: `blocked_before` tracks
    /// the earliest open delete's `Begin` seq, so snapshot seq clamps
    /// below it while staging is in flight and releases once the
    /// delete resolves (marker or abort). A resolved txid never
    /// reopens staging.
    #[test]
    fn delete_registry_blocked_watermark_tracks_open_deletes() {
        fn staging(first_seq: u64) -> DeleteStaging {
            DeleteStaging {
                table: "t".to_string(),
                schema_version: 1,
                first_seq,
                partitions: std::collections::BTreeMap::new(),
            }
        }
        let mut reg = DeleteRegistry::default();
        assert_eq!(reg.blocked_before(), 0, "no open deletes: unblocked");
        reg.txs.insert(11, staging(50));
        assert_eq!(reg.blocked_before(), 50);
        reg.txs.insert(12, staging(30));
        assert_eq!(
            reg.blocked_before(),
            30,
            "earliest Begin pins the watermark"
        );
        reg.mark_resolved(12);
        reg.txs.remove(&12);
        assert_eq!(reg.blocked_before(), 50, "next-earliest delete takes over");
        assert!(reg.resolved.contains(&12));
        reg.txs.remove(&11);
        assert_eq!(reg.blocked_before(), 0, "all resolved: watermark released");
    }

    /// N2: explicit SQL transactions (staged INSERT, SAVEPOINT rollback,
    /// UPDATE, COMMIT) must take the same TierWriteGuard
    /// as autocommit writes and must not deadlock with a concurrent
    /// rate-limited MOVE. Before the fix, tx landing/commit bypassed the
    /// move fence: a concurrent MOVE raced the `.seg-*` files with ENOENT
    /// (or a drain took a layout guard while holding a write guard and
    /// deadlocked against the MOVE waiting for active == 0).
    #[test]
    fn n2_explicit_tx_savepoint_update_commit_during_move() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("hot");
        let warm = dir.path().join("warm");
        let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(i64, i64), String>>();
        let hot_bg = hot.clone();
        let warm_bg = warm.clone();
        std::thread::spawn(move || {
            let engine = match crate::Engine::open_with_options(
                &hot_bg,
                crate::EngineOptions {
                    tiers: vec![("warm".to_string(), warm_bg.clone())],
                    tier_move_rate_bytes_per_sec: 12_000,
                    ..Default::default()
                },
            ) {
                Ok(e) => Arc::new(e),
                Err(e) => {
                    let _ = tx.send(Err(format!("open: {e}")));
                    return;
                }
            };
            if let Err(e) =
                engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            {
                let _ = tx.send(Err(format!("create: {e}")));
                return;
            }
            for chunk in 0..6 {
                let mut vals = String::new();
                for j in 0..200 {
                    let i = chunk * 200 + j;
                    if !vals.is_empty() {
                        vals.push_str(", ");
                    }
                    vals.push_str(&format!(
                        "('2026-12-11 10:{:02}:{:02}', 'S{}', {:.2})",
                        (i / 60) % 60,
                        i % 60,
                        i % 37,
                        100.0 + (i % 100) as f64
                    ));
                }
                if let Err(e) = engine.execute(&format!("INSERT INTO trades VALUES {vals}")) {
                    let _ = tx.send(Err(format!("seed: {e}")));
                    return;
                }
            }
            let date = Date::new(2026, 12, 11).expect("date");
            let staged = |sym: &str, px: f64| {
                vec![(
                    date,
                    vec![
                        ColumnData::Timestamp(vec![1_796_947_200_000_000_000]),
                        ColumnData::SymbolStr(vec![Some(sym.to_string())]),
                        ColumnData::Float(vec![px]),
                    ],
                )]
            };
            let mover = {
                let engine = Arc::clone(&engine);
                std::thread::spawn(move || {
                    engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm")
                })
            };
            std::thread::sleep(std::time::Duration::from_millis(100));
            let sid = 8801u64;
            const ROUNDS: i64 = 6;
            for round in 0..ROUNDS {
                engine.explicit_tx_begin(sid);
                if let Err(e) = engine.explicit_tx_stage(
                    sid,
                    "trades",
                    staged("LIVE", 1_000_000.0 + round as f64),
                ) {
                    let _ = tx.send(Err(format!("stage A: {e}")));
                    return;
                }
                if let Err(e) = engine.explicit_tx_savepoint(sid, "sp") {
                    let _ = tx.send(Err(format!("savepoint: {e}")));
                    return;
                }
                if let Err(e) =
                    engine.explicit_tx_stage(sid, "trades", staged("DROPPED", 2_000_000.0))
                {
                    let _ = tx.send(Err(format!("stage B: {e}")));
                    return;
                }
                if let Err(e) = engine.explicit_tx_rollback_to_savepoint(sid, "sp") {
                    let _ = tx.send(Err(format!("rollback to sp: {e}")));
                    return;
                }
                // UPDATE inside a block stages into the session disk
                // overlay (it does not publish-first staged inserts):
                // row A therefore stays staged until COMMIT. This is
                // the merged mainline semantics — the same SQL on
                // pristine main and PostgreSQL publishes A and C and
                // discards B, which the final counts below assert.
                if let Err(e) = engine
                    .execute_in_session("UPDATE trades SET px = px + 0.5 WHERE sym = 'S0'", sid)
                {
                    let _ = tx.send(Err(format!("update: {e}")));
                    return;
                }
                if let Err(e) = engine.explicit_tx_stage(
                    sid,
                    "trades",
                    staged("LIVE", 3_000_000.0 + round as f64),
                ) {
                    let _ = tx.send(Err(format!("stage C: {e}")));
                    return;
                }
                match engine.explicit_tx_commit(sid, None) {
                    // A (staged before the savepoint) and C (stage
                    // after the UPDATE) publish here; B was discarded
                    // by ROLLBACK TO sp and must never reappear (the
                    // dropped-count assertion below proves it).
                    Ok(2) => {}
                    Ok(n) => {
                        let _ = tx.send(Err(format!("commit round {round}: published {n}")));
                        return;
                    }
                    Err(e) => {
                        let _ = tx.send(Err(format!("commit round {round}: {e}")));
                        return;
                    }
                }
            }
            if let Err(e) = mover.join().expect("mover thread") {
                let _ = tx.send(Err(format!("move: {e}")));
                return;
            }
            let text_count = |sql: &str| -> std::result::Result<i64, String> {
                match engine.execute(sql) {
                    Ok(crate::QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                        .as_deref()
                        .ok_or_else(|| "null count".to_string())?
                        .parse::<i64>()
                        .map_err(|e| format!("count parse: {e}")),
                    Ok(other) => Err(format!("unexpected result: {other:?}")),
                    Err(e) => Err(format!("query {sql}: {e}")),
                }
            };
            let total = match text_count("SELECT COUNT(*) FROM trades") {
                Ok(n) => n,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            let live = match text_count("SELECT COUNT(*) FROM trades WHERE sym = 'LIVE'") {
                Ok(n) => n,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            let dropped = match text_count("SELECT COUNT(*) FROM trades WHERE sym = 'DROPPED'") {
                Ok(n) => n,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            if dropped != 0 {
                let _ = tx.send(Err(format!("savepoint discarded rows visible: {dropped}")));
                return;
            }
            let _ = tx.send(Ok((total, live)));
        });
        let (total, live) = match rx.recv_timeout(std::time::Duration::from_secs(45)) {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => panic!("{e}"),
            Err(_) => panic!(
                "explicit tx + MOVE deadlocked or exceeded 45s (tx holding a tier \
                 write guard waited on the MOVE that waits for active == 0)"
            ),
        };
        assert_eq!(
            live, 12,
            "each round publishes A and C at COMMIT (B discarded at the savepoint)"
        );
        assert_eq!(total, 1200 + 12, "seed + committed explicit-tx rows");
        assert!(
            warm.join("2026.12.11").join("trades").is_dir(),
            "move landed in warm"
        );
        assert!(
            !hot.join("2026.12.11").exists(),
            "source removed after move"
        );
        let journals: Vec<_> = std::fs::read_dir(&hot)
            .map(|rd| {
                rd.flatten()
                    .filter(|e| {
                        let n = e.file_name().to_string_lossy().into_owned();
                        n.starts_with(".tier-move-") && n.ends_with(".journal")
                    })
                    .collect()
            })
            .unwrap_or_default();
        assert!(journals.is_empty(), "no journal left: {journals:?}");
    }

    /// A tier MOVE is a node-local layout change that never enters
    /// the WAL, so it cannot run inside an explicit transaction:
    /// executing it mid-block would move files under the
    /// transaction's staged rows (the poison-replay hazard). The
    /// statement must be refused with a clear error, the partition
    /// must stay put, and the same MOVE must work once the block
    /// has rolled back.
    #[test]
    fn move_partition_inside_explicit_transaction_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("hot");
        let warm = dir.path().join("warm");
        let engine = crate::Engine::open_with_options(
            &hot,
            crate::EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                ..Default::default()
            },
        )
        .expect("open tiered engine");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'S0', 1.0, 1000)")
            .expect("seed");
        let sid = 77002u64;
        let date = Date::new(2026, 12, 12).expect("date");
        engine.explicit_tx_begin(sid);
        engine
            .explicit_tx_stage(
                sid,
                "trades",
                vec![(
                    date,
                    vec![
                        ColumnData::Timestamp(vec![1_796_947_200_000_000_000]),
                        ColumnData::SymbolStr(vec![Some("TX".to_string())]),
                        ColumnData::Float(vec![2.0]),
                        ColumnData::Long(vec![4242]),
                    ],
                )],
            )
            .expect("stage insert");
        let err = engine
            .execute_in_session("MOVE PARTITION '2026-12-12' TO TIER warm", sid)
            .expect_err("MOVE inside an explicit transaction must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("cannot run inside an explicit transaction"),
            "refusal must be clear: {msg}"
        );
        assert!(
            hot.join("2026.12.12").join("trades").is_dir(),
            "partition must stay in hot after the refused MOVE"
        );
        assert!(
            !warm.join("2026.12.12").exists(),
            "nothing may land in warm after the refused MOVE"
        );
        let _ = engine.explicit_tx_rollback(sid);
        engine
            .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
            .expect("MOVE outside a transaction works");
        assert!(
            warm.join("2026.12.12").join("trades").is_dir(),
            "move landed in warm after rollback"
        );
    }
}
