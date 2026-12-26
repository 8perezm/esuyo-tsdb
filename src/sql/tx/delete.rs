use super::*;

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
    pub(super) txs: HashMap<u64, DeleteStaging>,
    pub(super) resolved: HashSet<u64>,
    resolved_order: VecDeque<u64>,
    pub(super) live_frontends: HashSet<u64>,
}

impl DeleteRegistry {
    pub(super) fn blocked_before(&self) -> u64 {
        self.txs.values().map(|tx| tx.first_seq).min().unwrap_or(0)
    }

    pub(super) fn mark_resolved(&mut self, txid: u64) {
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

impl crate::Engine {
    // --- Chunked DELETE staging -------------------------------------

    pub(super) fn delete_registry_lock(&self) -> std::sync::MutexGuard<'_, DeleteRegistry> {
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
}
