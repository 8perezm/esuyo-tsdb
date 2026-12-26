use super::*;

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
pub(super) struct TxTouchedPart {
    pub(super) date: Date,
    pub(super) placement: TxPlacement,
    pub(super) start_row: u64,
    /// Segment only: the allocated start exactly as carried by the
    /// commit record (`TxPartitionCommit::start_row`). The replicated
    /// rollback legitimizes a missing live column with this record
    /// value (#287 round 4), never with a `--start` meta file.
    pub(super) commit_start_row: Option<u64>,
    pub(super) row_count: u64,
    /// `CURRENT` content before a `NewPartition` flip (rollback target).
    pub(super) prev_current: Option<String>,
}

pub(super) fn tx_fault_checkpoint(point: u32) -> Result<()> {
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
    pub(super) placement: TxPlacement,
    /// Leader-recorded start (authoritative anchor for `InPlace`;
    /// first-touch value kept for abort truncation).
    pub(super) start_row: u64,
    /// Logical rows this tx has landed here so far (chunk payloads,
    /// whether or not a redo overlap skipped the bytes).
    pub(super) rows_so_far: u64,
    /// Segment merge allocation chosen at commit apply (also
    /// persisted in the segment start meta file so crash-mid-merge
    /// redo truncates to the same start, §3.2).
    pub(super) allocated_start: Option<u64>,
    /// In-memory staging columns (in-memory tables only).
    pub(super) mem_columns: Vec<ColumnData>,
}

/// One open transaction's staging state (design §5.2).
pub(crate) struct StagingTx {
    pub(super) txid: u64,
    pub(super) table: String,
    pub(super) schema_version: u64,
    #[allow(dead_code)] // only Copy until Phase B; recorded for §5.1 completeness
    pub(super) purpose: TxPurpose,
    /// Seq of the record that opened the tx (`TX_BEGIN`, or the
    /// first chunk for payload-only rebuilds): the blocked
    /// watermark's anchor (§5.2).
    pub(super) first_seq: u64,
    pub(super) next_chunk_seq: u64,
    pub(super) partitions: BTreeMap<Date, TxPartitionState>,
}

/// A `SealPartition` record deferred while an in-place tx is open,
/// carrying the record's fence: the drained build must reproduce
/// the log-position build, not seal whatever rows are live when
/// the tx resolves.
pub(super) struct PendingSeal {
    pub(super) table: String,
    pub(super) date: Date,
    pub(super) target_rows: Option<u64>,
    pub(super) expected_epoch: Option<u64>,
    pub(super) record_seq: u64,
}

/// Open-transaction registry plus seals/closes deferred while an
/// in-place tx is open on their partition (see
/// `Engine::tx_drain_pending`).
#[derive(Default)]
pub(crate) struct TxRegistry {
    pub(super) txs: HashMap<u64, StagingTx>,
    pub(super) pending_seals: Vec<PendingSeal>,
    /// `(table, date, record_seq)` — the seq rides along so the
    /// seal watermark stays clamped below this close until it has
    /// actually run (see `ReplState::note_seal_pending`).
    pub(super) pending_closes: Vec<(String, Date, u64)>,
    /// Deferred vacuums: `(table, date, record_seq)` held while an
    /// in-place COPY tx is open on the partition (a vacuum rewrite
    /// would scramble the invisible tail).
    pub(super) pending_vacuums: Vec<(String, Date, u64)>,
    /// Txids with a live COPY frontend on this node (registered by
    /// `CopyTxState::new`, removed on resolve/drop). The Raft
    /// orphan abort skips these: a transaction this node's own
    /// client is still streaming is not an orphan.
    pub(super) live_frontends: HashSet<u64>,
}

impl TxRegistry {
    pub(super) fn blocked_before(&self) -> u64 {
        self.txs.values().map(|tx| tx.first_seq).min().unwrap_or(0)
    }

    pub(super) fn inplace_open_on(&self, table: &str, date: Date) -> bool {
        self.txs.values().any(|tx| {
            tx.table == table
                && tx
                    .partitions
                    .get(&date)
                    .is_some_and(|p| p.placement == TxPlacement::InPlace)
        })
    }
}

/// Resolved-transaction outcomes with bounded retention (design
/// §5.3): pruned when the waiting client collects, oldest-evict
/// beyond the cap for dead clients. Doubles as the resolved-tx
/// cache that makes commit/abort/chunk re-applies no-ops (§5.2).
#[derive(Default)]
pub(crate) struct TxOutcomes {
    pub(super) map: HashMap<u64, TxOutcome>,
    order: VecDeque<u64>,
}

impl TxOutcomes {
    const CAP: usize = 4096;

    pub(super) fn record(&mut self, txid: u64, outcome: TxOutcome) {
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

    pub(super) fn peek(&self, txid: u64) -> Option<TxOutcome> {
        self.map.get(&txid).cloned()
    }
}

pub(crate) type PublishTarget = (Arc<TableHandle>, Date, usize);

/// Per-partition chunk plan from Phase A: `(date, placement,
/// start_row, prior_rows, chunk_rows, already_landed)`.
pub(super) type ChunkPlan = Vec<(Date, TxPlacement, u64, u64, u64, bool)>;

/// One still-open tx found by the Raft startup WAL scan.
pub(super) struct WalScanOpenTx {
    pub(super) table: String,
    pub(super) dates: Vec<Date>,
    pub(super) inplace: Vec<(Date, u64)>,
}
