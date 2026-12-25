//! Explicit transaction blocks (`BEGIN` … `COMMIT`/`ROLLBACK`).
//!
//! Design: the TRANSACTIONS design notes. Rows written inside an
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

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::partition::{DeletedState, LayoutDesc, UpdatedState};
use crate::sql::catalog::{
    Backend, MemColumn, MemSymbols, PartitionSource, SymSnapshot, TableHandle,
};
use crate::sql::exec::{commit_copy_txs, extend_column_data, CopyTxState};
use crate::sql::locks::LockMode;
use crate::sql::mem_budget;
use crate::sql::value::Value;
use crate::types::{ColumnData, ColumnDef, Date, SYMBOL_NULL};
use crate::CancelToken;

/// Write the standalone transaction journal `<root>/.tx/txdml-<txid>`
/// containing one framed encoded `TxDmlCommit`. The file is fsynced
/// and the directory entry synced before returning: this is the
/// standalone point of no return; crash recovery replays it through
/// the same `apply_tx_dml_commit` used by WAL followers.
fn write_txdml_journal(
    root: &std::path::Path,
    commit: &crate::repl::record::TxDmlCommit,
) -> Result<std::path::PathBuf> {
    let tx_dir = root.join(".tx");
    crate::partition::create_dir_all_synced(&tx_dir)?;
    let path = tx_dir.join(format!("txdml-{}", commit.txid));
    let payload = crate::repl::record::encode_payload(
        &crate::repl::record::RecordKind::TxDmlCommit(commit.clone()),
    )?;
    {
        let mut f = std::fs::File::create(&path)?;
        crate::partition::journal_append_record(&mut f, &payload)?;
        f.sync_all()?;
    }
    crate::partition::sync_dir(&tx_dir).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "transaction {} journal was written but its directory sync failed ({e}); \
             recovery will complete it on next open",
            commit.txid
        ))
    })?;
    Ok(path)
}

// ---------------------------------------------------------------------------
// Fault injection (#249): deferred standalone-journal unlink.
//
// Arm with `arm_txdml_unlink_deferral` to make the NEXT standalone
// commit skip its journal `remove_file` and record the path as a
// pending unlink instead. A pending unlink becomes durable only when
// `finish_txdml_unlink` runs the directory sync that follows the
// unlink in `commit_disk_tx_dml` (it then really removes the pending
// files). If the process "crashes" first (the test clears the pending
// list without finishing), the journal file is still on disk — exactly
// the resurrected directory entry a power loss can leave behind when
// the post-unlink directory sync is missing (#249). Later journal
// creations sync `.tx` for their own entry but, in this model, do not
// retroactively make an earlier deferred unlink durable: the
// regression being pinned is precisely the post-unlink sync point.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static TXDML_UNLINK_DEFER_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static TXDML_DEFERRED_UNLINKS: RefCell<Vec<std::path::PathBuf>> =
        const { RefCell::new(Vec::new()) };
}

/// Arm the deferred-unlink fault for the next standalone explicit
/// commit on this thread (fault-inject / tests only).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // fault-inject API: used by tests only
pub(crate) fn arm_txdml_unlink_deferral() {
    TXDML_UNLINK_DEFER_NEXT.with(|c| c.set(true));
}

/// Simulate a crash: forget every pending-unlink marker. Files whose
/// unlink was deferred (and never finished by the post-unlink dir
/// sync) stay on disk and will be replayed by recovery.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // fault-inject API: used by tests only
pub(crate) fn clear_txdml_deferred_unlinks() {
    TXDML_UNLINK_DEFER_NEXT.with(|c| c.set(false));
    TXDML_DEFERRED_UNLINKS.with(|v| v.borrow_mut().clear());
}

#[cfg(any(test, feature = "fault-inject"))]
fn txdml_unlink_should_defer(path: &std::path::Path) -> bool {
    let defer = TXDML_UNLINK_DEFER_NEXT.with(|c| {
        let d = c.get();
        c.set(false);
        d
    });
    if defer {
        TXDML_DEFERRED_UNLINKS.with(|v| v.borrow_mut().push(path.to_path_buf()));
    }
    defer
}

/// Finish a standalone journal unlink: make the removal durable with
/// a directory sync. Under the fault injector, deferred unlinks in
/// `dir` are really removed here (the sync is what makes them stick).
fn finish_txdml_unlink(dir: &std::path::Path) {
    #[cfg(any(test, feature = "fault-inject"))]
    TXDML_DEFERRED_UNLINKS.with(|v| {
        let mut pending = v.borrow_mut();
        let mut keep = Vec::new();
        for p in pending.drain(..) {
            if p.parent() == Some(dir) {
                let _ = std::fs::remove_file(&p);
            } else {
                keep.push(p);
            }
        }
        *pending = keep;
    });
    crate::partition::sync_dir_best_effort(dir);
}

/// One partition's staged tombstone successor inside an explicit
/// transaction. `state` is ABSOLUTE (committed predecessor + this
/// transaction's staged deletions), while `base_*` records the
/// committed pointer state the first staged statement read so COMMIT
/// can revalidate that no another writer slipped in.
#[derive(Clone)]
pub(crate) struct DiskDeletedOverlay {
    pub(crate) state: Arc<DeletedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) base_had_bitmap: bool,
}

/// One partition's staged UPDATE successor inside an explicit
/// transaction. `state` holds absolute successor patches over the
/// committed predecessor.
#[derive(Clone)]
pub(crate) struct DiskUpdatedOverlay {
    pub(crate) state: Arc<UpdatedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    /// Absolute typed successor patches `(column name, positions,
    /// values)` carried into the atomic `TxDmlCommit` WAL record.
    pub(crate) typed: Vec<(String, Vec<u32>, ColumnData)>,
}

/// All staged disk DML for one table in an explicit transaction.
/// Sparse: only partitions touched by this transaction carry an
/// entry; tombstones are bitmaps (rows/8) and updates sparse patches,
/// never a copy of the table.
#[derive(Clone, Default)]
pub(crate) struct DiskTableOverlay {
    pub(crate) schema_version: u64,
    pub(crate) deleted: BTreeMap<Date, DiskDeletedOverlay>,
    pub(crate) updated: BTreeMap<Date, DiskUpdatedOverlay>,
}

pub(crate) struct DiskDeleteStage {
    pub(crate) date: Date,
    pub(crate) state: Arc<DeletedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) base_had_bitmap: bool,
}

pub(crate) struct DiskUpdateStage {
    pub(crate) date: Date,
    pub(crate) state: Arc<UpdatedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) typed: Vec<(String, Vec<u32>, ColumnData)>,
}

/// Bounded dirty-position snapshot of one table's disk overlay,
/// extracted for the in-block upsert gate (see
/// [`Engine::explicit_tx_disk_overlay_dirty_current`]).
pub(crate) struct DiskOverlayDirty {
    /// Schema version the overlay successors were staged against
    /// (0 = untracked).
    pub(crate) schema_version: u64,
    /// The dirty set could not be bounded exactly; the caller must
    /// fall back to scan classification.
    pub(crate) overflow: bool,
    /// Per-partition dirty physical row positions, sorted/deduped.
    pub(crate) positions: Vec<(Date, Vec<u32>)>,
}

type DiskOverlayMap = Arc<std::sync::Mutex<BTreeMap<String, DiskTableOverlay>>>;

thread_local! {
    /// The calling statement's session disk DML overlay map. Installed
    /// around every statement while the session is in an explicit
    /// block; `TableHandle::disk_snapshot*` consults it after pinning
    /// the committed snapshot so reads observe the session's own
    /// staged tombstones and updated cells.
    static DISK_OVERLAY_VIEW: RefCell<Option<DiskOverlayMap>> = const { RefCell::new(None) };
}

fn install_disk_overlay_map(map: Option<DiskOverlayMap>) -> DiskOverlayGuard {
    let prev = DISK_OVERLAY_VIEW.with(|cell| {
        let mut slot = cell.borrow_mut();
        std::mem::replace(&mut *slot, map)
    });
    DiskOverlayGuard { prev }
}

pub(crate) struct DiskOverlayGuard {
    prev: Option<DiskOverlayMap>,
}

impl Drop for DiskOverlayGuard {
    fn drop(&mut self) {
        DISK_OVERLAY_VIEW.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

/// Guard installing both the in-memory shadow view and the disk DML
/// overlay view for one statement.
pub(crate) struct ExplicitTxViewGuard {
    _shadow: ShadowViewGuard,
    _disk: DiskOverlayGuard,
}

/// Staged deleted/updated states for one disk partition.
type DiskOverlayStates = (Option<Arc<DeletedState>>, Option<Arc<UpdatedState>>);

/// Resolve the calling statement session's staged disk states for
/// (`table`, `date`), if any. Called on the snapshot path only; cheap
/// thread-local lookup + one short mutex acquisition when the session
/// has staged disk DML.
pub(crate) fn disk_overlay_lookup(table: &str, date: Date) -> Option<DiskOverlayStates> {
    let key = table.to_ascii_lowercase();
    DISK_OVERLAY_VIEW.with(|cell| {
        let slot = cell.borrow();
        let map = slot.as_ref()?;
        let guard = crate::lock(map);
        let table_overlay = guard.get(&key)?;
        let deleted = table_overlay
            .deleted
            .get(&date)
            .map(|d| Arc::clone(&d.state));
        let updated = table_overlay
            .updated
            .get(&date)
            .map(|u| Arc::clone(&u.state));
        if deleted.is_none() && updated.is_none() {
            None
        } else {
            Some((deleted, updated))
        }
    })
}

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
    /// were staged (review N2): DROP+CREATE / CREATE OR
    /// REPLACE / ALTER swap the catalog handle and TRUNCATE bumps the
    /// layout generation, so COMMIT rejects the stale buffer with
    /// retryable `SchemaChanged` (40001) instead of silently losing it.
    handle: Option<Arc<TableHandle>>,
    layout_generation: u64,
}

/// Per-table metadata for an in-memory session shadow: the live
/// catalog handle the shadow was cloned from and the state it was
/// cloned at, used to detect a concurrent commit at COMMIT time
/// (never silently clobber another session's committed writes).
struct ShadowMeta {
    base_handle: Arc<TableHandle>,
    base_gen: u64,
    base_counts: BTreeMap<Date, usize>,
}

/// Snapshot of the target shadow table taken before one DML
/// statement runs against it, so a memory-limit rejection or a
/// mid-statement error can restore it statement-atomically.
pub(crate) struct ShadowStmtSnapshot {
    shadows: ShadowMap,
    table: String,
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
struct SavepointSnapshot {
    name: String,
    /// Staged append buffers at capture (full column images; in-block
    /// UPDATE/DELETE can rewrite or remove staged rows, so column
    /// lengths alone cannot restore them).
    staged_tables: BTreeMap<String, StagedTable>,
    /// In-memory shadow tables' complete partition images at capture.
    shadow_snaps: Vec<(String, BTreeMap<Date, Vec<MemColumn>>)>,
    /// Disk DML overlays (sparse bitmaps / patches) at capture.
    disk_snaps: BTreeMap<String, DiskTableOverlay>,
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
    /// In-memory session shadow handles (canonical lower-case table
    /// name -> private MemTable clone that all of this session's
    /// reads and writes resolve to while the block is open). Shared
    /// with the statement thread-local view guard so lookups see a
    /// shadow the moment it is created.
    shadows: Arc<std::sync::Mutex<BTreeMap<String, Arc<TableHandle>>>>,
    shadow_meta: BTreeMap<String, ShadowMeta>,
    /// Disk DML overlay: staged tombstones and sparse update patches
    /// per table/partition, shared with the statement thread-local
    /// view so snapshot reads see the session's own writes.
    disk: Arc<std::sync::Mutex<BTreeMap<String, DiskTableOverlay>>>,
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
    /// in storage, but must not overstate the estimate).
    live_at_begin: BTreeMap<String, usize>,
    /// Tables touched by immediate statements (UPDATE/DELETE/keyed
    /// INSERT) in this block, with the table handle identity and
    /// layout generation captured at statement start. COMMIT validates
    /// they still match the catalog (review N2).
    touched: Vec<(String, Arc<TableHandle>, u64)>,
    /// Replicated-only detached dictionary for this block: frozen
    /// live base (shared arena + watermark at BEGIN) plus a tx-local
    /// overlay arena holding every symbol string staged by this
    /// block, interned at staging time. Statement snapshots, staged
    /// overlay conversions and staged UPDATE patch cells all resolve
    /// through the dual snapshot (`dict_snapshot`: current live for
    /// untagged ids, TAGGED arena ids for staged strings),
    /// whose arena ids are stable for the block's whole life — the leader never assigns
    /// live ids ahead of the commit record's log position, so node
    /// dictionaries cannot diverge (COMPRESS layout-CRC fail-stop).
    /// `None` on standalone engines; the commit record carries raw
    /// strings and apply interns them in log order on every node.
    dict_base: Option<(std::sync::Arc<crate::symbol::SharedSymbols>, usize)>,
    dict_arena: Option<std::sync::Arc<crate::symbol::SharedSymbols>>,
}

impl ExplicitTxState {
    /// Dual snapshot: CURRENT live dictionary (caller
    /// supplies its parts, taken fresh per statement) for untagged
    /// committed ids + this block's tx arena for tagged detached
    /// ids, or `None` when this block has no detached dictionary.
    /// The frozen `dict_base` is retained only to test base
    /// membership in `explicit_tx_dict_ids`; it is no longer the
    /// snapshot's live part (using the frozen base there would alias
    /// staged ids to unrelated live symbols).
    fn dict_snapshot(
        &self,
        live_shared: &std::sync::Arc<crate::symbol::SharedSymbols>,
        live_len: usize,
    ) -> Option<std::sync::Arc<SymSnapshot>> {
        self.dict_base.as_ref()?;
        let arena = self.dict_arena.as_ref()?;
        if arena.is_empty() {
            // This block has staged no
            // symbol strings into its detached arena, so no tagged
            // ids exist in this block and every read can use the
            // plain committed snapshot (fresh live watermark, so
            // symbols committed after BEGIN still resolve) with
            // zero overhead — dense grouping, O(1) canonicalisation
            // and dictionary-encoded result columns all stay on.
            // Semantically identical to the empty dual snapshot
            // (`dual_merged` makes the same reduction); the arena
            // is append-only, so once the block stages a symbol
            // later snapshots here take the dual path again.
            return Some(std::sync::Arc::new(SymSnapshot::from_shared(
                std::sync::Arc::clone(live_shared),
                live_len,
            )));
        }
        Some(std::sync::Arc::new(SymSnapshot::dual_merged(
            std::sync::Arc::clone(live_shared),
            live_len,
            std::sync::Arc::clone(arena),
        )))
    }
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

type ShadowMap = Arc<std::sync::Mutex<BTreeMap<String, Arc<TableHandle>>>>;

thread_local! {
    /// The calling statement's session shadow table map, installed
    /// around every engine statement while the session is in an
    /// explicit block. `lookup_table` consults it first so the
    /// session reads and writes its private in-memory shadow only.
    static SHADOW_VIEW: RefCell<Option<ShadowMap>> = const { RefCell::new(None) };
}

/// Install `map` as the calling thread's session shadow override.
pub(crate) fn install_shadow_map(map: Option<ShadowMap>) -> ShadowViewGuard {
    let prev = SHADOW_VIEW.with(|cell| {
        let mut slot = cell.borrow_mut();
        std::mem::replace(&mut *slot, map)
    });
    ShadowViewGuard { prev }
}

pub(crate) struct ShadowViewGuard {
    prev: Option<ShadowMap>,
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

/// Materialise the live rows of `handle` as they will look after this
/// transaction's disk overlay is applied (materialised tombstones and
/// typed UPDATE patches), but BEFORE this transaction's staged INSERT
/// buffers are added. Used at COMMIT for constraint validation only.
fn tx_dml_effective_disk_rows(
    handle: &TableHandle,
    schema: &[ColumnDef],
    live_symbols: &SymSnapshot,
    staged_symbols: Option<&SymSnapshot>,
    ov: Option<&DiskTableOverlay>,
) -> Result<Vec<Vec<Value>>> {
    let mut dates = handle.list_dates()?;
    if let Some(ov) = ov {
        for &date in ov.deleted.keys().chain(ov.updated.keys()) {
            if !dates.contains(&date) {
                dates.push(date);
            }
        }
        dates.sort_unstable();
        dates.dedup();
    }
    let mut rows = Vec::new();
    for date in dates {
        // No explicit block view is installed here (the session state
        // was already taken by `explicit_tx_commit`), so this snapshot
        // carries the committed predecessor states.
        let snap = handle.disk_snapshot(date)?;
        let mut deleted = snap.deleted.clone();
        let mut updated = snap.updated.clone();
        if let Some(ov) = ov {
            if let Some(d) = ov.deleted.get(&date) {
                deleted = Some(Arc::clone(&d.state));
            }
            if let Some(u) = ov.updated.get(&date) {
                updated = Some(Arc::clone(&u.state));
            }
        }
        let mut part = snap.partition.snapshot_clone(snap.row_count);
        part.set_deleted_state(deleted.clone());
        part.set_updated_state(updated);
        let source = PartitionSource::Disk {
            partition: &part,
            row_count: snap.row_count,
            deleted: deleted.clone(),
        };
        // Dual id-space resolution: cells this session
        // patched carry DETACHED arena ids (or frozen-base ids) in
        // the overlay patch bytes, while untouched committed cells
        // carry LIVE ids — and both spaces start at the same numeric
        // range (`base_len` at BEGIN), so no single snapshot resolves
        // both correctly. Patched cells are overridden with the
        // session's typed successor values (strings verbatim; raw ids
        // resolved through the block snapshot), falling back to
        // resolving the patch bytes through the block snapshot;
        // every other cell resolves through the live dictionary.
        let mut patched_overrides: HashMap<(usize, usize), Value> = HashMap::new();
        let mut patched_cells: std::collections::HashSet<(usize, u32)> =
            std::collections::HashSet::new();
        if let Some(u) = ov.and_then(|o| o.updated.get(&date)) {
            for patch in &u.state.patches {
                if let Some(idx) = schema.iter().position(|d| d.name == patch.name) {
                    for &p in patch.positions.iter() {
                        patched_cells.insert((idx, p));
                    }
                }
            }
            let snap = staged_symbols.unwrap_or(live_symbols);
            for (col_name, positions, values) in &u.typed {
                let Some(idx) = schema.iter().position(|d| d.name == *col_name) else {
                    continue;
                };
                let def = &schema[idx];
                if let Ok(vals) = crate::sql::keyed::column_data_rows(
                    std::slice::from_ref(def),
                    std::slice::from_ref(values),
                    snap,
                ) {
                    for (i, &p) in positions.iter().enumerate() {
                        if let Some(v) = vals.get(i).and_then(|r| r.first()) {
                            patched_overrides.insert((idx, p as usize), v.clone());
                        }
                    }
                }
            }
        }
        let row_count = source.row_count();
        let mut slices = Vec::with_capacity(schema.len());
        for idx in 0..schema.len() {
            slices.push(source.column_slice(schema, idx)?);
        }
        for pos in 0..row_count {
            if deleted.as_ref().is_some_and(|d| d.is_deleted(pos)) {
                continue;
            }
            let mut row = Vec::with_capacity(schema.len());
            for (idx, def) in schema.iter().enumerate() {
                let v = if let Some(ov_val) = patched_overrides.get(&(idx, pos)) {
                    ov_val.clone()
                } else if patched_cells.contains(&(idx, pos as u32)) {
                    match staged_symbols {
                        Some(s) => crate::sql::exec::slice_value_at(slices[idx], pos, s, def),
                        None => {
                            crate::sql::exec::slice_value_at(slices[idx], pos, live_symbols, def)
                        }
                    }
                } else {
                    crate::sql::exec::slice_value_at(slices[idx], pos, live_symbols, def)
                };
                row.push(v);
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Commit-time validation of PRIMARY KEY and UNIQUE secondary indexes
/// over the post-transaction state (overlay-applied disk rows plus the
/// transaction's staged INSERT rows). Reads never see this intermediate
/// state; any violation fails COMMIT before a WAL record or journal is
/// written, leaving the transaction aborted (PostgreSQL 23505/23502).
fn tx_dml_validate_unique(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    live_symbols: &SymSnapshot,
    staged_symbols: Option<&SymSnapshot>,
    staged: Option<&StagedTable>,
    ov: Option<&DiskTableOverlay>,
) -> Result<()> {
    use std::collections::HashSet;

    use crate::sql::indexes;

    let unique_defs: Vec<indexes::IndexDef> = engine
        .indexes_for_table(handle.name())
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();

    let keyed = handle.is_keyed();
    if !keyed && unique_defs.is_empty() {
        return Ok(());
    }
    let mut staged_rows: Vec<Vec<Value>> = Vec::new();
    if let Some(s) = staged {
        for columns in s.partitions.values() {
            if columns.first().map_or(0, ColumnData::len) == 0 {
                continue;
            }
            staged_rows.extend(crate::sql::keyed::column_data_rows(
                schema,
                columns,
                staged_symbols.unwrap_or(live_symbols),
            )?);
        }
    }
    let staged_rows = staged_rows.as_slice();
    let pk_names = if keyed {
        handle.primary_key().to_vec()
    } else {
        Vec::new()
    };
    let pk_indexes = if keyed {
        handle.primary_key_indexes()
    } else {
        Vec::new()
    };
    if keyed {
        for row in staged_rows {
            for &idx in &pk_indexes {
                if matches!(row.get(idx), Some(Value::Null) | None) {
                    return Err(Error::NotNull(format!(
                        "column {:?} of relation {:?} must not be null (PRIMARY KEY)",
                        schema[idx].name,
                        handle.name()
                    )));
                }
            }
        }
    }

    let has_overlay_deletes = ov.is_some_and(|o| !o.deleted.is_empty());
    let full_pk_needed = keyed
        && !staged_rows.is_empty()
        && (has_overlay_deletes || handle.pk_index().is_overflowed());
    if keyed && !full_pk_needed && !staged_rows.is_empty() {
        let keys: Vec<Vec<u8>> = staged_rows
            .iter()
            .map(|row| crate::sql::keyed::encode_key(row, &pk_indexes))
            .collect();
        handle.pk_index().check_batch(
            &keys,
            handle.name(),
            &pk_names,
            &handle.pk_constraint_name(),
        )?;
    }
    let disk_rows_needed = full_pk_needed || !unique_defs.is_empty();
    if !disk_rows_needed {
        return Ok(());
    }
    let disk_rows = tx_dml_effective_disk_rows(handle, schema, live_symbols, staged_symbols, ov)?;

    if full_pk_needed {
        let mut seen: HashSet<Vec<u8>> =
            HashSet::with_capacity(disk_rows.len() + staged_rows.len());
        for row in &disk_rows {
            if !seen.insert(crate::sql::keyed::encode_key(row, &pk_indexes)) {
                return Err(crate::sql::keyed::unique_violation_named(
                    &handle.pk_constraint_name(),
                    &pk_names,
                ));
            }
        }
        for row in staged_rows {
            if !seen.insert(crate::sql::keyed::encode_key(row, &pk_indexes)) {
                return Err(crate::sql::keyed::unique_violation_named(
                    &handle.pk_constraint_name(),
                    &pk_names,
                ));
            }
        }
    }

    for def in &unique_defs {
        let Some(idxs) = def.column_indexes(schema) else {
            continue;
        };
        let mut seen: HashSet<Vec<u8>> =
            HashSet::with_capacity(disk_rows.len() + staged_rows.len());
        for key in indexes::canonical_keys(&disk_rows, &idxs) {
            if !seen.insert(key) {
                return Err(indexes::unique_violation_index(def));
            }
        }
        for row in staged_rows {
            if indexes::has_null_component(row, &idxs) {
                continue;
            }
            let key = crate::sql::keyed::encode_key(row, &idxs);
            if !seen.insert(key) {
                return Err(indexes::unique_violation_index(def));
            }
        }
    }
    Ok(())
}

impl crate::Engine {
    fn explicit_txs_lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, ExplicitTxState>> {
        crate::lock(&self.explicit_txs)
    }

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
            super::keyed::rebuild_pk_index(self, &shadow);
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
                super::keyed::rebuild_pk_index(self, &h);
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

    fn explicit_tx_commit_shadows(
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
                super::keyed::rebuild_pk_index(self, &real);
            }
            rows = rows.saturating_add(before.abs_diff(after) as u64);
        }
        Ok(rows)
    }

    /// Open an explicit block for `session_id` (idempotent; a second
    /// BEGIN inside a block is a no-op here — the wire layer owns
    /// the “already in progress” notice, as in PostgreSQL).
    pub(crate) fn explicit_tx_begin(&self, session_id: u64) {
        // Replicated engines freeze the dictionary base and open a
        // tx-local overlay arena (see `ExplicitTxState::dict_base`);
        // captured before the tx lock so lock ordering stays simple.
        let dict_init = if self.replication().is_some() {
            Some((
                self.symbol_snapshot_parts(),
                std::sync::Arc::new(crate::symbol::SharedSymbols::new()),
            ))
        } else {
            None
        };
        // Snapshot logical live counts so a later ROLLBACK can restore the
        // estimate even though non-tx UPDATE/DELETE were applied in place.
        // Collect the handles under the catalog lock, then count WITHOUT
        // holding it (an ALTER publish holds the publish gate across
        // `swap_table_handle`, which takes the catalog write lock last;
        // holding the catalog read across a count that takes the publish
        // gate inverted that order and wedged BEGIN against ALTER).
        // The counts come from `live_row_count_fast` (in-memory published
        // watermarks + seeded tombstones): the exact snapshot count
        // (`row_count_total`) opens a snapshot per partition — file
        // stats, CURRENT reads and, after a checkpoint sidecar rewrite,
        // fresh partition construction — which charged every BEGIN at
        // 10M-row scale ~1 ms before any row was staged (#230). This
        // feeds only the ROLLBACK `n_live_tup` estimate correction.
        let handles: Vec<(String, std::sync::Arc<crate::sql::catalog::TableHandle>)> = {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            catalog
                .iter()
                .filter(|(name, _)| !crate::sql::pg_compat::is_virtual_name(name))
                .map(|(name, handle)| (name.clone(), std::sync::Arc::clone(handle)))
                .collect()
        };
        let mut live_at_begin = BTreeMap::new();
        for (name, handle) in handles {
            // A swap racing the count retires the cloned handle, whose
            // publish-gate reads then fail (count 0). Re-resolve the
            // live handle by name and recount on it so the recorded
            // estimate stays the live count; a table dropped in the
            // race keeps the 0. Bounded: three attempts cover a
            // retried swap without pinning BEGIN behind repeated DDL.
            let mut handle = handle;
            let mut count = 0usize;
            for _ in 0..3 {
                if handle.is_retired() {
                    match self.lookup_table(&name) {
                        Ok(fresh) => handle = fresh,
                        Err(_) => break,
                    }
                }
                count = handle.live_row_count_fast();
                if !handle.is_retired() {
                    break;
                }
            }
            live_at_begin.insert(name, count);
        }
        let mut map = self.explicit_txs_lock();
        let st = map.entry(session_id).or_default();
        if st.dict_base.is_none() {
            if let Some((base, arena)) = dict_init {
                st.dict_base = Some(base);
                st.dict_arena = Some(arena);
            }
        }
        if st.live_at_begin.is_empty() {
            st.live_at_begin = live_at_begin;
        }
        drop(map);
        self.role_tx_begin(session_id);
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

    pub(crate) fn explicit_tx_savepoint(&self, session_id: u64, raw_name: &str) -> Result<()> {
        let name = normalize_savepoint_name(raw_name);
        let mut map = self.explicit_txs_lock();
        let st = match map.get_mut(&session_id) {
            Some(st) => st,
            None => return Err(Error::InvalidSavepoint(name)),
        };
        let staged_tables = st.tables.clone();
        let notify_len = self.notify_hub.tx_len(session_id);
        let listen_len = self.notify_hub.tx_listen_len(session_id);
        // (Merge: main's full lock snapshot replaces this branch's
        // bare lock count — SavepointSnapshot carries `locks`.)
        let locks = self.row_locks.locks_snapshot(session_id);
        let shadow_snaps: Vec<(String, BTreeMap<Date, Vec<MemColumn>>)> = {
            let shadows = crate::lock(&st.shadows);
            shadows
                .iter()
                .filter_map(|(name, h)| h.mem_partitions_snapshot().map(|p| (name.clone(), p)))
                .collect()
        };
        let disk_snaps = crate::lock(&st.disk).clone();
        let role_snapshot_name = name.clone();
        st.savepoints.push(SavepointSnapshot {
            name,
            staged_tables,
            shadow_snaps,
            disk_snaps,
            rows: st.rows,
            bytes: st.bytes,
            notify_len,
            listen_len,
            locks,
        });
        drop(map);
        self.role_savepoint_push(session_id, &role_snapshot_name);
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
        let result = match st.savepoints.iter().rposition(|sp| sp.name == name) {
            // RELEASE destroys the named savepoint and every one
            // established after it (PostgreSQL semantics).
            Some(pos) => {
                st.savepoints.truncate(pos);
                Ok(())
            }
            None => Err(Error::InvalidSavepoint(name.clone())),
        };
        drop(map);
        if result.is_ok() {
            self.role_savepoint_release(session_id, &name);
        }
        result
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
        let staged_tables = st.savepoints[pos].staged_tables.clone();
        let shadow_snaps = st.savepoints[pos].shadow_snaps.clone();
        let disk_snaps = st.savepoints[pos].disk_snaps.clone();
        // Restore the full staged append buffers (in-block UPDATE/DELETE
        // may have rewritten or removed already-staged rows, so lengths
        // alone are not enough).
        st.tables = staged_tables;
        st.rows = snap_rows;
        st.bytes = snap_bytes;
        // Restore in-memory shadows: tables shadowed at savepoint go
        // back to their captured partitions; shadows created after
        // the savepoint are discarded so reads resolve the live table.
        let snap_names: std::collections::HashSet<String> =
            shadow_snaps.iter().map(|(n, _)| n.clone()).collect();
        {
            let mut shadows = crate::lock(&st.shadows);
            shadows.retain(|name, _| snap_names.contains(name));
            for (name, parts) in &shadow_snaps {
                if let Some(h) = shadows.get(name) {
                    h.replace_mem_partitions(parts.clone());
                }
            }
        }
        st.shadow_meta.retain(|name, _| snap_names.contains(name));
        *crate::lock(&st.disk) = disk_snaps;
        let restored_shadows: Vec<Arc<TableHandle>> =
            crate::lock(&st.shadows).values().cloned().collect();
        // (Merge: main recomputes staged row counts from the restored
        // partitions and clears the aborted state, PostgreSQL-style.)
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
        let shadows_map = Arc::clone(&st.shadows);
        drop(map);
        if !restored_shadows.is_empty() {
            // Re-enter the owning session: the rebuild scan installs
            // its shadow view from the thread-local current session,
            // which is the default id on the wire session-command
            // path, so without this the scan reads the LIVE table
            // and the shadow's PK index is rebuilt from committed
            // rows — staged inserts invisible to later PK checks,
            // staged deletes still enforced.
            let _session = crate::sql::sequences::enter_session(session_id);
            let _view = install_shadow_map(Some(shadows_map));
            for h in &restored_shadows {
                if h.is_keyed() {
                    super::keyed::rebuild_pk_index(self, h);
                }
            }
        }
        // (Merge: main drops snapshot lock entries whose table was
        // dropped meanwhile, so restore cannot resurrect orphans.)
        let keep: Vec<(String, LockMode)> = keep
            .into_iter()
            .filter(|(t, _)| self.lookup_table(t).is_ok())
            .collect();
        self.notify_hub
            .tx_truncate(session_id, notify_len, listen_len);
        self.row_locks.restore_snapshot(session_id, &keep);
        self.role_savepoint_rollback_to(session_id, &name);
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
        self.role_tx_rollback(session_id);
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

    /// Resolve the catalog handles of every disk table touched by a
    /// transaction's overlay/staged rows, sorted by table name so
    /// commit guards are acquired in a deadlock-free order.
    fn resolve_tx_dml_handles(
        &self,
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
    ) -> Result<Vec<(String, Arc<TableHandle>)>> {
        let mut keys: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for k in tables.keys() {
            keys.insert(k.to_ascii_lowercase());
        }
        for k in disk.keys() {
            keys.insert(k.to_ascii_lowercase());
        }
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            // #364: a table dropped/renamed by another session since
            // this transaction modified it is a retryable schema
            // conflict at COMMIT (40001), not an undefined-table
            // reference (42P01) — same code as the touched-table and
            // staged-rows paths. 42P01 is for a statement naming a
            // table that does not exist; here it existed when the
            // transaction staged its work, so the whole transaction
            // is discarded and the client may retry after re-staging.
            let handle = self.lookup_table(&key).map_err(|e| match e {
                Error::TableNotFound(_) => Error::SchemaChanged(format!(
                    "table {key:?} was dropped or renamed since it was \
                     modified in this transaction; whole transaction \
                     discarded — retry after re-staging"
                )),
                other => other,
            })?;
            if handle.is_in_memory() {
                return Err(Error::TypeError(format!(
                    "internal: disk DML commit for in-memory table {key:?}"
                )));
            }
            out.push((key, handle));
        }
        Ok(out)
    }

    /// Build the one atomic `TxDmlCommit` record for a transaction
    /// after revalidating schema/layout/pointer preconditions under
    /// the mode's serialization locks. Staged inserts take their
    /// `start_row` from the current physical row count at commit
    /// time (INSERTs never hold row locks, so this is computed
    /// here, not at stage time).
    fn build_tx_dml_commit(
        &self,
        handles: &[(String, Arc<TableHandle>)],
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
        dict_snapshot: &Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<(crate::repl::record::TxDmlCommit, u64)> {
        use crate::partition::{
            current_layout_desc, live_generation_name, DeletedPointer, UpdatedPointer,
        };
        use crate::repl::record::{
            TxDmlCommit, TxDmlDeletePartition, TxDmlInsertPartition, TxDmlTableCommit,
            UpdateColumnPatch, UpdatePartitionCommit,
        };

        let root = self
            .root()
            .ok_or_else(|| Error::Unsupported("transactional DML requires a disk engine".into()))?;
        let mut staged_by_key: BTreeMap<String, &StagedTable> = BTreeMap::new();
        for (k, v) in tables {
            staged_by_key.insert(k.to_ascii_lowercase(), v);
        }

        let txid = crate::Engine::new_tx_id();
        let now_ns = crate::sql::value::now_ns();
        let mut out_tables: Vec<TxDmlTableCommit> = Vec::with_capacity(handles.len());
        let mut insert_rows = 0u64;

        for (key, handle) in handles {
            if handle.is_retired()
                || !self
                    .lookup_table(handle.name())
                    .is_ok_and(|h| Arc::ptr_eq(&h, handle))
            {
                return Err(Error::SchemaChanged(format!(
                    "table {:?} changed during transaction COMMIT; retry the transaction",
                    handle.name()
                )));
            }
            let schema_version = handle.schema_version();
            let schema = handle.schema();
            let staged = staged_by_key.get(key).copied();
            let ov = disk.get(key);
            if let Some(s) = staged {
                if s.schema_version != 0 && s.schema_version != schema_version {
                    return Err(Error::SchemaChanged(format!(
                        "table {:?} changed schema since rows were staged in this \
                         transaction (version {} -> {}); whole transaction discarded \
                         — retry after re-staging",
                        handle.name(),
                        s.schema_version,
                        schema_version
                    )));
                }
            }
            if let Some(o) = ov {
                if o.schema_version != 0 && o.schema_version != schema_version {
                    return Err(Error::SchemaChanged(format!(
                        "table {:?} changed schema since this transaction began \
                         (version {} -> {}); whole transaction discarded — retry",
                        handle.name(),
                        o.schema_version,
                        schema_version
                    )));
                }
            }

            let mut deletes: Vec<TxDmlDeletePartition> = Vec::new();
            let mut updates: Vec<UpdatePartitionCommit> = Vec::new();
            let mut inserts: Vec<TxDmlInsertPartition> = Vec::new();

            if let Some(o) = ov {
                for (&date, d) in &o.deleted {
                    // Tier-aware resolution (#339): the partition may
                    // live in a warm/cold tier root after a MOVE; the
                    // hot-root join misses it entirely.
                    let date_root = match handle.tier_registry() {
                        Some(tiers) => tiers.date_root(date),
                        None => crate::tiering::date_root_on_disk(root, date),
                    }?;
                    let part_root = date_root.join(handle.name());
                    if !part_root.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "table {:?} partition {date} not found at {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            part_root.display()
                        )));
                    }
                    if live_generation_name(&part_root) != d.gen_name
                        || current_layout_desc(&part_root)? != d.layout
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} changed layout since this \
                             transaction began; whole transaction discarded — retry",
                            handle.name()
                        )));
                    }
                    let current = DeletedPointer::read_from(&part_root)?;
                    let current_txid = current.as_ref().map(|p| p.txid);
                    if current_txid != d.base_txid
                        || current.as_ref().is_some_and(|p| p.bitmap_len > 0) != d.base_had_bitmap
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} was changed by another \
                             transaction since this once began; retry the transaction",
                            handle.name()
                        )));
                    }
                    deletes.push(TxDmlDeletePartition {
                        date,
                        layout: d.layout,
                        snapshot_end: d.state.snapshot_end as u64,
                        deleted_count: d.state.deleted_count as u64,
                        bitmap: d.state.bitmap.to_vec(),
                    });
                }
                for (&date, u) in &o.updated {
                    let date_root = match handle.tier_registry() {
                        Some(tiers) => tiers.date_root(date),
                        None => crate::tiering::date_root_on_disk(root, date),
                    }?;
                    let part_root = date_root.join(handle.name());
                    if !part_root.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "table {:?} partition {date} not found at {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            part_root.display()
                        )));
                    }
                    if live_generation_name(&part_root) != u.gen_name
                        || current_layout_desc(&part_root)? != u.layout
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} changed layout since this \
                             transaction began; whole transaction discarded — retry",
                            handle.name()
                        )));
                    }
                    let current_txid = UpdatedPointer::read_from(&part_root)?.map(|p| p.txid);
                    if current_txid != u.base_txid {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} partition {date} was changed by another \
                             transaction since this once began; retry the transaction",
                            handle.name()
                        )));
                    }
                    if u.typed.is_empty() && !u.state.patches.is_empty() {
                        return Err(Error::TypeError(format!(
                            "internal: update overlay for {:?} partition {date} has no \
                             typed successor values for COMMIT",
                            handle.name()
                        )));
                    }
                    let mut patches = Vec::with_capacity(u.typed.len());
                    for (column, positions, values) in &u.typed {
                        if values.len() != positions.len() {
                            return Err(Error::TypeError(format!(
                                "internal: update overlay for {:?} column {column:?} is ragged",
                                handle.name()
                            )));
                        }
                        patches.push(UpdateColumnPatch {
                            column: column.clone(),
                            positions: positions.clone(),
                            values: values.clone(),
                        });
                    }
                    if !patches.is_empty() {
                        updates.push(UpdatePartitionCommit {
                            date,
                            layout: u.layout,
                            snapshot_end: u.state.snapshot_end as u64,
                            patches,
                        });
                    }
                }
            }

            if let Some(s) = staged {
                for (&date, columns) in &s.partitions {
                    let rows = columns.first().map_or(0, ColumnData::len);
                    if rows == 0 {
                        continue;
                    }
                    if columns.len() != schema.len() {
                        return Err(Error::SchemaChanged(format!(
                            "table {:?} staged insert has {} columns but schema has {}; \
                             whole transaction discarded — retry",
                            handle.name(),
                            columns.len(),
                            schema.len()
                        )));
                    }
                    for (def, col) in schema.iter().zip(columns.iter()) {
                        if col.column_type() != def.ty {
                            return Err(Error::SchemaChanged(format!(
                                "table {:?} staged insert column {:?} type {:?} != schema {:?}",
                                handle.name(),
                                def.name,
                                col.column_type(),
                                def.ty
                            )));
                        }
                        if matches!(col, ColumnData::Symbol(_)) {
                            return Err(Error::TypeError(format!(
                                "internal: staged insert for {:?} carries raw symbol indexes",
                                handle.name()
                            )));
                        }
                    }
                    // Commit-time fence (#358): a partition may have
                    // been closed/compressed after the rows were staged
                    // (concurrent COMPRESS/SEAL). Refuse BEFORE any
                    // journal/WAL/Raft record is built from this commit,
                    // so no unapplyable record ever reaches a log.
                    if handle.is_closed(date) || handle.partition_is_compressed(date) {
                        return Err(Error::PartitionClosed(date));
                    }
                    let start_row = handle.physical_row_count_for_date(date)? as u64;
                    inserts.push(TxDmlInsertPartition {
                        date,
                        start_row,
                        columns: columns.clone(),
                    });
                    insert_rows = insert_rows.saturating_add(rows as u64);
                }
            }

            let has_unique_indexes = self
                .indexes_for_table(handle.name())
                .iter()
                .any(|i| i.def.unique);
            // `tx_dml_validate_unique` early-returns for unkeyed tables
            // without unique indexes; skip its dictionary snapshot too
            // (#230: this runs on every COMMIT).
            if handle.is_keyed() || has_unique_indexes {
                // Staged UPDATE patch cells carry detached-dictionary
                // ids on replicated blocks; validate through the
                // block's merged snapshot so they resolve to the
                // strings this session staged.
                // Dual-space validation: live dictionary
                // for committed cells, the block's merged snapshot
                // for staged patch cells (see the statement-time
                // call in `explicit_tx_stage_with_limit`).
                let live_symbols = self.symbol_snapshot();
                tx_dml_validate_unique(
                    self,
                    handle,
                    schema,
                    &live_symbols,
                    dict_snapshot.as_deref(),
                    staged,
                    ov,
                )?;
            }

            if !deletes.is_empty() || !updates.is_empty() || !inserts.is_empty() {
                out_tables.push(TxDmlTableCommit {
                    table: handle.name().to_string(),
                    schema_version,
                    deletes,
                    updates,
                    inserts,
                });
            }
        }
        if out_tables.is_empty() {
            return Ok((
                TxDmlCommit {
                    txid,
                    now_ns,
                    tables: Vec::new(),
                },
                0,
            ));
        }
        Ok((
            TxDmlCommit {
                txid,
                now_ns,
                tables: out_tables,
            },
            insert_rows,
        ))
    }

    /// Commit all disk DML/insert effects of one explicit transaction
    /// as ONE atomic record/decision across standalone, manual WAL
    /// and Raft modes.
    fn commit_disk_tx_dml(
        &self,
        tables: &BTreeMap<String, StagedTable>,
        disk: &BTreeMap<String, DiskTableOverlay>,
        cancel: Option<&CancelToken>,
        dict_snapshot: &Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<u64> {
        if tables.is_empty() && disk.is_empty() {
            return Ok(0);
        }
        let mut handles = self.resolve_tx_dml_handles(tables, disk)?;
        handles.sort_by(|a, b| a.0.cmp(&b.0));
        if handles.is_empty() {
            return Ok(0);
        }
        let mode = crate::sql::exec::copy_tx_mode(self)?;
        // Partitions this commit touches (insert/delete/update
        // dates per table): the replicated arms settle background
        // seal/vacuum work on exactly these BEFORE taking any
        // commit guard (txdml3 deadlock fix — a bg publish needs
        // the commit guard, so settling under it wedges against
        // the settle wait in apply).
        let mut settle_targets: Vec<(String, crate::types::Date)> = Vec::new();
        {
            let mut staged_by_key: BTreeMap<String, &StagedTable> = BTreeMap::new();
            for (k, v) in tables {
                staged_by_key.insert(k.to_ascii_lowercase(), v);
            }
            let mut disk_by_key: BTreeMap<String, &DiskTableOverlay> = BTreeMap::new();
            for (k, v) in disk {
                disk_by_key.insert(k.to_ascii_lowercase(), v);
            }
            for (key, handle) in &handles {
                let name = handle.name().to_string();
                if let Some(s) = staged_by_key.get(key) {
                    for date in s.partitions.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                }
                if let Some(o) = disk_by_key.get(key) {
                    for date in o.deleted.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                    for date in o.updated.keys() {
                        settle_targets.push((name.clone(), *date));
                    }
                }
            }
        }
        settle_targets.sort();
        settle_targets.dedup();
        match mode {
            crate::sql::exec::CopyTxMode::Standalone => {
                // Same guard order as the Raft group commit
                // (see the RAFT-COMMIT-GUARDS design notes): per-table
                // delete guards first (serializes the commit-time
                // PK/UNIQUE revalidation in build_tx_dml_commit
                // against concurrent INSERT/COPY check-then-append),
                // then commit guards. Apply is inline on this
                // thread, so both stay held across it.
                let _delete_guards: Vec<_> = handles
                    .iter()
                    .map(|(_, h)| h.delete_guard(cancel))
                    .collect::<Result<Vec<_>>>()?;
                let _guards: Vec<_> = handles.iter().map(|(_, h)| h.commit_guard()).collect();
                let (commit, rows) =
                    self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                if commit.tables.is_empty() {
                    return Ok(0);
                }
                let root = self.root().ok_or_else(|| {
                    Error::Unsupported("transactional DML requires a disk engine".into())
                })?;
                let path = write_txdml_journal(root, &commit)?;
                match self.apply_tx_dml_commit(&commit, 0) {
                    Ok(()) => {
                        self.rebuild_tx_dml_pk_indexes(&commit);
                        // Remove the journal AND sync `.tx` (#249): the
                        // dir sync after the unlink is what makes the
                        // removal durable. Without it a power loss can
                        // resurrect the fsynced journal entry, and
                        // recovery replaying it after later commits
                        // have touched the same rows re-applies stale
                        // DELETE/UPDATE pointers and stale inserts over
                        // newer acked data (the txid-equality / prefix
                        // guards in `apply_tx_dml_commit` do not protect
                        // that case). One dir sync per standalone
                        // explicit commit is the price of a durable
                        // unlink — the same cost autocommit's WAL dir
                        // sync already pays on this path shape.
                        #[cfg(any(test, feature = "fault-inject"))]
                        {
                            if !txdml_unlink_should_defer(&path) {
                                let _ = std::fs::remove_file(&path);
                            }
                        }
                        #[cfg(not(any(test, feature = "fault-inject")))]
                        {
                            let _ = std::fs::remove_file(&path);
                        }
                        finish_txdml_unlink(&root.join(".tx"));
                        Ok(rows)
                    }
                    Err(Error::PartitionClosed(date)) => {
                        // Defence in depth (#358): apply refused a closed
                        // partition in Phase 1, so nothing from this
                        // record was applied and it can never complete.
                        // Drop the journal (the transaction rolls back
                        // whole) and report the clean 55000 instead of
                        // retaining an unbootable journal.
                        #[cfg(any(test, feature = "fault-inject"))]
                        {
                            if !txdml_unlink_should_defer(&path) {
                                let _ = std::fs::remove_file(&path);
                            }
                        }
                        #[cfg(not(any(test, feature = "fault-inject")))]
                        {
                            let _ = std::fs::remove_file(&path);
                        }
                        finish_txdml_unlink(&root.join(".tx"));
                        Err(Error::PartitionClosed(date))
                    }
                    Err(e) => Err(Error::OutcomeUnknown(format!(
                        "transaction {} committed in its durable journal but apply \
                         failed ({e}); recovery will complete it on next open",
                        commit.txid
                    ))),
                }
            }
            crate::sql::exec::CopyTxMode::Manual => {
                let state = self
                    .replication()
                    .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                // Guard order (see the RAFT-COMMIT-GUARDS design notes):
                // delete guards (sorted) -> pipeline barrier ->
                // repl write lock -> targeted bg settle -> commit
                // guards (sorted) -> precheck/submit -> DROP commit
                // guards -> log+apply. Manual apply runs inline on
                // this thread under the repl lock; the delete
                // guards keep the commit-time PK/UNIQUE
                // revalidation atomic against concurrent
                // check-then-append writers, and stay held across
                // the ack wait (apply never takes them).
                //
                // txdml3 deadlock fix: the commit guards must NOT
                // be held across the inline apply's settle wait —
                // a bg-seal/vacuum publish needs the commit guard
                // to signal done, so holding it here wedged the
                // commit against the publish forever (the merge's
                // FOLLOW-UP hang in high4). Settling the touched
                // partitions BEFORE taking the guards frees the
                // publish, and dropping the guards before
                // `log_and_apply_locked` lets apply's own targeted
                // settle (apply.rs) complete; the delete guards +
                // repl write lock still exclude every writer that
                // could interleave a layout change.
                let _delete_guards: Vec<_> = handles
                    .iter()
                    .map(|(_, h)| h.delete_guard(cancel))
                    .collect::<Result<Vec<_>>>()?;
                let _barrier = state.pipeline_barrier_begin_cancellable(&|| {
                    crate::sql::cancel::check_token(cancel)
                })?;
                let _lock = crate::sql::exec::lock_repl_write_cancellable(self, cancel)?;
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                if let Some(root) = self.root() {
                    crate::bg_seal::wait_partitions_settled(root, &settle_targets);
                    crate::bg_vacuum::wait_partitions_settled(root, &settle_targets);
                }
                let mut _commit_guards: Vec<_> =
                    handles.iter().map(|(_, h)| h.commit_guard()).collect();
                let (commit, rows) =
                    self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                if commit.tables.is_empty() {
                    return Ok(0);
                }
                crate::sql::cancel::check_token(cancel)?;
                // Serialization point passed (record built under
                // guards + repl lock): release the commit guards so
                // the inline apply's settle and any racing publish
                // can take them; delete guards stay held.
                drop(_commit_guards);
                let rec =
                    self.log_and_apply_locked(crate::repl::RecordKind::TxDmlCommit(commit))?;
                self.wait_ack_mode(rec.seq)?;
                Ok(rows)
            }
            crate::sql::exec::CopyTxMode::Raft => {
                #[cfg(feature = "server")]
                {
                    let state = self
                        .replication()
                        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                    let rt = self
                        .raft_runtime()
                        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
                    rt.ensure_leader_for_write()?;
                    // Guard order (see the RAFT-COMMIT-GUARDS design notes): per-table
                    // delete guards (sorted by table name) -> write
                    // gate -> pipeline barrier -> per-table commit
                    // guards (sorted) -> precheck/submit -> drop
                    // commit guards -> await reply -> drop the rest.
                    // The barrier's apply wait runs with no commit
                    // guard held (an earlier TxAbort/TxCommit apply
                    // needing one cannot deadlock against this
                    // proposer); the delete guards stay held across
                    // the reply wait so no concurrent INSERT/COPY
                    // can pass its unique check against pre-apply
                    // state and append duplicates after this commit
                    // applies; the commit guards drop right after
                    // log submit so the SM apply can take them.
                    let mut _delete_guards = Vec::with_capacity(handles.len());
                    for (_, h) in &handles {
                        _delete_guards.push(h.delete_guard(cancel)?);
                    }
                    let _gate = rt.lock_write_gate();
                    let _barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| {
                        crate::sql::cancel::check_token(cancel)
                    })?;
                    // Targeted settle before commit guards (txdml3
                    // deadlock fix, same as the Manual arm): no bg
                    // publish for a touched partition may be in
                    // flight when the layout fences below are
                    // captured, and the publish needs the commit
                    // guard, so settle first while it is free.
                    if let Some(root) = self.root() {
                        crate::bg_seal::wait_partitions_settled(root, &settle_targets);
                        crate::bg_vacuum::wait_partitions_settled(root, &settle_targets);
                    }
                    let mut _commit_guards = Vec::with_capacity(handles.len());
                    for (_, h) in &handles {
                        _commit_guards.push(h.commit_guard());
                    }
                    let (commit, rows) =
                        self.build_tx_dml_commit(&handles, tables, disk, dict_snapshot)?;
                    if commit.tables.is_empty() {
                        return Ok(0);
                    }
                    crate::sql::cancel::check_token(cancel)?;
                    let rx =
                        rt.pipeline_submit(vec![crate::repl::RecordKind::TxDmlCommit(commit)])?;
                    drop(_commit_guards);
                    let idx = rt.await_pipeline_reply(rx)?;
                    drop(_delete_guards);
                    drop(_barrier);
                    drop(_gate);
                    if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
                        return Err(Error::OutcomeUnknown(format!(
                            "raft entry {idx} committed but not yet applied on this leader; \
                             outcome unknown — re-read the row count before retrying"
                        )));
                    }
                    Ok(rows)
                }
                #[cfg(not(feature = "server"))]
                {
                    let _ = cancel;
                    Err(Error::Repl("raft mode unavailable".into()))
                }
            }
        }
    }

    /// Replay any standalone `TxDmlCommit` journals left behind by a
    /// crash between the durable journal write and its apply/delete.
    /// Runs at Engine open (standalone mode) after table discovery;
    /// apply is idempotent (duplicate pointer txids skip, inserts
    /// overlap-verify through `apply_append`), then the journal is
    /// removed.
    pub(crate) fn recover_txdml_journals(&self) -> Result<()> {
        let Some(root) = self.root() else {
            return Ok(());
        };
        if self.is_read_only() {
            return Ok(());
        }
        let tx_dir = root.join(".tx");
        let Ok(entries) = std::fs::read_dir(&tx_dir) else {
            return Ok(());
        };
        let mut journals: Vec<(u64, std::path::PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(rest) = name.strip_prefix("txdml-") else {
                continue;
            };
            if let Ok(txid) = rest.parse::<u64>() {
                journals.push((txid, entry.path()));
            }
        }
        journals.sort_by_key(|(txid, _)| *txid);
        let mut changed = false;
        for (txid, path) in journals {
            let bytes = std::fs::read(&path)?;
            let Some(payload) = crate::partition::journal_first_payload(&bytes) else {
                // Torn frame: the commit marker never became durable.
                let _ = std::fs::remove_file(&path);
                changed = true;
                continue;
            };
            let commit = match crate::repl::record::decode_payload(
                crate::repl::record::KIND_TX_DML_COMMIT,
                payload,
            )? {
                crate::repl::record::RecordKind::TxDmlCommit(c) => c,
                _ => {
                    return Err(Error::CorruptLog(format!(
                        "TxDml journal for tx {txid} decoded to the wrong record kind"
                    )));
                }
            };
            if commit.txid != txid {
                return Err(Error::CorruptLog(format!(
                    "TxDml journal {txid} carries mismatched txid {}",
                    commit.txid
                )));
            }
            if let Err(e) = self.apply_tx_dml_commit(&commit, 0) {
                if let Error::PartitionClosed(date) = e {
                    // Defence in depth (#358): a journal written by a
                    // pre-fix build whose inserts hit a closed partition
                    // can never apply (closed partitions are immutable).
                    // Refuse the open loudly, naming the txid and the
                    // journal; deleting that one journal file rolls the
                    // never-acknowledged transaction back whole. The
                    // journal is NOT silently skipped: the record is
                    // atomic across tables/partitions, and silently
                    // dropping part of a commit would diverge the tree.
                    return Err(Error::CorruptLog(format!(
                        "standalone TxDml journal txid {txid} refused at open: \
                         insert partition {date} is closed (late rows for a \
                         closed/compressed date are refused); journal retained \
                         at {}; remove that journal file to roll back this \
                         never-applied transaction, then reopen",
                        path.display()
                    )));
                }
                return Err(e);
            }
            self.rebuild_tx_dml_pk_indexes(&commit);
            let _ = std::fs::remove_file(&path);
            changed = true;
        }
        if changed {
            crate::partition::sync_dir_best_effort(&tx_dir);
        }
        Ok(())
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
            // Merge: compare against the real catalog handle (the
            // recorded touch identity), bypassing any shadow view.
            let current = match self.lookup_table_real(name) {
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

    /// Standalone apply/recovery bypasses `apply_log_record_inner`'s
    /// post-processing, so rebuild the keyed-table PK index here for
    /// deletes (which free keys) and updates that patch a key column.
    /// Inserts already maintain the index through `apply_append`.
    fn rebuild_tx_dml_pk_indexes(&self, commit: &crate::repl::record::TxDmlCommit) {
        for t in &commit.tables {
            let Ok(handle) = self.lookup_table(&t.table) else {
                continue;
            };
            if !handle.is_keyed() {
                continue;
            }
            let pk_patched = t.updates.iter().any(|u| {
                u.patches
                    .iter()
                    .any(|p| handle.primary_key().iter().any(|pk| pk == &p.column))
            });
            if !t.deletes.is_empty() || pk_patched {
                crate::sql::keyed::rebuild_pk_index(self, &handle);
            }
        }
    }

    /// Split staged insert buffers into disk tables (published by the
    /// transactional `TxDmlCommit` path) and in-memory tables (the
    /// legacy atomic-COPY path used by in-memory tests/COPY). Looks
    /// up every handle first so a table dropped mid-block fails before
    /// anything is landed.
    fn split_staged_tables(
        &self,
        tables: BTreeMap<String, StagedTable>,
    ) -> Result<(BTreeMap<String, StagedTable>, BTreeMap<String, StagedTable>)> {
        let mut disk = BTreeMap::new();
        let mut mem = BTreeMap::new();
        for (name, staged) in tables {
            if staged.rows == 0 {
                continue;
            }
            // #364: see `resolve_tx_dml_handles` — a DROP/RENAME by
            // another session since rows were staged fails COMMIT
            // with retryable SchemaChanged (40001), not 42P01.
            let handle = self.lookup_table(&name).map_err(|e| match e {
                Error::TableNotFound(_) => Error::SchemaChanged(format!(
                    "table {name:?} was dropped or renamed since rows were \
                     staged in this transaction; whole transaction discarded \
                     — retry after re-staging"
                )),
                other => other,
            })?;
            if handle.is_in_memory() {
                mem.insert(name, staged);
            } else {
                disk.insert(name, staged);
            }
        }
        Ok((disk, mem))
    }

    /// Publish one transaction's staged disk DML overlay and staged
    /// inserts together (one `TxDmlCommit` per standalone/WAL/Raft
    /// decision), plus any staged in-memory tables through the legacy
    /// atomic-COPY path. All table handles are resolved up front so a
    /// dropped table fails before anything lands.
    fn commit_staged_write_sets(
        &self,
        tables: BTreeMap<String, StagedTable>,
        disk_overlay: BTreeMap<String, DiskTableOverlay>,
        cancel: Option<&CancelToken>,
        dict_snapshot: Option<std::sync::Arc<SymSnapshot>>,
    ) -> Result<u64> {
        let (disk_tables, mem_tables) = self.split_staged_tables(tables)?;
        let mut total = 0u64;
        if !disk_tables.is_empty() || !disk_overlay.is_empty() {
            total = total.saturating_add(self.commit_disk_tx_dml(
                &disk_tables,
                &disk_overlay,
                cancel,
                &dict_snapshot,
            )?);
        }
        if !mem_tables.is_empty() {
            total = total.saturating_add(self.explicit_tx_commit_tables(mem_tables, cancel)?);
        }
        Ok(total)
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
            txs.push((CopyTxState::new(self, handle, None)?, Arc::clone(handle)));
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
        let Some(mut st) = st else {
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
        let shadow_handles = std::mem::take(&mut *crate::lock(&st.shadows));
        let result = (|| -> Result<u64> {
            // (Merge: main's touched-table validation runs first, so
            // a block whose immediate statements were invalidated by
            // racing DDL fails with 40001 before anything lands —
            // skip main's `st.rows == 0` shortcut because in-memory
            // shadows / disk overlays can still carry effects with
            // zero staged insert rows.)
            self.explicit_tx_validate_touched(&st.touched)?;
            // Precheck and publish in-memory shadows together with any
            // disk staged rows. Prechecking shadows first means a
            // conflict fails before the disk side lands anything.
            let mut shadow_rows = 0u64;
            if !shadow_handles.is_empty() {
                // Precheck without publishing.
                for (key, shadow) in &shadow_handles {
                    let m = st.shadow_meta.get(key).ok_or_else(|| {
                        Error::TypeError("internal: shadow table without metadata".to_string())
                    })?;
                    // #364: a DROP/RENAME under an open shadow block
                    // is the same retryable 40001 conflict, not 42P01.
                    let real = self.lookup_table_real(key).map_err(|e| match e {
                        Error::TableNotFound(_) => Error::SchemaChanged(format!(
                            "table {key:?} was dropped or renamed since this \
                             transaction began; whole transaction discarded — retry"
                        )),
                        other => other,
                    })?;
                    if !Arc::ptr_eq(&real, &m.base_handle)
                        || real.schema_version() != shadow.schema_version()
                        || real.mem_rewrite_generation().unwrap_or(0) != m.base_gen
                        || real.mem_row_counts().unwrap_or_default() != m.base_counts
                    {
                        return Err(Error::SchemaChanged(format!(
                            "table {key:?} was changed by another session since this \
                             transaction began; whole transaction discarded — retry"
                        )));
                    }
                }
            }
            let (live_shared, live_len) = self.symbol_snapshot_parts();
            let dict_snapshot = st.dict_snapshot(&live_shared, live_len);
            let disk_overlay = std::mem::take(&mut *crate::lock(&st.disk));
            let tables = std::mem::take(&mut st.tables);
            let disk_rows = if tables.is_empty() && disk_overlay.is_empty() {
                0
            } else {
                self.commit_staged_write_sets(tables, disk_overlay, cancel, dict_snapshot)?
            };
            if !shadow_handles.is_empty() {
                let mut meta = std::mem::take(&mut st.shadow_meta);
                shadow_rows = self.explicit_tx_commit_shadows(shadow_handles, &mut meta)?;
            }
            Ok(disk_rows.saturating_add(shadow_rows))
        })();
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
                self.role_tx_commit(session_id);
                Ok(rows)
            }
            Err(e) => {
                // A failed COMMIT ends the block with rollback
                // semantics for identity too.
                self.role_tx_rollback(session_id);
                Err(e)
            }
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
        let shadow_handles: BTreeMap<String, Arc<TableHandle>> = crate::lock(&st.shadows).clone();
        if st.rows == 0 && shadow_handles.is_empty() && crate::lock(&st.disk).is_empty() {
            let mut map = self.explicit_txs_lock();
            map.insert(session_id, st);
            return Ok((0, Vec::new()));
        }
        let rows = st.rows;
        let mut names: Vec<String> = st.tables.keys().cloned().collect();
        names.extend(crate::lock(&st.disk).keys().cloned());
        names.extend(shadow_handles.keys().cloned());
        let backup: BTreeMap<String, StagedTable> = st.tables.clone();
        let disk_backup = crate::lock(&st.disk).clone();
        let tables = std::mem::take(&mut st.tables);
        let disk_overlay = std::mem::take(&mut *crate::lock(&st.disk));
        // Precheck shadow conflicts before the disk commit lands.
        for (key, shadow) in &shadow_handles {
            let Some(m) = st.shadow_meta.get(key) else {
                continue;
            };
            if let Ok(real) = self.lookup_table_real(key) {
                if !Arc::ptr_eq(&real, &m.base_handle)
                    || real.schema_version() != shadow.schema_version()
                    || real.mem_rewrite_generation().unwrap_or(0) != m.base_gen
                    || real.mem_row_counts().unwrap_or_default() != m.base_counts
                {
                    st.tables = backup;
                    *crate::lock(&st.disk) = disk_backup;
                    let mut map = self.explicit_txs_lock();
                    map.insert(session_id, st);
                    return Err(Error::SchemaChanged(format!(
                        "table {key:?} was changed by another session since this \
                         transaction began; retry"
                    )));
                }
            }
        }
        let (live_shared, live_len) = self.symbol_snapshot_parts();
        let dict_snapshot = st.dict_snapshot(&live_shared, live_len);
        let disk_result = if tables.is_empty() && disk_overlay.is_empty() {
            Ok(0)
        } else {
            self.commit_staged_write_sets(tables, disk_overlay, cancel, dict_snapshot)
        };
        let result = match disk_result {
            Ok(disk_rows) => {
                let mut shadow_rows = 0u64;
                if !shadow_handles.is_empty() {
                    shadow_rows =
                        self.explicit_tx_commit_shadows(shadow_handles, &mut st.shadow_meta)?;
                    crate::lock(&st.shadows).clear();
                    st.shadow_meta.clear();
                }
                Ok(disk_rows.saturating_add(shadow_rows))
            }
            Err(e) => Err(e),
        };
        match result {
            Ok(_) => {
                st.rows = 0;
                st.bytes = 0;
                *crate::lock(&st.disk) = BTreeMap::new();
                for sp in st.savepoints.iter_mut() {
                    sp.staged_tables.clear();
                    sp.shadow_snaps.clear();
                    sp.disk_snaps.clear();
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
                *crate::lock(&st.disk) = disk_backup;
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

    /// Wait until no holder keeps `root`'s writer lock (#355; the
    /// #346/#340 remedy from tests/tiering.rs): dropping an Engine
    /// does not synchronously release the lock — background holders
    /// (auto-seal/vacuum keeping `Arc<Database>` alive) can keep it
    /// past the drop, and an immediate reopen then comes up
    /// READ-ONLY, in which mode both `Database::open_with_tiers`
    /// recovery and `recover_txdml_journals` are skipped
    /// (src/database.rs, `recover_txdml_journals`). Condition wait
    /// on the lock itself with a generous bound, not a sleep-based
    /// timing assumption.
    fn wait_root_unlocked(root: &std::path::Path) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            match crate::Database::lock_data_dir(root) {
                Ok(guard) => {
                    drop(guard);
                    return;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "data dir stayed locked: {}",
                        root.display()
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }

    fn txdml_rows(engine: &crate::Engine) -> Vec<Vec<Option<String>>> {
        match engine
            .execute("SELECT id, v FROM t ORDER BY id")
            .expect("select rows")
        {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[test]
    fn standalone_txdml_journal_recovers_torn_and_replays_idempotently() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let sid = 91;
        let engine = crate::Engine::open(&root).expect("open disk engine");
        engine
            .execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
            .expect("create t");
        engine
            .execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .expect("seed");
        engine.explicit_tx_begin(sid);
        engine
            .execute_in_session("UPDATE t SET v = 99 WHERE id = 1", sid)
            .expect("stage update");
        engine
            .execute_in_session("DELETE FROM t WHERE id = 2", sid)
            .expect("stage delete");
        engine
            .execute_in_session("INSERT INTO t VALUES (4, 40)", sid)
            .expect("stage insert");
        // Force write_txdml_journal's directory sync to fail after the
        // framed journal is fsynced but before apply: the journal is
        // durable on disk, the transaction is not yet visible.
        // Pre-create `.tx` (issue #418): journal creation now syncs
        // the data root when `.tx` is first created, and that sync
        // must not be the one the fault trips — the premise here is
        // a failure at the journal's own directory sync.
        std::fs::create_dir_all(root.join(".tx")).expect("pre-create .tx");
        crate::set_sync_dir_fault(true);
        let res = engine.explicit_tx_commit(sid, None);
        crate::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "commit must fail at the injected journal dir-sync: {res:?}"
        );
        assert_eq!(
            txdml_rows(&engine),
            vec![
                vec![Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("20".into())],
                vec![Some("3".into()), Some("30".into())],
            ],
            "journal write failure must not apply anything"
        );
        let tx_dir = root.join(".tx");
        let mut journals: Vec<std::path::PathBuf> = std::fs::read_dir(&tx_dir)
            .expect("read .tx")
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("txdml-"))
            })
            .collect();
        assert_eq!(journals.len(), 1, "journal files: {journals:?}");
        let journal = journals.remove(0);
        let journal_bytes = std::fs::read(&journal).expect("journal bytes");
        drop(engine);
        wait_root_unlocked(&root);

        // Reopen: recovery replays the journal, applies delete +
        // update + insert together, rebuilds the PK index, removes it.
        let engine = crate::Engine::open(&root).expect("reopen recovers txdml");
        assert!(!engine.is_read_only(), "reopen must be the writer");
        let expected = vec![
            vec![Some("1".into()), Some("99".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("4".into()), Some("40".into())],
        ];
        assert_eq!(txdml_rows(&engine), expected, "recovered rows");
        assert!(!journal.exists(), "recovered journal must be removed");
        drop(engine);

        // Re-write the exact same journal and reopen again: apply is
        // idempotent (duplicate pointer txid skips; overlapping insert
        // verifies and skips), leaving rows unchanged.
        wait_root_unlocked(&root);
        std::fs::write(&journal, &journal_bytes).expect("rewrite journal");
        let engine = crate::Engine::open(&root).expect("reopen replay");
        assert!(!engine.is_read_only(), "replay reopen must be the writer");
        assert_eq!(txdml_rows(&engine), expected, "replayed rows unchanged");
        assert!(!journal.exists(), "replayed journal must be removed");

        // A torn journal (no complete CRC-checked frame) is discarded
        // without applying or failing open.
        let torn = tx_dir.join("txdml-999999");
        std::fs::write(&torn, [0x10u8, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 1, 2])
            .expect("write torn journal");
        drop(engine);
        wait_root_unlocked(&root);
        let engine = crate::Engine::open(&root).expect("reopen with torn journal");
        assert!(
            !engine.is_read_only(),
            "torn-journal reopen must be the writer"
        );
        assert_eq!(txdml_rows(&engine), expected, "torn journal must not apply");
        assert!(!torn.exists(), "torn journal must be removed");
    }

    #[test]
    fn standalone_journal_insert_into_closed_partition_refuses_open_named() {
        // Defence in depth (#358): a journal written by a pre-fix build
        // whose insert targets a closed partition must refuse the open
        // naming the txid (never a silent skip, never the bare io
        // error), and removing that one journal rolls it back whole.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open disk engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, rid LONG)")
            .expect("create t");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-03-06 10:00:00','AAPL',1.0,1), \
                 ('2026-03-08 10:00:00','AAPL',2.0,2)",
            )
            .expect("seed");
        let closed = Date::new(2026, 3, 6).expect("date");
        engine.close_partition("t", closed).expect("close old day");
        let version = engine.lookup_table("t").expect("handle").schema_version();
        let commit = crate::repl::record::TxDmlCommit {
            txid: 358_001,
            now_ns: 0,
            tables: vec![crate::repl::record::TxDmlTableCommit {
                table: "t".to_string(),
                schema_version: version,
                deletes: vec![],
                updates: vec![],
                inserts: vec![crate::repl::record::TxDmlInsertPartition {
                    date: closed,
                    start_row: 1,
                    columns: vec![
                        ColumnData::Timestamp(vec![1_772_000_000_000_000]),
                        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                        ColumnData::Float(vec![9.0]),
                        ColumnData::Long(vec![50]),
                    ],
                }],
            }],
        };
        let journal = write_txdml_journal(&root, &commit).expect("write journal");
        drop(engine);

        let err = match crate::Engine::open(&root) {
            Ok(_) => panic!("closed-partition journal must refuse the open"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            matches!(err, Error::CorruptLog(_)),
            "expected named CorruptLog refusal, got {err:?}"
        );
        assert!(msg.contains("358001"), "txid named: {msg}");
        assert!(msg.contains("2026.03.06"), "partition named: {msg}");
        assert!(journal.exists(), "journal retained for the operator");

        std::fs::remove_file(&journal).expect("remove journal");
        let engine = crate::Engine::open(&root).expect("reopen after rollback");
        match engine
            .execute("SELECT rid FROM t ORDER BY rid")
            .expect("rows")
        {
            crate::QueryResult::Rows(rs) => {
                let rows = rs.to_text_rows();
                assert_eq!(
                    rows,
                    vec![vec![Some("1".to_string())], vec![Some("2".to_string())]],
                    "only the seed rows survive"
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[test]
    fn stage_into_closed_partition_refused_at_statement_time() {
        // #358 statement-time fence: staging a late row into a closed
        // partition fails the INSERT itself with PartitionClosed
        // (55000); nothing is staged, ROLLBACK stays usable, and a
        // retry into an open date commits.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let sid = 358;
        let engine = crate::Engine::open(&root).expect("open disk engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, rid LONG)")
            .expect("create t");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-03-06 10:00:00','AAPL',1.0,1), \
                 ('2026-03-08 10:00:00','AAPL',2.0,2)",
            )
            .expect("seed");
        engine
            .close_partition("t", Date::new(2026, 3, 6).expect("date"))
            .expect("close old day");

        engine.explicit_tx_begin(sid);
        let err = engine
            .execute_in_session(
                "INSERT INTO t VALUES ('2026-03-06 12:00:00','AAPL',9.0,50)",
                sid,
            )
            .expect_err("late staged INSERT must refuse on the statement");
        assert!(
            matches!(err, Error::PartitionClosed(_)),
            "expected PartitionClosed, got {err:?}"
        );
        assert!(
            !engine.explicit_tx_buffer_nonempty(sid),
            "refused statement must stage nothing"
        );
        let effects = engine.explicit_tx_rollback(sid);
        assert!(effects.is_empty(), "rollback effects: {effects:?}");

        engine.explicit_tx_begin(sid);
        engine
            .execute_in_session(
                "INSERT INTO t VALUES ('2026-03-08 12:00:00','AAPL',9.0,50)",
                sid,
            )
            .expect("open-date staged INSERT");
        assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 1);
        match engine
            .execute("SELECT rid FROM t ORDER BY rid")
            .expect("rows")
        {
            crate::QueryResult::Rows(rs) => {
                assert_eq!(
                    rs.to_text_rows(),
                    vec![
                        vec![Some("1".to_string())],
                        vec![Some("2".to_string())],
                        vec![Some("50".to_string())],
                    ]
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }

    /// #249 regression: a resurrected standalone journal must never
    /// clobber later acked commits. The fault injector defers the
    /// journal unlink of commits A1..A4 (as a lost directory entry
    /// would); commits B1..B5 then touch the same rows; a simulated
    /// crash + reopen replays whatever journal files survived. With
    /// the post-unlink dir sync restored, every deferred unlink is
    /// finished durably at its commit, no journal survives, and the
    /// reopened rows equal the acked model exactly. On the round-1
    /// tree (sync removed) the A1..A4 files survive and their replay
    /// overwrites B3's value and resurrects A4's deleted insert —
    /// this test fails there. 50 seeded trials (seeds 230..280), the
    /// review's A/B interleaving per trial.
    #[cfg(any(test, feature = "fault-inject"))]
    #[test]
    fn standalone_journal_unlink_resurrection_never_clobbers_later_commits() {
        fn explicit_one(engine: &crate::Engine, sid: u64, sql: &str, defer_unlink: bool) {
            if defer_unlink {
                arm_txdml_unlink_deferral();
            }
            engine.explicit_tx_begin(sid);
            engine
                .execute_in_session(sql, sid)
                .unwrap_or_else(|e| panic!("stage {sql}: {e:?}"));
            engine
                .explicit_tx_commit(sid, None)
                .unwrap_or_else(|e| panic!("commit {sql}: {e:?}"));
        }

        for seed in 230..280u64 {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("db");
            let sid = 249;
            let b = seed * 1000;
            let (x, y, z, w) = (b + 10, b + 2, b + 3, b + 20);
            let engine = crate::Engine::open(&root).expect("open disk engine");
            engine
                .execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
                .expect("create t");
            // Y and Z pre-exist; two filler rows make duplicates visible.
            engine
                .execute(&format!(
                    "INSERT INTO t VALUES ({y}, 20), ({z}, 0), ({}, 100), ({}, 101)",
                    b + 100,
                    b + 101
                ))
                .expect("seed");
            // A1..A4 keep their journals under the fault; B* touch the
            // same rows afterwards.
            explicit_one(
                &engine,
                sid,
                &format!("INSERT INTO t VALUES ({x}, 10)"),
                true,
            );
            explicit_one(
                &engine,
                sid,
                &format!("UPDATE t SET v = 11 WHERE id = {x}"),
                false,
            );
            explicit_one(&engine, sid, &format!("DELETE FROM t WHERE id = {y}"), true);
            explicit_one(
                &engine,
                sid,
                &format!("INSERT INTO t VALUES ({y}, 22)"),
                false,
            );
            explicit_one(
                &engine,
                sid,
                &format!("UPDATE t SET v = 30 WHERE id = {z}"),
                true,
            );
            explicit_one(
                &engine,
                sid,
                &format!("UPDATE t SET v = 31 WHERE id = {z}"),
                false,
            );
            explicit_one(
                &engine,
                sid,
                &format!("INSERT INTO t VALUES ({w}, 40)"),
                true,
            );
            explicit_one(
                &engine,
                sid,
                &format!("DELETE FROM t WHERE id = {w}"),
                false,
            );
            explicit_one(
                &engine,
                sid,
                &format!("INSERT INTO t VALUES ({w}, 42)"),
                false,
            );

            let expected = vec![
                vec![Some(y.to_string()), Some("22".into())],
                vec![Some(z.to_string()), Some("31".into())],
                vec![Some(x.to_string()), Some("11".into())],
                vec![Some(w.to_string()), Some("42".into())],
                vec![Some((b + 100).to_string()), Some("100".into())],
                vec![Some((b + 101).to_string()), Some("101".into())],
            ];
            assert_eq!(
                txdml_rows(&engine),
                expected,
                "seed {seed}: acked rows before crash"
            );

            // Crash: pending unlink markers are lost; deferred files
            // (if any survived their commit) stay on disk.
            clear_txdml_deferred_unlinks();
            drop(engine);

            // Reopen twice: recovery replays any surviving journal,
            // then a second open proves idempotence. Each reopen
            // first waits for the previous holder to release the
            // writer lock (#355): a read-only reopen would skip
            // journal recovery entirely and could observe the tree
            // while the dropped engine's background holders are
            // still settling it.
            for reopen in 1..=2 {
                wait_root_unlocked(&root);
                let engine = crate::Engine::open(&root).expect("reopen");
                assert!(
                    !engine.is_read_only(),
                    "seed {seed} reopen {reopen}: reopen must be the writer, \
                     not a read-only bystander that skips recovery"
                );
                assert_eq!(
                    txdml_rows(&engine),
                    expected,
                    "seed {seed} reopen {reopen}: rows must equal the acked model \
                     (no stale replay overwriting newer commits, no duplicates)"
                );
                let tx_dir = root.join(".tx");
                let mut leftovers = 0usize;
                if let Ok(entries) = std::fs::read_dir(&tx_dir) {
                    leftovers = entries
                        .flatten()
                        .filter(|e| {
                            e.file_name()
                                .to_str()
                                .is_some_and(|n| n.starts_with("txdml-"))
                        })
                        .count();
                }
                assert_eq!(
                    leftovers, 0,
                    "seed {seed} reopen {reopen}: no txdml journal may survive recovery"
                );
                drop(engine);
            }
        }
    }

    /// #249 follow-up: `live_row_count_fast` must stay exact across
    /// ALTER handle swaps. Before the fix the replacement handle was
    /// seeded with visible watermarks only, so a deleted row was
    /// counted live (fast=3 vs exact=2). Fast is asserted FIRST,
    /// before any exact-count snapshot can lazy-seed the new handle.
    #[test]
    fn fast_live_count_exact_after_alter_swap_and_rename() {
        let dir = tempfile::tempdir().expect("tx dir");
        let engine = crate::Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2), ('2026-12-11 12:00:00', 3)")
            .expect("insert");
        engine
            .execute("DELETE FROM tb WHERE n = 2")
            .expect("delete");
        let handle = engine.lookup_table("tb").expect("lookup");
        assert_eq!(handle.live_row_count_fast(), 2, "fast count after delete");

        engine
            .execute("ALTER TABLE tb ADD COLUMN c LONG")
            .expect("alter add column");
        let handle = engine.lookup_table("tb").expect("lookup after alter");
        assert_eq!(
            handle.live_row_count_fast(),
            2,
            "fast count must stay exact after ALTER swap (tombstones carried over)"
        );
        assert_eq!(handle.row_count_total(), 2, "exact count after alter");

        engine
            .execute("ALTER TABLE tb RENAME TO tb2")
            .expect("rename");
        let handle = engine.lookup_table("tb2").expect("lookup after rename");
        assert_eq!(
            handle.live_row_count_fast(),
            2,
            "fast count must stay exact after RENAME swap"
        );
        assert_eq!(handle.row_count_total(), 2, "exact count after rename");
    }

    /// COMPRESS layout-CRC fail-stop regression: a
    /// replicated leader must never intern symbols into its live
    /// dictionary at statement-execution time. Two execution-time
    /// interning sites existed inside explicit transaction blocks:
    /// `explicit_tx_preintern_staged` (staged INSERT symbols) and
    /// the tx UPDATE staging path's successor interning. Either
    /// makes the leader dictionary diverge from followers' (which
    /// intern at apply in log order) when another session's
    /// new-symbol INSERT logs in between; the next SEAL permutes
    /// rows by different ids per node and the CompressPartition
    /// fence fail-stops followers (observed live: leader dict
    /// `[AAPL, COPYNEW, NVDA, MSFT, ...]` vs follower
    /// `[COPYNEW, NVDA, MSFT, AAPL, ...]`).
    ///
    /// Deterministic manual leader/replica pair, no sleeps: session
    /// A stages brand-new symbols, session B's autocommit INSERTs
    /// log before A commits, then SEAL+VACUUM+COMPRESS must apply
    /// cleanly on the replica. Syncs are deadline-bounded (60s) so
    /// the test can never hang the suite.
    #[test]
    fn compress_after_explicit_tx_new_symbols_applies_on_replica() {
        use crate::repl::state::Role;
        use std::sync::Arc as StdArc;

        fn repl_engine(
            root: &std::path::Path,
            role: Role,
            node: &str,
        ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
            let rcfg = crate::repl::ReplConfig {
                node_id: node.to_string(),
                initial_role: Some(role),
                ..Default::default()
            };
            let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
            if role == Role::Leader {
                let _ = state.set_role(Role::Leader);
            }
            let opts = crate::EngineOptions {
                replication: Some(StdArc::clone(&state)),
                ..Default::default()
            };
            let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
            (StdArc::new(engine), state)
        }

        fn sync(
            lstate: &crate::repl::ReplState,
            rstate: &crate::repl::ReplState,
            replica: &crate::Engine,
            cursor: &mut u64,
            ctx: &str,
        ) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                // The real condition is "the replica has applied
                // every record the leader has written". The leader's
                // write seq and the WAL tail can briefly disagree
                // (a write is numbered before its record lands in
                // the WAL), so take the max of both and retry empty
                // reads until the deadline instead of failing on a
                // transiently empty read under load.
                let wal_last = lstate.wal().map(|w| w.last_seq()).unwrap_or(0);
                let target = lstate.last_write_seq().max(wal_last);
                if *cursor >= target {
                    assert!(
                        rstate.applied_seq() >= *cursor,
                        "replica applied_seq {} behind sync cursor {cursor} at {ctx} \
                         (target={target}, wal_last={wal_last})",
                        rstate.applied_seq()
                    );
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "sync deadline exceeded at {ctx} (cursor={cursor}, target={target}, \
                     wal_last={wal_last}, replica_applied={})",
                    rstate.applied_seq()
                );
                let wal = lstate.wal().expect("leader wal");
                let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
                if records.is_empty() {
                    // Record not yet visible in the WAL: bounded
                    // retry on the same condition, never a bare sleep.
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                }
                for rec in &records {
                    replica
                        .apply_log_record(rec)
                        .unwrap_or_else(|e| panic!("replica apply at {ctx} seq {}: {e}", rec.seq));
                    *cursor = rec.seq;
                }
            }
        }

        fn sym_counts(engine: &crate::Engine, table: &str) -> Vec<(String, i64)> {
            let rs = match engine
                .execute(&format!(
                    "SELECT sym, COUNT(*) FROM {table} GROUP BY sym ORDER BY sym"
                ))
                .expect("sym counts")
            {
                crate::QueryResult::Rows(rs) => rs,
                other => panic!("unexpected result {other:?}"),
            };
            rs.rows()
                .iter()
                .map(|r| match (&r[0], &r[1]) {
                    (crate::Value::Text(s), crate::Value::Long(n)) => (s.clone(), *n),
                    other => panic!("unexpected count row {other:?}"),
                })
                .collect()
        }

        const A: u64 = 9101;
        const B: u64 = 9102;
        // 30 rounds: doubles as the manual-leader proof run (30
        // SEAL+VACUUM+COMPRESS rounds under raced explicit-tx
        // writes, replica converges every round).
        let cases = 30usize;
        for case in 0..cases {
            let ldir = tempfile::tempdir().expect("leader dir");
            let rdir = tempfile::tempdir().expect("replica dir");
            let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-txcompress");
            let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica-txcompress");
            let mut cursor: u64 = 0;
            let ctx = format!("case {case}");

            leader
                .execute(
                    "CREATE TABLE maint (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
                )
                .expect("create maint");
            leader
                .execute("INSERT INTO maint VALUES ('2026-12-11 10:00:00', 'MSFT', 400.0)")
                .expect("seed MSFT");
            sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

            // Phase 1: staged-INSERT preintern site.
            let staged_sym = format!("AAPL{case}");
            let raced_sym = format!("ZZRACE{case}");
            leader.explicit_tx_begin(A);
            leader
                .execute_in_session(
                    &format!(
                        "INSERT INTO maint VALUES ('2026-12-11 10:01:00', '{staged_sym}', 191.0)"
                    ),
                    A,
                )
                .expect("A staged insert");
            leader
                .execute_in_session("SELECT COUNT(*) FROM maint", A)
                .expect("A read-your-own-writes");
            leader
                .execute_in_session(
                    &format!(
                        "INSERT INTO maint VALUES ('2026-12-11 10:02:00', '{raced_sym}', 55.0)"
                    ),
                    B,
                )
                .expect("B racing insert");
            leader.explicit_tx_commit(A, None).expect("commit A");
            sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

            // Phase 2: explicit-tx UPDATE staging site.
            let upd_sym = format!("TXUPD{case}");
            let raced2_sym = format!("ZZUPD{case}");
            leader.explicit_tx_begin(A);
            leader
                .execute_in_session(
                    &format!("UPDATE maint SET sym = '{upd_sym}' WHERE px = 191.0"),
                    A,
                )
                .expect("A tx update");
            leader
                .execute_in_session(
                    &format!(
                        "INSERT INTO maint VALUES ('2026-12-11 10:03:00', '{raced2_sym}', 66.0)"
                    ),
                    B,
                )
                .expect("B racing insert 2");
            leader.explicit_tx_commit(A, None).expect("commit A2");
            sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

            // Phase 3: SEAL + VACUUM + COMPRESS over every raced
            // symbol; a diverged dictionary fences the replica here.
            leader
                .execute("INSERT INTO maint VALUES ('2026-12-11 10:04:00', 'MSFT', 401.0)")
                .expect("tail insert");
            // A newer-dated row makes 2026-12-11 an older partition
            // (COMPRESS never auto-closes the newest open one).
            leader
                .execute("INSERT INTO maint VALUES ('2026-12-12 10:04:00', 'MSFT', 402.0)")
                .expect("newer-date insert");
            leader
                .execute("SEAL TABLE maint FOR DATE '2026-12-11'")
                .expect("seal");
            leader
                .execute("VACUUM TABLE maint FOR DATE '2026-12-11'")
                .expect("vacuum");
            leader
                .execute("COMPRESS TABLE maint FOR DATE '2026-12-11'")
                .expect("compress");
            sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

            // Bounded wait on the real condition (replica contents
            // equal leader contents): applied rows become visible
            // through the replica's publish path, which can lag the
            // apply under suite load. The final assert_eq below is
            // unchanged in strength — still exact equality — and its
            // message dumps both sides plus seq state so a genuine
            // divergence is diagnosable from the failure alone.
            let converge_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                if sym_counts(&leader, "maint") == sym_counts(&replica, "maint") {
                    break;
                }
                if std::time::Instant::now() >= converge_deadline {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            assert_eq!(
                sym_counts(&leader, "maint"),
                sym_counts(&replica, "maint"),
                "leader/replica contents must converge in case {case} \
                 (cursor={cursor}, target={}, wal_last={}, replica_applied={})",
                lstate.last_write_seq(),
                lstate.wal().map(|w| w.last_seq()).unwrap_or(0),
                rstate.applied_seq()
            );
            assert_eq!(
                count(&leader, "maint"),
                count(&replica, "maint"),
                "row counts must converge in case {case}"
            );
        }
        eprintln!(
            "compress_after_explicit_tx_new_symbols: {cases} cases examined, all applied cleanly"
        );
    }

    /// Regression: a background-seal publish landing inside the
    /// stable-count window of `reconcile_auto_sealed_visible` must
    /// not reset the older partition's visible watermark. The
    /// publish flips `CURRENT` and deletes the superseded
    /// generation's files without holding the table lock; a count
    /// that resolved the old generation and stats it after the
    /// delete reads 0 for a healthy partition, and reconciling to
    /// that 0 hides its rows permanently while `applied_seq`
    /// matches the leader. The seal job parks before publish
    /// (bg-seal pause 3, replica root) and the counting thread
    /// parks inside the count window (catalog live-count pause),
    /// so the interleaving is exact, not load-dependent.
    #[test]
    fn reconcile_visible_survives_seal_publish_inside_count_window() {
        use crate::repl::state::Role;
        use std::sync::Arc as StdArc;
        use std::time::{Duration, Instant};

        // #453: this test arms the process-global bg-seal pause hook,
        // which parks the single bg-seal worker for up to 30 s. It must
        // hold the same serial lock as every other pause/hold/gather
        // hook test — without it, this park starves unrelated tests
        // waiting on the worker (their shorter waits expire first).
        let _ser = crate::bg_seal::serial366_lock();

        struct PauseGuard;
        impl Drop for PauseGuard {
            fn drop(&mut self) {
                crate::bg_seal::release_pause();
                crate::sql::catalog::release_live_count_pause();
            }
        }

        fn repl_engine(
            root: &std::path::Path,
            role: Role,
            node: &str,
        ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
            let rcfg = crate::repl::ReplConfig {
                node_id: node.to_string(),
                initial_role: Some(role),
                ..Default::default()
            };
            let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
            if role == Role::Leader {
                let _ = state.set_role(Role::Leader);
            }
            let opts = crate::EngineOptions {
                replication: Some(StdArc::clone(&state)),
                ..Default::default()
            };
            let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
            (StdArc::new(engine), state)
        }

        fn sync_to(
            lstate: &crate::repl::ReplState,
            replica: &crate::Engine,
            cursor: &mut u64,
            target: u64,
        ) {
            let deadline = Instant::now() + Duration::from_secs(60);
            while *cursor < target {
                assert!(
                    Instant::now() < deadline,
                    "sync deadline exceeded (cursor={cursor}, target={target})"
                );
                let wal = lstate.wal().expect("leader wal");
                let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
                if records.is_empty() {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                for rec in &records {
                    replica
                        .apply_log_record(rec)
                        .unwrap_or_else(|e| panic!("replica apply seq {}: {e}", rec.seq));
                    *cursor = rec.seq;
                }
            }
        }

        fn sym_counts(engine: &crate::Engine, table: &str) -> Vec<(String, i64)> {
            let rs = match engine
                .execute(&format!(
                    "SELECT sym, COUNT(*) FROM {table} GROUP BY sym ORDER BY sym"
                ))
                .expect("sym counts")
            {
                crate::QueryResult::Rows(rs) => rs,
                other => panic!("unexpected result {other:?}"),
            };
            rs.rows()
                .iter()
                .map(|r| match (&r[0], &r[1]) {
                    (crate::Value::Text(s), crate::Value::Long(n)) => (s.clone(), *n),
                    other => panic!("unexpected count row {other:?}"),
                })
                .collect()
        }

        let ldir = tempfile::tempdir().expect("leader dir");
        let rdir = tempfile::tempdir().expect("replica dir");
        let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-countwindow");
        let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica-countwindow");
        let mut cursor: u64 = 0;

        leader
            .execute("CREATE TABLE maint (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create maint");
        // Five rows on 2026-12-11; the visible watermark there is 5.
        for (minute, sym) in [
            ("10:00:00", "MSFT"),
            ("10:01:00", "MSFT"),
            ("10:02:00", "ZZNEW1"),
            ("10:03:00", "ZZNEW2"),
            ("10:04:00", "MSFT"),
        ] {
            leader
                .execute(&format!(
                    "INSERT INTO maint VALUES ('2026-12-11 {minute}', '{sym}', 100.0)"
                ))
                .expect("seed row");
        }
        sync_to(&lstate, &replica, &mut cursor, lstate.last_write_seq());

        // The newer-dated insert logs an auto-seal of 2026-12-11
        // ahead of its own Append; applying that Seal schedules the
        // replica's background seal, and applying the Append runs
        // the reconcile sweep over 2026-12-11.
        leader
            .execute("INSERT INTO maint VALUES ('2026-12-12 10:00:00', 'MSFT', 101.0)")
            .expect("newer-date insert");
        let target = lstate.last_write_seq();

        let part_root = rdir.path().join("2026.12.11").join("maint");
        let _guard = PauseGuard;
        crate::bg_seal::set_pause_for_root(3, Some(&part_root));
        crate::sql::catalog::arm_live_count_pause(&part_root);

        let replica_applier = StdArc::clone(&replica);
        let lstate_applier = StdArc::clone(&lstate);
        let seed_cursor = cursor;
        let applier = std::thread::spawn(move || {
            let mut cur = seed_cursor;
            let deadline = Instant::now() + Duration::from_secs(60);
            while cur < target {
                assert!(
                    Instant::now() < deadline,
                    "applier deadline exceeded (cursor={cur}, target={target})"
                );
                let wal = lstate_applier.wal().expect("leader wal");
                let records = wal.read_from(cur, 10_000).expect("read leader wal");
                if records.is_empty() {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                for rec in &records {
                    if rec.seq > target {
                        break;
                    }
                    replica_applier
                        .apply_log_record(rec)
                        .unwrap_or_else(|e| panic!("replica apply seq {}: {e}", rec.seq));
                    cur = rec.seq;
                }
            }
            cur
        });

        assert!(
            crate::sql::catalog::wait_live_count_pause(Duration::from_secs(20)),
            "reconcile never parked inside the stable-count window"
        );
        assert!(
            crate::bg_seal::wait_pause(3, Duration::from_secs(20)),
            "replica seal job never parked before publish"
        );

        // Publish while the counter holds its pre-flip resolution:
        // CURRENT flips and the old generation's files are deleted.
        crate::bg_seal::release_pause();
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut flipped = false;
        while Instant::now() < deadline {
            let resolved = crate::partition::resolve_storage_dir(&part_root);
            let old_gone = !part_root.join("sym").exists();
            if resolved != part_root && old_gone {
                flipped = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            flipped,
            "seal publish never flipped the generation and removed the old files"
        );

        crate::sql::catalog::release_live_count_pause();
        let applied = applier.join().expect("applier thread panicked");
        assert_eq!(applied, target, "applier must land every record");
        cursor = applied;

        // The watermark the publish raced must not reset to 0.
        let handle = replica.lookup_table("maint").expect("replica maint");
        let vis = handle.visible_map_snapshot();
        let d11 = crate::types::Date::parse("2026.12.11").expect("date");
        assert_eq!(
            vis.get(&d11),
            Some(&5),
            "visible watermark for 2026-12-11 must survive a seal publish inside the count window"
        );

        // Convergence under the follow-on maintenance records.
        leader
            .execute("SEAL TABLE maint FOR DATE '2026-12-11'")
            .expect("seal");
        leader
            .execute("VACUUM TABLE maint FOR DATE '2026-12-11'")
            .expect("vacuum");
        leader
            .execute("COMPRESS TABLE maint FOR DATE '2026-12-11'")
            .expect("compress");
        sync_to(&lstate, &replica, &mut cursor, lstate.last_write_seq());
        assert_eq!(
            sym_counts(&leader, "maint"),
            sym_counts(&replica, "maint"),
            "leader/replica contents must converge"
        );
        assert_eq!(
            count(&leader, "maint"),
            count(&replica, "maint"),
            "row counts must converge"
        );
    }

    /// Regression: UPDATE of a row inserted
    /// earlier in the same explicit block must be visible to
    /// in-block reads on a replicated (disk/WAL) engine. The
    /// replacement strings produced by the staged-row rewrite were
    /// never interned into the block's detached arena, so in-block
    /// SELECTs resolved them through a snapshot that did not carry
    /// them and showed the pre-update symbol (standalone-disk,
    /// manual and Raft all returned the old value in-block while
    /// the post-commit value was correct). Deadline-bounded syncs only —
    /// this test can never hang the suite.
    #[test]
    fn update_of_staged_row_visible_in_block_on_replicated_engine() {
        use crate::repl::state::Role;
        use std::sync::Arc as StdArc;

        fn repl_engine(
            root: &std::path::Path,
            role: Role,
            node: &str,
        ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
            let rcfg = crate::repl::ReplConfig {
                node_id: node.to_string(),
                initial_role: Some(role),
                ..Default::default()
            };
            let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
            if role == Role::Leader {
                let _ = state.set_role(Role::Leader);
            }
            let opts = crate::EngineOptions {
                replication: Some(StdArc::clone(&state)),
                ..Default::default()
            };
            let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
            (StdArc::new(engine), state)
        }

        fn sync(lstate: &crate::repl::ReplState, replica: &crate::Engine, cursor: &mut u64) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                let target = lstate.last_write_seq();
                if *cursor >= target {
                    return;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "sync deadline exceeded (cursor={cursor}, target={target})"
                );
                let wal = lstate.wal().expect("leader wal");
                let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
                assert!(
                    !records.is_empty() || *cursor >= target,
                    "no records at cursor {cursor} but target {target}"
                );
                for rec in &records {
                    replica
                        .apply_log_record(rec)
                        .expect("replica apply must succeed");
                    *cursor = rec.seq;
                }
            }
        }

        fn sym_where_qty(engine: &crate::Engine, sid: u64, qty: i64) -> Option<String> {
            match engine
                .execute_in_session(&format!("SELECT sym FROM t WHERE qty = {qty}"), sid)
                .expect("select by qty")
            {
                crate::QueryResult::Rows(rs) => match rs.rows().first() {
                    Some(r) => match &r[0] {
                        crate::Value::Text(s) => Some(s.clone()),
                        other => panic!("unexpected sym value {other:?}"),
                    },
                    None => None,
                },
                other => panic!("unexpected result {other:?}"),
            }
        }

        fn count_where_sym(engine: &crate::Engine, sid: u64, sym: &str) -> i64 {
            match engine
                .execute_in_session(&format!("SELECT count(*) FROM t WHERE sym = '{sym}'"), sid)
                .expect("count by sym")
            {
                crate::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
                    crate::Value::Long(n) => *n,
                    other => panic!("unexpected count value {other:?}"),
                },
                other => panic!("unexpected result {other:?}"),
            }
        }

        let ldir = tempfile::tempdir().expect("leader dir");
        let rdir = tempfile::tempdir().expect("replica dir");
        let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-txupd");
        let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica-txupd");
        let mut cursor: u64 = 0;
        leader
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
            )
            .expect("create t");
        sync(&lstate, &replica, &mut cursor);

        const A: u64 = 9201;
        const B: u64 = 9202;
        // Happy path: insert + update in one block, read-your-writes.
        leader.explicit_tx_begin(A);
        leader
            .execute_in_session(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'UPD0', 1.0, 3)",
                A,
            )
            .expect("staged insert");
        assert_eq!(sym_where_qty(&leader, A, 3).as_deref(), Some("UPD0"));
        leader
            .execute_in_session("UPDATE t SET sym = 'UPDNEW' WHERE qty = 3", A)
            .expect("update of staged row");
        assert_eq!(
            sym_where_qty(&leader, A, 3).as_deref(),
            Some("UPDNEW"),
            "in-block read must see the UPDATE of the staged row"
        );
        assert_eq!(count_where_sym(&leader, A, "UPDNEW"), 1);
        assert_eq!(count_where_sym(&leader, A, "UPD0"), 0);
        // Neither staged string may enter the live dictionary
        // before COMMIT applies (execution-time interning diverges
        // node dictionaries on replicated engines).
        let live_before_commit = leader.symbol_snapshot().list();
        assert!(
            !live_before_commit
                .iter()
                .any(|s| s == "UPDNEW" || s == "UPD0"),
            "staged symbols leaked into live dict before commit: {live_before_commit:?}"
        );
        // Savepoint: a second update, rolled back to the savepoint,
        // restores the first update's value for in-block reads.
        leader.explicit_tx_savepoint(A, "sp1").expect("savepoint");
        leader
            .execute_in_session("UPDATE t SET sym = 'UPDSP' WHERE qty = 3", A)
            .expect("second update of staged row");
        assert_eq!(sym_where_qty(&leader, A, 3).as_deref(), Some("UPDSP"));
        leader
            .explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to savepoint");
        assert_eq!(
            sym_where_qty(&leader, A, 3).as_deref(),
            Some("UPDNEW"),
            "ROLLBACK TO SAVEPOINT must restore the pre-savepoint staged value"
        );
        leader.explicit_tx_commit(A, None).expect("commit A");
        sync(&lstate, &replica, &mut cursor);
        assert_eq!(sym_where_qty(&replica, 0, 3).as_deref(), Some("UPDNEW"));
        assert_eq!(count(&replica, "t"), 1);

        // Failure/rollback path: update of a staged row inside a
        // block that rolls back leaves no row and no live-dict
        // entries (the detached arena dies with the block state).
        leader.explicit_tx_begin(B);
        leader
            .execute_in_session(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ROL0', 1.0, 4)",
                B,
            )
            .expect("staged insert B");
        leader
            .execute_in_session("UPDATE t SET sym = 'ROLNEW' WHERE qty = 4", B)
            .expect("update of staged row B");
        assert_eq!(sym_where_qty(&leader, B, 4).as_deref(), Some("ROLNEW"));
        leader.explicit_tx_rollback(B);
        assert_eq!(sym_where_qty(&leader, 0, 4), None);
        let live_after_rollback = leader.symbol_snapshot().list();
        assert!(
            !live_after_rollback
                .iter()
                .any(|s| s == "ROLNEW" || s == "ROL0"),
            "rolled-back staged symbols leaked into live dict: {live_after_rollback:?}"
        );
        assert_eq!(count(&leader, "t"), 1, "only the committed row remains");
    }

    // --- Statement-time UNIQUE/PK vs detached arena ids ---
    //
    // On replicated engines a block's staged UPDATE patch cells carry
    // DETACHED arena ids (`ARENA_TAG | arena_index`) while concurrently
    // committed rows carry LIVE ids continuing from the frozen
    // `base_len`. The tagged ids live in a separate numeric space, so
    // they cannot alias live ids. Resolving both spaces through ONE
    // snapshot still goes wrong: through the live snapshot a tagged
    // arena id either misses (a real duplicate is only caught at
    // COMMIT) or, decoded untagged, aliases a different live symbol
    // (a false 23505); through the merged snapshot a post-BEGIN
    // committed live id can alias an arena string (a real duplicate
    // vs that committed row is missed). The validator must resolve
    // patched cells through the block snapshot and committed cells
    // through the live dictionary (compare by string).

    fn tx_repl_leader(root: &std::path::Path, node: &str) -> Arc<crate::Engine> {
        use crate::repl::state::Role;
        let rcfg = crate::repl::ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        };
        let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(Role::Leader);
        let opts = crate::EngineOptions {
            replication: Some(state),
            ..Default::default()
        };
        Arc::new(crate::Engine::open_with_options(root, opts).expect("open repl leader"))
    }

    fn select_text(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine.execute(sql).expect("select") {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected result {other:?}"),
        }
    }

    fn wd_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
        let dir = tempfile::tempdir().expect("leader dir");
        let engine = tx_repl_leader(dir.path(), "leader-a");
        engine
            .execute(
                "CREATE TABLE wd (id LONG PRIMARY KEY, sym SYMBOL, \
                 ts TIMESTAMP)",
            )
            .expect("create wd");
        engine
            .execute("CREATE UNIQUE INDEX wd_sym_uq ON wd (sym)")
            .expect("unique index wd.sym");
        engine
            .execute("CREATE TABLE other (sym SYMBOL, ts TIMESTAMP)")
            .expect("create other");
        engine
            .execute("INSERT INTO wd VALUES (1, 'BASE', '2026-12-01 10:00:00')")
            .expect("seed wd");
        (dir, engine)
    }

    /// Session A renames row1 to a brand-new symbol (a tagged arena
    /// id). Session B then interns a DIFFERENT symbol into the live
    /// dictionary, at the next live id after the frozen base
    /// (autocommit insert into another table, so no wd row
    /// duplicates). A's INSERT of B's symbol into wd is valid and
    /// must NOT be rejected: the tagged arena id and the live id
    /// are in separate numeric spaces and compare by string.
    #[test]
    fn tx_unique_no_false_23505_when_live_id_collides_with_arena() {
        let (_dir, engine) = wd_engine();
        const A: u64 = 9301;
        const B: u64 = 9302;
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("UPDATE wd SET sym = 'ARENAONE' WHERE id = 1", A)
            .expect("A renames row1 (arena id)");
        engine
            .execute_in_session(
                "INSERT INTO other VALUES ('LIVEONE', '2026-12-01 10:00:00')",
                B,
            )
            .expect("B interns LIVEONE at the arena id numerically");
        engine
            .execute_in_session(
                "INSERT INTO wd VALUES (2, 'LIVEONE', '2026-12-01 10:00:00')",
                A,
            )
            .expect("A insert of LIVEONE must not false-23505 against the arena rename");
        engine.explicit_tx_commit(A, None).expect("commit A");
        assert_eq!(
            select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("ARENAONE".into())],
                vec![Some("2".into()), Some("LIVEONE".into())],
            ],
            "final contents (single interleaving)"
        );
    }

    /// With no concurrent writer, inserting the symbol a row was
    /// renamed TO inside the same block is a duplicate detected at
    /// the INSERT statement (23505), not deferred to COMMIT.
    #[test]
    fn tx_unique_catches_duplicate_of_arena_update_at_statement() {
        let (_dir, engine) = wd_engine();
        engine
            .execute("INSERT INTO wd VALUES (2, 'OTHER', '2026-12-01 10:00:00')")
            .expect("seed row2");
        const A: u64 = 9311;
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("UPDATE wd SET sym = 'UNIQUEONE' WHERE id = 1", A)
            .expect("A renames row1");
        let err = engine
            .execute_in_session(
                "INSERT INTO wd VALUES (3, 'UNIQUEONE', '2026-12-01 10:00:00')",
                A,
            )
            .expect_err("duplicate of the in-block rename must fail at the statement");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        engine.explicit_tx_rollback(A);
        assert_eq!(
            select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("BASE".into())],
                vec![Some("2".into()), Some("OTHER".into())],
            ],
            "rollback leaves committed rows untouched (N=1 interleaving)"
        );
    }

    /// Dual-space guard: a duplicate against a row B COMMITTED after
    /// A began (live id in the collision range) must also be caught
    /// at the statement. Resolving committed rows through the merged
    /// snapshot (the naive one-line fix) aliases that live id to A's
    /// arena string and misses it.
    #[test]
    fn tx_unique_catches_duplicate_of_post_begin_committed_row() {
        let (_dir, engine) = wd_engine();
        const A: u64 = 9321;
        const B: u64 = 9322;
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("UPDATE wd SET sym = 'RENAMEDONE' WHERE id = 1", A)
            .expect("A renames row1 (arena id)");
        engine
            .execute_in_session(
                "INSERT INTO wd VALUES (9, 'POSTCOMMITTED', '2026-12-01 10:00:00')",
                B,
            )
            .expect("B commits POSTCOMMITTED after A began");
        let err = engine
            .execute_in_session(
                "INSERT INTO wd VALUES (3, 'POSTCOMMITTED', '2026-12-01 10:00:00')",
                A,
            )
            .expect_err("duplicate of B's post-BEGIN committed row must fail at statement");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        engine.explicit_tx_rollback(A);
        assert_eq!(
            select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("BASE".into())],
                vec![Some("9".into()), Some("POSTCOMMITTED".into())],
            ],
            "only B's committed row survives A's rollback (N=1 interleaving)"
        );
    }

    /// Composite SYMBOL keys: (a) a composite UNIQUE index — an
    /// in-block rename frees the old composite key for re-insert and
    /// occupies the new one, both judged at statement time through
    /// the arena-id patch; (b) a composite PRIMARY KEY (key columns
    /// are immutable, so the rename is DELETE + re-INSERT) — the
    /// deleted key is freed and its duplicate caught at statement.
    #[test]
    fn tx_composite_symbol_pk_update_frees_old_key() {
        let dir = tempfile::tempdir().expect("leader dir");
        let engine = tx_repl_leader(dir.path(), "leader-pk");
        engine
            .execute("CREATE TABLE cu (id LONG, sym SYMBOL, sub LONG, v LONG)")
            .expect("create cu");
        engine
            .execute("CREATE UNIQUE INDEX cu_key ON cu (sym, sub)")
            .expect("composite unique index");
        engine
            .execute("INSERT INTO cu VALUES (1, 'K1', 1, 10), (2, 'K1', 2, 20), (3, 'K2', 1, 30)")
            .expect("seed cu");
        engine
            .execute(
                "CREATE TABLE cpk (sym SYMBOL, sub LONG, v LONG, \
                 PRIMARY KEY (sym, sub))",
            )
            .expect("create cpk");
        engine
            .execute("INSERT INTO cpk VALUES ('K1', 1, 10), ('K1', 2, 20), ('K2', 1, 30)")
            .expect("seed cpk");
        const A: u64 = 9331;
        // (a) composite UNIQUE via arena-id UPDATE patch.
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("UPDATE cu SET sym = 'K3' WHERE id = 1", A)
            .expect("A renames (K1,1) -> (K3,1)");
        engine
            .execute_in_session("INSERT INTO cu VALUES (4, 'K1', 1, 11)", A)
            .expect("old composite key is freed by the rename");
        let err = engine
            .execute_in_session("INSERT INTO cu VALUES (5, 'K3', 1, 12)", A)
            .expect_err("new composite key is taken by the rename");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        engine.explicit_tx_rollback(A);
        // (b) composite PK via DELETE + re-INSERT in one block.
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("DELETE FROM cpk WHERE sym = 'K1' AND sub = 1", A)
            .expect("A deletes (K1,1)");
        engine
            .execute_in_session("INSERT INTO cpk VALUES ('K1', 1, 11)", A)
            .expect("deleted composite PK is freed");
        let err = engine
            .execute_in_session("INSERT INTO cpk VALUES ('K1', 1, 12)", A)
            .expect_err("re-inserted composite PK duplicate must fail");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        engine.explicit_tx_rollback(A);
        assert_eq!(
            select_text(&engine, "SELECT sym, sub FROM cpk ORDER BY sym, sub"),
            vec![
                vec![Some("K1".into()), Some("1".into())],
                vec![Some("K1".into()), Some("2".into())],
                vec![Some("K2".into()), Some("1".into())],
            ],
            "rollback restores the seed (N=1 interleaving)"
        );
    }

    /// ROLLBACK TO SAVEPOINT restores the overlay the statement-time
    /// validator sees: after rolling back a rename, its symbol is
    /// free again and the pre-savepoint rename is enforced again.
    #[test]
    fn tx_unique_statement_time_after_rollback_to_savepoint() {
        let (_dir, engine) = wd_engine();
        const A: u64 = 9341;
        engine.explicit_tx_begin(A);
        engine
            .execute_in_session("UPDATE wd SET sym = 'KEPTNAME' WHERE id = 1", A)
            .expect("A renames row1 -> KEPTNAME");
        engine.explicit_tx_savepoint(A, "s1").expect("savepoint");
        engine
            .execute_in_session("UPDATE wd SET sym = 'ROLLEDBACK' WHERE id = 1", A)
            .expect("A renames row1 -> ROLLEDBACK inside savepoint");
        engine
            .explicit_tx_rollback_to_savepoint(A, "s1")
            .expect("rollback to savepoint");
        // ROLLEDBACK was rolled back: inserting it succeeds.
        engine
            .execute_in_session(
                "INSERT INTO wd VALUES (2, 'ROLLEDBACK', '2026-12-01 10:00:00')",
                A,
            )
            .expect("rolled-back rename frees ROLLEDBACK");
        // KEPTNAME (pre-savepoint rename) is still taken: 23505 now.
        let err = engine
            .execute_in_session(
                "INSERT INTO wd VALUES (3, 'KEPTNAME', '2026-12-01 10:00:00')",
                A,
            )
            .expect_err("pre-savepoint rename still enforced after rollback-to");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        engine.explicit_tx_rollback(A);
        assert_eq!(
            select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
            vec![vec![Some("1".into()), Some("BASE".into())]],
            "full rollback leaves only the seed (N=1 interleaving)"
        );
    }

    // --- In-block read paths vs post-BEGIN committed symbols
    // (tagged dual snapshot) ---
    //
    // Deterministic aliasing shape: session A
    // BEGINs and stages 'ARENAS' (first arena id); session B autocommits
    // 'LATES', whose LIVE id is numerically the same first detached id.
    // Every in-block read path must render/filter/group the committed
    // row as LATES and the staged row as ARENAS. Pre-fix (merged
    // snapshot) the committed row rendered as ARENAS and vanished from
    // `WHERE sym='LATES'` (10/11 paths wrong).

    fn rows_text_in(engine: &crate::Engine, sid: u64, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine
            .execute_in_session(sql, sid)
            .expect("in-session query")
        {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected result for {sql}: {other:?}"),
        }
    }

    const SESA: u64 = 9501;
    const SESB: u64 = 9502;

    fn dual_snapshot_setup() -> (tempfile::TempDir, Arc<crate::Engine>) {
        let dir = tempfile::tempdir().expect("leader dir");
        let engine = tx_repl_leader(dir.path(), "leader-dual");
        engine
            .execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            .expect("create t");
        engine
            .execute("CREATE TABLE committed (sym SYMBOL, qty LONG) CLUSTER BY (sym)")
            .expect("create committed");
        engine
            .execute("INSERT INTO t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
            .expect("seed A");
        engine
            .execute("INSERT INTO t VALUES ('SEEDB', '2026-12-01 10:00:00', 2)")
            .expect("seed B");
        engine
            .execute("INSERT INTO committed VALUES ('JOINME', 7)")
            .expect("seed committed");
        engine.explicit_tx_begin(SESA);
        engine
            .execute_in_session(
                "INSERT INTO t VALUES ('ARENAS', '2026-12-01 10:00:00', 3)",
                SESA,
            )
            .expect("A stages ARENAS (first arena id)");
        engine
            .execute_in_session(
                "INSERT INTO t VALUES ('LATES', '2026-12-01 10:00:00', 4)",
                SESB,
            )
            .expect("B autocommits LATES (live id == first arena id numerically)");
        (dir, engine)
    }

    fn sorted_texts(rows: &[Vec<Option<String>>]) -> Vec<String> {
        let mut v: Vec<String> = rows
            .iter()
            .filter_map(|r| r.first().and_then(|c| c.clone()))
            .collect();
        v.sort();
        v
    }

    #[test]
    fn where_literal_finds_post_begin_committed_row() {
        let (_d, e) = dual_snapshot_setup();
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES'"),
            vec![vec![Some("4".to_string())]]
        );
    }

    #[test]
    fn where_count_finds_post_begin_committed_row() {
        let (_d, e) = dual_snapshot_setup();
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT count(*) FROM t WHERE sym = 'LATES'"),
            vec![vec![Some("1".to_string())]]
        );
    }

    #[test]
    fn distinct_renders_staged_and_committed_symbols() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(&e, SESA, "SELECT DISTINCT sym FROM t ORDER BY 1");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
    }

    #[test]
    fn group_by_separates_staged_and_committed_symbols() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
        );
        assert_eq!(rows.len(), 4, "one group per symbol: {rows:?}");
        for r in &rows {
            assert_eq!(r.get(1).and_then(|c| c.as_deref()), Some("1"), "{rows:?}");
        }
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
    }

    #[test]
    fn order_by_renders_text_with_qty() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(&e, SESA, "SELECT sym, qty FROM t ORDER BY sym");
        let mut pairs: Vec<(String, String)> = rows
            .iter()
            .map(|r| (r[0].clone().expect("sym"), r[1].clone().expect("qty")))
            .collect();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                ("ARENAS".into(), "3".into()),
                ("LATES".into(), "4".into()),
                ("SEEDA".into(), "1".into()),
                ("SEEDB".into(), "2".into()),
            ]
        );
    }

    #[test]
    fn join_in_block_reads_staged_and_committed() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT t.qty, committed.qty FROM t JOIN committed ON t.sym = committed.sym ORDER BY 1",
        );
        assert_eq!(rows.len(), 0, "JOINME is not a t.sym value: {rows:?}");
    }

    #[test]
    fn for_update_finds_post_begin_committed_row() {
        let (_d, e) = dual_snapshot_setup();
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES' FOR UPDATE"),
            vec![vec![Some("4".to_string())]]
        );
    }

    #[test]
    fn window_over_post_begin_rows() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, row_number() OVER (ORDER BY sym) FROM t",
        );
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
        let mut rns: Vec<String> = rows.iter().filter_map(|r| r[1].clone()).collect();
        rns.sort();
        assert_eq!(rns, vec!["1", "2", "3", "4"]);
    }

    #[test]
    fn sample_by_in_block_reads_both_symbols() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, count(*) FROM t SAMPLE BY 1d ORDER BY 1",
        );
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
    }

    #[test]
    fn latest_on_in_block_reads_both_symbols() {
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(&e, SESA, "SELECT sym FROM t LATEST ON ts PARTITION BY sym");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
    }

    #[test]
    fn window_partition_by_sym_in_block() {
        // PARTITION BY sym exercises the window counting-sort fast
        // path, which sizes its slot array by max raw id: a tagged
        // arena id (~2^31) must decline to the generic path instead
        // of attempting a ~2^31-slot allocation.
        let (_d, e) = dual_snapshot_setup();
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
        );
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
        for r in &rows {
            assert_eq!(
                r.get(1).and_then(|c| c.as_deref()),
                Some("1"),
                "one row per partition: {rows:?}"
            );
        }
    }

    /// A sparse *plain* id range (one freshly interned symbol whose
    /// id dwarfs the row count, e.g. after interning many symbols
    /// into other tables) must stay on the typed window path via
    /// the sort perm — declining it would slow in-block windows
    /// about twofold, since the generic path counting-sorts the
    /// full range. Results must match generic-path semantics
    /// exactly, including per-partition ordering and the NULL group.
    #[test]
    fn window_partition_sparse_plain_ids() {
        let dir = tempfile::tempdir().expect("dir");
        let e = tx_repl_leader(dir.path(), "leader-window");
        e.execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            .expect("create t");
        e.execute("CREATE TABLE u (sym SYMBOL, qty LONG)")
            .expect("create u");
        // Push the shared dict past the counting-sort decline
        // threshold (n*4 + 8192) for the small `t` below without
        // adding rows to `t` itself.
        for chunk in 0..9 {
            let mut vals = String::new();
            for i in 0..1000 {
                if i > 0 {
                    vals.push(',');
                }
                vals.push_str(&format!("('PAD{:05}', {})", chunk * 1000 + i, i));
            }
            e.execute(&format!("INSERT INTO u VALUES {vals}"))
                .expect("pad dict");
        }
        e.execute("INSERT INTO t VALUES ('A', '2026-12-01 10:00:00', 2)")
            .expect("seed A2");
        e.execute("INSERT INTO t VALUES ('A', '2026-12-01 10:00:00', 1)")
            .expect("seed A1");
        e.execute("INSERT INTO t VALUES ('B', '2026-12-01 10:00:00', 5)")
            .expect("seed B");
        e.execute("INSERT INTO t VALUES (NULL, '2026-12-01 10:00:00', 9)")
            .expect("seed NULL");
        e.explicit_tx_begin(SESA);
        e.execute_in_session(
            "INSERT INTO t VALUES ('COMMITSYM', '2026-12-01 10:00:00', 0)",
            SESB,
        )
        .expect("B autocommits COMMITSYM after A BEGIN");
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, qty, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
        );
        let mut got: Vec<Vec<Option<String>>> = rows
            .into_iter()
            .map(|r| {
                vec![
                    r[0].clone().or_else(|| Some("NULL".to_string())),
                    r[1].clone(),
                    r[2].clone(),
                ]
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                vec![
                    Some("A".to_string()),
                    Some("1".to_string()),
                    Some("1".to_string())
                ],
                vec![
                    Some("A".to_string()),
                    Some("2".to_string()),
                    Some("2".to_string())
                ],
                vec![
                    Some("B".to_string()),
                    Some("5".to_string()),
                    Some("1".to_string())
                ],
                vec![
                    Some("COMMITSYM".to_string()),
                    Some("0".to_string()),
                    Some("1".to_string())
                ],
                vec![
                    Some("NULL".to_string()),
                    Some("9".to_string()),
                    Some("1".to_string())
                ],
            ],
            "sparse-plain window partitions/order wrong"
        );
    }

    #[test]
    fn where_staged_literal_matches_only_staged_row() {
        let (_d, e) = dual_snapshot_setup();
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'ARENAS'"),
            vec![vec![Some("3".to_string())]],
            "arena literal must not alias the post-BEGIN committed row"
        );
    }

    /// A block that staged no symbols of its own takes the PLAIN
    /// committed snapshot (fresh live watermark, so post-BEGIN
    /// commits resolve), and its WHERE/GROUP BY/window reads render
    /// them correctly. With a dual+overlay snapshot instead,
    /// in-block reads take the slower dual path unnecessarily.
    #[test]
    fn no_staged_symbols_uses_plain_snapshot() {
        let dir = tempfile::tempdir().expect("dir");
        let e = tx_repl_leader(dir.path(), "leader-plain");
        e.execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
            .expect("seed");
        e.explicit_tx_begin(SESA);
        e.execute_in_session(
            "INSERT INTO t VALUES ('LATEX', '2026-12-01 10:00:00', 4)",
            SESB,
        )
        .expect("B autocommits LATEX after A BEGIN");
        let snap = e
            .explicit_tx_staged_snapshot(SESA)
            .expect("in-block snapshot");
        assert!(!snap.is_dual(), "no staged symbols -> plain snapshot");
        assert!(!snap.has_overlay(), "no staged symbols -> no overlay");
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATEX'"),
            vec![vec![Some("4".to_string())]]
        );
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
        );
        assert_eq!(sorted_texts(&rows), vec!["LATEX", "SEEDA"], "{rows:?}");
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
        );
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(sorted_texts(&rows), vec!["LATEX", "SEEDA"], "{rows:?}");
    }

    /// Once the block stages a NEW symbol its snapshot is the
    /// tagged dual snapshot, and staged vs post-BEGIN-committed
    /// symbols stay separated on every read path (through the O(1)
    /// `resolves_id` canonicalisation).
    #[test]
    fn staged_new_symbol_uses_dual_snapshot() {
        let (_d, e) = dual_snapshot_setup();
        let snap = e
            .explicit_tx_staged_snapshot(SESA)
            .expect("in-block snapshot");
        assert!(snap.is_dual(), "staged ARENAS -> dual snapshot");
        assert!(snap.has_overlay());
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
        );
        assert_eq!(rows.len(), 4, "one group per symbol: {rows:?}");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
        let rows = rows_text_in(
            &e,
            SESA,
            "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
        );
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(
            sorted_texts(&rows),
            vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
        );
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'ARENAS'"),
            vec![vec![Some("3".to_string())]]
        );
        assert_eq!(
            rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES'"),
            vec![vec![Some("4".to_string())]]
        );
    }

    // --- Merge-condition hunks for detached-symbol resolution
    // (each test fails if its hunk is reverted) ---

    fn upsert_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
        let dir = tempfile::tempdir().expect("leader dir");
        let engine = tx_repl_leader(dir.path(), "leader-upsert");
        engine
            .execute(
                "CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, qty LONG, \
                 PRIMARY KEY (qty)) CLUSTER BY (sym)",
            )
            .expect("create kt");
        for q in 0..3 {
            engine
                .execute(&format!(
                    "INSERT INTO kt VALUES ('2026-12-08 10:00:00', 'BASE', {q})"
                ))
                .expect("seed kt");
        }
        (dir, engine)
    }

    /// Multi-row ON CONFLICT DO UPDATE in an explicit-tx block,
    /// assigning brand-new symbols per row. Inner updates must
    /// decode predecessor patches through the block's stable tagged
    /// snapshot — a live refresh would miss tagged ids (XX001) or
    /// resolve them to unrelated live symbols.
    #[test]
    fn explicit_tx_new_symbols_detached_arena() {
        let (_d, e) = upsert_engine();
        const A: u64 = 9601;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPN0',0),\
             ('2026-12-08 11:00:00','UPN1',1),\
             ('2026-12-08 11:00:00','UPN2',2),\
             ('2026-12-08 11:00:00','INSN9',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym",
            A,
        )
        .expect("in-block multirow upsert with new symbols");
        assert_eq!(
            rows_text_in(&e, A, "SELECT qty, sym FROM kt ORDER BY qty"),
            vec![
                vec![Some("0".into()), Some("UPN0".into())],
                vec![Some("1".into()), Some("UPN1".into())],
                vec![Some("2".into()), Some("UPN2".into())],
                vec![Some("9".into()), Some("INSN9".into())],
            ],
            "in-block upsert results (mis-decoded predecessor = wrong text)"
        );
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT qty, sym FROM kt ORDER BY qty"),
            vec![
                vec![Some("0".into()), Some("UPN0".into())],
                vec![Some("1".into()), Some("UPN1".into())],
                vec![Some("2".into()), Some("UPN2".into())],
                vec![Some("9".into()), Some("INSN9".into())],
            ],
        );
    }

    /// Live-count semantics under a racing ALTER swap: BEGIN clones
    /// the handles, drops the catalog guard, then counts from the
    /// in-memory watermarks (`live_row_count_fast`, #230). If the
    /// ALTER publish (paused at its gate via the schema_alter hook)
    /// swaps and retires the cloned handle while BEGIN counts, the
    /// recorded count must still be the table's live count — the
    /// retired clone's seeded watermarks carry it, and the
    /// re-resolve path covers a handle retired before counting
    /// (`live_at_begin` feeds ROLLBACK's `n_live_tup` correction).
    /// N/A deadlock-wise: catalog stays free throughout (asserted
    /// by the schema_alter BEGIN race test); this test pins the
    /// count value.
    #[test]
    fn begin_live_count_survives_concurrent_alter_swap() {
        use std::sync::Arc;

        let _serialize = crate::lock(&crate::schema_alter::ALTER_PUBLISH_PAUSE_TEST_LOCK);
        let dir = tempfile::tempdir().expect("tx dir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("open"));
        engine
            .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
            .expect("insert");

        crate::schema_alter::arm_alter_publish_pause_for("tb");
        let alter_engine = Arc::clone(&engine);
        let (alter_tx, alter_rx) = std::sync::mpsc::channel();
        let alter_thread = std::thread::spawn(move || {
            let r = alter_engine.execute("ALTER TABLE tb ADD COLUMN c LONG");
            let _ = alter_tx.send(r.map(|_| ()));
        });
        let waited = std::time::Instant::now();
        while !crate::schema_alter::alter_publish_pause_reached() {
            assert!(
                waited.elapsed() < std::time::Duration::from_secs(20),
                "ALTER publish pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }

        const S: u64 = 424_243;
        let begin_engine = Arc::clone(&engine);
        let (begin_tx, begin_rx) = std::sync::mpsc::channel();
        let begin_thread = std::thread::spawn(move || {
            begin_engine.explicit_tx_begin(S);
            let _ = begin_tx.send(());
        });
        // Let BEGIN clone + reach the publish-gate wait in its count.
        std::thread::sleep(std::time::Duration::from_millis(500));
        crate::schema_alter::release_alter_publish_pause();
        alter_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("ALTER deadlocked against BEGIN")
            .expect("alter ok");
        begin_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("BEGIN deadlocked against ALTER");
        let _ = alter_thread.join();
        let _ = begin_thread.join();

        let recorded = {
            let map = engine.explicit_txs_lock();
            map.get(&S)
                .and_then(|st| st.live_at_begin.get("tb").copied())
        };
        eprintln!("begin_live_count: live_at_begin[tb]={recorded:?} (expect Some(2))");
        assert_eq!(
            recorded,
            Some(2),
            "BEGIN live count must come from the live handle after the swap, not 0 off the retired clone"
        );
        engine.explicit_tx_rollback(S);
    }

    /// #230: BEGIN counts from the in-memory watermarks
    /// (`live_row_count_fast`) instead of snapshotting every
    /// partition. The fast count must agree with the exact count
    /// after inserts AND after a delete (seeded tombstone applied),
    /// and BEGIN must record it for the ROLLBACK correction.
    #[test]
    fn begin_fast_live_count_matches_exact_after_delete() {
        let dir = tempfile::tempdir().expect("tx dir");
        let engine = crate::Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2), ('2026-12-11 12:00:00', 3)")
            .expect("insert");
        engine
            .execute("DELETE FROM tb WHERE n = 2")
            .expect("delete");
        let handle = engine.lookup_table("tb").expect("lookup");
        assert_eq!(handle.row_count_total(), 2, "exact count after delete");
        assert_eq!(
            handle.live_row_count_fast(),
            2,
            "fast count must apply the seeded tombstone"
        );
        const S: u64 = 424_244;
        engine.explicit_tx_begin(S);
        let recorded = {
            let map = engine.explicit_txs_lock();
            map.get(&S)
                .and_then(|st| st.live_at_begin.get("tb").copied())
        };
        assert_eq!(recorded, Some(2), "BEGIN must record the fast count");
        engine.explicit_tx_rollback(S);
    }

    /// Batched ON CONFLICT DO UPDATE (more conflicts than the
    /// batch threshold) inside an explicit-tx block on a standalone
    /// engine: the staged patches are visible in-block and vanish
    /// on rollback, leaving the pre-block rows untouched.
    #[test]
    fn large_batched_upsert_rolls_back_in_explicit_tx() {
        let dir = tempfile::tempdir().expect("tx dir");
        let e = crate::Engine::open(dir.path()).expect("open standalone");
        e.execute("CREATE TABLE bt (id LONG PRIMARY KEY, v LONG)")
            .expect("create bt");
        let preload: Vec<String> = (0..50).map(|i| format!("({i},{i})")).collect();
        e.execute(&format!("INSERT INTO bt VALUES {}", preload.join(",")))
            .expect("preload bt");
        const A: u64 = 9701;
        e.explicit_tx_begin(A);
        // 30 conflicts (> batch threshold), no inserts: the staged
        // patches must be visible in-block and vanish on rollback.
        let rows: Vec<String> = (20..50).map(|i| format!("({i},{})", 900 + i)).collect();
        e.execute_in_session(
            &format!(
                "INSERT INTO bt VALUES {} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
                rows.join(",")
            ),
            A,
        )
        .expect("in-block large batched upsert");
        assert_eq!(
            rows_text_in(&e, A, "SELECT v FROM bt WHERE id = 25"),
            vec![vec![Some("925".to_string())]],
            "staged upsert must be visible inside the block"
        );
        e.explicit_tx_rollback(A);
        let expected: Vec<Vec<Option<String>>> = (0..50)
            .map(|i| vec![Some(i.to_string()), Some(i.to_string())])
            .collect();
        assert_eq!(
            rows_text_in(&e, 0, "SELECT id, v FROM bt ORDER BY id"),
            expected,
            "rolled-back batched upsert must leave the table untouched"
        );
    }

    /// Disk UPDATE RETURNING on a replicated engine: the
    /// explicit-tx branch resolves the new symbol through the
    /// detached arena WITHOUT live-interning before commit;
    /// replicated autocommit resolves through an overlay. A live
    /// intern loop would leak the string into the live dict
    /// pre-commit (first assertion); resolving only through a
    /// HEAD-only snapshot would render NULL (RETURNING assertion).
    #[test]
    fn disk_update_returning_resolves_detached_symbol() {
        let (_d, e) = wd_engine();
        const A: u64 = 9602;
        e.explicit_tx_begin(A);
        let rows = rows_text_in(
            &e,
            A,
            "UPDATE wd SET sym = 'RETNEW' WHERE id = 1 RETURNING sym",
        );
        assert_eq!(rows, vec![vec![Some("RETNEW".to_string())]]);
        assert!(
            !e.symbol_snapshot().list().iter().any(|s| s == "RETNEW"),
            "replicated explicit-tx RETURNING must not live-intern pre-commit"
        );
        e.explicit_tx_commit(A, None).expect("commit");
        // Autocommit replicated arm (fresh block-less engine state):
        let rows = rows_text_in(
            &e,
            0,
            "UPDATE wd SET sym = 'RETAUTO' WHERE id = 1 RETURNING sym",
        );
        assert_eq!(rows, vec![vec![Some("RETAUTO".to_string())]]);
    }

    /// Upsert inserted-row RETURNING: in an explicit-tx
    /// upsert, the INSERTED row's brand-new symbol must resolve in
    /// RETURNING through the detached path (the in-block upsert
    /// stages its inserted rows in the tx arena, issue #125, so
    /// the staged snapshot resolves them). Success arm: NEITHER
    /// symbol is live after the statement — both halves stay
    /// detached until block commit. Failure arm (the revert-sensitive
    /// observable): a RETURNING expression error aborts the
    /// statement after resolution but before flush; main's live
    /// intern loop would leave the inserted symbol stray-interned
    /// in the live dictionary (followers never see it — dictionary
    /// divergence), the detached path must not.
    #[test]
    fn upsert_insert_returning_no_live_intern() {
        let (_d, e) = upsert_engine();
        const A: u64 = 9603;
        e.explicit_tx_begin(A);
        let rows = rows_text_in(
            &e,
            A,
            "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPR0',0),\
             ('2026-12-08 11:00:00','INR9',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym RETURNING qty, sym",
        );
        let texts: Vec<String> = rows
            .iter()
            .filter_map(|r| r.get(1).and_then(|c| c.clone()))
            .collect();
        assert!(
            texts.iter().any(|t| t == "UPR0") && texts.iter().any(|t| t == "INR9"),
            "RETURNING must resolve both new symbols: {rows:?}"
        );
        let live = e.symbol_snapshot().list();
        assert!(
            !live.iter().any(|s| s == "INR9"),
            "inserted-row symbol must stay detached (staged) until commit: {live:?}"
        );
        assert!(
            !live.iter().any(|s| s == "UPR0"),
            "updated-row successor must stay detached until commit: {live:?}"
        );
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            select_text(
                &e,
                "SELECT qty, sym FROM kt WHERE qty IN (0, 9) ORDER BY qty"
            ),
            vec![
                vec![Some("0".into()), Some("UPR0".into())],
                vec![Some("9".into()), Some("INR9".into())],
            ],
            "both symbols resolve from the live dictionary after commit"
        );

        // Failure arm: RETURNING eval error after resolution, before
        // flush — no stray live interning may survive the abort.
        let (_d2, e2) = upsert_engine();
        const B: u64 = 9604;
        e2.explicit_tx_begin(B);
        let failed = e2.execute_in_session(
            "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPR0B',0),\
             ('2026-12-08 11:00:00','INR9B',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym \
             RETURNING qty, CAST(sym AS LONG)",
            B,
        );
        assert!(
            failed.is_err(),
            "CAST of a symbol to LONG must fail: {failed:?}"
        );
        let live = e2.symbol_snapshot().list();
        assert!(
            !live.iter().any(|s| s == "INR9B" || s == "UPR0B"),
            "aborted upsert live-interned RETURNING symbols: {live:?}"
        );
        e2.explicit_tx_rollback(B);
        assert_eq!(
            select_text(&e2, "SELECT qty, sym FROM kt ORDER BY qty"),
            vec![
                vec![Some("0".into()), Some("BASE".into())],
                vec![Some("1".into()), Some("BASE".into())],
                vec![Some("2".into()), Some("BASE".into())],
            ],
            "aborted upsert left no rows behind"
        );

        // Log-order arm (autocommit): the capture flush applies
        // records in log order — the inner UPDATE's successor
        // (UPR0A) must enter the live dictionary BEFORE the inserted
        // row's symbol (INR9A). Main's live RETURNING loop interns
        // the inserted strings at resolution time, ahead of the
        // flush, flipping that order and diverging leader/follower
        // dictionary ids (followers intern strictly in log order).
        let (_d3, e3) = upsert_engine();
        let rows = match e3
            .execute(
                "INSERT INTO kt VALUES \
                 ('2026-12-08 11:00:00','UPR0A',0),\
                 ('2026-12-08 11:00:00','INR9A',9) \
                 ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym RETURNING qty, sym",
            )
            .expect("autocommit upsert")
        {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        };
        let texts: Vec<String> = rows
            .iter()
            .filter_map(|r| r.get(1).and_then(|c| c.clone()))
            .collect();
        assert!(
            texts.iter().any(|t| t == "UPR0A") && texts.iter().any(|t| t == "INR9A"),
            "autocommit RETURNING must resolve both new symbols: {rows:?}"
        );
        let live = e3.symbol_snapshot().list();
        let pos = |s: &str| live.iter().position(|x| x == s);
        assert!(
            pos("UPR0A") < pos("INR9A"),
            "live interning must follow log order (update successor before insert): {live:?}"
        );
    }

    /// Mem-engine UPDATE RETURNING resolves a brand-new symbol
    /// through the detached path; resolving only through the
    /// pre-update snapshot would render NULL here.
    #[test]
    fn mem_update_returning_detached_symbol() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE mt (sym SYMBOL, qty LONG)")
            .expect("create mt");
        e.execute("INSERT INTO mt VALUES ('OLDSYM', 1)")
            .expect("seed mt");
        let rows = match e
            .execute("UPDATE mt SET sym = 'NEWMEM' WHERE qty = 1 RETURNING sym")
            .expect("mem update returning")
        {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(rows, vec![vec![Some("NEWMEM".to_string())]]);
    }

    // --- In-memory shadow PK index vs savepoint rollback ---
    //
    // Rolling back to a savepoint restores the shadow partitions and
    // rebuilds the shadow's PK index. The rebuild scan must read the
    // restored SHADOW rows; rebuilding from the live table instead
    // resurrects staged deletes in the index and drops staged
    // inserts from it, so a later plain INSERT / ON CONFLICT in the
    // same block wrongly refuses a freed key, or accepts/wrongly
    // inserts a duplicate of a staged key (N>=4 interleavings).

    fn mem_pk_engine() -> crate::Engine {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
            .expect("create t");
        e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .expect("seed t");
        e
    }

    fn mem_rows(e: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        select_text(e, sql)
    }

    /// DELETE, savepoint, rolled-back insert, then plain INSERT of
    /// the deleted key must succeed (the rollback-to rebuild must
    /// not resurrect the staged delete in the PK index).
    #[test]
    fn mem_pk_delete_reinsert_after_savepoint_rollback() {
        let e = mem_pk_engine();
        const A: u64 = 9401;
        e.explicit_tx_begin(A);
        e.explicit_tx_savepoint(A, "sp0").expect("sp0");
        e.execute_in_session("DELETE FROM t WHERE id = 1", A)
            .expect("delete 1");
        e.explicit_tx_savepoint(A, "sp1").expect("sp1");
        e.execute_in_session("INSERT INTO t VALUES (50, 500)", A)
            .expect("insert 50");
        e.explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to sp1");
        e.execute_in_session("INSERT INTO t VALUES (1, 999)", A)
            .expect("re-insert of staged-deleted key after rollback-to");
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            mem_rows(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("999".into())],
                vec![Some("2".into()), Some("20".into())],
                vec![Some("3".into()), Some("30".into())],
            ],
            "committed contents (N=1 interleaving)"
        );
        assert_eq!(
            mem_rows(&e, "SELECT id FROM t GROUP BY id HAVING count(*) > 1"),
            Vec::<Vec<Option<String>>>::new(),
            "no duplicate PK after commit"
        );
    }

    /// INSERT, savepoint, DELETE, rollback-to: the restored staged
    /// insert must be enforced again by a later plain INSERT and
    /// skipped by DO NOTHING (the rollback-to rebuild must not drop
    /// the staged insert from the PK index).
    #[test]
    fn mem_pk_staged_insert_enforced_after_savepoint_rollback() {
        let e = mem_pk_engine();
        const A: u64 = 9402;
        e.explicit_tx_begin(A);
        e.execute_in_session("INSERT INTO t VALUES (9, 90)", A)
            .expect("insert 9");
        e.explicit_tx_savepoint(A, "sp1").expect("sp1");
        e.execute_in_session("DELETE FROM t WHERE id = 9", A)
            .expect("delete 9");
        e.explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to sp1");
        let err = e
            .execute_in_session("INSERT INTO t VALUES (9, 91)", A)
            .expect_err("duplicate of restored staged insert must fail");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505) at statement, got {err:?}"
        );
        e.explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to sp1 clears the aborted statement");
        let r = e
            .execute_in_session(
                "INSERT INTO t VALUES (9, 92) ON CONFLICT (id) DO NOTHING",
                A,
            )
            .expect("DO NOTHING on restored staged insert");
        match r {
            crate::QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 0, "DO NOTHING must skip the staged key")
            }
            other => panic!("unexpected result {other:?}"),
        }
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            mem_rows(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("20".into())],
                vec![Some("3".into()), Some("30".into())],
                vec![Some("9".into()), Some("90".into())],
            ],
            "one staged row survives, no duplicate (N=1 interleaving)"
        );
    }

    /// Composite PK: a key inserted by an earlier upsert in the block
    /// must be seen by a later DO NOTHING after a savepoint rollback.
    #[test]
    fn mem_composite_pk_upsert_seen_after_savepoint_rollback() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
            .expect("create t");
        e.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)")
            .expect("seed t");
        const A: u64 = 9403;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO t VALUES (9, 9, 90) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("upsert inserts (9,9)");
        e.explicit_tx_savepoint(A, "sp1").expect("sp1");
        e.execute_in_session("INSERT INTO t VALUES (10, 10, 100)", A)
            .expect("insert (10,10)");
        e.explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to sp1");
        let r = e
            .execute_in_session(
                "INSERT INTO t VALUES (9, 9, 91) ON CONFLICT (a, b) DO NOTHING",
                A,
            )
            .expect("DO NOTHING on staged upsert key");
        match r {
            crate::QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 0, "DO NOTHING must skip (9,9)")
            }
            other => panic!("unexpected {other:?}"),
        }
        let r = e
            .execute_in_session(
                "INSERT INTO t VALUES (9, 9, 92) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
                A,
            )
            .expect("DO UPDATE on staged upsert key");
        match r {
            crate::QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 1, "DO UPDATE must update (9,9)")
            }
            other => panic!("unexpected {other:?}"),
        }
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            mem_rows(&e, "SELECT a, b, v FROM t ORDER BY a, b"),
            vec![
                vec![Some("1".into()), Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("2".into()), Some("20".into())],
                vec![Some("9".into()), Some("9".into()), Some("92".into())],
            ],
            "no duplicate composite PK, (10,10) rolled back (N=1 interleaving)"
        );
    }

    /// A failed statement restores the shadow snapshot (statement
    /// abort) and rebuilds its PK index; the restored staged insert
    /// must stay enforced after a following rollback-to.
    #[test]
    fn mem_pk_abort_restore_keeps_staged_insert_enforced() {
        let e = mem_pk_engine();
        const A: u64 = 9404;
        e.explicit_tx_begin(A);
        e.execute_in_session("INSERT INTO t VALUES (9, 90)", A)
            .expect("insert 9");
        e.explicit_tx_savepoint(A, "sp0").expect("sp0");
        let err = e
            .execute_in_session("INSERT INTO t VALUES (9, 91)", A)
            .expect_err("duplicate staged insert must fail");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation (23505), got {err:?}"
        );
        e.explicit_tx_rollback_to_savepoint(A, "sp0")
            .expect("rollback to sp0");
        let r = e
            .execute_in_session(
                "INSERT INTO t VALUES (9, 92) ON CONFLICT (id) DO NOTHING",
                A,
            )
            .expect("DO NOTHING after abort-restore + rollback-to");
        match r {
            crate::QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 0, "staged key 9 must still be taken")
            }
            other => panic!("unexpected {other:?}"),
        }
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            mem_rows(&e, "SELECT id FROM t GROUP BY id HAVING count(*) > 1"),
            Vec::<Vec<Option<String>>>::new(),
            "no duplicate PK after commit (N=1 interleaving)"
        );
    }

    /// Secondary UNIQUE on a shadow table: delete-then-reinsert of
    /// the unique code inside a block, across a savepoint rollback.
    #[test]
    fn mem_secondary_unique_after_savepoint_rollback() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (id LONG PRIMARY KEY, code LONG, v LONG)")
            .expect("create t");
        e.execute("CREATE UNIQUE INDEX t_code_uq ON t (code)")
            .expect("unique index");
        e.execute("INSERT INTO t VALUES (1, 10, 100), (2, 20, 200)")
            .expect("seed t");
        const A: u64 = 9405;
        e.explicit_tx_begin(A);
        e.execute_in_session("DELETE FROM t WHERE code = 10", A)
            .expect("delete code 10");
        e.explicit_tx_savepoint(A, "sp1").expect("sp1");
        e.execute_in_session("INSERT INTO t VALUES (9, 99, 900)", A)
            .expect("insert code 99");
        e.explicit_tx_rollback_to_savepoint(A, "sp1")
            .expect("rollback to sp1");
        e.execute_in_session("INSERT INTO t VALUES (9, 10, 999)", A)
            .expect("re-insert of staged-deleted code after rollback-to");
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            mem_rows(&e, "SELECT id, code, v FROM t ORDER BY id"),
            vec![
                vec![Some("2".into()), Some("20".into()), Some("200".into())],
                vec![Some("9".into()), Some("10".into()), Some("999".into())],
            ],
            "committed contents (N=1 interleaving)"
        );
    }

    // --- Issue #125: the INSERT half of an in-block keyed upsert
    // must roll back with the transaction (disk tables). On
    // pristine main these fail: the upsert was diverted to the
    // publish-first non-tx path, so accepted inserts applied
    // immediately and survived ROLLBACK (N cases asserted below).

    fn disk_keyed_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
        let dir = tempfile::tempdir().expect("dir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("disk engine"));
        (dir, engine)
    }

    #[test]
    fn keyed_upsert_insert_half_rolls_back_disk() {
        let (_d, e) = disk_keyed_engine();
        let mut cases = 0usize;
        for (idx, n_ins) in [1usize, 5, 16, 17, 1000].into_iter().enumerate() {
            for do_update in [true, false] {
                let a = 9700 + idx as u64 * 2 + u64::from(!do_update);
                e.execute("DROP TABLE IF EXISTS t").expect("drop");
                e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
                    .expect("create");
                e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
                    .expect("seed");
                let mut vals = String::from("(1, 101), (2, 102), (3, 103)");
                for i in 0..n_ins {
                    vals.push_str(&format!(", ({}, {})", 100 + i, i));
                }
                let action = if do_update {
                    "DO UPDATE SET v = EXCLUDED.v"
                } else {
                    "DO NOTHING"
                };
                e.explicit_tx_begin(a);
                e.execute_in_session(
                    &format!("INSERT INTO t VALUES {vals} ON CONFLICT (id) {action}"),
                    a,
                )
                .expect("in-block upsert");
                // Read-your-own-writes inside the block.
                let inside = rows_text_in(&e, a, "SELECT id, v FROM t ORDER BY id");
                assert_eq!(inside.len(), 3 + n_ins, "in-block view (N={n_ins})");
                let effects = e.explicit_tx_rollback(a);
                assert!(
                    effects.is_empty(),
                    "upsert must be fully transactional, no non-tx effects: {effects:?}"
                );
                assert_eq!(
                    select_text(&e, "SELECT id, v FROM t ORDER BY id"),
                    vec![
                        vec![Some("1".into()), Some("10".into())],
                        vec![Some("2".into()), Some("20".into())],
                        vec![Some("3".into()), Some("30".into())],
                    ],
                    "rolled-back upsert must leave only seed rows (n_ins={n_ins}, do_update={do_update}, N=1 case)"
                );
                cases += 1;
            }
        }
        assert_eq!(cases, 10, "N=10 rollback cases examined");
        eprintln!("keyed_upsert_insert_half_rolls_back_disk N={cases}");
    }

    #[test]
    fn keyed_upsert_savepoint_and_error_roll_back_disk() {
        let (_d, e) = disk_keyed_engine();
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES (1, 10)").expect("seed");
        // Savepoint: the post-savepoint upsert (update + insert)
        // must vanish at ROLLBACK TO SAVEPOINT; the pre-savepoint
        // upsert's insert must survive to COMMIT.
        const A: u64 = 9750;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO t VALUES (2, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("pre-savepoint upsert");
        e.explicit_tx_savepoint(A, "s1").expect("savepoint");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 111), (3, 30) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("post-savepoint upsert");
        e.explicit_tx_rollback_to_savepoint(A, "s1")
            .expect("rollback to savepoint");
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("20".into())],
            ],
            "savepoint rollback must undo the later upsert entirely (N=1 case)"
        );

        // Statement error mid-transaction, then full rollback.
        const B: u64 = 9751;
        e.explicit_tx_begin(B);
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 111), (4, 40) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            B,
        )
        .expect("upsert before error");
        let dup = e.execute_in_session("INSERT INTO t VALUES (1, 999)", B);
        assert!(dup.is_err(), "duplicate plain insert must fail: {dup:?}");
        e.explicit_tx_rollback(B);
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("20".into())],
            ],
            "error-then-rollback must leave only committed rows (N=1 case)"
        );
        eprintln!("keyed_upsert_savepoint_and_error_roll_back_disk N=2");
    }

    #[test]
    fn keyed_upsert_commit_control_and_staged_then_upsert_disk() {
        let (_d, e) = disk_keyed_engine();
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES (1, 10)").expect("seed");
        // COMMIT control: mixed upsert lands both halves.
        const A: u64 = 9760;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 111), (2, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("upsert");
        e.explicit_tx_commit(A, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("111".into())],
                vec![Some("2".into()), Some("20".into())],
            ],
            "commit control (N=1 case)"
        );
        // A row staged by a plain INSERT earlier in the same block
        // is a conflict for a later upsert: DO UPDATE rewrites it.
        const B: u64 = 9761;
        e.explicit_tx_begin(B);
        e.execute_in_session("INSERT INTO t VALUES (5, 50)", B)
            .expect("stage 5");
        e.execute_in_session(
            "INSERT INTO t VALUES (5, 55), (6, 60) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            B,
        )
        .expect("upsert of staged row");
        e.explicit_tx_commit(B, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("111".into())],
                vec![Some("2".into()), Some("20".into())],
                vec![Some("5".into()), Some("55".into())],
                vec![Some("6".into()), Some("60".into())],
            ],
            "staged-then-upsert commit (N=1 case)"
        );
        // Same shape rolled back: neither staged row survives.
        const C: u64 = 9762;
        e.explicit_tx_begin(C);
        e.execute_in_session("INSERT INTO t VALUES (7, 70)", C)
            .expect("stage 7");
        e.execute_in_session(
            "INSERT INTO t VALUES (7, 77), (8, 80) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            C,
        )
        .expect("upsert of staged row");
        e.explicit_tx_rollback(C);
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("111".into())],
                vec![Some("2".into()), Some("20".into())],
                vec![Some("5".into()), Some("55".into())],
                vec![Some("6".into()), Some("60".into())],
            ],
            "staged-then-upsert rollback (N=1 case)"
        );
        eprintln!("keyed_upsert_commit_control_and_staged_then_upsert_disk N=3");
    }

    #[test]
    fn keyed_upsert_in_tx_single_key_avoids_full_scan_disk() {
        let (_d, e) = disk_keyed_engine();
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        const N: u64 = 200_000;
        let mut start = 1u64;
        while start <= N {
            let end = (start + 9_999).min(N);
            let mut vals = String::new();
            for i in start..=end {
                if i > start {
                    vals.push_str(", ");
                }
                vals.push_str(&format!("({i}, {i})"));
            }
            e.execute(&format!("INSERT INTO t VALUES {vals}"))
                .expect("seed batch");
            start = end + 1;
        }
        // Warm-up: one in-block upsert commits, proving the shape.
        const A: u64 = 9780;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 999) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("warm upsert");
        e.explicit_tx_commit(A, None).expect("warm commit");
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("999".into())]],
            "warm-up upsert landed (N=1 case)"
        );
        // Deterministic path proof (same pattern as #242): count
        // scan classifications on this thread instead of asserting
        // a wall-clock bound, which a loaded host breaks (observed
        // in-block bests of 100-636 ms under 6-way parallel load
        // while the classification path was still the fast one).
        let mut reps = 0usize;
        for rep in 0..5u64 {
            let s = 9781 + rep;
            e.explicit_tx_begin(s);
            let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
            e.execute_in_session(
                "INSERT INTO t VALUES (100000, 1000) ON CONFLICT (id) \
                 DO UPDATE SET v = EXCLUDED.v",
                s,
            )
            .expect("in-block upsert");
            let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
            e.explicit_tx_rollback(s);
            assert_eq!(
                scans_after,
                scans_before,
                "in-block single-key upsert rep {rep} on a {N}-row keyed table \
                 took the scan-classification path; it must keep the pk-index \
                 path (delta={})",
                scans_after - scans_before
            );
            reps += 1;
        }
        assert_eq!(reps, 5, "N=5 in-block reps examined");
        // Control proving the counter discriminates: deleting the
        // proposed key itself in-block forces exactly one scan.
        let c = 9786u64;
        e.explicit_tx_begin(c);
        e.execute_in_session("DELETE FROM t WHERE id = 100000", c)
            .expect("control delete-same");
        let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 3000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
            c,
        )
        .expect("control upsert after delete-same");
        let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
        e.explicit_tx_rollback(c);
        assert_eq!(
            scans_after,
            scans_before + 1,
            "same-key control must scan exactly once (delta={})",
            scans_after - scans_before
        );
        // Autocommit single-key upserts on the same table: also
        // zero scans, and they land.
        let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
        for _ in 0..3 {
            e.execute(
                "INSERT INTO t VALUES (100000, 1001) ON CONFLICT (id) \
                 DO UPDATE SET v = EXCLUDED.v",
            )
            .expect("autocommit upsert");
        }
        let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
        assert_eq!(
            scans_after,
            scans_before,
            "autocommit single-key upserts took the scan path (delta={})",
            scans_after - scans_before
        );
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("1001".into())]],
            "autocommit upserts landed; rolled-back reps left no trace (N=1 case)"
        );
        eprintln!("keyed_upsert_in_tx_single_key_avoids_full_scan_disk N={N} reps={reps} cases=2");
    }

    #[test]
    fn keyed_upsert_after_delete_update_other_and_same_key_disk() {
        fn exp(rows: &[(i64, i64)]) -> Vec<Vec<Option<String>>> {
            rows.iter()
                .map(|(a, b)| vec![Some(a.to_string()), Some(b.to_string())])
                .collect()
        }
        let (_d, e) = disk_keyed_engine();
        let mut cases = 0usize;
        let seed = |e: &crate::Engine| {
            e.execute("DROP TABLE IF EXISTS t").expect("drop");
            e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
                .expect("create");
            e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
                .expect("seed");
        };
        // DELETE of another key, then DO UPDATE upsert of a live key.
        seed(&e);
        e.explicit_tx_begin(9790);
        e.execute_in_session("DELETE FROM t WHERE id = 2", 9790)
            .expect("delete other");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 111) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9790,
        )
        .expect("upsert after delete-other");
        e.explicit_tx_commit(9790, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 111), (3, 30), (4, 40)]),
            "delete-other then upsert (N=1 case)"
        );
        cases += 1;
        // DELETE of the SAME key, then DO UPDATE: the row is a fresh
        // insert, not an update of the tombstoned row.
        seed(&e);
        e.explicit_tx_begin(9791);
        e.execute_in_session("DELETE FROM t WHERE id = 3", 9791)
            .expect("delete same");
        e.execute_in_session(
            "INSERT INTO t VALUES (3, 333) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9791,
        )
        .expect("upsert after delete-same");
        assert_eq!(
            rows_text_in(&e, 9791, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 10), (2, 20), (3, 333), (4, 40)]),
            "delete-same then upsert inside view (N=1 case)"
        );
        e.explicit_tx_rollback(9791);
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 10), (2, 20), (3, 30), (4, 40)]),
            "delete-same then upsert rolled back (N=1 case)"
        );
        cases += 1;
        // DELETE of the same key, then DO NOTHING: must INSERT, not skip.
        seed(&e);
        e.explicit_tx_begin(9792);
        e.execute_in_session("DELETE FROM t WHERE id = 3", 9792)
            .expect("delete same");
        e.execute_in_session(
            "INSERT INTO t VALUES (3, 333) ON CONFLICT (id) DO NOTHING",
            9792,
        )
        .expect("do-nothing upsert after delete-same");
        e.explicit_tx_commit(9792, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 10), (2, 20), (3, 333), (4, 40)]),
            "delete-same then DO NOTHING must insert (N=1 case)"
        );
        cases += 1;
        // UPDATE of another key, then upsert: the other row's patched
        // value stays visible, the upserted row updates normally.
        seed(&e);
        e.explicit_tx_begin(9793);
        e.execute_in_session("UPDATE t SET v = 2000 WHERE id = 2", 9793)
            .expect("update other");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 111) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9793,
        )
        .expect("upsert after update-other");
        e.explicit_tx_commit(9793, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 111), (2, 2000), (3, 30), (4, 40)]),
            "update-other then upsert (N=1 case)"
        );
        cases += 1;
        // UPDATE of the SAME key, then DO UPDATE upsert.
        seed(&e);
        e.explicit_tx_begin(9794);
        e.execute_in_session("UPDATE t SET v = 555 WHERE id = 1", 9794)
            .expect("update same");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9794,
        )
        .expect("upsert after update-same");
        e.explicit_tx_commit(9794, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 999), (2, 20), (3, 30), (4, 40)]),
            "update-same then upsert (N=1 case)"
        );
        cases += 1;
        // UPDATE of the same key, then DO NOTHING: row exists, skip.
        seed(&e);
        e.explicit_tx_begin(9795);
        e.execute_in_session("UPDATE t SET v = 555 WHERE id = 1", 9795)
            .expect("update same");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO NOTHING",
            9795,
        )
        .expect("do-nothing after update-same");
        e.explicit_tx_commit(9795, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 555), (2, 20), (3, 30), (4, 40)]),
            "update-same then DO NOTHING must skip (N=1 case)"
        );
        cases += 1;
        // ROLLBACK TO SAVEPOINT of the DELETE, then DO NOTHING upsert
        // of that key: the row is back, so the upsert must skip.
        seed(&e);
        e.explicit_tx_begin(9796);
        e.explicit_tx_savepoint(9796, "s1").expect("savepoint");
        e.execute_in_session("DELETE FROM t WHERE id = 1", 9796)
            .expect("delete");
        e.explicit_tx_rollback_to_savepoint(9796, "s1")
            .expect("rollback to savepoint");
        e.execute_in_session(
            "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO NOTHING",
            9796,
        )
        .expect("upsert after rollback-to");
        e.explicit_tx_commit(9796, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 10), (2, 20), (3, 30), (4, 40)]),
            "rollback-to-savepoint of delete then DO NOTHING (N=1 case)"
        );
        cases += 1;
        // Nested savepoints: inner rollback restores id=3 only; id=2
        // stays deleted.
        seed(&e);
        e.explicit_tx_begin(9797);
        e.explicit_tx_savepoint(9797, "a").expect("sp a");
        e.execute_in_session("DELETE FROM t WHERE id = 2", 9797)
            .expect("delete 2");
        e.explicit_tx_savepoint(9797, "b").expect("sp b");
        e.execute_in_session("DELETE FROM t WHERE id = 3", 9797)
            .expect("delete 3");
        e.explicit_tx_rollback_to_savepoint(9797, "b")
            .expect("rollback to b");
        e.execute_in_session(
            "INSERT INTO t VALUES (3, 999) ON CONFLICT (id) DO NOTHING",
            9797,
        )
        .expect("do-nothing on restored key");
        e.execute_in_session(
            "INSERT INTO t VALUES (2, 222) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9797,
        )
        .expect("upsert on still-deleted key");
        e.explicit_tx_commit(9797, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&[(1, 10), (2, 222), (3, 30), (4, 40)]),
            "nested savepoints then upserts (N=1 case)"
        );
        cases += 1;
        // Batched upsert above the conflict threshold, with an
        // earlier DELETE of another key in the same block.
        e.execute("DROP TABLE IF EXISTS t").expect("drop");
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        let mut vals = String::new();
        for i in 1..=40 {
            if i > 1 {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, {})", i * 10));
        }
        e.execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed 40");
        e.explicit_tx_begin(9798);
        e.execute_in_session("DELETE FROM t WHERE id = 40", 9798)
            .expect("delete other");
        let mut up = String::new();
        for i in 1..=17 {
            if i > 1 {
                up.push_str(", ");
            }
            up.push_str(&format!("({i}, {})", 100 + i));
        }
        up.push_str(", (41, 410)");
        e.execute_in_session(
            &format!("INSERT INTO t VALUES {up} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"),
            9798,
        )
        .expect("batched upsert after delete-other");
        e.explicit_tx_commit(9798, None).expect("commit");
        let mut want: Vec<(i64, i64)> = (1..=17).map(|i| (i, 100 + i)).collect();
        want.extend((18..=39).map(|i| (i, i * 10)));
        want.push((41, 410));
        assert_eq!(
            select_text(&e, "SELECT id, v FROM t ORDER BY id"),
            exp(&want),
            "batched (>16 conflicts) upsert after delete-other (N=1 case, 40 rows)"
        );
        cases += 1;
        // Composite PK: DELETE of another composite key, then upsert.
        e.execute("CREATE TABLE ct(a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
            .expect("create ct");
        e.execute("INSERT INTO ct VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)")
            .expect("seed ct");
        e.explicit_tx_begin(9799);
        e.execute_in_session("DELETE FROM ct WHERE a = 2 AND b = 2", 9799)
            .expect("delete other composite");
        e.execute_in_session(
            "INSERT INTO ct VALUES (1, 1, 111), (4, 4, 444) \
             ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
            9799,
        )
        .expect("composite upsert after delete-other");
        e.explicit_tx_commit(9799, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT a, b, v FROM ct ORDER BY a, b"),
            vec![
                vec![Some("1".into()), Some("1".into()), Some("111".into())],
                vec![Some("3".into()), Some("3".into()), Some("30".into())],
                vec![Some("4".into()), Some("4".into()), Some("444".into())],
            ],
            "composite delete-other then upsert (N=1 case)"
        );
        cases += 1;
        // SYMBOL primary key: dirty-key derivation must resolve the
        // stored symbol at the deleted position.
        e.execute("CREATE TABLE symt(k SYMBOL PRIMARY KEY, v LONG)")
            .expect("create symt");
        e.execute("INSERT INTO symt VALUES ('a', 10), ('b', 20), ('c', 30)")
            .expect("seed symt");
        e.explicit_tx_begin(9800);
        e.execute_in_session("DELETE FROM symt WHERE k = 'b'", 9800)
            .expect("delete other symbol");
        e.execute_in_session(
            "INSERT INTO symt VALUES ('a', 111), ('d', 444) \
             ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
            9800,
        )
        .expect("symbol upsert after delete-other");
        e.explicit_tx_commit(9800, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT k, v FROM symt ORDER BY k"),
            vec![
                vec![Some("a".into()), Some("111".into())],
                vec![Some("c".into()), Some("30".into())],
                vec![Some("d".into()), Some("444".into())],
            ],
            "symbol-pk delete-other then upsert (N=1 case)"
        );
        cases += 1;
        // TIMESTAMPTZ primary key: the stored dirty key is re-tagged
        // by slice decoding, the proposed key is a plain timestamp;
        // the gate must still recognise a same-key DELETE (else the
        // fast path tries to update the tombstoned row).
        e.execute("CREATE TABLE tzt(ts TIMESTAMPTZ PRIMARY KEY, v LONG)")
            .expect("create tzt");
        e.execute(
            "INSERT INTO tzt VALUES (TIMESTAMPTZ '2024-01-01 00:00:00+00', 10), \
             (TIMESTAMPTZ '2024-02-02 01:02:03+00', 20)",
        )
        .expect("seed tzt");
        e.explicit_tx_begin(9805);
        e.execute_in_session("DELETE FROM tzt WHERE v = 10", 9805)
            .expect("delete same-key tz row");
        e.execute_in_session(
            "INSERT INTO tzt VALUES (TIMESTAMPTZ '2024-01-01 00:00:00+00', 777) \
             ON CONFLICT (ts) DO UPDATE SET v = EXCLUDED.v RETURNING v",
            9805,
        )
        .expect("tzpk upsert after delete-same");
        e.explicit_tx_commit(9805, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT v FROM tzt ORDER BY v"),
            vec![vec![Some("20".into())], vec![Some("777".into())],],
            "timestamptz-pk delete-same then upsert must insert (N=1 case)"
        );
        cases += 1;
        // DATE primary key: same re-tagging hazard.
        e.execute("CREATE TABLE dt(d DATE PRIMARY KEY, v LONG)")
            .expect("create dt");
        e.execute("INSERT INTO dt VALUES (DATE '2024-01-01', 10), (DATE '2024-02-02', 20)")
            .expect("seed dt");
        e.explicit_tx_begin(9806);
        e.execute_in_session("DELETE FROM dt WHERE v = 10", 9806)
            .expect("delete same-key date row");
        e.execute_in_session(
            "INSERT INTO dt VALUES (DATE '2024-01-01', 777) \
             ON CONFLICT (d) DO UPDATE SET v = EXCLUDED.v",
            9806,
        )
        .expect("date-pk upsert after delete-same");
        e.explicit_tx_commit(9806, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT v FROM dt ORDER BY v"),
            vec![vec![Some("20".into())], vec![Some("777".into())],],
            "date-pk delete-same then upsert must insert (N=1 case)"
        );
        cases += 1;
        // Secondary UNIQUE arbiter: scan shape regardless of the
        // overlay, result must stay correct after a DELETE.
        e.execute("CREATE TABLE st(id LONG PRIMARY KEY, code LONG, v LONG)")
            .expect("create st");
        e.execute("CREATE UNIQUE INDEX st_code_uq ON st (code)")
            .expect("unique index");
        e.execute("INSERT INTO st VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
            .expect("seed st");
        e.explicit_tx_begin(9801);
        e.execute_in_session("DELETE FROM st WHERE code = 20", 9801)
            .expect("delete other secondary");
        e.execute_in_session(
            "INSERT INTO st VALUES (9, 10, 999) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v",
            9801,
        )
        .expect("secondary upsert after delete");
        e.explicit_tx_commit(9801, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, code, v FROM st ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("10".into()), Some("999".into())],
                vec![Some("3".into()), Some("30".into()), Some("300".into())],
            ],
            "secondary-arbiter delete then upsert (N=1 case)"
        );
        cases += 1;
        // Dirty-set overflow: more deleted positions than the bound
        // must fall back to scan classification and stay correct;
        // a small delete under the bound stays on the fast path.
        e.execute("CREATE TABLE big(id LONG PRIMARY KEY, v LONG)")
            .expect("create big");
        let mut start = 1i64;
        while start <= 9000 {
            let end = (start + 999).min(9000);
            let mut v = String::new();
            for i in start..=end {
                if i > start {
                    v.push_str(", ");
                }
                v.push_str(&format!("({i}, {i})"));
            }
            e.execute(&format!("INSERT INTO big VALUES {v}"))
                .expect("seed big");
            start = end + 1;
        }
        e.explicit_tx_begin(9802);
        e.execute_in_session("DELETE FROM big WHERE id < 9000", 9802)
            .expect("mass delete overflows the dirty bound");
        e.execute_in_session(
            "INSERT INTO big VALUES (9000, 9999) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            9802,
        )
        .expect("upsert after overflowing delete");
        e.explicit_tx_commit(9802, None).expect("commit");
        assert_eq!(
            select_text(&e, "SELECT id, v FROM big"),
            vec![vec![Some("9000".into()), Some("9999".into())]],
            "dirty-overflow fallback then upsert (N=1 case, 8999 deleted)"
        );
        cases += 1;
        assert_eq!(cases, 15, "N=15 dirty-overlay upsert cases examined");
        eprintln!("keyed_upsert_after_delete_update_other_and_same_key_disk N={cases}");
    }

    #[test]
    fn keyed_upsert_after_other_key_delete_avoids_full_scan_disk() {
        let (_d, e) = disk_keyed_engine();
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        const N: u64 = 200_000;
        let mut start = 1u64;
        while start <= N {
            let end = (start + 9_999).min(N);
            let mut vals = String::new();
            for i in start..=end {
                if i > start {
                    vals.push_str(", ");
                }
                vals.push_str(&format!("({i}, {i})"));
            }
            e.execute(&format!("INSERT INTO t VALUES {vals}"))
                .expect("seed batch");
            start = end + 1;
        }
        // Warm-up in-block upsert commits, proving the shape.
        const W: u64 = 9810;
        e.explicit_tx_begin(W);
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 999) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
            W,
        )
        .expect("warm upsert");
        e.explicit_tx_commit(W, None).expect("warm commit");
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("999".into())]],
            "warm-up upsert landed (N=1 case)"
        );
        // Deterministic path proof (#242): the old version asserted
        // a wall-clock bound (best of 5 blocks < 100 ms), which a
        // loaded host breaks regardless of the path taken. Instead,
        // count scan classifications on this thread
        // (`upsert_scan_path_count_for_test`): DELETE of another key
        // must add ZERO scans (pk-index path kept), and the same-key
        // DELETE control must add exactly one (scan path) — the
        // control proves the counter discriminates and the gate
        // still scans when the dirty key is the proposed key.
        let mut cases = 0usize;
        // Case A: deleted key differs from the proposed key.
        let a = 9811u64;
        e.explicit_tx_begin(a);
        e.execute_in_session("DELETE FROM t WHERE id = 7", a)
            .expect("delete-other");
        let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 1000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
            a,
        )
        .expect("upsert after delete-other");
        let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("999".into())]],
            "other session must not see the staged upsert (N=1 case)"
        );
        assert_eq!(
            scans_after,
            scans_before,
            "DELETE(other key) + single-key upsert on a {N}-row keyed table \
             took the scan-classification path ({} scan(s)); the dirty-key \
             gate must keep the pk-index path when the deleted key differs",
            scans_after - scans_before
        );
        cases += 1;
        e.explicit_tx_rollback(a);
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("999".into())]],
            "rollback restored the pre-block value (N=1 case)"
        );
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 7"),
            vec![vec![Some("7".into())]],
            "rollback restored the deleted other key (N=1 case)"
        );
        // Case B (control): deleted key IS the proposed key.
        let b = 9812u64;
        e.explicit_tx_begin(b);
        e.execute_in_session("DELETE FROM t WHERE id = 100000", b)
            .expect("delete-same");
        let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 2000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
            b,
        )
        .expect("upsert after delete-same");
        e.explicit_tx_rollback(b);
        let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
        assert_eq!(
            scans_after,
            scans_before + 1,
            "DELETE(same key) + upsert must take the scan path exactly once \
             (control proving the counter discriminates); delta={}",
            scans_after - scans_before
        );
        cases += 1;
        assert_eq!(
            select_text(&e, "SELECT v FROM t WHERE id = 100000"),
            vec![vec![Some("999".into())]],
            "same-key control rolled back (N=1 case)"
        );
        eprintln!("keyed_upsert_after_other_key_delete_avoids_full_scan_disk N={N} cases={cases}");
    }

    #[test]
    fn composite_and_secondary_upsert_rollback_disk() {
        let (_d, e) = disk_keyed_engine();
        // Composite PRIMARY KEY.
        e.execute("CREATE TABLE ct(a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
            .expect("create ct");
        e.execute("INSERT INTO ct VALUES (1, 1, 10), (2, 2, 20)")
            .expect("seed ct");
        const A: u64 = 9770;
        e.explicit_tx_begin(A);
        e.execute_in_session(
            "INSERT INTO ct VALUES (1, 1, 111), (3, 3, 33) \
             ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("composite upsert");
        e.explicit_tx_rollback(A);
        assert_eq!(
            select_text(&e, "SELECT a, b, v FROM ct ORDER BY a, b"),
            vec![
                vec![Some("1".into()), Some("1".into()), Some("10".into())],
                vec![Some("2".into()), Some("2".into()), Some("20".into())],
            ],
            "composite-pk rollback (N=1 case)"
        );
        // Secondary UNIQUE arbiter on a keyed table.
        e.execute("CREATE TABLE st(id LONG PRIMARY KEY, code LONG, v LONG)")
            .expect("create st");
        e.execute("CREATE UNIQUE INDEX st_code_uq ON st (code)")
            .expect("unique index");
        e.execute("INSERT INTO st VALUES (1, 10, 100), (2, 20, 200)")
            .expect("seed st");
        const B: u64 = 9771;
        e.explicit_tx_begin(B);
        e.execute_in_session(
            "INSERT INTO st VALUES (9, 10, 999), (3, 30, 300) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v",
            B,
        )
        .expect("secondary-arbiter upsert");
        e.explicit_tx_rollback(B);
        assert_eq!(
            select_text(&e, "SELECT id, code, v FROM st ORDER BY id"),
            vec![
                vec![Some("1".into()), Some("10".into()), Some("100".into())],
                vec![Some("2".into()), Some("20".into()), Some("200".into())],
            ],
            "secondary-arbiter rollback (N=1 case)"
        );
        eprintln!("composite_and_secondary_upsert_rollback_disk N=2");
    }
}
