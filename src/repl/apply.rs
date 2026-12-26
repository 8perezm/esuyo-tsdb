//! Positional apply of ordered log records to an [`crate::Engine`].
//!
//! Apply is idempotent and positional: an `Append` at `start_row` appends
//! only the rows beyond what the partition already holds, skips entirely
//! when fully overlapping, and fails with [`crate::Error::LogGap`] when
//! `start_row` is ahead of the store (a gap is never guessed across).

// --- Lock order (must never be inverted) ------------------------------
// `delete_guard -> commit_guard -> seal_publish_guard ->
//  publish_write_gate -> table.writers`.
//
// Apply runs under the transport serialization (manual:
// `repl_write_lock`; Raft: the state machine's serial apply) and
// waits for in-flight background seal/vacuum publishes at the top of
// `apply_log_record_inner_impl` BEFORE taking any table publish
// guard. A background publish takes `commit_guard`, then
// `seal_publish_guard`, `publish_write_gate` and `writers`; it never
// takes the replication write lock or transport write gate, so
// waiting here cannot deadlock. `prevalidate_batch_layouts` only
// reads partition descriptors under that same serialization.
// ----------------------------------------------------------------------

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::record::{
    row_count_of, slice_columns_tail, DeletePartitionCommit, LogRecord, RecordKind, TxDmlCommit,
    UpdatePartitionCommit,
};
use super::state::Role;
use crate::attributes::PartedIndex;
use crate::error::{Error, Result};
use crate::partition::Partition;
use crate::sql::catalog::{Backend, MemColumn, TableHandle};
use crate::types::{
    ColumnData, ColumnSlice, ColumnType, Date, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL,
    SHORT_NULL, SYMBOL_NULL,
};

/// A deferred publish target: `(table handle, partition date,
/// visible rows)` collected during apply and published once the
/// whole record succeeded (see `apply_log_record_inner`).
type PublishTarget = (Arc<TableHandle>, Date, usize);

/// Publish targets grouped by table handle for one batched publish.
type PublishGroup = (Arc<TableHandle>, Vec<(Date, usize)>);

// --- Replay verify cache -------------------------------------------------
//
// Startup replay of a long WAL re-verifies every already-landed
// Append against stored rows. That verification rebuilds three
// partition snapshots per record (physical count, sealed parted
// index probe, stored-rows snapshot), each re-statting and
// re-opening the partition's files — for a multi-million-record
// backlog that, not the WAL reads, dominated restart time. During
// `replay_wal` only (single thread, repl write lock held, no
// concurrent applies), consecutive records against an unchanged
// partition can share those snapshots. The cache is therefore:
//   * thread-local and enabled only inside `replay_wal`'s loop
//     (live follower/leader applies never see it),
//   * keyed by table-handle identity + date,
//   * fully invalidated for a partition the moment an apply lands
//     new rows in it, and cleared wholesale at any non-append-only
//     record (seals, deletes, tx commits, schema changes —
//     anything that can rewrite live files).
// A missed invalidation would read a stale snapshot, so the
// invalidation points are deliberately coarse.

struct ReplayVerifyEntry {
    /// Physical row count when the snapshot was taken (`None` until
    /// a count probe ran for this partition).
    count: Option<u64>,
    /// `sealed_parted_index` probe result (`None` wraps the probe:
    /// `Some(None)` = probed, partition not sealed-clustered).
    pi: Option<Option<(usize, Arc<PartedIndex>)>>,
    /// Physical snapshot for stored-row reads.
    snap: Option<crate::sql::catalog::DiskSnapshot>,
}

thread_local! {
    static REPLAY_VERIFY_CACHE: std::cell::RefCell<
        Option<HashMap<(usize, Date), ReplayVerifyEntry>>,
    > = const { std::cell::RefCell::new(None) };
}

/// RAII switch for [`REPLAY_VERIFY_CACHE`]: enables a fresh cache
/// for the replay loop and drops it (with the cached snapshots)
/// on every exit path, errors included.
struct ReplayVerifyGuard;

impl ReplayVerifyGuard {
    fn new() -> Self {
        REPLAY_VERIFY_CACHE.with(|c| {
            *c.borrow_mut() = Some(HashMap::new());
        });
        ReplayVerifyGuard
    }
}

impl Drop for ReplayVerifyGuard {
    fn drop(&mut self) {
        REPLAY_VERIFY_CACHE.with(|c| {
            *c.borrow_mut() = None;
        });
    }
}

/// Whether the replay verify cache is enabled on this thread.
fn replay_verify_enabled() -> bool {
    REPLAY_VERIFY_CACHE.with(|c| c.borrow().is_some())
}

fn replay_cache_key(handle: &Arc<TableHandle>, date: Date) -> (usize, Date) {
    (Arc::as_ptr(handle) as usize, date)
}

/// Physical row count, served from the replay cache when enabled.
fn replay_physical_count(handle: &Arc<TableHandle>, date: Date) -> Result<u64> {
    if !replay_verify_enabled() {
        return handle.physical_row_count_for_date(date).map(|n| n as u64);
    }
    let key = replay_cache_key(handle, date);
    let hit = REPLAY_VERIFY_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|m| m.get(&key))
            .and_then(|e| e.count)
    });
    if let Some(n) = hit {
        return Ok(n);
    }
    let n = handle.physical_row_count_for_date(date)? as u64;
    REPLAY_VERIFY_CACHE.with(|c| {
        if let Some(map) = c.borrow_mut().as_mut() {
            if map.len() >= 32 && !map.contains_key(&key) {
                map.clear();
            }
            map.entry(key)
                .or_insert(ReplayVerifyEntry {
                    count: Some(n),
                    pi: None,
                    snap: None,
                })
                .count = Some(n);
        }
    });
    Ok(n)
}

/// Drop one partition's cached snapshots (an apply landed rows in
/// it). No-op when the cache is disabled.
fn replay_verify_invalidate(handle: &Arc<TableHandle>, date: Date) {
    REPLAY_VERIFY_CACHE.with(|c| {
        if let Some(map) = c.borrow_mut().as_mut() {
            map.remove(&(Arc::as_ptr(handle) as usize, date));
        }
    });
}

/// Clear the whole replay verify cache (a non-append-only record
/// is about to rewrite live files).
fn replay_verify_clear_all() {
    REPLAY_VERIFY_CACHE.with(|c| {
        if let Some(map) = c.borrow_mut().as_mut() {
            map.clear();
        }
    });
}

/// Fault-inject pause inside overlapping-prefix verification
/// (#224): when armed, verification parks deterministically right
/// after its sealed probe / snapshot acquisition and before it
/// reads any stored row, so a test can land a background seal
/// publish in exactly that window — no sleeps, no timing races.
/// One-shot; a 60 s safety timeout keeps a wedged test from
/// hanging the suite (mirrors the snapshot pause in
/// `sql::catalog`).
#[cfg(any(test, feature = "fault-inject"))]
static OVERLAP_VERIFY_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OVERLAP_VERIFY_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OVERLAP_VERIFY_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_overlap_verify_pause() {
    OVERLAP_VERIFY_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    OVERLAP_VERIFY_PAUSE_REACHED.store(false, Ordering::SeqCst);
    OVERLAP_VERIFY_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn overlap_verify_pause_reached() -> bool {
    OVERLAP_VERIFY_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_overlap_verify_pause() {
    OVERLAP_VERIFY_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn overlap_verify_pause_after_probe() {
    if !OVERLAP_VERIFY_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    OVERLAP_VERIFY_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !OVERLAP_VERIFY_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    OVERLAP_VERIFY_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn overlap_verify_pause_after_probe() {}

/// Fold one record kind into the APPLIED-proven physical row end
/// per `(table, partition)` for
/// [`Engine::heal_excess_rows_beyond_log`].
///
/// The proof is bounded by `applied_floor` — the WAL seq the state
/// machine has provably applied (persisted `applied_seq` raised to
/// purge/snapshot coverage and to the persisted data-synced
/// watermark; see the #383 note below). Entries above the floor
/// are NOT proven:
/// they may be truncated away by the next leader, and if they
/// commit instead the SM re-applies them and re-lands their rows,
/// so cutting physical rows back to the floor proof is safe in
/// both directions. Concretely, for an `Append`/`TxDmlCommit`
/// insert at absolute `start_row` with `n` rows:
///
/// * seq <= floor: proven end becomes `start_row + n` (absolute —
///   both reserve against the leader's physical count, so the
///   value is exact regardless of any purged prefix);
/// * the FIRST append seen for a partition with seq > floor:
///   proven end is its `start_row` (everything the applied prefix
///   contributed to this partition ends exactly there);
/// * later appends with seq > floor: proof unchanged.
///
/// Kinds that rewrite physical rows in ways this fold cannot model
/// exactly poison their partition(s) to `None` (unknown: never
/// truncated): vacuum and compression (whole-partition rewrites),
/// ALTER and repair (whole-table rewrites), and chunk lands/aborts
/// of chunked transactions (staging lands/tail-truncates physical
/// rows on commit/abort). A later append at seq <= floor
/// re-establishes an absolute proof after a poison; one above the
/// floor cannot (the rewrite's output end is unknown). A chunked
/// commit (`TxCommit`) lands at absolute `start_row + row_count`
/// per partition, so it re-establishes the proof exactly like an
/// append (#362). Tombstone deletes and sparse updates leave the
/// physical end untouched, so they keep any existing proof. Every
/// other kind has no physical-row effect.
///
/// `created_after_coverage` collects tables whose `CreateTable`
/// sits in the scanned WAL above the coverage seq: every row they
/// hold must come from appends in this scan, so a partition of
/// such a table with no append proof at all (the cut took every
/// append frame, cut-54 shape) is proven to 0 rows by the caller.
///
/// #371/#383: `applied_floor` is the strongest PERSISTED proof
/// available at startup: max(persisted `applied_seq`, coverage,
/// persisted `synced_seq`). The persisted `applied_seq` alone
/// UNDERSTATES what is proven whenever it was clamped by the
/// open-transaction blocked watermark at persist time
/// (`ReplState::durable`): a checkpoint can then have fsynced and
/// certified (`synced_seq`) records well above the persisted
/// applied value. Those records are proven by the synced
/// watermark — their apply landed and their column writes were
/// fsynced before the checkpoint persisted the watermark — so
/// the fold proves them at their absolute ends exactly like
/// at-or-below-applied records. Records ABOVE the synced floor
/// are not proven by anything persisted: they may be
/// uncommitted (a leader can apply locally before commit), torn,
/// or foreign full-length tails, and payload/length matching
/// cannot distinguish those cases (round-2 #383). Cutting them
/// is safe because their seqs exceed the replay floor
/// (`synced_seq`), so committed entries are re-delivered and
/// re-landed by SM re-apply; cutting at-or-below-synced rows
/// would instead LOSE them permanently, because replay skips
/// them as already on disk (`is_on_disk`). No per-write cost:
/// the floor is read once at startup from already-persisted
/// watermarks.
#[cfg(test)]
fn fold_proven_rows(
    kind: &RecordKind,
    seq: u64,
    applied_floor: u64,
    coverage_seq: u64,
    proven: &mut HashMap<(String, Date), Option<u64>>,
    tx_tables: &mut HashMap<u64, String>,
    created_after_coverage: &mut std::collections::HashSet<String>,
) {
    fold_proven_rows_inner(
        kind,
        seq,
        applied_floor,
        coverage_seq,
        proven,
        tx_tables,
        created_after_coverage,
    );
}

#[allow(clippy::too_many_arguments)]
fn fold_proven_rows_inner(
    kind: &RecordKind,
    seq: u64,
    applied_floor: u64,
    coverage_seq: u64,
    proven: &mut HashMap<(String, Date), Option<u64>>,
    tx_tables: &mut HashMap<u64, String>,
    created_after_coverage: &mut std::collections::HashSet<String>,
) {
    fn note_append(
        proven: &mut HashMap<(String, Date), Option<u64>>,
        table: &str,
        date: Date,
        start_row: u64,
        n: u64,
        seq: u64,
        applied_floor: u64,
    ) {
        use std::collections::hash_map::Entry;
        let end = start_row.saturating_add(n);
        match proven.entry((table.to_string(), date)) {
            Entry::Vacant(e) => {
                e.insert(Some(if seq <= applied_floor { end } else { start_row }));
            }
            Entry::Occupied(mut e) => {
                if seq <= applied_floor {
                    e.insert(Some(end));
                }
            }
        }
    }
    fn poison_table(proven: &mut HashMap<(String, Date), Option<u64>>, table: &str) {
        for ((t, _), proof) in proven.iter_mut() {
            if t == table {
                *proof = None;
            }
        }
    }
    fn poison_all(proven: &mut HashMap<(String, Date), Option<u64>>) {
        for proof in proven.values_mut() {
            *proof = None;
        }
    }
    match kind {
        RecordKind::Append {
            table,
            date,
            start_row,
            columns,
        } => {
            note_append(
                proven,
                table,
                *date,
                *start_row,
                row_count_of(columns) as u64,
                seq,
                applied_floor,
            );
        }
        RecordKind::Batch { entries } => {
            for entry in entries {
                fold_proven_rows_inner(
                    entry,
                    seq,
                    applied_floor,
                    coverage_seq,
                    proven,
                    tx_tables,
                    created_after_coverage,
                );
            }
        }
        RecordKind::TxDmlCommit(commit) => {
            // Inserts carry absolute placements; the same record's
            // tombstone deletes / sparse updates never move the
            // physical end, so the insert proof stands.
            for table in &commit.tables {
                for ins in &table.inserts {
                    note_append(
                        proven,
                        &table.table,
                        ins.date,
                        ins.start_row,
                        row_count_of(&ins.columns) as u64,
                        seq,
                        applied_floor,
                    );
                }
            }
        }
        RecordKind::CreateTable { name, .. } => {
            proven.retain(|(t, _), _| t != name);
            if seq > coverage_seq {
                created_after_coverage.insert(name.clone());
            }
        }
        RecordKind::DropTable { name } => {
            proven.retain(|(t, _), _| t != name);
            created_after_coverage.remove(name);
        }
        RecordKind::RenameTable {
            old_name, new_name, ..
        } => {
            let moved: Vec<((String, Date), Option<u64>)> = proven
                .iter()
                .filter(|((t, _), _)| t == old_name)
                .map(|((_, d), p)| ((new_name.clone(), *d), *p))
                .collect();
            proven.retain(|(t, _), _| t != old_name);
            proven.extend(moved);
            if created_after_coverage.remove(old_name) {
                created_after_coverage.insert(new_name.clone());
            }
            for t in tx_tables.values_mut() {
                if t == old_name {
                    *t = new_name.clone();
                }
            }
        }
        RecordKind::AlterTable { table, .. } | RecordKind::RepairPartitions { table, .. } => {
            poison_table(proven, table);
        }
        RecordKind::VacuumPartition { table, date, .. }
        | RecordKind::CompressPartition { table, date, .. } => {
            proven.insert((table.clone(), *date), None);
        }
        RecordKind::TxBegin { txid, table, .. } => {
            tx_tables.insert(*txid, table.clone());
        }
        RecordKind::TxChunk { txid, .. } => {
            match tx_tables.get(txid) {
                Some(table) => poison_table(proven, &table.clone()),
                None => poison_all(proven),
            }
        }
        RecordKind::TxAbort { txid } => {
            match tx_tables.get(txid) {
                Some(table) => poison_table(proven, &table.clone()),
                None => poison_all(proven),
            }
        }
        RecordKind::TxCommit {
            txid: _,
            table,
            partitions,
            ..
        } => {
            // A chunked-tx commit (COPY substrate) lands each
            // partition at an absolute end: `start_row` is the
            // leader-allocated segment start (recorded under the
            // commit serialization) and `row_count` the merged row
            // count, so `start_row + row_count` proves the physical
            // end exactly like an `Append` (#362). The preceding
            // chunks already poisoned the table; this commit
            // re-establishes the absolute proof — without it, a
            // partition whose rows arrived ONLY via COPY (no Append
            // ever touches it) fell into the caller's zero-proof
            // path and the startup heal truncated acked rows to 0
            // (and, under a live `.updated` overlay, left a pointer
            // whose snapshot_end exceeded the recovered physical
            // rows). A commit apply that discards the tx instead
            // (schema change / closed partition) leaves physical
            // rows BELOW this proof, which only ever suppresses a
            // cut — the safe direction.
            for part in partitions {
                note_append(
                    proven,
                    table,
                    part.date,
                    part.start_row,
                    part.row_count,
                    seq,
                    applied_floor,
                );
            }
        }
        // No physical-row effect (or none this fold must model):
        // Noop/TermStart/RaftMembership/SeqAlloc/SeqSetVal, views,
        // functions, indexes, close/seal (reorder only), and the
        // delete staging/tombstone family plus sparse updates
        // (physical end unchanged — see fn doc).
        RecordKind::Noop
        | RecordKind::TermStart { .. }
        | RecordKind::ClosePartition { .. }
        | RecordKind::SealPartition { .. }
        | RecordKind::RaftMembership { .. }
        | RecordKind::DeleteCommit { .. }
        | RecordKind::UpdateCommit { .. }
        | RecordKind::DeleteBegin { .. }
        | RecordKind::DeleteChunk { .. }
        | RecordKind::DeleteCommitMarker { .. }
        | RecordKind::DeleteAbort { .. }
        | RecordKind::SeqAlloc { .. }
        | RecordKind::SeqSetVal { .. }
        | RecordKind::CreateView { .. }
        | RecordKind::DropView { .. }
        | RecordKind::CreateFunction { .. }
        | RecordKind::DropFunction { .. }
        | RecordKind::CreateIndex { .. }
        | RecordKind::RoleCatalog { .. }
        // Constraint metadata (kind 37) changes no physical rows.
        | RecordKind::SetTableConstraints { .. }
        // Matview publish/drop/rename (kinds 34-36): catalog swaps only;
        // the staging table's rows arrive via ordinary appends above.
        | RecordKind::MatViewPublish { .. }
        | RecordKind::DropMatView { .. }
        | RecordKind::RenameMatView { .. }
        | RecordKind::DropIndex { .. } => {}
    }
}

/// Whether a record kind only appends/stages (never rewrites live
/// partition files), recursively for batches. Mirrors the
/// snapshot-gate exemption in `apply_log_record_inner_impl`.
fn replay_append_only(kind: &RecordKind) -> bool {
    match kind {
        RecordKind::Append { .. }
        | RecordKind::TxChunk { .. }
        | RecordKind::SeqAlloc { .. }
        | RecordKind::SeqSetVal { .. }
        | RecordKind::DeleteBegin { .. }
        | RecordKind::DeleteChunk { .. }
        | RecordKind::DeleteAbort { .. }
        | RecordKind::Noop => true,
        RecordKind::Batch { entries } => entries.iter().all(replay_append_only),
        _ => false,
    }
}

/// Collect the `(table, date)` partitions a plain INSERT-path record
/// touches. Returns `true` only for an `Append` (or a `Batch` made
/// solely of Appends plus layout-neutral `SeqAlloc`/`Noop` entries —
/// the pipelined submit prepends `SeqAlloc` marks to its Append
/// batch), so the caller can use the cheap partition-scoped seal
/// barrier instead of the coarse `wait_all`. A record with any other
/// entry kind (`SealPartition`, `DeleteCommit`, transactions, schema
/// changes, …) falls back to `wait_all` because it can change layout
/// across partitions and is not on the INSERT latency path.
fn collect_insert_targets(kind: &RecordKind, out: &mut Vec<(String, Date)>) -> bool {
    match kind {
        RecordKind::Append { table, date, .. } => {
            out.push((table.clone(), *date));
            true
        }
        // Layout-neutral bookkeeping: a SeqAlloc apply is a max-set on
        // the sequence high-water mark and touches no rows or files.
        RecordKind::SeqAlloc { .. } | RecordKind::Noop => true,
        RecordKind::Batch { entries } => entries.iter().all(|e| collect_insert_targets(e, out)),
        _ => false,
    }
}

/// Collect the `(table, date)` partitions a `TxDmlCommit` touches
/// (inserts, deletes and updates). Returns `true` only for a
/// `TxDmlCommit` (or a `Batch` made solely of `TxDmlCommit`s plus
/// layout-neutral `SeqAlloc`/`Noop` entries), so the caller can use
/// the partition-scoped settle barrier for the touched partitions
/// instead of the coarse root-wide `wait_all`. The commit's
/// positions were fenced against the settled layout of exactly
/// these partitions at build time (the leader settles them before
/// taking commit guards), so waiting for all of them — not just
/// vacuuming ones — is the targeted form of the old `wait_all`
/// guarantee, and it avoids waiting on unrelated partitions whose
/// publish needs a commit guard the manual-commit thread holds.
fn collect_txdml_targets(kind: &RecordKind, out: &mut Vec<(String, Date)>) -> bool {
    match kind {
        RecordKind::TxDmlCommit(commit) => {
            for t in &commit.tables {
                for p in &t.inserts {
                    out.push((t.table.clone(), p.date));
                }
                for p in &t.deletes {
                    out.push((t.table.clone(), p.date));
                }
                for p in &t.updates {
                    out.push((t.table.clone(), p.date));
                }
            }
            true
        }
        RecordKind::SeqAlloc { .. } | RecordKind::Noop => true,
        RecordKind::Batch { entries } => {
            let mut inner: Vec<(String, Date)> = Vec::new();
            if entries.iter().all(|e| collect_txdml_targets(e, &mut inner)) {
                out.extend(inner);
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Crash simulation: after a schema change's data is fsynced but before
/// its epoch/applied marker is persisted. Both `persist_state` (via
/// `commit_schema_epochs`) and `mark_synced` (via `checkpoint_applied`) are
/// skipped while armed, so a reopen sees a lagging marker and must converge
/// purely by idempotent replay. The test disarms it when it drops the engine.
static EPOCH_MARKER_FAULT: AtomicBool = AtomicBool::new(false);

/// Arm the "crash between data fsync and marker persistence" fault. Test /
/// fault-injection only; 0 calls in normal builds.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_epoch_marker_fault(armed: bool) {
    EPOCH_MARKER_FAULT.store(armed, Ordering::SeqCst);
}

// One-shot sleep inside the scoped checkpoint's fsync loop
// (#382 step 2 exit hook): simulates a slow device during the
// checkpoint file/dir syncs so tests can prove a waiting seal
// publish is no longer held behind them.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static CHECKPOINT_SYNC_DELAY_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Arm the one-shot checkpoint-sync delay on the calling thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_checkpoint_sync_delay_ms(ms: u64) {
    CHECKPOINT_SYNC_DELAY_MS.with(|c| c.set(ms));
}

#[cfg(any(test, feature = "fault-inject"))]
fn checkpoint_sync_delay_hook() {
    let ms = CHECKPOINT_SYNC_DELAY_MS.with(|c| c.take());
    if ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

fn epoch_marker_fault_armed() -> bool {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        EPOCH_MARKER_FAULT.load(Ordering::SeqCst)
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    {
        false
    }
}

/// Test-only pause injected in the detached periodic checkpoint
/// between sampling `applied_seq` and certifying that prefix, so a
/// test can apply more records while the sync is (notionally)
/// running and prove the watermark certifies only the sample.
/// Keyed by data root: parallel tests use disjoint roots and can
/// never consume each other's hook. Consumed (taken) by the first
/// matching worker; 0 calls in normal builds.
#[cfg(any(test, feature = "fault-inject"))]
type CheckpointPauseHook = (std::path::PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static CHECKPOINT_PAUSE_HOOK: std::sync::Mutex<Option<CheckpointPauseHook>> =
    std::sync::Mutex::new(None);

/// Install the checkpoint pause hook for `root` (test /
/// fault-injection only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_checkpoint_pause_hook(root: std::path::PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *CHECKPOINT_PAUSE_HOOK
        .lock()
        .expect("checkpoint pause hook lock") = Some((root, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_checkpoint_pause_hook(root: &std::path::Path) {
    let hook = {
        let mut slot = CHECKPOINT_PAUSE_HOOK
            .lock()
            .expect("checkpoint pause hook lock");
        match slot.as_ref() {
            Some((r, _)) if r.as_path() == root => slot.take().map(|(_, h)| h),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// Whether sealing `date` could VACUUM live tombstones out of it
/// (shrinking its physical row count): a clustered disk partition,
/// not already carrying a sealed body (a seal round skips those),
/// with live tombstones the seal would filter. On replicated nodes
/// sealing happens ONLY through logged `SealPartition` records, and
/// every seal-logging path drains the pipeline (barrier) before
/// logging, so no pipelined reservation can span a vacuum; this
/// detector backs the post-seal checkpoint in
/// `apply_log_record_inner` (replaying pre-seal appends into the
/// vacuumed tree would be positional nonsense).
pub(crate) fn auto_seal_vacuum_risk(handle: &TableHandle, date: Date) -> bool {
    if handle.is_in_memory() {
        return false;
    }
    if handle.seal_column_for_date(date).is_none() {
        return false;
    }
    let snaps = handle.disk_snapshots_grouped(&[date]);
    let Some(Ok(snap)) = snaps.first() else {
        return false;
    };
    if !snap.deleted.as_ref().is_some_and(|d| d.deleted_count > 0) {
        return false;
    }
    !matches!(snap.partition.cluster_parted_index(), Ok(Some(_)))
}

/// Whether a background publish (seal / vacuum / compress / tier-move
/// finalize) for `(handle, date)` would materialize live DELETE or
/// UPDATE overlays into a rewritten body, so pre-publish appends must
/// already be certified (`synced_seq` past them) before the publish
/// lands (#476). Without that barrier a crash between the publish
/// flip and the publish's own post-checkpoint lets restart replay
/// re-land a pre-publish Append into the rewritten body, which
/// refuses boot at `verify_overlapping_prefix`. Scoped to partitions
/// carrying live overlays: an overlay-free publish rewrites bytes
/// idempotently, so plain publishes stay off the synchronous path.
pub(crate) fn overlay_publish_risk(handle: &TableHandle, date: Date) -> bool {
    if handle.is_in_memory() {
        return false;
    }
    let snaps = handle.disk_snapshots_grouped(&[date]);
    let Some(Ok(snap)) = snaps.first() else {
        return false;
    };
    snap.deleted.as_ref().is_some_and(|d| d.deleted_count > 0)
        || snap.updated.as_ref().is_some_and(|u| !u.patches.is_empty())
}

/// Every table name a record touches (including Batch entries).
fn record_table_names<'a>(kind: &'a RecordKind, out: &mut Vec<&'a str>) {
    match kind {
        RecordKind::CreateTable { name, .. }
        | RecordKind::DropTable { name }
        | RecordKind::Append { table: name, .. }
        | RecordKind::ClosePartition { table: name, .. }
        | RecordKind::SealPartition { table: name, .. }
        | RecordKind::AlterTable { table: name, .. }
        | RecordKind::RepairPartitions { table: name, .. }
        | RecordKind::DeleteCommit { table: name, .. }
        | RecordKind::DeleteBegin { table: name, .. }
        | RecordKind::DeleteCommitMarker { table: name, .. }
        | RecordKind::UpdateCommit { table: name, .. }
        | RecordKind::CompressPartition { table: name, .. }
        | RecordKind::VacuumPartition { table: name, .. }
        | RecordKind::TxBegin { table: name, .. }
        | RecordKind::TxCommit { table: name, .. }
        | RecordKind::DropMatView { name }
        | RecordKind::CreateView { name, .. }
        | RecordKind::SetTableConstraints { table: name, .. } => out.push(name),
        RecordKind::MatViewPublish { name, physical, .. } => {
            out.push(name);
            out.push(physical);
        }
        RecordKind::RenameMatView { old, new } => {
            out.push(old);
            out.push(new);
        }
        RecordKind::RenameTable {
            old_name, new_name, ..
        } => {
            out.push(old_name);
            out.push(new_name);
        }
        RecordKind::Batch { entries } => {
            for entry in entries {
                record_table_names(entry, out);
            }
        }
        RecordKind::TxDmlCommit(commit) => {
            for t in &commit.tables {
                out.push(&t.table);
            }
        }
        RecordKind::Noop
        | RecordKind::TermStart { .. }
        | RecordKind::SeqAlloc { .. }
        | RecordKind::SeqSetVal { .. }
        | RecordKind::TxChunk { .. }
        | RecordKind::TxAbort { .. }
        | RecordKind::DeleteChunk { .. }
        | RecordKind::DeleteAbort { .. }
        | RecordKind::DropView { .. }
        | RecordKind::CreateFunction { .. }
        | RecordKind::DropFunction { .. }
        | RecordKind::RoleCatalog { .. }
        | RecordKind::CreateIndex { .. }
        | RecordKind::DropIndex { .. } => {}
        RecordKind::RaftMembership { .. } => {}
    }
}

/// Names a CREATE / DROP / RENAME establishes or resets, with the table
/// id the name carries afterwards (`0` = name is now absent). Batch
/// entries are included so one statement's epochs are committed together.
fn schema_epoch_updates<'a>(kind: &'a RecordKind, out: &mut Vec<(&'a str, u64)>) {
    match kind {
        RecordKind::CreateTable { name, .. } => {
            out.push((name, crate::types::stable_table_id(name)));
        }
        RecordKind::DropTable { name } => out.push((name, 0)),
        RecordKind::RenameTable {
            table_id,
            old_name,
            new_name,
            ..
        } => {
            out.push((old_name, 0));
            out.push((new_name, *table_id));
        }
        RecordKind::Batch { entries } => {
            for entry in entries {
                schema_epoch_updates(entry, out);
            }
        }
        _ => {}
    }
}

impl crate::Engine {
    /// O(1) staleness check against durable on-disk state. A re-applied
    /// record belongs to a wiped generation iff any name it touches was
    /// reset by a *later* schema change this node has already applied.
    /// No WAL scanning: a fresh replica applying records in order can
    /// never see a later epoch, so it never skips a record.
    fn record_is_stale(&self, kind: &RecordKind, seq: u64) -> bool {
        let Some(state) = self.replication() else {
            return false;
        };
        let mut names = Vec::new();
        record_table_names(kind, &mut names);
        names
            .into_iter()
            .any(|name| state.name_epoch(name).is_some_and(|(s, _)| s > seq))
    }

    /// Commit the generations established by a schema record after its
    /// data change was applied: fsync first, then persist the epoch map
    /// atomically with `synced_seq` so a crash never leaves a durable
    /// marker without its data (a stale/lost marker only costs a
    /// harmless idempotent re-apply on the next restart).
    fn commit_schema_epochs(
        &self,
        state: &crate::repl::ReplState,
        kind: &RecordKind,
        seq: u64,
    ) -> Result<()> {
        let mut updates = Vec::new();
        schema_epoch_updates(kind, &mut updates);
        if updates.is_empty() {
            return Ok(());
        }
        if let Some(root) = self.root() {
            sync_filesystem(root)?;
        }
        if epoch_marker_fault_armed() {
            // Simulate a kill -9 in the window between the data fsync and
            // the marker landing: leave the durable epoch/applied state
            // behind (the next restart replays this schema change again).
            // Stay armed so the DROP/DELETE checkpoint cannot smuggle the
            // marker in; the test disarms it when it drops the engine.
            return Ok(());
        }
        for (name, id) in updates {
            state.set_name_epoch(name, seq, id);
        }
        state.persist_state()
    }

    /// Record the generation established by DDL that was applied directly
    /// (standalone path: no WAL record goes through `apply_log_record`).
    /// Without this, a node that later attaches a WAL and replays would
    /// have no durable epoch for the generation it already has on disk.
    /// Uses the current WAL tip as its seq (0 when there is no WAL), with
    /// `set_name_epoch`'s max semantics so it never moves a marker back.
    pub(crate) fn record_direct_schema_epochs(&self, kind: &RecordKind) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        let mut updates = Vec::new();
        schema_epoch_updates(kind, &mut updates);
        if updates.is_empty() {
            return Ok(());
        }
        let seq = state.wal().map_or(0, |w| w.last_seq());
        if let Some(root) = self.root() {
            sync_filesystem(root)?;
        }
        for (name, id) in updates {
            state.set_name_epoch(name, seq, id);
        }
        state.persist_state()
    }
}

/// Decide whether a record naming a table that is *absent* from the
/// catalog is an idempotent replay of a table this node created and
/// later dropped, or a genuine replication gap (the node never saw the
/// CREATE and has no snapshot to fall back on). The durable epoch map
/// answers this in O(1); stale generations are already skipped whole at
/// the apply entry point, so reaching this helper means the record is
/// live or a genuine gap. With no replication state at all (in-memory /
/// apply-driven engines) there is no stream, hence no possible gap.
pub(crate) fn table_lifecycle_known(
    engine: &crate::Engine,
    table: &str,
    table_id: u64,
    _before_seq: u64,
) -> bool {
    let Some(state) = engine.replication() else {
        return true; // no replication state: cannot be a replication gap
    };
    if state.name_epoch(table).is_some() {
        return true;
    }
    table_id != 0 && state.name_epoch_id_seen(table_id)
}

/// RAII completion ticket for one pipelined submission: completes the
/// in-flight count exactly once on drop unless already disarmed by an
/// explicit completion, so a panic (or any future early `?`) between
/// submission and completion can never strand `pipeline_in_flight`
/// and hang every later barrier.
struct PipelineTicketGuard {
    state: Arc<crate::repl::state::ReplState>,
    done: bool,
}

impl Drop for PipelineTicketGuard {
    fn drop(&mut self) {
        if !self.done {
            self.state.pipeline_complete();
        }
    }
}

/// Records scanned per batched WAL read in [`overlay_commit_after_seq`].
const OVERLAY_SCAN_CHUNK: u64 = 512;

/// True when `kind` is a commit (Batch-unwrapped) of one of `txids`
/// on `table`.
fn overlay_commits_txid(kind: &RecordKind, table: &str, txids: &[u64]) -> bool {
    match kind {
        RecordKind::TxDmlCommit(c) => {
            txids.contains(&c.txid) && c.tables.iter().any(|t| t.table == table)
        }
        RecordKind::DeleteCommit { txid, table: t, .. }
        | RecordKind::UpdateCommit { txid, table: t, .. }
        | RecordKind::TxCommit { txid, table: t, .. }
        | RecordKind::DeleteCommitMarker { txid, table: t, .. } => {
            t == table && txids.contains(txid)
        }
        RecordKind::Batch { entries } => entries
            .iter()
            .any(|e| overlay_commits_txid(e, table, txids)),
        _ => false,
    }
}

/// True when any record in `(record_seq, wal.last_seq()]` commits one
/// of `txids` on `table`. Batched successor to the per-record
/// `read_at` loop: each chunk is one span read
/// ([`crate::repl::log::Wal::read_range_raw`]) instead of an
/// open+seek+read per record, so the no-match worst case grows with
/// the bytes scanned, not with a syscall per record. Semantics are
/// the old loop's: a record that is missing, purged, or fails to
/// decode counts as no-match and the scan continues past it — a
/// chunk whose batched read fails (torn/bit-rotted frame, index
/// hole) falls back to per-record reads for that chunk only, and
/// purged seqs below the WAL floor are skipped exactly as `read_at`
/// reported them absent.
fn overlay_commit_after_seq(
    wal: &crate::repl::log::Wal,
    table: &str,
    txids: &[u64],
    record_seq: u64,
) -> bool {
    let last = wal.last_seq();
    if txids.is_empty() || last <= record_seq {
        return false;
    }
    let mut lo = (record_seq + 1).max(wal.first_seq());
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for frame in &frames {
                    if let Ok(Some(rec)) = crate::repl::log::decode_frame_bytes(frame) {
                        if overlay_commits_txid(&rec.kind, table, txids) {
                            return true;
                        }
                    }
                }
                // Short read (should not happen inside the retained
                // range): cover the tail per-record, as the old loop
                // would have.
                if covered <= hi {
                    for seq in covered..=hi {
                        if wal
                            .read_at(seq)
                            .ok()
                            .flatten()
                            .is_some_and(|r| overlay_commits_txid(&r.kind, table, txids))
                        {
                            return true;
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    if wal
                        .read_at(seq)
                        .ok()
                        .flatten()
                        .is_some_and(|r| overlay_commits_txid(&r.kind, table, txids))
                    {
                        return true;
                    }
                }
            }
        }
        lo = hi + 1;
    }
    false
}

/// Do any Batch-unwrapped entries of `kind` explain the layout
/// descriptor `live` for (`table`, `date`) in the WAL-after position?
/// Returns `(compress_explained, seal_explained)`:
///
/// - `compress_explained`: a later `CompressPartition` for the same
///   partition whose `expected_desc` is *exactly* `live` (epoch,
///   body_rows, parted_crc, body_crc and codec_crc all pinned by
///   that record, with its `plan_id` agreeing). This is the record
///   that published the live descriptor, so every field of `live`
///   is log-explained.
/// - `seal_explained`: a later `SealPartition` for the same
///   partition whose fenced `expected_epoch` is exactly
///   `live.epoch`. A seal record carries no descriptor, so the
///   caller must additionally pin the remaining fields against the
///   live generation itself (derived body/parted/rows, codec).
fn kind_explains_layout(
    kind: &RecordKind,
    table: &str,
    date: Date,
    live: &crate::partition::LayoutDesc,
    seq: u64,
    out: &mut (bool, bool, Option<u64>),
) {
    match kind {
        RecordKind::CompressPartition {
            table: t,
            date: d,
            expected_desc,
            plan_id,
            ..
        } if t == table
            && *d == date
            && expected_desc == live
            && *plan_id == expected_desc.codec_crc =>
        {
            out.0 = true;
            if out.2.is_none() {
                out.2 = Some(seq);
            }
        }
        RecordKind::SealPartition {
            table: t,
            date: d,
            expected_epoch: Some(epoch),
            ..
        } if t == table && *d == date && *epoch == live.epoch => {
            out.1 = true;
        }
        RecordKind::Batch { entries } => {
            for entry in entries {
                kind_explains_layout(entry, table, date, live, seq, out);
            }
        }
        _ => {}
    }
}

/// Scan WAL records in `(record_seq, wal.last_seq()]` for records
/// explaining `live` (see [`kind_explains_layout`]). Same batched /
/// per-record fallback semantics as [`overlay_commit_after_seq`]:
/// missing, purged or undecodable records count as no-explanation
/// and the scan continues past them. With no WAL (standalone /
/// apply-driven engines) nothing is explained — fail closed.
fn wal_layout_explains(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    live: &crate::partition::LayoutDesc,
    record_seq: u64,
) -> (bool, bool, Option<u64>) {
    let mut out = (false, false, None);
    let last = wal.last_seq();
    if last <= record_seq {
        return out;
    }
    let mut lo = (record_seq + 1).max(wal.first_seq());
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for (idx, frame) in frames.iter().enumerate() {
                    if let Ok(Some(rec)) = crate::repl::log::decode_frame_bytes(frame) {
                        kind_explains_layout(
                            &rec.kind,
                            table,
                            date,
                            live,
                            lo + idx as u64,
                            &mut out,
                        );
                    }
                }
                if covered <= hi {
                    for seq in covered..=hi {
                        if let Ok(Some(rec)) = wal.read_at(seq) {
                            kind_explains_layout(&rec.kind, table, date, live, seq, &mut out);
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    if let Ok(Some(rec)) = wal.read_at(seq) {
                        kind_explains_layout(&rec.kind, table, date, live, seq, &mut out);
                    }
                }
            }
        }
        if out.0 && out.1 {
            break;
        }
        lo = hi + 1;
    }
    out
}

/// Whether a later WAL record explains `live` as the successor
/// publish that already materialized UpdateCommit `txid` (#474):
/// a VacuumPartition fenced on exactly this txid over exactly the
/// expected layout (its post-state rows/parted match `live`, or
/// carry the 0/0 no-parted wildcard), a SealPartition fencing
/// exactly `live.epoch` at exactly `live.body_rows` target rows,
/// or a CompressPartition whose recorded source is the expected
/// layout and whose expected post-state is exactly `live`. All
/// arms additionally require the successor shape (epoch+1, same
/// rows, same parted offsets) at the call site. Batch entries are
/// unwrapped; missing/purged records count as no explanation.
fn wal_update_superseded(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    txid: u64,
    expected: &crate::partition::LayoutDesc,
    live: &crate::partition::LayoutDesc,
    record_seq: u64,
) -> bool {
    fn kind_supersedes(
        kind: &RecordKind,
        table: &str,
        date: Date,
        txid: u64,
        expected: &crate::partition::LayoutDesc,
        live: &crate::partition::LayoutDesc,
    ) -> bool {
        match kind {
            RecordKind::VacuumPartition {
                table: t,
                date: d,
                source_desc,
                updated_txid,
                post_body_rows,
                post_parted_crc,
                ..
            } => {
                t == table
                    && *d == date
                    && *updated_txid == Some(txid)
                    && source_desc == expected
                    && (*post_body_rows == 0 || live.body_rows == *post_body_rows)
                    && (*post_parted_crc == 0 || live.parted_crc == *post_parted_crc)
            }
            RecordKind::SealPartition {
                table: t,
                date: d,
                target_rows,
                expected_epoch,
            } => {
                t == table
                    && *d == date
                    && *expected_epoch == Some(live.epoch)
                    && *target_rows == Some(live.body_rows)
            }
            RecordKind::CompressPartition {
                table: t,
                date: d,
                expected_desc,
                ..
            } => {
                // The compress record's expected post-state pins
                // `live` exactly; an intervening close/seal bump
                // between the UPDATE and the COMPRESS means the
                // recorded source need not be the expected layout.
                t == table
                    && *d == date
                    && expected_desc == live
                    && expected_desc.body_rows == expected.body_rows
                    && expected_desc.parted_crc == expected.parted_crc
            }
            RecordKind::Batch { entries } => entries
                .iter()
                .any(|e| kind_supersedes(e, table, date, txid, expected, live)),
            _ => false,
        }
    }
    let last = wal.last_seq();
    if last <= record_seq {
        return false;
    }
    let mut lo = (record_seq + 1).max(wal.first_seq());
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for frame in &frames {
                    if let Ok(Some(rec)) = crate::repl::log::decode_frame_bytes(frame) {
                        if kind_supersedes(&rec.kind, table, date, txid, expected, live) {
                            return true;
                        }
                    }
                }
                if covered <= hi {
                    for seq in covered..=hi {
                        if let Ok(Some(rec)) = wal.read_at(seq) {
                            if kind_supersedes(&rec.kind, table, date, txid, expected, live) {
                                return true;
                            }
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    if let Ok(Some(rec)) = wal.read_at(seq) {
                        if kind_supersedes(&rec.kind, table, date, txid, expected, live) {
                            return true;
                        }
                    }
                }
            }
        }
        lo = hi + 1;
    }
    false
}

/// One patched cell's value against the live body slice. Any
/// shape mismatch fails closed (returns false).
fn update_cell_in_live_body(
    col: &ColumnSlice,
    pos: usize,
    values: &ColumnData,
    idx: usize,
    dict: &[String],
) -> bool {
    match (col, values) {
        (ColumnSlice::Bool(v), ColumnData::Bool(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Short(v), ColumnData::Short(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Int(v), ColumnData::Int(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Long(v), ColumnData::Long(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Real(v), ColumnData::Real(w)) => match (v.get(pos), w.get(idx)) {
            (Some(a), Some(b)) => a.is_nan() && b.is_nan() || a.to_bits() == b.to_bits(),
            _ => false,
        },
        (ColumnSlice::Float(v), ColumnData::Float(w)) => match (v.get(pos), w.get(idx)) {
            (Some(a), Some(b)) => a.is_nan() && b.is_nan() || a.to_bits() == b.to_bits(),
            _ => false,
        },
        (ColumnSlice::Timestamp(v), ColumnData::Timestamp(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Numeric8 { coeff, .. }, ColumnData::Numeric8(w)) => {
            coeff.get(pos) == w.get(idx)
        }
        (ColumnSlice::Numeric16 { coeff, .. }, ColumnData::Numeric16(w)) => {
            coeff.get(pos) == w.get(idx)
        }
        (ColumnSlice::Uuid(v), ColumnData::Uuid(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Symbol(v), ColumnData::Symbol(w)) => v.get(pos) == w.get(idx),
        (ColumnSlice::Symbol(v), ColumnData::SymbolStr(w)) => match (v.get(pos), w.get(idx)) {
            (Some(&id), Some(Some(s))) => {
                id != SYMBOL_NULL && dict.get(id as usize).is_some_and(|d| d == s)
            }
            (Some(&id), Some(None)) => id == SYMBOL_NULL,
            _ => false,
        },
        (ColumnSlice::TextVar { offsets, blob, .. }, ColumnData::SymbolStr(w)) => {
            let (Some(&lo), Some(&hi)) = (offsets.get(pos), offsets.get(pos + 1)) else {
                return false;
            };
            let Some(span) = blob.get(lo as usize..hi as usize) else {
                return false;
            };
            matches!(
                (crate::types::text_var_decode_at(span, blob), w.get(idx)),
                (Ok(live), Some(want)) if live.as_ref() == want.as_ref()
            )
        }
        (ColumnSlice::NumericVar { offsets, blob }, ColumnData::NumericVar(w)) => {
            let (Some(&lo), Some(&hi)) = (offsets.get(pos), offsets.get(pos + 1)) else {
                return false;
            };
            let Some(span) = blob.get(lo as usize..hi as usize) else {
                return false;
            };
            match w.get(idx) {
                Some(None) => span.is_empty(),
                Some(Some(want)) => {
                    !span.is_empty()
                        && crate::decimal::Decimal::from_var_blob(span).is_ok_and(|d| &d == want)
                }
                None => false,
            }
        }
        _ => false,
    }
}

/// Whether every patch value of `part` is already present in the
/// live body at its recorded position (#474 content pin: the
/// descriptor pins alone cannot tie a successor generation's
/// bytes to this update). Fail closed on any unreadable shape.
fn update_patches_in_live_body(
    handle: &TableHandle,
    part: &UpdatePartitionCommit,
    part_root: &std::path::Path,
) -> bool {
    let Ok(snap) = handle.disk_snapshot_physical(part.date) else {
        return false;
    };
    // A live overlay pointer would make column reads serve the
    // overlay funnel, not the successor body — never proof.
    if snap.updated.is_some() {
        return false;
    }
    let dict = crate::partition::dictionary_strings(part_root);
    for patch in &part.patches {
        let Ok(col) = snap.partition.column(&patch.column) else {
            return false;
        };
        if patch.values.len() != patch.positions.len() {
            return false;
        }
        for (idx, &pos) in patch.positions.iter().enumerate() {
            if !update_cell_in_live_body(&col, pos as usize, &patch.values, idx, &dict) {
                return false;
            }
        }
    }
    true
}

/// Whether replaying UpdateCommit `part` against successor layout
/// `live` is a justified no-op (#474): the live layout is exactly
/// one epoch past the expected one with rows/parted unchanged
/// (positions still name the same physical rows), no live
/// `.updated` pointer still names this txid (a surviving pointer
/// means the overlay was never baked), a later WAL record
/// explains the successor publish for this txid, and every
/// patched value is provably already in the live body.
fn update_commit_superseded_by_publish(
    engine: &crate::Engine,
    handle: &TableHandle,
    table: &str,
    txid: u64,
    part: &UpdatePartitionCommit,
    live: &crate::partition::LayoutDesc,
    part_root: &std::path::Path,
    record_seq: u64,
) -> bool {
    // `body_rows`/`parted_crc` are 0 on both sides for a layout
    // with no sealed-body descriptor (an unsealed partition), so
    // the snapshot bound is enforced by the content proof's
    // position checks, not by comparing it to `body_rows`. The
    // epoch must be a strict successor (a close+compress chain
    // bumps it twice); the WAL arm pins the exact publish.
    if live.epoch <= part.layout.epoch
        || live.body_rows != part.layout.body_rows
        || live.parted_crc != part.layout.parted_crc
    {
        return false;
    }
    match crate::partition::UpdatedPointer::read_from(part_root) {
        Ok(None) => {}
        Ok(Some(p)) if p.txid != txid => {}
        _ => return false,
    }
    let Some(state) = engine.replication() else {
        return false;
    };
    let Some(wal) = state.wal() else {
        return false;
    };
    if !wal_update_superseded(
        wal.as_ref(),
        table,
        part.date,
        txid,
        &part.layout,
        live,
        record_seq,
    ) {
        return false;
    }
    update_patches_in_live_body(handle, part, part_root)
}

/// Serialise one appended value to its on-disk fixed-width bytes
/// (the same bytes the column file holds). `None` for the variable
/// numeric tier and for a symbol string missing from the dictionary.
fn serialize_append_value(
    col: &ColumnData,
    row: usize,
    dict_index: &HashMap<String, u32>,
) -> Option<Vec<u8>> {
    match col {
        ColumnData::Bool(v) => Some(vec![*v.get(row)?]),
        ColumnData::Short(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Int(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Long(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Real(v) => Some(v.get(row)?.to_bits().to_le_bytes().to_vec()),
        ColumnData::Float(v) => Some(v.get(row)?.to_bits().to_le_bytes().to_vec()),
        ColumnData::Symbol(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::SymbolStr(v) => {
            let id = match v.get(row)? {
                Some(s) => *dict_index.get(s)?,
                None => SYMBOL_NULL,
            };
            Some(id.to_le_bytes().to_vec())
        }
        ColumnData::Timestamp(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Numeric8(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Numeric16(v) => Some(v.get(row)?.to_le_bytes().to_vec()),
        ColumnData::Uuid(v) => Some(v.get(row)?.as_bytes().to_vec()),
        ColumnData::NumericVar(_) => None,
    }
}

/// One partition body row's log identity: its timestamp and symbol
/// values, converted to comparable form (symbol dictionary id in
/// the live generation vs string in an append record).
type BodyRowKey = (i64, Option<String>);

/// One append record's serialised columns (schema at append time),
/// retained only when at least one of its rows matches a body key.
struct AppendSegRecord {
    schema: Vec<crate::types::ColumnDef>,
    cols: Vec<Vec<u8>>,
}

/// State for the whole-WAL scan behind [`wal_seal_body_pin`].
struct SealBodyScan {
    table: String,
    date: Date,
    cur_schema: Vec<crate::types::ColumnDef>,
    history: Vec<(u64, Vec<crate::types::ColumnDef>)>,
    seals: Vec<(u64, u64)>,
    tx_tables: HashMap<u64, String>,
    dict: Vec<String>,
    dict_index: HashMap<String, u32>,
    ts_id: u32,
    sym_id: u32,
    keys: HashSet<BodyRowKey>,
    /// Per body key, append rows `(record, row)` in WAL order.
    /// Body positions with the same key consume this queue in
    /// order: the seal permutation is `(sym, ts, old_pos)`, so
    /// same-key rows keep their append (physical) order in the
    /// sealed body. A deleted row ahead of a survivor with the
    /// same key misassigns and the CRC mismatches — fail closed.
    queues: HashMap<BodyRowKey, Vec<(usize, usize)>>,
    records: Vec<AppendSegRecord>,
    bad: bool,
}

impl SealBodyScan {
    fn rows(&mut self, columns: &[ColumnData], schema_at: &[crate::types::ColumnDef]) {
        if schema_at.is_empty() || columns.len() != schema_at.len() {
            self.bad = true;
            return;
        }
        let nrows = columns.first().map_or(0, ColumnData::len);
        if columns.iter().any(|c| c.len() != nrows) {
            self.bad = true;
            return;
        }
        let Some(pos_ts) = schema_at.iter().position(|d| d.id == self.ts_id) else {
            return;
        };
        let Some(pos_sym) = schema_at.iter().position(|d| d.id == self.sym_id) else {
            return;
        };
        let mut matched: Vec<(usize, BodyRowKey)> = Vec::new();
        for row in 0..nrows {
            let ts = match &columns[pos_ts] {
                ColumnData::Timestamp(v) => match v.get(row) {
                    Some(v) => *v,
                    None => continue,
                },
                _ => continue,
            };
            let sym: Option<String> = match &columns[pos_sym] {
                ColumnData::SymbolStr(v) => match v.get(row) {
                    Some(s) => s.clone(),
                    None => continue,
                },
                ColumnData::Symbol(v) => match v.get(row) {
                    Some(&id) if id == SYMBOL_NULL => None,
                    Some(&id) => match self.dict.get(id as usize) {
                        Some(s) => Some(s.clone()),
                        None => {
                            self.bad = true;
                            continue;
                        }
                    },
                    None => continue,
                },
                _ => continue,
            };
            let key = (ts, sym);
            if self.keys.contains(&key) {
                matched.push((row, key));
            }
        }
        if matched.is_empty() {
            return;
        }
        let mut cols: Vec<Vec<u8>> = Vec::with_capacity(columns.len());
        for col in columns {
            let mut buf = Vec::with_capacity(col.len().saturating_mul(col.width()));
            for row in 0..col.len() {
                match serialize_append_value(col, row, &self.dict_index) {
                    Some(bytes) => buf.extend_from_slice(&bytes),
                    None => {
                        self.bad = true;
                        return;
                    }
                }
            }
            cols.push(buf);
        }
        let rec_idx = self.records.len();
        self.records.push(AppendSegRecord {
            schema: schema_at.to_vec(),
            cols,
        });
        for (row, key) in matched {
            self.queues.entry(key).or_default().push((rec_idx, row));
        }
    }

    fn process(&mut self, kind: &RecordKind, seq: u64) {
        match kind {
            RecordKind::CreateTable { name, schema, .. } if name == &self.table => {
                self.cur_schema = schema.clone();
                self.history.push((seq, schema.clone()));
            }
            RecordKind::AlterTable {
                table,
                final_schema,
                ..
            } if table == &self.table => {
                self.cur_schema = final_schema.clone();
                self.history.push((seq, final_schema.clone()));
            }
            RecordKind::SealPartition {
                table,
                date,
                expected_epoch: Some(epoch),
                ..
            } if table == &self.table && *date == self.date => {
                self.seals.push((seq, *epoch));
            }
            RecordKind::VacuumPartition {
                table,
                date,
                source_desc,
                ..
            } if table == &self.table && *date == self.date => {
                // #404 F1: a vacuum publishes epoch+1 over its source.
                self.seals.push((seq, source_desc.epoch.saturating_add(1)));
            }
            RecordKind::Append {
                table,
                date,
                columns,
                ..
            } if table == &self.table && *date == self.date => {
                let schema_at = self.cur_schema.clone();
                self.rows(columns, &schema_at);
            }
            RecordKind::TxBegin { txid, table, .. } => {
                self.tx_tables.insert(*txid, table.clone());
            }
            RecordKind::TxChunk {
                txid, partitions, ..
            } => match self.tx_tables.get(txid) {
                Some(t) if t == &self.table => {
                    for part in partitions {
                        if part.date == self.date {
                            let schema_at = self.cur_schema.clone();
                            self.rows(&part.columns, &schema_at);
                        }
                    }
                }
                Some(_) => {}
                None => {
                    self.bad = true;
                }
            },
            RecordKind::TxDmlCommit(commit) => {
                for tc in &commit.tables {
                    if tc.table != self.table {
                        continue;
                    }
                    for ins in &tc.inserts {
                        if ins.date == self.date {
                            let schema_at = self.cur_schema.clone();
                            self.rows(&ins.columns, &schema_at);
                        }
                    }
                }
            }
            RecordKind::Batch { entries } => {
                for entry in entries {
                    self.process(entry, seq);
                }
            }
            _ => {}
        }
    }
}

/// Unique scratch directory for the seal-body pin's decode/hybrid
/// assembly (removed before return; never inside a data dir).
fn contentpin_tmpdir() -> std::path::PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "esuyo-cpin-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

/// Byte-identity pin for a CompressPartition supersession accepted
/// only because a later CompressPartition record names the live
/// descriptor (`compress_explained`). Returns `Some(true)` only
/// when the recorded seal `body_crc` of the live descriptor is
/// recomputed exactly from the bytes on disk plus the WAL:
///
/// - columns that survive to the current schema with the same type
///   come from the live generation itself (decoded when encoded),
///   so a foreign generation's bytes change the CRC;
/// - columns dropped or retyped since that seal come from the WAL
///   append records, matched to body positions by the (timestamp,
///   symbol) values the live generation itself carries, so the
///   seal CRC is recomputed over the exact sealed body the log
///   describes (an ambiguous or missing match proves nothing);
/// - the seal whose CRC this is is the latest Seal/Vacuum record
///   published before the explaining CompressPartition record.
///
/// Any uncertainty (purged WAL prefix, variable-tier dropped
/// column, transactional shape we do not reconstruct, duplicate
/// body keys with disagreeing appends) returns `None`: the caller
/// refuses. Cost, only on this supersession path: one whole-WAL
/// scan, one decode of the live generation, and one assembly of
/// the sealed body — all linear in the WAL / partition size, with
/// no per-partition re-scan of other partitions' appends beyond
/// rows whose key matches this partition's body.
fn wal_seal_body_pin(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    part_root: &std::path::Path,
    storage: &std::path::Path,
    schema: &[crate::types::ColumnDef],
    live: &crate::partition::LayoutDesc,
    explaining_seq: u64,
    compressed: bool,
) -> Option<bool> {
    if live.body_rows == 0 {
        return Some(true);
    }
    let cluster_col = crate::attributes::read_cluster(part_root)?;
    let sym_id = schema.iter().find(|d| d.name == cluster_col)?.id;
    let ts_id = schema.iter().find(|d| d.ty == ColumnType::Timestamp)?.id;
    let ts_name = schema
        .iter()
        .find(|d| d.id == ts_id)
        .map(|d| d.name.clone())?;
    let sym_name = schema
        .iter()
        .find(|d| d.id == sym_id)
        .map(|d| d.name.clone())?;
    let dict = crate::partition::dictionary_strings(part_root);
    let dict_index: HashMap<String, u32> = dict
        .iter()
        .enumerate()
        .map(|(i, s)| (s.clone(), i as u32))
        .collect();

    // Decoded live body (owned mirror for encoded generations).
    let mirror = contentpin_tmpdir();
    let decoded: std::path::PathBuf = if compressed {
        crate::compression::materialize_decoded_generation(storage, part_root, schema, &mirror)
            .ok()?;
        mirror.clone()
    } else {
        storage.to_path_buf()
    };
    let pin = wal_seal_body_pin_inner(
        wal,
        table,
        date,
        part_root,
        schema,
        live,
        explaining_seq,
        &decoded,
        &ts_name,
        &sym_name,
        ts_id,
        sym_id,
        dict,
        dict_index,
    );
    if compressed {
        let _ = std::fs::remove_dir_all(&mirror);
    }
    pin
}

fn wal_seal_body_pin_inner(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    part_root: &std::path::Path,
    schema: &[crate::types::ColumnDef],
    live: &crate::partition::LayoutDesc,
    explaining_seq: u64,
    decoded: &std::path::Path,
    ts_name: &str,
    sym_name: &str,
    ts_id: u32,
    sym_id: u32,
    dict: Vec<String>,
    dict_index: HashMap<String, u32>,
) -> Option<bool> {
    let body_rows = live.body_rows as usize;
    let read_fixed = |name: &str, width: usize| -> Option<Vec<u8>> {
        let bytes = std::fs::read(decoded.join(name)).ok()?;
        if bytes.len() < body_rows.saturating_mul(width) {
            return None;
        }
        Some(bytes[..body_rows.saturating_mul(width)].to_vec())
    };
    let ts_bytes = read_fixed(ts_name, 8)?;
    let sym_bytes = read_fixed(sym_name, 4)?;
    let mut positions: Vec<BodyRowKey> = Vec::with_capacity(body_rows);
    let mut keys: HashSet<BodyRowKey> = HashSet::with_capacity(body_rows);
    for row in 0..body_rows {
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&ts_bytes[row * 8..row * 8 + 8]);
        let ts = i64::from_le_bytes(raw);
        let mut raw4 = [0u8; 4];
        raw4.copy_from_slice(&sym_bytes[row * 4..row * 4 + 4]);
        let id = u32::from_le_bytes(raw4);
        let sym = if id == SYMBOL_NULL {
            None
        } else {
            Some(dict.get(id as usize)?.clone())
        };
        positions.push((ts, sym.clone()));
        keys.insert((ts, sym));
    }

    let mut scan = SealBodyScan {
        table: table.to_string(),
        date,
        cur_schema: Vec::new(),
        history: Vec::new(),
        seals: Vec::new(),
        tx_tables: HashMap::new(),
        dict,
        dict_index,
        ts_id,
        sym_id,
        keys,
        queues: HashMap::new(),
        records: Vec::new(),
        bad: false,
    };
    let last = wal.last_seq();
    if last == 0 {
        return None;
    }
    let mut lo = wal.first_seq().max(1);
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for (idx, frame) in frames.iter().enumerate() {
                    if let Ok(Some(rec)) = crate::repl::log::decode_frame_bytes(frame) {
                        scan.process(&rec.kind, lo + idx as u64);
                    }
                }
                if covered <= hi {
                    for seq in covered..=hi {
                        if let Ok(Some(rec)) = wal.read_at(seq) {
                            scan.process(&rec.kind, seq);
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    if let Ok(Some(rec)) = wal.read_at(seq) {
                        scan.process(&rec.kind, seq);
                    }
                }
            }
        }
        lo = hi + 1;
    }
    if scan.bad || scan.history.is_empty() {
        return None;
    }
    // Candidate seal schemas, latest first: the schema in force at
    // the latest Seal/Vacuum record published before the explaining
    // compress (the normal path). If the WAL carries no such record
    // (a close-seal shape), fall back to every schema in force
    // before the explaining compress: only the schema the recorded
    // seal CRC was actually computed over can reproduce it, so a
    // wrong candidate mismatches rather than falsely proving.
    // Candidates are (history index, schema) pairs, latest first.
    // The index matters for the continuity check below: column ids
    // are REUSED after a DROP (ADD takes the just-freed id), so an
    // id found in the final schema is the same column only if it
    // was present in every schema version since the seal.
    let mut candidates: Vec<(usize, Vec<crate::types::ColumnDef>)> = Vec::new();
    if let Some((seal_seq, _)) = scan
        .seals
        .iter()
        .filter(|(s, e)| *s < explaining_seq && *e < live.epoch)
        .max_by_key(|(s, _)| *s)
    {
        if let Some(pos) = scan.history.iter().rposition(|(s, _)| *s <= *seal_seq) {
            candidates.push((pos, scan.history[pos].1.clone()));
        }
    }
    if candidates.is_empty() {
        for (pos, (s, sch)) in scan.history.iter().enumerate().rev() {
            if *s < explaining_seq {
                candidates.push((pos, sch.clone()));
            }
        }
    }
    if candidates.is_empty() {
        return None;
    }

    // Assemble the sealed body over one candidate schema and CRC
    // it: surviving columns from the live decoded generation,
    // dropped/retyped columns from the agreed WAL append values.
    let assemble_crc = |hist_idx: usize, seal_schema: &[crate::types::ColumnDef]| -> Option<u32> {
        let hybrid = contentpin_tmpdir();
        let assembled = (|| -> Option<u32> {
            std::fs::create_dir_all(&hybrid).ok()?;
            // Append-row assignment per body position, computed on
            // first use: positions consume their key's append queue
            // in WAL/physical order (seal order is (sym, ts, old_pos)).
            let mut assignment: Option<Vec<(usize, usize)>> = None;
            for def in seal_schema {
                let fin = schema.iter().find(|d| d.id == def.id);
                // Continuity: the id must be present in every schema
                // version from the candidate seal schema onward (a
                // DROP+ADD cycle reuses the id for a new column, whose
                // bytes are NOT the sealed column's bytes).
                let continuous = scan.history[hist_idx..]
                    .iter()
                    .all(|(_, sch)| sch.iter().any(|d| d.id == def.id));
                let surviving = continuous
                    && fin.is_some_and(|f| {
                        f.ty == def.ty
                            && f.is_var_blob_storage() == def.is_var_blob_storage()
                            && (def.is_var_blob_storage() || f.width() == def.width())
                    });
                if surviving {
                    let fin = fin.expect("surviving column");
                    if def.is_var_blob_storage() {
                        std::fs::copy(decoded.join(&fin.name), hybrid.join(&def.name)).ok()?;
                        let blob = crate::types::var_blob_file_name(&fin.name);
                        let blob_dst = crate::types::var_blob_file_name(&def.name);
                        let src_blob = decoded.join(&blob);
                        if src_blob.exists() {
                            std::fs::copy(&src_blob, hybrid.join(&blob_dst)).ok()?;
                        }
                    } else {
                        std::fs::copy(decoded.join(&fin.name), hybrid.join(&def.name)).ok()?;
                    }
                } else {
                    if def.is_var_blob_storage() {
                        return None;
                    }
                    if assignment.is_none() {
                        let mut cursors: HashMap<&BodyRowKey, usize> = HashMap::new();
                        let mut a = Vec::with_capacity(body_rows);
                        for key in &positions {
                            let q = scan.queues.get(key)?;
                            let cur = cursors.entry(key).or_insert(0);
                            let entry = *q.get(*cur)?;
                            *cur += 1;
                            a.push(entry);
                        }
                        assignment = Some(a);
                    }
                    let assignment = assignment.as_ref().expect("assignment computed");
                    let mut buf = Vec::with_capacity(body_rows.saturating_mul(def.width()));
                    for &(rec_idx, row) in assignment.iter() {
                        let seg = &scan.records[rec_idx];
                        let colpos = seg.schema.iter().position(|d| d.id == def.id)?;
                        if seg.schema[colpos].width() != def.width() {
                            return None;
                        }
                        let segbytes = &seg.cols[colpos];
                        let lo = row.saturating_mul(def.width());
                        let hi = lo.saturating_add(def.width());
                        buf.extend_from_slice(segbytes.get(lo..hi)?);
                    }
                    std::fs::write(hybrid.join(&def.name), buf).ok()?;
                }
            }
            crate::partition::body_content_crc(&hybrid, seal_schema, live.body_rows).ok()
        })();
        let _ = std::fs::remove_dir_all(&hybrid);
        assembled
    };
    let _ = part_root;
    let mut computed_any = false;
    for (hist_idx, cand) in &candidates {
        if let Some(crc) = assemble_crc(*hist_idx, cand) {
            if crc == live.body_crc {
                return Some(true);
            }
            computed_any = true;
        }
    }
    if computed_any {
        Some(false)
    } else {
        None
    }
}

impl crate::Engine {
    /// Partitions a record could VACUUM (seal away tombstoned rows).
    /// Replaying appends that precede such a seal into the already-
    /// vacuumed tree is not positional any more — the rows are gone —
    /// so the seal's apply must checkpoint `applied_seq` past those
    /// appends (see `apply_log_record_inner`). Unsealed, tombstoned,
    /// clustered disk partitions are the only ones a seal can shrink.
    fn vacuum_watch(&self, kind: &RecordKind) -> Vec<(Arc<TableHandle>, Date)> {
        let mut out: Vec<(Arc<TableHandle>, Date)> = Vec::new();
        let mut watch = |table: &str, date: Date| {
            if let Ok(handle) = self.lookup_table(table) {
                if auto_seal_vacuum_risk(&handle, date) {
                    out.push((handle, date));
                }
            }
        };
        // Only logged seal records need this: pipelined appends
        // apply in WAL order and never seal by themselves (logged
        // sealing), and every seal-logging path drains the pipeline
        // (barrier) before logging, so no reservation spans a
        // vacuum. Probing on every append would stat column files
        // on the hot path.
        match kind {
            RecordKind::SealPartition { table, date, .. }
            | RecordKind::ClosePartition { table, date } => watch(table, *date),
            _ => {}
        }
        out
    }

    /// Whether this record's background publish would materialize
    /// live overlays into a rewritten body and therefore needs the
    /// synchronous certification barrier at apply (#476): the
    /// checkpoint below certifies every record below this one
    /// (`synced_seq`/`seal_synced_seq` capped just under the pending
    /// publish seq), so a crash after the publish flips but before
    /// its own post-publish checkpoint still cannot replay
    /// pre-publish appends into the rewritten body. Computed
    /// pre-apply from the record's own fenced overlay identities
    /// (vacuum), the live overlay snapshot (seal/close), or the
    /// layout delta (compress — a genuine publish always rewrites
    /// the body encoding). Overlay-free publishes stay deferred:
    /// DELETE/UPDATE latency (#382) is unaffected.
    fn publish_barrier(&self, kind: &RecordKind) -> bool {
        match kind {
            RecordKind::VacuumPartition {
                deleted_count,
                updated_txid,
                ..
            } => *deleted_count > 0 || updated_txid.is_some(),
            RecordKind::CompressPartition {
                source_desc,
                expected_desc,
                ..
            } => source_desc != expected_desc,
            RecordKind::SealPartition { table, date, .. }
            | RecordKind::ClosePartition { table, date } => self
                .lookup_table(table)
                .is_ok_and(|h| overlay_publish_risk(&h, *date)),
            RecordKind::Batch { entries } => entries.iter().any(|e| self.publish_barrier(e)),
            _ => false,
        }
    }

    /// Apply one WAL record (acquires the engine repl write lock and the
    /// snapshot gate), then advance `applied_seq`.
    pub fn apply_log_record(&self, record: &LogRecord) -> Result<()> {
        let _lock = self.repl_write_lock().lock();
        self.apply_log_record_locked(record)
    }

    pub(crate) fn apply_log_record_locked(&self, record: &LogRecord) -> Result<()> {
        self.apply_log_record_inner(record, false)
    }

    /// Replay variant of [`Self::apply_log_record_locked`] for records
    /// read out of this node's own WAL slot by `replay_wal`: the
    /// ghost-record identity check (re-read the slot and compare
    /// payloads) is vacuous for them by construction, and skipping
    /// it avoids two payload encodes plus a per-record WAL re-read
    /// on the startup path.
    pub(crate) fn apply_log_record_locked_from_wal(&self, record: &LogRecord) -> Result<()> {
        self.apply_log_record_inner_impl(record, false, true)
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
        self.apply_log_record_inner_impl(record, leader_write, false)
    }

    fn apply_log_record_inner_impl(
        &self,
        record: &LogRecord,
        leader_write: bool,
        from_wal_slot: bool,
    ) -> Result<()> {
        let state = self.replication();
        // Replay verify cache: a non-append-only record can rewrite
        // live partition files (seal/vacuum/delete/commit merges,
        // schema changes), so drop every cached snapshot before it
        // applies. Append-only records invalidate per-partition at
        // their landing points in `apply_append`.
        if from_wal_slot && replay_verify_enabled() && !replay_append_only(&record.kind) {
            replay_verify_clear_all();
        }
        // Write ban (failed COPY commit rollback): refuse further
        // log writes until restart rather than diverge physical
        // state further. Bookkeeping-only records still apply.
        if self.writes_banned()
            && !matches!(
                &record.kind,
                RecordKind::Noop
                    | RecordKind::TermStart { .. }
                    | RecordKind::TxAbort { .. }
                    | RecordKind::DeleteAbort { .. }
            )
        {
            return Err(self.write_ban_error());
        }
        // Snapshot gate: `create_snapshot` holds it WRITE through
        // both capture and copy phases, so non-append applies queue
        // behind a snapshot copy instead of unlinking/renaming live
        // files mid-copy (DROP TABLE deletes partition dirs before
        // unregistering; RENAME renames dirs before the catalog
        // swap). Append-class records are exempt: they only extend
        // live column files past the snapshot's captured limits
        // (Append), land in invisible staging (TxChunk seg files,
        // mem in-place staging), or stage tombstones in memory
        // (DeleteBegin/Chunk/Abort) — the copy reads at most the
        // captured prefix/bytes, and phase-1 capture consistency
        // never relied on this gate for them (the barrier + repl
        // write lock, taken by every apply path, already exclude
        // all applies during capture). INSERTs therefore keep
        // flowing while a snapshot copy runs; only destructive
        // applies wait for it.
        let _gate = state.as_ref().and_then(|s| {
            fn append_only(kind: &RecordKind) -> bool {
                match kind {
                    RecordKind::Append { .. }
                    | RecordKind::TxChunk { .. }
                    | RecordKind::SeqAlloc { .. }
                    | RecordKind::DeleteBegin { .. }
                    | RecordKind::DeleteChunk { .. }
                    | RecordKind::DeleteAbort { .. }
                    | RecordKind::Noop => true,
                    RecordKind::Batch { entries } => entries.iter().all(append_only),
                    _ => false,
                }
            }
            if append_only(&record.kind) {
                None
            } else {
                Some(s.snapshot_gate_read())
            }
        });
        // Watch partitions this record might vacuum: a filtering seal
        // removes rows, so replay of earlier appends into the sealed
        // tree would false-diverge. Checkpoint after apply if one did.
        let vacuum_watch = self.vacuum_watch(&record.kind);
        // Pre-apply publish-risk snapshot for the certification
        // barrier below (#476, see `publish_barrier`).
        let publish_barrier = self.publish_barrier(&record.kind);
        // Background-seal determinism barrier. A `SealPartition`
        // record at an earlier log position only SCHEDULED a build on
        // this node; the publish (generation flip, and tombstone
        // vacuum when live) lands asynchronously. `start_row`s in the
        // log are canonical WAL coordinates: the physical count a
        // record addresses is the count AFTER every prior seal at its
        // log position (the synchronous-seal semantics). Two cases:
        //
        // * INSERT-path records wait only for a pending VACUUMING seal
        //   of the exact `(table, date)` partitions they touch. A
        //   non-vacuum seal leaves the physical count unchanged (it
        //   only permutes the body), so an Append may land before the
        //   publish (merged as tail) or after it (appended as tail)
        //   with identical bytes — and a rollover burst into the new
        //   day never waits on the old day's build at all. A vacuuming
        //   seal shrinks the count, so same-partition appends must
        //   apply after it publishes — exactly what the leader's
        //   reservation side waits for too (see `exec.rs`
        //   `wait_pending_vacuum` at the reserve sites), so no publish
        //   ever falls between a reservation and its apply.
        // * Every other record (DELETE, transactions, schema changes,
        //   seal records themselves) waits for all in-flight seals to
        //   settle: their positions/layouts are computed against the
        //   settled post-seal generation.
        //
        // Both waits settle fully (no timeout escape): proceeding on
        // a timeout would apply positions against the wrong layout.
        // The else branch takes the one-shot snapshot form (#366,
        // the replicated form of #348): apply is serial and, on a
        // follower, seal/vacuum jobs are scheduled only by applying
        // earlier log records, so the in-flight set at wait time is
        // exactly the jobs earlier log positions created — waiting
        // for that set in full preserves the log-order barrier
        // deterministically on every node. Jobs scheduled later
        // belong to later log positions and settle before those
        // records apply; they cannot publish "between" this record
        // and its successor on one node only. (`wait_all_settled`'s
        // re-gather loop could instead be extended indefinitely by a
        // continuous stream of later seal publications, freezing the
        // apply thread behind a stream that, by log order, has not
        // been reached yet.)
        // Append apply never seals by itself on a replicated node:
        // sealing happens only by applying logged SealPartition /
        // ClosePartition records, and every seal-logging path drains
        // the pipeline (barrier) before logging (see `vacuum_watch`).
        if let Some(root) = self.root() {
            let mut targets: Vec<(String, Date)> = Vec::new();
            if collect_insert_targets(&record.kind, &mut targets) {
                crate::bg_seal::wait_pending_vacuum(root, &targets);
                crate::bg_vacuum::wait_pending_vacuum(root, &targets);
                // #447: same-partition appends also wait a pending
                // compress publish (its revalidation discards builds
                // whose rows moved, and the record's codec fence
                // names the pre-append source). Other partitions'
                // appends never wait here.
                crate::bg_compress::wait_pending_compress(root, &targets);
            } else if collect_txdml_targets(&record.kind, &mut targets) {
                // Targeted settle (txdml3 deadlock fix): a manual-mode
                // leader applies inline on the commit thread, which
                // must not hold the table commit guard across this
                // apply (a bg publish needs it) — the commit paths
                // settle these partitions before taking commit guards
                // and drop them before logging, so this wait on the
                // apply thread can always complete. Followers/Raft
                // apply on other threads and never held the guard.
                targets.sort();
                targets.dedup();
                crate::bg_seal::wait_partitions_settled(root, &targets);
                crate::bg_vacuum::wait_partitions_settled(root, &targets);
                crate::bg_compress::wait_partitions_settled(root, &targets);
            } else {
                crate::bg_seal::wait_inflight_settled(root);
                crate::bg_vacuum::wait_inflight_settled(root);
                crate::bg_compress::wait_inflight_settled(root);
            }
        }
        // One statement, one log record: entries apply in order
        // under the caller's write lock, collecting publish targets
        // WITHOUT publishing (§3.6): physical rows land per entry,
        // but the visible watermarks advance only after the whole
        // record applied, so a concurrent reader (which does not
        // take the repl write lock) sees either the pre-statement
        // row counts or the whole statement — never a prefix. On
        // apply failure the targets are dropped with the error:
        // physical partials stay invisible and a replay/rollback
        // reconciles them positionally.
        let mut publishes: Vec<PublishTarget> = Vec::new();
        let floor = state.as_ref().map_or(0, |s| s.replay_floor());
        // Positional/tx records at/below the persisted-applied
        // startup floor also enter per-entry filtering (their
        // `is_on_disk` floor), even when certification lag leaves
        // them above the data floor.
        let applied_floor = state.as_ref().map_or(0, |s| s.applied_replay_floor());
        // A re-apply of a record whose table name was reset by a later
        // schema change on this node belongs to a wiped generation. The
        // durable epoch map answers this in O(1), with no WAL scanning:
        // a fresh replica applying in order never sees a later epoch,
        // so it never skips a record. Skip the whole record — applying
        // only part of a wiped generation produces positional gaps.
        let stale_replay = state
            .as_ref()
            .is_some_and(|s| record.seq <= s.applied_seq())
            && self.record_is_stale(&record.kind, record.seq);
        // Ghost record from a truncated tail: `seq` is already
        // applied, yet the WAL slot at `seq` now holds a DIFFERENT
        // record (a promote truncated the unapplied tail this
        // record came from and reused the seq for TermStart, or a
        // snapshot reset rewrote the prefix). Applying it would
        // land rows/effects no log record contains — visible
        // divergence that a restart then silently replays
        // differently. The manual follower now holds the repl
        // lock across append_at+apply so promote cannot interleave
        // there; this identity guard is the defence in depth for
        // every other caller/order (Raft apply, replay helpers).
        // Genuine replays read the record from the very WAL slot
        // compared here, so they always match and apply normally;
        // an unavailable WAL slot (compacted/reset) proves nothing
        // and never skips.
        let ghost_record = !from_wal_slot
            && record.seq > floor
            && state.as_ref().is_some_and(|s| {
                record.seq <= s.applied_seq()
                    && s.wal().is_some_and(|wal| {
                        wal.read_at(record.seq).ok().flatten().is_some_and(|local| {
                            // Both-unencodable proves nothing
                            // (identical kinds encode-fail alike);
                            // exactly-one-encodable means the
                            // shapes differ.
                            let payload_differs = match (
                                crate::repl::record::encode_payload(&local.kind),
                                crate::repl::record::encode_payload(&record.kind),
                            ) {
                                (Ok(a), Ok(b)) => a != b,
                                (Err(_), Err(_)) => false,
                                _ => true,
                            };
                            local.term != record.term || payload_differs
                        })
                    })
            });
        if !stale_replay && !ghost_record {
            match &record.kind {
                // Re-applying history that is already on disk: only
                // what rebuilds a still-open transaction runs.
                kind if record.seq <= floor.max(applied_floor) => {
                    let entries = match kind {
                        RecordKind::Batch { entries } => entries.as_slice(),
                        other => std::slice::from_ref(other),
                    };
                    for entry in entries {
                        if state
                            .as_ref()
                            .is_some_and(|s| !s.is_on_disk(record.seq, entry))
                        {
                            publishes.extend(self.apply_kind_locked(
                                entry,
                                record.term,
                                record.seq,
                            )?);
                        }
                    }
                }
                RecordKind::Batch { entries } => {
                    self.apply_batch_entries_locked(
                        entries,
                        record.term,
                        record.seq,
                        &mut publishes,
                    )?;
                }
                kind => publishes.extend(self.apply_kind_locked(kind, record.term, record.seq)?),
            }
        }
        let mut delete_markers: Vec<u64> = Vec::new();
        if !stale_replay && !ghost_record {
            collect_delete_marker_txids(&record.kind, &mut delete_markers);
        }
        // Group by handle (a statement targets one table in
        // practice) and publish each group under one write hold.
        let mut groups: Vec<PublishGroup> = Vec::new();
        for (handle, date, rows) in publishes {
            match groups.iter_mut().find(|(h, _)| Arc::ptr_eq(h, &handle)) {
                Some((_, targets)) => targets.push((date, rows)),
                None => groups.push((handle, vec![(date, rows)])),
            }
        }
        for (handle, targets) in &groups {
            handle.publish_visible_batch_at(targets, record.seq);
        }
        // PRIMARY KEY index maintenance for row-removing / row-
        // rewriting commits: after this record's deferred publish,
        // the live-key index is rebuilt from the now-visible rows
        // (DELETE commits, chunked delete markers, COPY/TX commits,
        // and UPDATE commits that patch a key column — impossible
        // via SQL, rebuilt defensively). Appends maintain the index
        // incrementally in `apply_append`; plain UPDATEs never touch
        // key columns. Rebuild scans via the SELECT executor, so it
        // must run post-publish to see this record's effects.
        if !stale_replay && !ghost_record {
            fn pk_rebuild_tables(
                kind: &RecordKind,
                out: &mut Vec<String>,
                updates: &mut Vec<(String, Vec<String>)>,
            ) {
                match kind {
                    RecordKind::DeleteCommit { table, .. }
                    | RecordKind::DeleteCommitMarker { table, .. }
                    | RecordKind::TxCommit { table, .. } => out.push(table.clone()),
                    RecordKind::TxDmlCommit(commit) => {
                        for t in &commit.tables {
                            if !t.deletes.is_empty() {
                                out.push(t.table.clone());
                            }
                            if !t.updates.is_empty() {
                                updates.push((
                                    t.table.clone(),
                                    t.updates
                                        .iter()
                                        .flat_map(|u| {
                                            u.patches.iter().map(|patch| patch.column.clone())
                                        })
                                        .collect(),
                                ));
                            }
                        }
                    }
                    RecordKind::UpdateCommit {
                        table, partitions, ..
                    } => updates.push((
                        table.clone(),
                        partitions
                            .iter()
                            .flat_map(|p| p.patches.iter().map(|patch| patch.column.clone()))
                            .collect(),
                    )),

                    RecordKind::Batch { entries } => {
                        for e in entries {
                            pk_rebuild_tables(e, out, updates);
                        }
                    }
                    _ => {}
                }
            }
            let mut rebuild_names: Vec<String> = Vec::new();
            let mut update_checks: Vec<(String, Vec<String>)> = Vec::new();
            pk_rebuild_tables(&record.kind, &mut rebuild_names, &mut update_checks);
            for (table, patched_cols) in &update_checks {
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_keyed()
                        && patched_cols
                            .iter()
                            .any(|c| handle.primary_key().iter().any(|pk| pk == c))
                    {
                        rebuild_names.push(table.clone());
                    }
                }
            }
            rebuild_names.sort();
            rebuild_names.dedup();
            for name in &rebuild_names {
                if let Ok(handle) = self.lookup_table(name) {
                    crate::sql::keyed::rebuild_pk_index(self, &handle);
                }
            }
        }
        // Subscription cursor horizon for non-data records: a LIVE
        // subscriber starts at the handle's publish_seq, so schema/meta
        // records must advance it to their own seq — otherwise a
        // resubscribe after ALTER/RENAME/CREATE replays the WAL from
        // seq 0 (duplicated rows, then a spurious invalidation when
        // the producer reaches the alter record that is already
        // behind it). Advancing is coherence-safe: every data commit
        // at seq <= record.seq has already been published above.
        {
            fn meta_tables<'a>(kind: &'a RecordKind, out: &mut Vec<&'a str>) {
                match kind {
                    RecordKind::CreateTable { name, .. } => out.push(name),
                    RecordKind::AlterTable { table, .. }
                    | RecordKind::RepairPartitions { table, .. }
                    | RecordKind::SealPartition { table, .. }
                    | RecordKind::VacuumPartition { table, .. }
                    | RecordKind::ClosePartition { table, .. } => out.push(table),
                    RecordKind::RenameTable { new_name, .. } => out.push(new_name),
                    RecordKind::Batch { entries } => {
                        for e in entries {
                            meta_tables(e, out);
                        }
                    }
                    _ => {}
                }
            }
            let mut meta: Vec<&str> = Vec::new();
            meta_tables(&record.kind, &mut meta);
            for name in meta {
                if let Ok(handle) = self.lookup_table(name) {
                    handle.advance_publish_seq(record.seq);
                }
            }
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
        // Make any generation this record established durable before
        // later records can refer to it. Skipped (stale) records are
        // not committed: their generation was already superseded. Max
        // semantics in `set_name_epoch` make a floor-skipped re-apply
        // harmless. Schema changes are rare, so the fsync + state
        // persist here is not on the single-row INSERT path.
        if !stale_replay {
            if let Some(s) = &state {
                self.commit_schema_epochs(s, &record.kind, record.seq)?;
            }
        }
        // #397 Step 2a remainder: positional DELETE/UPDATE commits
        // no longer checkpoint synchronously here. A delete's
        // durability never depended on the checkpoint: the overlay
        // publish is strict (bitmap/patch file fsync + rename +
        // dirsync, then pointer temp fsync + rename + dirsync —
        // `partition.rs` `stage_*/publish_*` + `DeletedPointer::
        // write_atomic`), the WAL record is fsynced under
        // `wal-sync`, and on restart the §5.2 boot cut restores the
        // manifest-recorded pointers before the WAL re-lands any
        // piece above the manifest `lsn` (or Raft re-delivers from
        // the synced/derived floor and re-applies idempotently
        // over the strict-published overlay). The checkpoint did
        // cost O(tree) per delete commit — a whole-tree stat walk
        // plus a prefix-CRC pass over the dirty partition —
        // measured at 273/535/1064 ms for 1.1/2.2/4.3 GB trees
        // (#399 review) and +51%..+73% DELETE latency in the 1b
        // review (#382). Two of its old jobs are preserved by
        // narrower triggers:
        // (1) *Vacuum safety* (the original reason, §18): a seal
        // must not vacuum tombstoned rows away before the delete
        // is certified, or a crash would replay pre-delete appends
        // into the compacted tree. The `vacuumed` trigger below
        // still checkpoints synchronously — but at the SEAL/close
        // record whose apply makes the partition vacuumable,
        // before its background publish can flip the generation —
        // so filtering seals stay covered exactly as before, and
        // the checkpoint moves off the DELETE statement itself.
        // Explicit Vacuum/Compress records and seals carrying live
        // UPDATE overlays take the same barrier at their own apply
        // (`publish_barrier`, #476) — scoped to overlay-carrying
        // publishes only, so plain DELETE/UPDATE stay deferred.
        // (2) *Chunked-delete staging anchors*: released below
        // without the checkpoint (their overlays are already
        // strict-published; `blocked_before` unpins in memory and
        // the persist journaled there carries applied past the
        // marker with synced unchanged — a crash before that
        // persist leaves applied below the marker, so restart
        // replay re-lands it from reconstructed staging; a crash
        // after it leaves the persisted-applied replay floor at
        // the marker, so replay skips its pointer publish instead
        // of re-landing it over any newer pointer — see
        // `ReplState::is_on_disk`).
        let vacuumed = vacuum_watch
            .iter()
            .any(|(handle, date)| !auto_seal_vacuum_risk(handle, *date));
        // A `VacuumPartition` record checkpoints at apply time only
        // when its publish would materialize live overlays
        // (`publish_barrier`, #476): its bg publish checkpoints after
        // the flip is durable (`bg_seal::checkpoint_after_vacuum`,
        // DELETE §9.5), but a kill in that window used to leave
        // `synced_seq` below the pre-vacuum appends, so restart
        // replay re-landed them into the rewritten body and refused
        // boot. The barrier checkpoint is capped just under the
        // pending publish seq, certifying exactly those appends.
        // Overlay-free vacuums keep the deferred path.
        let is_vacuum_record = matches!(&record.kind, RecordKind::VacuumPartition { .. });
        // Table-name removal keeps its synchronous checkpoint: the
        // name may be reused immediately, and earlier records must
        // not replay into the new table (see `checkpoint_applied`).
        // Pure-insert TxDmlCommits never checkpointed here either —
        // the WAL owns their durability and the throttled detached
        // checkpoint bounds the replay tail (#209).
        let need_checkpoint = publish_barrier
            || (!is_vacuum_record && (removes_a_table_name(&record.kind) || vacuumed));
        if need_checkpoint {
            self.checkpoint_applied()?;
        }
        // Release each applied chunked-DELETE staging anchor. When
        // a synchronous checkpoint ran above it ran with
        // `blocked_before` still pinned (its persist holds applied
        // below the Begin, the pre-existing behaviour); the finish
        // + persist below then journals the unblocked pair without
        // advancing `synced_seq` — certification of the delete is
        // deferred to the throttled checkpoint, never lost (the
        // deleted partitions keep their saved stamps/dirty state).
        let mut unblocked_markers = false;
        for txid in &delete_markers {
            if self.peek_delete_staging(*txid).is_some() {
                self.finish_delete_staging(*txid);
                unblocked_markers = true;
            }
        }
        if unblocked_markers && !epoch_marker_fault_armed() {
            // Without this persist the next boot re-iterates the
            // settled records and runs an end-of-replay checkpoint,
            // rewriting `.checksums` sidecars from whatever the
            // column files contain (which would bless bit-rot).
            if let Some(s) = &state {
                s.persist_state()?;
            }
            // #397 Step 1b/r2 (kept): take the NORMAL throttled
            // claim here — it spawns the detached worker only when
            // the usual progress/interval gates fire (at most ~1
            // run per interval during a delete loop); a forced
            // per-delete worker measured +19% DELETE latency
            // (worker CPU contention, #382). Paths with no
            // post-apply claim (direct `apply_log_record`
            // followers) certify at their next checkpoint.
            self.maybe_checkpoint_applied_locked();
        }
        // heal-marker lifecycle: rewrite records
        // (vacuum/seal/compress/close) expire the partition's
        // heal provenance — full checks from now on.
        self.clear_heal_proof_for_kind(&record.kind);
        Ok(())
    }

    /// Refresh the tier roots the replication state must fsync before
    /// certifying `synced_seq` (#392 S5), from this engine's tier
    /// registry. Called at every certification entry point
    /// (synchronous and throttled checkpoints, startup heal,
    /// replay-scope load) so the registered set tracks tier
    /// (de)configuration; with only the hot tier registered the set
    /// is empty and certification is byte-for-byte the old path.
    pub(crate) fn refresh_sync_roots(&self, state: &crate::repl::ReplState) {
        if let Some(reg) = self.tier_registry() {
            // #446 for #399's verify passes: register the registry
            // so the off-lock verify walks pin each captured
            // `(date, tier)` before reading its files by path.
            state.set_tier_registry(Some(Arc::clone(&reg)));
            // #399: union with roots already registered on the state
            // (e.g. via set_sync_roots) instead of replacing them.
            // Replacing silently dropped a registered tier tree from
            // the checkpoint walk, so checkpoint_applied fsynced and
            // certified it without the #388 verify-before-certify
            // the hot root received. Tier roots are fixed at open
            // (persisted), so union cannot resurrect a deregistered
            // tier in production; explicit set_sync_roots calls
            // remain the way to clear a manual registration.
            let mut roots = state.sync_roots_list();
            for (_, p) in reg.tiers() {
                if !roots.contains(&p) {
                    roots.push(p);
                }
            }
            state.set_sync_roots(roots);
        }
    }

    /// Make everything applied so far durable and record it, so that a
    /// restart does not replay the log from before this point. Needed
    /// once a table name is dropped or renamed: the name can be used
    /// again, and earlier records must not be replayed into the new
    /// table.
    pub(crate) fn checkpoint_applied(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        self.refresh_sync_roots(&state);
        if let Some(root) = self.root() {
            // #392 S5 + #397 Step 1b §5.1 step 3: fsync the tier trees
            // BEFORE any manifest rename certifies tier-resident
            // bytes; a missing tier root fails the checkpoint here
            // (watermark and manifests unchanged) instead of after.
            state.sync_extra_roots()?;
            // Candidate manifest lsn, sampled once for this round:
            // never above `durable(g)` (below any open transaction,
            // the #412 cap) and below the lowest pending seal publish.
            let cand_lsn = state
                .durable_applied_seq()
                .min(state.pending_seal_cap().unwrap_or(u64::MAX));
            // F3: refresh each DIRTY partition's checksum sidecar
            // BEFORE the sync + watermark below certify these bytes
            // as the checkpointed state that recovery verifies
            // against. Scoped (#332 round 4): stat-diff the tree
            // against the stamps of the last certified checkpoint
            // and only re-checksum/re-sync files whose stamp
            // changed (plus ancestor dirs of changed/deleted
            // files) — the pre-round-4 form swept+synced the whole
            // tree per positional commit, parking SM apply for
            // seconds under io saturation (round-3 trace). The
            // certification semantics are unchanged: every file
            // that differs from the last certified state is synced
            // and its partition's sidecar rewritten before
            // `mark_synced` advances the watermark; unchanged
            // files were already synced+checksummed by the
            // checkpoint that stamped them. Hold the seal-publish
            // guard across the walk so a background publish/
            // deferred cleanup cannot remove a generation
            // directory mid-walk. Lock order matches snapshot
            // creation (repl write lock, then this guard).
            #[cfg(unix)]
            {
                let saved = state.take_checkpoint_stamps();
                match self.scoped_checkpoint_sync(root, &saved, cand_lsn) {
                    Ok(stamps) => {
                        state.store_checkpoint_stamps(stamps);
                    }
                    Err(e) => {
                        state.store_checkpoint_stamps(saved);
                        return Err(e);
                    }
                }
            }
            #[cfg(not(unix))]
            {
                let _seal_pub = crate::cluster::seal_publish_guard();
                let mut roots = vec![root.to_path_buf()];
                roots.extend(state.sync_roots_list());
                let sym = crate::manifest_writer::sample_sym_watermark(root)?;
                let st = Arc::clone(&state);
                crate::manifest_writer::certify_all(
                    &roots,
                    root,
                    cand_lsn,
                    state.term(),
                    state.lowest_pending_seal_seq().is_some(),
                    sym,
                    crate::manifest_writer::CertifyMode::Strict,
                    Some(self.repl_write_lock()),
                    &move || crate::manifest_writer::lock_sample_of(&st),
                    self.tier_registry(),
                    &|table| match state.name_epoch(table) {
                        Some((seq, id)) => (id, seq),
                        None => (0, 0),
                    },
                )?;
                sync_filesystem(root)?;
            }
            // #392 S5 (main): tier-resident trees are outside
            // `root` and outside the scoped sync above; sync them
            // before `mark_synced` below certifies their bytes.
            // The scoped unix path already synced every changed
            // file + ancestor dir under `root`, so main's
            // whole-tree `sync_filesystem(root)` is not repeated
            // here (the non-unix fallback above kept its own).
            state.sync_extra_roots()?;
        }
        if epoch_marker_fault_armed() {
            // A crash before marker persistence must not let a later
            // checkpoint smuggle the marker in: leave it lagging for the
            // restart to replay from.
            return Ok(());
        }
        // #449 rule: certification newly covers exactly the dirty
        // set the scoped Strict certify above just verified (prefix
        // verify + extension CRC in one pass per dirty partition,
        // hot and tier roots alike) — that pass IS this path's
        // verification for every partition it (re)certifies, and
        // it publishes the new manifest/sidecar records for them.
        // Partitions outside the dirty set are NOT (re)certified
        // here: no manifest/sidecar is written for them, they keep
        // their previous certification byte-for-byte, and the
        // `mark_synced` below publishes no new per-partition record
        // for them either. What the floor advance does claim is
        // seq-level only: every record in (old synced, applied]
        // had its writes fsynced by this pass (dirty files synced
        // above; records applied through the normal write paths
        // always dirty their partition — appends change len/mtime,
        // overlay publishes create/replace files — so their
        // partitions were in the verified dirty set; skipped
        // partitions keep no stamps and re-dirty next round, and
        // generation-change partitions are owned by their publish,
        // exactly as on main). Rereading every non-dirty recorded
        // prefix here cost O(total bytes) per DELETE/ALTER (#443)
        // and is not needed for partitions this call does not
        // (re)certify. The one change class this scoped pass can
        // miss is damage that leaves every stamp unchanged (an
        // mmap write on tmpfs, #449): such a partition is not
        // dirtied, not recertified, and its old records stay
        // untouched — the corruption is then detected by the
        // whole-tree sync gate (`verify_and_mark_synced_to`, full
        // CRC) before any retention/throttled floor advance, and
        // by the sidecar gate at partition recovery on the next
        // open. After a restart the stamp map is empty, so the
        // first checkpoint certifies — and thereby fully verifies —
        // every partition.
        state.mark_synced()
    }

    /// Scoped body of [`Self::checkpoint_applied`] (unix): stat-diff
    /// the trees (hot root + registered tier roots, #397 Step 1b)
    /// against `saved` stamps, certify a manifest per dirty partition
    /// (§5.1; the writer also maintains each `.checksums` cache from
    /// the same CRC pass), sync changed files + ancestor dirs of
    /// changed/deleted paths, and return the new stamp map to store.
    /// Errors propagate (caller restores `saved` stamps and does not
    /// advance the watermark).
    #[cfg(unix)]
    fn scoped_checkpoint_sync(
        &self,
        root: &std::path::Path,
        saved: &crate::repl::state::CheckpointStamps,
        cand_lsn: u64,
    ) -> Result<crate::repl::state::CheckpointStamps> {
        use std::io::ErrorKind;
        use std::os::unix::fs::MetadataExt;
        type Stamp = (u64, u64, u64, i64, u32, i64, u32);
        fn stamp_of(p: &std::path::Path) -> Option<Stamp> {
            let m = std::fs::metadata(p).ok()?;
            Some((
                m.dev(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec() as u32,
                m.ctime(),
                m.ctime_nsec() as u32,
            ))
        }
        let _seal_pub = crate::cluster::seal_publish_guard();
        let Some(state) = self.replication() else {
            return Ok(saved.clone());
        };
        let mut roots = vec![root.to_path_buf()];
        roots.extend(state.sync_roots_list());
        let sym = crate::manifest_writer::sample_sym_watermark(root)?;
        let lsn_term = state.term();
        let has_pending_seal = state.lowest_pending_seal_seq().is_some();
        // Stat walk (metadata only; no reads, no fsyncs) over the hot
        // root and every registered tier root.
        for r in &roots {
            let root_meta = std::fs::symlink_metadata(r)?;
            if !root_meta.is_dir() {
                return Err(Error::Io(std::io::Error::new(
                    ErrorKind::NotADirectory,
                    format!("sync root {} is not a directory", r.display()),
                )));
            }
        }
        let mut now: std::collections::HashMap<std::path::PathBuf, Stamp> =
            std::collections::HashMap::new();
        let mut stack: Vec<std::path::PathBuf> = roots.to_vec();
        while let Some(dir) = stack.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(rd) => rd,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries.flatten() {
                let Ok(ty) = entry.file_type() else { continue };
                let path = entry.path();
                if ty.is_dir() {
                    stack.push(path);
                } else if ty.is_file() {
                    if let Some(s) = stamp_of(&path) {
                        now.insert(path, s);
                    }
                }
            }
        }
        let changed: Vec<&std::path::PathBuf> = now
            .iter()
            .filter(|(p, s)| saved.get(*p) != Some(*s))
            .map(|(p, _)| p)
            .collect();
        let deleted: Vec<&std::path::PathBuf> =
            saved.keys().filter(|p| !now.contains_key(*p)).collect();
        // Dirty partitions: `<root>/<date>/<table>` of changed files
        // (under whichever registered root holds the file).
        let part_of = |p: &std::path::Path| -> Option<std::path::PathBuf> {
            for r in &roots {
                if let Ok(rel) = p.strip_prefix(r) {
                    let mut comps = rel.components();
                    if let (Some(d), Some(t)) = (comps.next(), comps.next()) {
                        return Some(r.join(d.as_os_str()).join(t.as_os_str()));
                    }
                }
            }
            None
        };
        let mut dirty_parts: std::collections::BTreeSet<std::path::PathBuf> =
            std::collections::BTreeSet::new();
        for p in &changed {
            if let Some(part) = part_of(p) {
                dirty_parts.insert(part);
            }
        }
        // #332 send-back (leader decision): a recorded file that
        // VANISHED from an otherwise unchanged partition must also
        // mark its partition dirty. Rewriting that partition's
        // sidecar surfaces main's #388 refusal ("column file
        // recorded in .checksums … is missing — refusing to
        // re-certify its absence") instead of silently certifying
        // around the hole; the error propagates, stamps are
        // restored by the caller and the watermark does not
        // advance. Partitions dropped wholesale are unaffected:
        // `write_partition_checksums_at` returns None when the
        // partition/schema is gone. Old-generation files deleted
        // by a publish GC also land here; their partition's live
        // sidecar rewrite verifies clean against the live files.
        for p in &deleted {
            if let Some(part) = part_of(p) {
                dirty_parts.insert(part);
            }
        }
        let mut sync_files: Vec<std::path::PathBuf> =
            changed.iter().map(|p| (*p).clone()).collect();
        // Partitions whose certification was skipped this round
        // (blocked transaction, replay, generation change, concurrent
        // change) keep their saved stamps below, so the next
        // checkpoint retries them instead of treating their files as
        // certified (#397 Step 1b; the stamp map is the dirty set).
        let mut skipped_parts: Vec<std::path::PathBuf> = Vec::new();
        for part in &dirty_parts {
            // #397 Step 1b: certify the partition's manifest (the
            // writer maintains the `.checksums` cache from the same
            // CRC pass). Strict: a prefix mismatch / missing recorded
            // file refuses the checkpoint (#388), exactly as the
            // scoped sidecar rewrite did; a generation/schema/layout
            // change skips (Step 2b publishes own that certification).
            let table = part
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_string();
            let (table_id, name_epoch_seq) = match state.name_epoch(&table) {
                Some((seq, id)) => (id, seq),
                None => (0, 0),
            };
            let st = Arc::clone(&state);
            let sample = move || crate::manifest_writer::lock_sample_of(&st);
            let req = crate::manifest_writer::CertifyRequest {
                hot_root: root,
                part_root: part,
                lsn: cand_lsn,
                lsn_term,
                table_id,
                name_epoch_seq,
                has_pending_seal,
                sym,
                mode: crate::manifest_writer::CertifyMode::Strict,
                write_lock: Some(self.repl_write_lock()),
                tier_registry: self.tier_registry(),
                sample: &sample,
            };
            let outcome = crate::manifest_writer::certify_partition(&req)?;
            if let crate::manifest_writer::CertifyOutcome::Skipped(_) = &outcome {
                skipped_parts.push(part.clone());
            }
            if let Some(sidecar) = outcome.sidecar_path() {
                // Stamp the sidecar as written below (post-write
                // stat), and sync it with the changed set.
                if let Some(s) = stamp_of(sidecar) {
                    now.insert(sidecar.to_path_buf(), s);
                }
                sync_files.push(sidecar.to_path_buf());
            }
            if let crate::manifest_writer::CertifyOutcome::Written { manifest_path, .. } = &outcome
            {
                if let Some(s) = stamp_of(manifest_path) {
                    now.insert(manifest_path.clone(), s);
                }
            }
        }
        // #382 step 2: the stat walk + sidecar writes above are the
        // parts that must not race a generation publish/GC (a
        // publish could remove the directories mid-walk). The
        // fsync loops below open by path and already tolerate
        // NotFound, so release the seal-publish guard here: a
        // waiting SEAL publish proceeds while these syncs run
        // instead of queueing behind the whole checkpoint.
        drop(_seal_pub);
        #[cfg(any(test, feature = "fault-inject"))]
        checkpoint_sync_delay_hook();
        for path in &sync_files {
            match std::fs::OpenOptions::new().read(true).open(path) {
                Ok(f) => f.sync_all()?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Sync ancestor dirs of changed/deleted paths, deepest first.
        let mut dirs: std::collections::BTreeSet<std::path::PathBuf> =
            std::collections::BTreeSet::new();
        let mut add_ancestors = |p: &std::path::Path| {
            let mut cur = p.parent();
            while let Some(d) = cur {
                dirs.insert(d.to_path_buf());
                if roots.iter().any(|r| r == d) {
                    break;
                }
                cur = d.parent();
            }
        };
        for p in &sync_files {
            add_ancestors(p);
        }
        for p in &deleted {
            add_ancestors(p);
        }
        dirs.insert(root.to_path_buf());
        let mut dirs: Vec<std::path::PathBuf> = dirs.into_iter().collect();
        dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
        for path in &dirs {
            match std::fs::File::open(path) {
                Ok(f) => f.sync_all()?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Skipped partitions keep their saved stamps: drop their
        // current stamps from the returned map so the next checkpoint
        // re-dirties and retries them (see skipped_parts above).
        if !skipped_parts.is_empty() {
            now.retain(|p, _| !skipped_parts.iter().any(|part| p.starts_with(part)));
        }
        Ok(now)
    }

    /// Throttled form of [`Self::checkpoint_applied`] for the leader
    /// write paths: at most one claim per interval (and only after
    /// enough applied progress — see
    /// `ReplState::claim_checkpoint_due`). Without it a
    /// plain-INSERT workload never checkpoints at all and a restart
    /// replays the entire WAL from a stale watermark; with it the
    /// replay tail is bounded to roughly one interval of writes.
    ///
    /// The checkpoint proper runs on a DETACHED thread
    /// ([`Self::spawn_throttled_checkpoint`]), never on the writer's
    /// thread and never under the repl write lock: its cost is
    /// O(tree) — a sidecar CRC sweep over every partition plus a
    /// sync of every file under the data root — and on a busy host
    /// a single whole-filesystem `syncfs` was measured stalling a
    /// writer for ~700 ms after a large COPY dirtied the page
    /// cache. A periodic checkpoint is only a replay-tail bound
    /// (the WAL owns durability), so it must never gate INSERTs.
    /// The worker samples `applied_seq` BEFORE any sync work and
    /// certifies only that prefix via `mark_synced_to` (the same
    /// discipline as `bg_seal::checkpoint_after_vacuum`); a failed
    /// step drops the checkpoint and the next claim retries.
    /// Apply-time durability checkpoints ([`Self::checkpoint_applied`]
    /// for schema epochs / table-name removals / vacuum-risky seals)
    /// stay synchronous under the caller's locks; positional
    /// delete/update commits defer to this throttled worker (#397
    /// Step 2a remainder).
    pub(crate) fn maybe_checkpoint_applied_locked(&self) {
        let Some(state) = self.replication() else {
            return;
        };
        // R1: a filesystem-wide `syncfs` flushes every dirty page; while
        // a large tier MOVE is copying data that takes hundreds of ms
        // and would stall this writer. Defer the throttled periodic
        // checkpoint without consuming the claim slot; the next write
        // after the move retries, and apply-time durability checkpoints
        // (schema epochs, table removal, vacuum-risky seal) stay synchronous.
        if self.tier_move_in_progress() {
            return;
        }
        if self.root().is_none() || !state.claim_checkpoint_due() {
            return;
        }
        // Run the periodic checkpoint off the writer path: sample the
        // applied seq, sync asynchronously, then certify at most that
        // seq (records applied before the sample had their buffers
        // flushed and are on disk before `syncfs` starts). Keeps a
        // large dirty page cache from stalling an INSERT (R1).
        self.spawn_throttled_checkpoint(state);
    }

    /// [`Self::maybe_checkpoint_applied_locked`] for callers holding
    /// no locks (pipeline finishers): claim first, then spawn the
    /// asynchronous checkpoint proper (no write lock taken, no
    /// checkpoint-in-flight post left claimed by a failed spawn).
    pub(crate) fn maybe_checkpoint_applied(&self) {
        let Some(state) = self.replication() else {
            return;
        };
        if self.tier_move_in_progress() {
            return;
        }
        if self.root().is_none() || !state.claim_checkpoint_due() {
            return;
        }
        self.spawn_throttled_checkpoint(state);
    }

    /// Detached periodic-checkpoint worker: sample `applied_seq`,
    /// certify per-partition manifests best-effort (#397 Step 1b;
    /// the writer maintains each `.checksums` cache from the same
    /// CRC pass), sync the data tree, then certify AT MOST the
    /// sampled seq.
    /// Records applied after the sample are not certified by this
    /// sync (their bytes reach disk before the next checkpoint);
    /// records at/below the sample had their column buffers flushed
    /// to the OS by apply before `applied_seq` advanced (each append
    /// flushes its own partition), so the sync that follows covers
    /// them. A failed step simply leaves the watermark lagging —
    /// the next claim retries and the WAL still owns durability.
    fn spawn_throttled_checkpoint(&self, state: Arc<crate::repl::ReplState>) {
        // #392 S5: refresh the tier roots on the engine thread; the
        // detached worker syncs them from the state before certifying.
        self.refresh_sync_roots(&state);
        if !state.try_claim_checkpoint_in_flight() {
            return; // a checkpoint is already running; this claim lapses
        }
        let Some(root) = self.root().map(std::path::Path::to_path_buf) else {
            state.clear_checkpoint_in_flight();
            return;
        };
        let write_lock = self.repl_write_lock_arc();
        let spawned = std::thread::Builder::new()
            .name("esuyo-checkpoint".to_string())
            .spawn(move || {
                let _clear = CheckpointInFlightGuard(state);
                let upto = _clear.0.applied_seq_now();
                // Manifest candidate sampled with `upto`: at most the
                // sampled applied seq, below any open transaction
                // (`durable`, the #412 cap) and below pending seals.
                let cand = upto
                    .min(_clear.0.durable_applied_seq())
                    .min(_clear.0.pending_seal_cap().unwrap_or(u64::MAX));
                if epoch_marker_fault_armed() {
                    // Test fault: a crash here must leave the marker
                    // lagging (see `checkpoint_applied`). The gate now
                    // precedes certification, so an armed fault also
                    // publishes no manifests this round.
                    return;
                }
                // Test-only pause between sampling and certifying
                // (see `set_checkpoint_pause_hook`). Records applied
                // while paused are NOT covered by this worker's
                // `mark_synced_to(upto)` below; a manifest captured
                // after release may still reflect them, because the
                // writer takes its effective lsn from the lock
                // sample at capture (#431), never from `cand` here —
                // and publishes only after fsyncing the captured
                // files. Placed after the epoch gate so a parked test
                // worker is immune to the process-global fault flag.
                #[cfg(any(test, feature = "fault-inject"))]
                run_checkpoint_pause_hook(&root);
                if let Ok(sym) = crate::manifest_writer::sample_sym_watermark(&root) {
                    let mut roots = vec![root.clone()];
                    roots.extend(_clear.0.sync_roots_list());
                    let st = _clear.0.clone();
                    let st2 = _clear.0.clone();
                    let _ = crate::manifest_writer::certify_all(
                        &roots,
                        &root,
                        cand,
                        st.term(),
                        st.lowest_pending_seal_seq().is_some(),
                        sym,
                        crate::manifest_writer::CertifyMode::BestEffort,
                        Some(write_lock.as_ref()),
                        &move || crate::manifest_writer::lock_sample_of(&st2),
                        _clear.0.tier_registry(),
                        &move |table| match st.name_epoch(table) {
                            Some((seq, id)) => (id, seq),
                            None => (0, 0),
                        },
                    );
                }
                // #399/#439: best-effort manifest certification skips
                // partitions it cannot certify (and partitions
                // already at the candidate lsn without a CRC pass),
                // so certify through the shared verify-then-mark
                // entry point: a corrupted recorded prefix certifies
                // nothing this round (the next claim retries; the
                // WAL owns the bytes above the old watermark
                // meanwhile). The entry point also syncs the tier
                // trees (#392 S5) before advancing.
                let _ = _clear.0.verify_and_mark_synced_to(upto);
            });
        if spawned.is_err() {
            // The guard never constructed: clear via a fresh claim
            // on the state captured above is impossible (moved), so
            // clear through the engine's own state handle.
            if let Some(s) = self.replication() {
                s.clear_checkpoint_in_flight();
            }
        }
    }

    /// #397 Step 2a remainder (§5.2 step 6): compute the derived
    /// certified floor from the live partitions' manifest `lsn`s
    /// and store it on the replication state for its consumers
    /// (Raft `applied_state` clamp, retention cap). The value is
    /// [`crate::manifest_recovery::certified_global_floor`] — the
    /// min-lsn lower bound of the scan-defined `certified_global`:
    /// never above what every manifest proves, so it can only
    /// raise a consumer bound the synced watermark already allows
    /// to lag behind, never invent coverage. A partition with rows
    /// but no (readable) manifest contributes lsn 0 (its bytes are
    /// uncertified; the WAL owns them); a row-less partition with
    /// no manifest contributes nothing (the empty-epoch shape
    /// would otherwise pin every floor at 0 forever).
    pub(crate) fn refresh_certified_floor(&self) {
        let Some(state) = self.replication() else {
            return;
        };
        let Some(root) = self.root().map(std::path::Path::to_path_buf) else {
            return;
        };
        // Disk-only scan (registered roots incl. tiers a
        // `load_replay_scope` call has just refreshed): directory
        // listings + `.manifest` reads ONLY. Catalog lookups and
        // partition opens are forbidden here — they seed visible
        // watermarks / register handles against the pre-heal tree,
        // which breaks the interrupted-RENAME roll-forward that
        // runs after `load_replay_scope` (gate: schema_alter
        // `rename_table_partial_dirs_reopen_replicated`).
        let mut roots = vec![root];
        roots.extend(state.sync_roots_list());
        let is_date_dir = |name: &str| {
            name.len() == 10
                && name.as_bytes()[4] == b'.'
                && name.as_bytes()[7] == b'.'
                && name
                    .bytes()
                    .enumerate()
                    .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
        };
        let mut lsns: Vec<u64> = Vec::new();
        for r in &roots {
            let Ok(date_entries) = std::fs::read_dir(r) else {
                continue;
            };
            for date_entry in date_entries.flatten() {
                let date_name = date_entry.file_name();
                let Some(date_str) = date_name.to_str() else {
                    continue;
                };
                if !is_date_dir(date_str) || !date_entry.path().is_dir() {
                    continue;
                }
                let Ok(table_entries) = std::fs::read_dir(date_entry.path()) else {
                    continue;
                };
                for table_entry in table_entries.flatten() {
                    let part = table_entry.path();
                    if !part.is_dir() {
                        continue;
                    }
                    let table_name = table_entry.file_name();
                    let Some(table_str) = table_name.to_str() else {
                        continue;
                    };
                    if table_str.starts_with('.') || crate::database::is_drop_trash_name(table_str)
                    {
                        continue;
                    }
                    match crate::manifest::PartitionManifest::read_from(&part) {
                        Ok(Some(manifest)) => lsns.push(manifest.lsn),
                        _ => {
                            // No readable manifest: uncertified
                            // (lsn 0) iff the partition holds data
                            // files (a non-hidden file, `CURRENT`,
                            // or a `gen-*` dir); a metadata-only
                            // dir (the empty-epoch shape) proves
                            // nothing and contributes nothing.
                            let holds_data = std::fs::read_dir(&part).is_ok_and(|rd| {
                                rd.flatten().any(|e| {
                                    let n = e.file_name();
                                    let n = n.to_string_lossy();
                                    !n.starts_with('.') || n == "CURRENT"
                                })
                            });
                            if holds_data {
                                lsns.push(0);
                            }
                        }
                    }
                }
            }
        }
        let floor = crate::manifest_recovery::certified_global_floor(&lsns, state.applied_seq());
        state.set_certified_floor(floor);
        eprintln!(
            "[repl] derived certified_global_floor={floor} over {} certified partitions \
             (applied {}, synced {}; §5.2 step 6)",
            lsns.len(),
            state.applied_seq(),
            state.persisted_synced_seq()
        );
    }

    /// Work out, before anything is replayed or re-applied, which
    /// transaction records below the on-disk floor to skip. One
    /// whose table was dropped or renamed away is discarded: the
    /// name may since belong to another table.
    pub(crate) fn load_replay_scope(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        // #392 S5: startup registration of the tier roots, so even a
        // checkpoint-free first certification (retention sync, vacuum
        // checkpoint) covers tier trees from the first write.
        self.refresh_sync_roots(&state);
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        let floor = state.replay_floor().min(wal.last_seq());
        // Settled-tx scan extends to the persisted-applied floor
        // (#397 Step 2a remainder): positional/tx records judge
        // against that floor in `is_on_disk`, and a chunked-delete
        // marker between `synced_seq` and applied must read as
        // settled so replay skips its publish. The data floor
        // itself is unchanged.
        let applied_floor = state.applied_seq().min(wal.last_seq());
        let scan_floor = floor.max(applied_floor);
        let mut open: std::collections::HashMap<u64, String> = Default::default();
        let mut settled: std::collections::HashSet<u64> = Default::default();
        // Batched span reads (see `replay_wal`): one WAL lock hold
        // per segment run instead of a file open per record.
        let mut seq = wal.first_seq().max(1);
        while seq <= scan_floor {
            let to = seq.saturating_add(511).min(scan_floor);
            let frames = wal.read_range_raw(seq, to)?;
            if frames.is_empty() {
                return Err(Error::LogGap(format!("replay scan missing seq {seq}")));
            }
            for frame in &frames {
                let Some(record) = crate::repl::log::decode_frame_bytes(frame)? else {
                    return Err(Error::LogGap(format!("replay scan missing seq {seq}")));
                };
                let entries = match &record.kind {
                    RecordKind::Batch { entries } => entries.as_slice(),
                    other => std::slice::from_ref(other),
                };
                for entry in entries {
                    match entry {
                        RecordKind::TxBegin { txid, table, .. } => {
                            open.insert(*txid, table.clone());
                        }
                        RecordKind::TxCommit { txid, .. } | RecordKind::TxAbort { txid } => {
                            open.remove(txid);
                            settled.insert(*txid);
                        }
                        RecordKind::DeleteBegin { txid, table, .. } => {
                            open.insert(*txid, table.clone());
                        }
                        RecordKind::DeleteCommitMarker { txid, .. }
                        | RecordKind::DeleteAbort { txid } => {
                            open.remove(txid);
                            settled.insert(*txid);
                        }
                        other => {
                            let Some(name) = removed_table_name(other) else {
                                continue;
                            };
                            open.retain(|txid, table| {
                                let gone = table == name;
                                if gone {
                                    settled.insert(*txid);
                                    self.discard_tx_of_removed_table(*txid, name);
                                    self.discard_delete_of_removed_table(*txid);
                                }
                                !gone
                            });
                        }
                    }
                }
                seq += 1;
            }
        }
        let seal_floor = state.seal_replay_floor().min(floor);
        state.set_replay_scope(floor, seal_floor, applied_floor, settled);
        // #397 Step 2a remainder: derive the manifest floor for
        // `applied_state`/retention at the same startup point.
        self.refresh_certified_floor();
        Ok(())
    }

    /// Apply a `Batch` record's entries in order, coalescing runs of
    /// consecutive `Append` entries that target the same partition
    /// at contiguous `start_row`s (each entry's `start_row` equal to
    /// the previous entry's start + row count) into ONE
    /// [`Self::apply_append`] call over concatenated columns.
    ///
    /// Raft's bridge coalesces up to 64 concurrent statements into a
    /// single `Batch` entry; under small-insert load every entry of
    /// that batch is typically a 10-row append to the same
    /// partition, and applying them one by one repeated the schema
    /// validation, physical-row-count lookup, overlap verification
    /// preamble and `append_columns_data` (file append + flush) per
    /// statement — roughly eightfold work on the SM apply path.
    /// One merged append is positionally equivalent: contiguous
    /// starts mean the merged rows claim exactly the union of the
    /// per-entry ranges, the overlap prefix (if any) is the union
    /// prefix verified by the same routine, and the publish target
    /// is the final physical end (monotonic publish makes the
    /// intermediate targets no-ops). Symbols are interned entry by
    /// entry before the merged append, so dictionary numbering is the
    /// same as without grouping.
    ///
    /// Anything that is not a provably-contiguous same-shape run
    /// falls back to the per-entry path unchanged: non-Append
    /// entries, different table/date, gaps or overlaps between
    /// entries, empty entries, mismatched column counts or column
    /// variants, and partitions with a sealed (permuted) body —
    /// where per-entry overlap verification has body/tail split
    /// semantics a merged prefix does not trivially reproduce.
    /// Unknown tables / sealed-index errors also fall back, so the
    /// per-entry path produces its usual `LogGap`/error.
    fn apply_batch_entries_locked(
        &self,
        entries: &[RecordKind],
        record_term: u64,
        record_seq: u64,
        publishes: &mut Vec<PublishTarget>,
    ) -> Result<()> {
        // Validate every layout-fenced entry BEFORE any entry applies:
        // a mismatch on a later entry must not leave an earlier entry's
        // effects behind (leader rollback depends on zero side effects).
        self.prevalidate_batch_layouts(entries, record_seq)?;
        let mut i = 0;
        while i < entries.len() {
            if let RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } = &entries[i]
            {
                let first_rows = row_count_of(columns) as u64;
                // Grouping is only attempted for an unsealed
                // partition of a known table (see doc comment).
                let groupable_partition = match self.lookup_table(table) {
                    Ok(handle) => {
                        matches!(self.sealed_parted_index(&handle, *date), Ok(None))
                    }
                    Err(_) => false,
                };
                if groupable_partition && first_rows > 0 && !columns.is_empty() {
                    let mut end = i + 1;
                    let mut total_rows = first_rows;
                    while end < entries.len() {
                        let contiguous = match &entries[end] {
                            RecordKind::Append {
                                table: t2,
                                date: d2,
                                start_row: s2,
                                columns: c2,
                            } => {
                                t2 == table
                                    && *d2 == *date
                                    && *s2 == start_row + total_rows
                                    && !c2.is_empty()
                                    && row_count_of(c2) > 0
                                    && append_columns_same_shape(columns, c2)
                            }
                            _ => false,
                        };
                        if !contiguous {
                            break;
                        }
                        if let RecordKind::Append { columns: c2, .. } = &entries[end] {
                            total_rows += row_count_of(c2) as u64;
                        }
                        end += 1;
                    }
                    if end > i + 1 {
                        let run: Vec<&[ColumnData]> = (i..end)
                            .map(|k| match &entries[k] {
                                RecordKind::Append { columns, .. } => columns.as_slice(),
                                _ => unreachable!("run entries are all Append"),
                            })
                            .collect();
                        if let Some(merged) = concat_append_columns(&run) {
                            // Dictionary numbers are handed out in
                            // first-seen order and must match what
                            // entry-by-entry apply would produce, or
                            // replicas drift apart. The merged append
                            // would visit column by column across
                            // entries, so assign them here first.
                            let run_schema: Vec<crate::types::ColumnDef> = self
                                .lookup_table(table)
                                .map(|h| h.schema().to_vec())
                                .unwrap_or_default();
                            for columns in &run {
                                self.intern_record_symbols(columns, &run_schema)?;
                            }
                            publishes.extend(
                                self.apply_append(table, *date, *start_row, &merged, record_seq)?
                                    .into_iter()
                                    .collect::<Vec<PublishTarget>>(),
                            );
                            i = end;
                            continue;
                        }
                    }
                }
            }
            publishes.extend(self.apply_kind_locked(&entries[i], record_term, record_seq)?);
            i += 1;
        }
        Ok(())
    }

    /// True when the live tombstone/update overlay on this partition
    /// was committed by a log record AFTER `record_seq`. A lagging
    /// checkpoint can persist an `applied_seq` behind commits whose
    /// files already landed (crash inside the commit's checkpoint
    /// persist), so a restart replays intervening records against a
    /// tree that already contains their successors' effects. A
    /// seal-performing replay at such a position (the inline seal in
    /// `close_partition_date`, vacuum-on-seal included) would consume
    /// the later overlay and publish a generation the first apply at
    /// this log position never produced — breaking the positional
    /// idempotence every later replayed record (compress fences,
    /// tombstone positions) depends on. Unpackaged or purged history
    /// proves nothing and reports false (the pre-existing path).
    fn overlay_commits_after(
        &self,
        handle: &crate::sql::catalog::TableHandle,
        table: &str,
        date: Date,
        record_seq: u64,
    ) -> bool {
        let Ok(snap) = handle.disk_snapshot(date) else {
            return false;
        };
        let mut txids: Vec<u64> = Vec::new();
        if let Some(d) = &snap.deleted {
            if d.deleted_count > 0 {
                txids.push(d.txid);
            }
        }
        if let Some(u) = &snap.updated {
            txids.push(u.txid);
        }
        if txids.is_empty() {
            return false;
        }
        let Some(state) = self.replication() else {
            return false;
        };
        let Some(wal) = state.wal() else {
            return false;
        };
        overlay_commit_after_seq(&wal, table, &txids, record_seq)
    }

    /// Apply one record kind; returns publish targets
    /// `(handle, date, visible_rows)` for the caller to publish once
    /// the WHOLE record succeeded (see `apply_log_record_inner`).
    fn apply_kind_locked(
        &self,
        kind: &RecordKind,
        _record_term: u64,
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        let state = self.replication();
        match kind {
            RecordKind::Noop => {}
            RecordKind::SeqAlloc { seq_id, high_water } => {
                // Absolute max-set (design §10.4): replay/re-delivery
                // can never lower a high-water, so a value already handed
                // out (and carried by an Append earlier in the log) is
                // never reallocated. Followers never allocate themselves.
                // `observe` persists `.seq` durably before this record
                // counts as applied, so a later restart below the replay
                // floor still knows the high-water (review issue 2).
                self.sequences.observe(*seq_id, *high_water)?;
            }
            RecordKind::SeqSetVal {
                seq_id,
                value,
                is_called,
            } => {
                // Explicit operator action: absolute set in log order, not
                // behind the max-set rule (design §10.6). Applied on leader
                // and followers alike; `observe_setval` persists `.seq`
                // before this record counts as applied.
                self.sequences.observe_setval(*seq_id, *value, *is_called)?;
            }
            RecordKind::TermStart { term } => {
                if let Some(s) = &state {
                    s.set_term(*term)?;
                }
            }
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
                primary_key,
            } => {
                // A v1-codec CREATE carries no ids (decode yields id
                // 0); normalize so it compares equal to the existing
                // handle schema, whose ids were assigned at
                // creation/discovery (design §4.1). Idempotent for
                // fully assigned v2 schemas.
                let mut schema_owned = schema.clone();
                crate::types::normalize_column_ids(&mut schema_owned);
                let schema = &schema_owned;
                // PRIMARY KEY names resolved from the stable ids the
                // payload carries (validated at decode). Empty for
                // unkeyed tables and pre-keyed logs.
                let pk_names = crate::sql::keyed::primary_key_names(schema, primary_key);
                // Idempotent re-apply needs a same-schema/cluster hit.
                // A mismatch means the table currently registered is a
                // LATER generation than this record: startup replay
                // starts from the persisted `applied_seq`, which lags
                // the true applied watermark across a crash (applied
                // state is persisted lazily, see `set_applied`), so
                // replaying history reaches this table's first
                // `CreateTable` while disk already holds the schema of
                // a later `DROP` + `CREATE OR REPLACE`. The old code
                // answered `CorruptLog`, bricking the data dir forever
                // (every restart replayed into the same wall). Instead
                // this replaces the existing generation wholesale —
                // disk partitions + catalog entry, exactly like
                // `DropTable` — and falls through to create; the
                // replay continues positionally and the later
                // Drop+Create reproduces the final generation. A
                // mismatch on a live stream would be a genuinely
                // divergent log, but it loses only this table's local
                // state and a later corrective record rebuilds it,
                // whereas bricking the node loses everything.
                let mut needs_create = false;
                if self.table_exists(name) {
                    let handle = self.lookup_table(name)?;
                    let mismatch = handle.schema() != schema.as_slice()
                        || handle.cluster_by() != cluster_by.as_deref()
                        || handle.primary_key() != pk_names.as_slice();
                    if mismatch && handle.schema_version() > 1 {
                        // ALTER replay hazard (design §5.2, task B4):
                        // the existing handle is a LATER generation than
                        // this replayed CREATE (an ALTER advanced the
                        // schema past v1). Replacing here would install
                        // an obsolete shape and the Appends that follow
                        // would fail loudly. Stale name-reuse ancestors
                        // are already skipped at the apply entry point
                        // via the durable epoch map.
                        eprintln!(
                            "[repl] CreateTable for {name:?} is a superseded ancestor \
                             (catalog at schema v{}) — keeping current generation",
                            handle.schema_version()
                        );
                    } else if mismatch {
                        eprintln!(
                            "[repl] CreateTable for {name:?} replaces existing table \
                             with a different schema/cluster (replay reconciliation)"
                        );
                        if !handle.is_in_memory() {
                            if let Some(root) = self.root() {
                                let root = root.to_path_buf();
                                handle.remove_disk_partitions(&root)?;
                            }
                        }
                        self.remove_table(name);
                        drop(handle);
                        needs_create = true;
                    } else if !mismatch && !handle.is_in_memory() {
                        // Idempotent re-apply of a CREATE whose table
                        // is registered: materialise/heal the epoch
                        // partition so the acknowledged CREATE stays
                        // discoverable after reopen. This must not gate
                        // on "no dates": a SIGKILL landing between the
                        // `.schema` write and the empty column files in
                        // `open_writer` leaves a torn epoch partition
                        // (date present, `.schema` only) that discovery
                        // registers happily — gating on empty dates
                        // would skip the heal forever and leave this
                        // node physically divergent from peers that
                        // finished the create (missing column files vs
                        // empty ones, identical query answers).
                        // `ensure_epoch_partition` is safe to re-run:
                        // an existing writer is touched, a sealed epoch
                        // partition is a no-op, and a torn one is
                        // recovered by `open_writer` as on any append.
                        handle.ensure_epoch_partition()?;
                        // Heal a torn/missing PRIMARY KEY config the
                        // same way (idempotent rewrite of the same ids).
                        if !primary_key.is_empty() {
                            if let Some(root) = self.root() {
                                crate::sql::keyed::write_primary_key_file(root, name, primary_key)?;
                            }
                        }
                    }
                    // Same schema/cluster: idempotent re-apply, no-op.
                } else {
                    needs_create = true;
                }
                if needs_create {
                    // Deferred DROP removal (issue #240) may have left
                    // a pending marker/trash for this name on this
                    // follower: resolve it so the CREATE gets a fresh
                    // directory, exactly as on the leader.
                    self.resolve_pending_drop_for_create(name)?;
                    let handle = self.make_table_handle_cluster_pk(
                        name.clone(),
                        schema.clone(),
                        cluster_by.clone(),
                        pk_names.clone(),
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
                        if !primary_key.is_empty() {
                            if let Some(root) = self.root() {
                                crate::sql::keyed::write_primary_key_file(root, name, primary_key)?;
                            }
                        }
                    }
                }
            }
            RecordKind::DropTable { name } => {
                // Stale ancestors are skipped whole at the apply entry
                // point (durable epoch map), so a DROP reaching here is
                // current: remove the table if it is present.
                if let Ok(handle) = self.lookup_table(name) {
                    if !handle.is_in_memory() {
                        if let Some(root) = self.root() {
                            let root = root.to_path_buf();
                            handle.remove_disk_partitions(&root)?;
                            crate::sql::constraints::remove_constraints_file(&root, name);
                        }
                    }
                    self.remove_table(name);
                }
                self.catalog_object_dropped_applied(name);
                // Missing table: idempotent no-op.
            }
            RecordKind::CreateView { name, query } => {
                // Views replicate as definition text (kinds 27/28;
                // older binaries refuse them as CorruptLog — see
                // USER-GUIDE). Apply stores the definition in the
                // same registry + `.views/<name>.sql` file a
                // standalone CREATE VIEW writes.
                self.store_view(name, query)?;
            }
            RecordKind::DropView { name } => {
                self.remove_view(name);
                self.catalog_object_dropped_applied(name);
            }
            RecordKind::RoleCatalog { text } => {
                self.apply_role_catalog_text(text)?;
            }
            RecordKind::CreateFunction { name, definition } => {
                // Functions replicate as definition text (kind 29;
                // older binaries refuse it as CorruptLog — see
                // USER-GUIDE). Apply parses and stores it in the
                // same registry + `.functions/` file a standalone
                // CREATE FUNCTION writes.
                //
                // Fail-soft (review F1): a definition that cannot
                // be parsed/applied (e.g. a kind-29 record written
                // by a pre-fix binary whose rendering did not
                // round-trip) is skipped with a loud warning
                // instead of failing apply — failing here poisons
                // the leader and, because the record replays at
                // open, makes the data directory unopenable.
                // Leaders validate round-tripping before logging
                // (`UserFunction::check_roundtrip`), so new records
                // always apply; this path only absorbs legacy or
                // hand-corrupted records. The cost is divergence
                // (this node lacks the function) surfaced on
                // stderr, strictly better than a bricked node.
                let applied = (|| -> Result<()> {
                    let func = crate::sql::udf::UserFunction::parse_definition(definition)?;
                    if func.name != *name {
                        return Err(Error::CorruptLog(format!(
                            "CreateFunction name {name:?} does not match definition for {:?}",
                            func.name
                        )));
                    }
                    self.store_user_function(&func)
                })();
                if let Err(e) = applied {
                    eprintln!(
                        "warning: skipping unappliable CreateFunction record for {name:?} \
                         (function will be missing on this node): {e}"
                    );
                }
            }
            RecordKind::DropFunction { name, signature } => {
                self.remove_user_function_by_signature_str(name, signature);
                self.catalog_object_dropped_applied(&format!("func:{name}"));
            }
            RecordKind::CreateIndex { name, definition } => {
                // Indexes replicate as definition text (kinds
                // 31/32; older binaries refuse them as
                // CorruptLog — see USER-GUIDE). Apply stores the
                // definition in the same registry +
                // `.indexes/<name>.sql` file a standalone CREATE
                // INDEX writes; derived structures (`.gidx`,
                // entry caches) rebuild lazily from partition
                // data, never from a shipped file.
                //
                // Fail-soft like CreateFunction: leaders validate
                // before logging (including UNIQUE over live
                // data), so new records always parse; this path
                // only absorbs legacy/hand-corrupted records
                // instead of bricking the node at replay.
                let applied = (|| -> Result<()> {
                    let def = crate::sql::indexes::IndexDef::parse_definition(definition)?;
                    if def.name != *name {
                        return Err(Error::CorruptLog(format!(
                            "CreateIndex name {name:?} does not match definition for {:?}",
                            def.name
                        )));
                    }
                    self.store_index(&def)?;
                    Ok(())
                })();
                if let Err(e) = applied {
                    eprintln!(
                        "warning: skipping unappliable CreateIndex record for {name:?} \
                         (index will be missing on this node): {e}"
                    );
                }
            }
            RecordKind::DropIndex { name } => {
                self.remove_index(name);
            }
            RecordKind::MatViewPublish {
                name,
                physical,
                populated,
                auto_refresh_secs,
                last_refresh_ms,
                invalid,
                query,
                sources,
                key_columns,
                watermarks,
            } => {
                // Materialized-view publish (kind 34): the
                // staging table `physical` already holds the new
                // contents (ordinary CreateTable/Append records
                // applied before this one); replicas NEVER
                // recompute the defining query. Apply persists
                // the registry record and atomically swaps the
                // staging handle in under the logical name.
                let def = crate::sql::matview::MatViewDef {
                    name: name.clone(),
                    query_sql: query.clone(),
                    sources: sources.clone(),
                    populated: *populated,
                    current_physical: physical.clone(),
                    auto_refresh_secs: if *auto_refresh_secs == 0 {
                        None
                    } else {
                        Some(*auto_refresh_secs)
                    },
                    key_columns: key_columns.clone(),
                    watermarks: watermarks
                        .iter()
                        .map(|w| crate::sql::matview::Watermark {
                            table: w.table.clone(),
                            date: w.date.clone(),
                            rows: w.rows,
                            gen: w.gen,
                        })
                        .collect(),
                    invalid: if invalid.is_empty() {
                        None
                    } else {
                        Some(invalid.clone())
                    },
                    last_refresh_ms: *last_refresh_ms,
                };
                // Restart window (see
                // `reconstruct_matview_staging_for_publish`): a
                // follower killed after the staging APPENDs applied
                // but before this PUBLISH restarts with the staging
                // build swept by discovery, so the physical table is
                // absent here although its CREATE and APPENDs are in
                // the local WAL. Rebuild it (and replay its appends)
                // so this publish ends exactly as a from-scratch
                // replay of the same records ends. When no eligible
                // handle exists and reconstruction is impossible,
                // `apply_matview_publish` fails loudly before storing
                // the definition — never a silent stale/empty view.
                if def.current_physical != def.name
                    && self.lookup_table(&def.current_physical).is_err()
                    && !self
                        .lookup_table(&def.name)
                        .map(|h| h.name() == def.current_physical)
                        .unwrap_or(false)
                {
                    self.reconstruct_matview_staging_for_publish(
                        &def.current_physical,
                        record_seq,
                    )?;
                }
                self.apply_matview_publish(&def)?;
            }
            RecordKind::DropMatView { name } => {
                self.apply_drop_matview(name)?;
            }
            RecordKind::RenameMatView { old, new } => {
                self.apply_rename_matview(old, new)?;
            }
            RecordKind::SetTableConstraints { table, payload } => {
                // Kind 33: install the enforcement state on every node
                // from the serialized payload. The matching CreateTable /
                // AlterTable entry precedes this one in the same batch,
                // so the table exists when replay applies it. Leaders
                // validate before logging; fail softly on a stale or
                // hand-corrupted record so replay never bricks a node.
                let state = crate::sql::catalog_meta::EnforcementState::from_text(payload);
                if let Err(e) = crate::sql::constraints::publish_enforcement(self, table, state) {
                    eprintln!(
                        "warning: skipping unappliable SetTableConstraints record for {table:?}: {e}"
                    );
                }
            }
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } => {
                return Ok(self
                    .apply_append(table, *date, *start_row, columns, record_seq)?
                    .into_iter()
                    .collect());
            }
            RecordKind::TxBegin {
                txid,
                table,
                schema_version,
                purpose,
            } => {
                self.apply_tx_begin(record_seq, *txid, table, *schema_version, *purpose)?;
            }
            RecordKind::TxChunk {
                txid,
                chunk_seq,
                partitions,
            } => {
                self.apply_tx_chunk(*txid, *chunk_seq, partitions)?;
            }
            RecordKind::TxCommit {
                txid,
                table,
                schema_version,
                partitions,
            } => {
                // Byte moves happen inside; publish targets are
                // published by apply_log_record_inner after the
                // whole record succeeds (deferred publish, §3.6).
                let targets =
                    self.apply_tx_commit(*txid, table, *schema_version, partitions, record_seq)?;
                // Heal-marker lifecycle (#383): a landed TxCommit
                // advances/clears the marker exactly like an Append
                // land in `apply_append`. Discarded commits (dropped
                // table, schema change, closed partition) return no
                // targets and advance nothing; already-merged redos
                // also return none (their first land advanced it).
                // Without this, a COPY-only partition healed to an
                // understated proof kept a stale proven-0 marker
                // after catch-up re-landed its rows.
                for (_handle, date, end) in &targets {
                    self.advance_heal_proof(table, *date, record_seq, *end as u64);
                }
                return Ok(targets);
            }
            RecordKind::TxAbort { txid } => {
                self.apply_tx_abort(*txid)?;
            }
            RecordKind::ClosePartition { table, date } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // A seal-performing close must defer while an
                    // in-place tx tail is open on this partition
                    // (seal permutation would scramble the tail).
                    if self.tx_must_defer_seal(&handle, *date) {
                        self.tx_defer_close(table, *date, record_seq);
                        return Ok(Vec::new());
                    }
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
                    } else if self.overlay_commits_after(&handle, table, *date, record_seq) {
                        // Replay behind disk state (see
                        // `overlay_commits_after`): the first apply
                        // of this close sealed with no overlay live,
                        // so the seal part must not vacuum-filter the
                        // later commits' tombstones now. Flush and
                        // mark closed only; the later records replay
                        // positionally against the untouched body.
                        handle.close_partition_date_no_seal(*date)?;
                    } else {
                        handle.close_partition_date(*date)?;
                    }
                }
                // Missing table: idempotent no-op (close of a dropped table).
            }
            RecordKind::SealPartition {
                table,
                date,
                target_rows,
                expected_epoch,
            } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // Defer while an in-place tx tail is open here:
                    // sealing permutes all physical rows, and a
                    // later abort-truncate to `start_row` would cut
                    // the wrong rows. Drained at tx resolution
                    // (tx.rs); a crash loses the deferral but the
                    // logical state is identical (seal is physical
                    // only), and the WAL record replays first. The
                    // deferral carries the record's fence
                    // (target rows/epoch/seq): the drained build must
                    // target the log position, not whatever tail is
                    // live when the tx resolves.
                    if self.tx_must_defer_seal(&handle, *date) {
                        self.tx_defer_seal(table, *date, *target_rows, *expected_epoch, record_seq);
                        return Ok(Vec::new());
                    }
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
                            // Record-fence epoch check (disk tables):
                            // the live epoch reaching `expected_epoch`
                            // means this seal already published (e.g.
                            // a restart replaying past a publish whose
                            // checkpoint lagged) — scheduling again
                            // would bump generation/epoch and sort the
                            // live tail into the body on this node
                            // only. An epoch that is neither the
                            // expected one nor its predecessor means
                            // local layout history diverged from the
                            // leader's: fence for snapshot resync,
                            // never guess.
                            let mut already_published = false;
                            if !handle.is_in_memory() {
                                if let Some(expected) = expected_epoch {
                                    let live_epoch =
                                        handle.current_layout_desc_for_date(*date)?.epoch;
                                    if live_epoch >= *expected {
                                        already_published = true;
                                    } else if live_epoch + 1 != *expected {
                                        return Err(self.layout_mismatch(
                                            record_seq,
                                            &format!(
                                                "SealPartition for {table:?} at {date} expects \
                                                 layout epoch {expected}, live epoch is \
                                                 {live_epoch}"
                                            ),
                                        ));
                                    }
                                }
                            }
                            if !already_published {
                                // Background build: applying the log record is
                                // short on every node; the streaming rewrite
                                // runs off the apply path (bg-seal module).
                                // Replicas still seal only through the log.
                                crate::bg_seal::schedule_handle_at(
                                    Arc::clone(&handle),
                                    *date,
                                    false,
                                    record_seq,
                                    *target_rows,
                                    *expected_epoch,
                                )?;
                            }
                        }
                        Err(e) => eprintln!(
                            "[repl] skipping invalid SealPartition for {table:?} at {date}: {e}"
                        ),
                    }
                }
                // Missing table: idempotent no-op (seal of a dropped table).
            }
            RecordKind::CompressPartition {
                table,
                date,
                source_desc,
                expected_desc,
                suite,
                plan_id,
            } => {
                // COMPRESSION §8.4 fence: verify the source layout
                // at apply; the deterministic re-encode and its
                // codec_crc/expected-descriptor requirement run in
                // the background compress job (#447), which refuses
                // to publish any generation whose codec_crc differs
                // from the leader's expected descriptor and records
                // the mismatch as a settled error under the record's
                // seal-watermark clamp — a divergent node never
                // publishes, never silently applies. Replay/skip
                // arms below are unchanged and still fence
                // synchronously on the exact post-state descriptor.
                // Missing table: poison-skip no-op (dropped table).
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_in_memory() {
                        eprintln!(
                            "[repl] skipping CompressPartition for in-memory table {table:?} at {date}"
                        );
                    } else if *suite != crate::compress::SUITE_VERSION {
                        return Err(self.layout_mismatch(
                            record_seq,
                            &format!(
                                "CompressPartition for {table:?} at {date} names unknown codec suite {suite}"
                            ),
                        ));
                    } else {
                        // Justified supersession: a lagged-checkpoint
                        // restart replays this record against a disk
                        // state a LATER log event already published.
                        // The fence accepts the live descriptor only
                        // when every field is explained — by this
                        // record's expected post-state identity
                        // (`body_rows`/`parted_crc` never move under a
                        // compress), by a later WAL record
                        // (`wal_layout_explains`: a later
                        // CompressPartition naming this exact
                        // descriptor, or a SealPartition fencing this
                        // exact epoch), by the live generation itself
                        // (derived body/parted/rows, computed codec
                        // over the live manifest/containers,
                        // `.checksums` sidecar), or by the legacy
                        // pins below. Anything else fences with the
                        // pre-existing messages: fail closed. (#197
                        // round 1 accepted any epoch-ahead descriptor
                        // with matching rows/parted and a
                        // genuine-looking codec; #204 showed that
                        // ignores `body_crc`, accepts an arbitrary
                        // raw `body_crc` at epoch+2, and serves a
                        // foreign compressed generation wholesale.
                        // The WAL lookahead pins the descriptor to
                        // the record that published it.)
                        //
                        // * Compressed live generation: `codec_crc`
                        //   must equal the codec computed from the
                        //   live manifest/containers (which CRC-checks
                        //   every encoded payload, so a flipped or
                        //   truncated container fences — and a codec
                        //   open-time heal merely rewrote to the
                        //   computed value is NOT accepted on that
                        //   ground alone). Accept iff a later
                        //   CompressPartition expected_desc is exactly
                        //   the live descriptor (the #197 shape:
                        //   COMPRESS -> ALTER -> [SEAL] -> COMPRESS;
                        //   that record explains epoch, body_crc and
                        //   codec_crc/`plan_id`), or the legacy
                        //   seal-heal pin: same codec as this record's
                        //   expected post-state (== `plan_id`) with
                        //   `body_crc` either the expected content CRC
                        //   or exactly the run-based derivation from
                        //   the live generation (all fields). The heal
                        //   shape is reachable only from
                        //   directories/logs written by the pre-fix
                        //   binary; it is pinned exactly, not loosened.
                        // * Raw live generation: no encoded `<col>.cz`
                        //   containers may sit in it (a compressed
                        //   generation whose `.compression` manifest
                        //   was deleted is not a raw generation).
                        //   Accept iff a later CompressPartition
                        //   expected_desc is exactly the live
                        //   descriptor (root `.layout` left naming
                        //   that post-state over the raw rebuild a
                        //   further ALTER flipped in), or a later
                        //   SealPartition fences exactly `live.epoch`
                        //   AND the descriptor is the seal-published
                        //   raw shape (codec 0; body/parted/rows
                        //   exactly the derivation from the live
                        //   generation over the current schema), or
                        //   the legacy raw-preserved pin:
                        //   rows/parted/body/codec exactly the
                        //   recorded source identity AND `body_crc`
                        //   exactly the content CRC derived from the
                        //   live raw generation (the bytes on disk
                        //   are the recorded body, not merely a
                        //   copied descriptor field).
                        //
                        // Byte identity (#207): descriptor pins alone
                        // do not tie the live generation's bytes to
                        // the log — a wholesale foreign generation
                        // (another table's files with its own
                        // consistent `.checksums`, and for small
                        // partitions an identical all-Raw manifest
                        // whose codec_crc covers no column bytes)
                        // satisfies every field pin. So a
                        // compress-explained supersession additionally
                        // requires (a) the derived-from-live
                        // `parted_crc`/`body_rows` to equal the live
                        // descriptor, and (b) the seal body CRC
                        // recorded in that descriptor to recompute
                        // from the live decoded bytes (surviving
                        // columns) plus WAL append values matched by
                        // body position (dropped/retyped columns) —
                        // see `wal_seal_body_pin`. Residuals, stated
                        // plainly: a column ADDed after the seal is
                        // not part of the seal CRC, so its final bytes
                        // are pinned only by the parted/codec pins;
                        // a retyped column's final bytes are not
                        // compared against a cast of its append
                        // values (the CRC pins the pre-retype
                        // segment). Both can only carry values the
                        // corresponding ALTER published, and a foreign
                        // generation still has to match the seal CRC
                        // over every surviving column.
                        let wal_explains = |live: &crate::partition::LayoutDesc| {
                            let Some(state) = self.replication() else {
                                return (false, false, None);
                            };
                            let Some(wal) = state.wal() else {
                                return (false, false, None);
                            };
                            wal_layout_explains(&wal, table, *date, live, record_seq)
                        };
                        // Byte-identity pin for a compress-explained
                        // supersession (#207): the later record naming
                        // the descriptor is necessary but not sufficient
                        // — a wholesale foreign generation (its own
                        // consistent `.checksums`, an identical all-Raw
                        // manifest) satisfies every descriptor pin while
                        // serving another table's bytes. The seal body
                        // CRC recorded in the live descriptor must
                        // recompute from the live bytes + the WAL (see
                        // `wal_seal_body_pin`). Fail closed on `None`.
                        let wal_content_pin = |live: &crate::partition::LayoutDesc,
                                               expl_seq: Option<u64>,
                                               part_root: &std::path::Path,
                                               storage: &std::path::Path,
                                               schema: &[crate::types::ColumnDef],
                                               compressed: bool|
                         -> Option<bool> {
                            let expl_seq = expl_seq?;
                            let state = self.replication()?;
                            let wal = state.wal()?;
                            wal_seal_body_pin(
                                &wal, table, *date, part_root, storage, schema, live, expl_seq,
                                compressed,
                            )
                        };
                        let seal_heal_superseded = |live: &crate::partition::LayoutDesc| {
                            if live.epoch <= expected_desc.epoch {
                                return false;
                            }
                            if live.body_rows != expected_desc.body_rows
                                || live.parted_crc != expected_desc.parted_crc
                            {
                                return false;
                            }
                            let Some((part_root, schema)) = handle.vacuum_root_schema(*date) else {
                                return false;
                            };
                            let storage = crate::partition::resolve_storage_dir(&part_root);
                            // Hard `.checksums` corruption (malformed
                            // sidecar / checkpointed bytes no longer
                            // matching it) is never a justified
                            // supersession. Absent/short/prefix-only
                            // sidecars report Ok (unverified), exactly
                            // as the recovery gate treats them.
                            if crate::partition::verify_partition_checksums(&storage, &schema)
                                .is_err()
                            {
                                return false;
                            }
                            let derived = crate::partition::derive_layout_desc(&part_root).ok();
                            let derived_body_matches = derived.as_ref().is_some_and(|d| {
                                d.body_crc == live.body_crc
                                    && d.parted_crc == live.parted_crc
                                    && d.body_rows == live.body_rows
                            });
                            let derived_full_matches = derived.as_ref().is_some_and(|d| {
                                derived_body_matches && d.codec_crc == live.codec_crc
                            });
                            // The `.parted` offsets file is pinned by
                            // the descriptor in every supersession
                            // shape: a foreign generation's offsets
                            // differ from the victim descriptor's
                            // `parted_crc` even when its sidecar and
                            // manifest travel with it (#207 probe).
                            let parted_pin = derived.as_ref().is_some_and(|d| {
                                d.parted_crc == live.parted_crc && d.body_rows == live.body_rows
                            });
                            match crate::partition::CompressionPlan::load(&storage, &schema) {
                                Ok(Some(plan)) => {
                                    if !plan
                                        .computed_codec_crc(&storage, &schema)
                                        .map(|c| c == live.codec_crc)
                                        .unwrap_or(false)
                                    {
                                        return false;
                                    }
                                    let (compress_explained, _seal_explained, expl_seq) =
                                        wal_explains(live);
                                    if compress_explained {
                                        return parted_pin
                                            && wal_content_pin(
                                                live, expl_seq, &part_root, &storage, &schema, true,
                                            ) == Some(true);
                                    }
                                    // Legacy seal-heal pin (see the
                                    // shape comment above). Byte identity
                                    // for this pre-#197 shape rests on
                                    // the computed-codec pin plus the
                                    // parted pin; the content pin is not
                                    // required here because the healed
                                    // descriptor's `body_crc` is the
                                    // run-based derivation, not a seal
                                    // content CRC.
                                    parted_pin
                                        && live.codec_crc == *plan_id
                                        && live.codec_crc == expected_desc.codec_crc
                                        && (live.body_crc == expected_desc.body_crc
                                            || derived_full_matches)
                                }
                                Ok(None) => {
                                    // Encoded containers in a supposedly
                                    // raw generation: a compressed
                                    // generation missing its manifest,
                                    // never a legitimate raw rebuild.
                                    if schema.iter().any(|def| {
                                        storage
                                            .join(crate::compress::cz_file_name(&def.name))
                                            .exists()
                                    }) {
                                        return false;
                                    }
                                    let (compress_explained, seal_explained, expl_seq) =
                                        wal_explains(live);
                                    if compress_explained {
                                        return parted_pin
                                            && wal_content_pin(
                                                live, expl_seq, &part_root, &storage, &schema,
                                                false,
                                            ) == Some(true);
                                    }
                                    if seal_explained && live.codec_crc == 0 && derived_body_matches
                                    {
                                        return true;
                                    }
                                    // Legacy raw-preserved pin (see
                                    // the shape comment above).
                                    live.body_rows == source_desc.body_rows
                                        && live.parted_crc == source_desc.parted_crc
                                        && live.body_crc == source_desc.body_crc
                                        && live.codec_crc == source_desc.codec_crc
                                        && derived_body_matches
                                }
                                Err(_) => false,
                            }
                        };
                        // Cheap `.parted` pin for the exact-post
                        // arms below: the live offsets file must
                        // hash to the descriptor's `parted_crc`
                        // (a foreign generation's offsets differ
                        // even when its manifest/sidecar travel).
                        let desc_parted_pin = |desc: &crate::partition::LayoutDesc| -> bool {
                            if desc.body_rows == 0 && desc.parted_crc == 0 {
                                return true;
                            }
                            let Some((proot, _)) = handle.vacuum_root_schema(*date) else {
                                return false;
                            };
                            let storage = crate::partition::resolve_storage_dir(&proot);
                            let Some(cluster) = crate::attributes::read_cluster(&proot) else {
                                return false;
                            };
                            match PartedIndex::load(&storage, &cluster) {
                                Ok(Some(pi)) => {
                                    if pi.body_rows() as u64 != desc.body_rows {
                                        return false;
                                    }
                                    let mut buf = Vec::with_capacity(pi.offsets().len() * 8);
                                    for &o in pi.offsets() {
                                        buf.extend_from_slice(&o.to_le_bytes());
                                    }
                                    crate::partition::crc32c_fast(&buf) == desc.parted_crc
                                }
                                _ => false,
                            }
                        };
                        match handle.validate_compressible(*date) {
                            Ok(None) => {
                                // Already compressed: idempotent replay
                                // iff the live descriptor is exactly the
                                // expected post-event descriptor, or it
                                // is the seal-heal supersession above.
                                // At the expected epoch itself the
                                // payload must match exactly — same
                                // epoch with a different codec/body is
                                // a genuinely different layout and
                                // fences loudly.
                                let cur = handle.current_layout_desc_for_date(*date)?;
                                let exact_post = cur == *expected_desc
                                    && cur.codec_crc == *plan_id
                                    && desc_parted_pin(&cur);
                                let superseded = seal_heal_superseded(&cur);
                                if exact_post || superseded {
                                    if superseded {
                                        eprintln!(
                                            "[repl] CompressPartition replay for {table:?} at {date} \
                                             already superseded by later layout epoch {} (expected {})",
                                            cur.epoch, expected_desc.epoch
                                        );
                                    }
                                } else {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition replay for {table:?} at {date}: live layout {cur:?} != expected {expected_desc:?}"
                                        ),
                                    ));
                                }
                            }
                            Ok(Some(src)) => {
                                // Already-applied replay over a raw live
                                // generation: the persisted descriptor is
                                // exactly this event's post-state (a later
                                // ALTER flipped a rebuilt raw generation
                                // over the compressed one without
                                // rewriting `.layout`), or it is the
                                // seal-heal supersession (see the
                                // `Ok(None)` arm). Same-epoch mismatches
                                // and unjustified epoch-ahead layouts
                                // still fence below.
                                let already_post = src == *expected_desc
                                    && src.codec_crc == *plan_id
                                    && desc_parted_pin(&src);
                                let superseded = seal_heal_superseded(&src);
                                if already_post || superseded {
                                    eprintln!(
                                        "[repl] CompressPartition replay for {table:?} at {date} \
                                         already applied over raw generation (live epoch {}, expected {})",
                                        src.epoch, expected_desc.epoch
                                    );
                                } else if src != *source_desc {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition for {table:?} at {date}: source layout {src:?} != recorded {source_desc:?}"
                                        ),
                                    ));
                                } else {
                                    // #447: schedule the background
                                    // compress instead of encoding
                                    // synchronously inside apply (the
                                    // stall grew with partition size
                                    // and blocked every record queued
                                    // behind this one). The fences that
                                    // ran here stay, moved to where
                                    // they are still O(1)-at-apply:
                                    // source_desc equality above (this
                                    // arm), and the codec_crc fence
                                    // inside the build on the in-memory
                                    // encode, before publish
                                    // (`CompressOptions::expected_codec_crc`)
                                    // plus the worker's post-publish
                                    // descriptor check. A divergent
                                    // node therefore never publishes;
                                    // its settled error + seal clamp
                                    // keep the record replayable and
                                    // uncertified. Same-partition
                                    // appends wait the job out at the
                                    // apply barrier; later positional
                                    // records settle it before applying.
                                    crate::bg_compress::schedule_handle_at(
                                        Arc::clone(&handle),
                                        *date,
                                        *source_desc,
                                        *expected_desc,
                                        *suite,
                                        *plan_id,
                                        record_seq,
                                    )?;
                                }
                            }
                            Err(e) => {
                                // Already-applied replay behind disk
                                // state: the live descriptor is exactly
                                // this record's post-state (or its
                                // justified seal-heal supersession),
                                // but `validate_compressible` refuses
                                // locally for a reason that postdates
                                // the record in the log — a DELETE's
                                // tombstone already on disk, or a
                                // later ALTER growing the schema past
                                // the compression manifest. The first
                                // apply succeeded from the same
                                // descriptor pin the arms above use,
                                // so accept it here too instead of
                                // fail-stopping a replay that is
                                // positionally idempotent. Any other
                                // live layout still fences with the
                                // local refusal.
                                let already_post = handle
                                    .current_layout_desc_for_date(*date)
                                    .map(|cur| {
                                        (cur == *expected_desc
                                            && cur.codec_crc == *plan_id
                                            && desc_parted_pin(&cur))
                                            || seal_heal_superseded(&cur)
                                    })
                                    .unwrap_or(false);
                                if !already_post {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition for {table:?} at {date} not compressible locally: {e}"
                                        ),
                                    ));
                                }
                                eprintln!(
                                    "[repl] CompressPartition replay for {table:?} at {date} \
                                     already applied (live layout is the expected post-state) \
                                     despite local refusal: {e}"
                                );
                            }
                        }
                    }
                }
            }
            RecordKind::VacuumPartition {
                table,
                date,
                source_desc,
                deleted_txid,
                deleted_count,
                updated_txid,
                deleted_crc32c,
                updated_crc32c,
                post_body_rows,
                post_parted_crc,
            } => {
                // DELETE §9 fence, #404 F1+#456 shape: verify the
                // source layout, the tombstone/UPDATE overlay
                // identities and their stored pointer CRCs (all fixed
                // by earlier records, O(1) to read), then schedule the
                // bg build. No predicted post-state descriptor is
                // computed here — predicting it rewrote every survivor
                // column inside apply, under the table lock INSERTs
                // take, on every node. The stored bitmap/patch CRCs
                // fence a node whose overlay *bytes* differ (same
                // txid/popcount) at this log position — the check
                // main's predicted descriptor used to make — without
                // reading a column byte.
                // Missing table: poison-skip no-op (dropped table).
                // In-memory: successful no-op (DELETE reclaims there;
                // the leader never logs a record for mem tables).
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_in_memory() {
                        eprintln!(
                            "[repl] skipping VacuumPartition for in-memory table {table:?} at {date}"
                        );
                    } else {
                        let cur = handle.current_layout_desc_for_date(*date)?;
                        if cur.epoch > source_desc.epoch {
                            // Already-published replay: skip ONLY when
                            // the live layout is verifiably this
                            // vacuum's output (#456 — an unconditional
                            // epoch skip also accepted a divergent
                            // local publish). The record carries the
                            // post-vacuum body_rows/parted_crc derived
                            // from stored offsets + bitmap; a
                            // generation published from different
                            // survivors has different parted offsets.
                            // 0/0 means no parted index survives (plain
                            // raw / unclustered compressed / cluster
                            // bake): no stored post-state value exists
                            // for those kinds, so epoch+1 alone is the
                            // check — main's exact behaviour there.
                            let post_matches = cur.epoch == source_desc.epoch.saturating_add(1)
                                && ((*post_body_rows == 0 && *post_parted_crc == 0)
                                    || (cur.body_rows == *post_body_rows
                                        && cur.parted_crc == *post_parted_crc));
                            if !post_matches {
                                return Err(self.layout_mismatch(
                                    record_seq,
                                    &format!(
                                        "VacuumPartition for {table:?} at {date}: source layout {cur:?} != recorded {source_desc:?} \
                                         (epoch advanced past the vacuum without its post-state \
                                         body_rows={post_body_rows} parted_crc={post_parted_crc:08x})"
                                    ),
                                ));
                            }
                            // Verified already-published: a restart
                            // replay behind disk state must not
                            // schedule a second epoch+1 publish.
                        } else if cur != *source_desc {
                            return Err(self.layout_mismatch(
                                record_seq,
                                &format!(
                                    "VacuumPartition for {table:?} at {date}: source layout {cur:?} != recorded {source_desc:?}"
                                ),
                            ));
                        } else {
                            // Overlay-identity fence: the local
                            // tombstone state (txid + popcount) and
                            // UPDATE overlay (txid) must be exactly
                            // the ones the leader fenced at this log
                            // position. Reading them validates the
                            // pointer states but touches no column
                            // byte (the bg build re-reads its fence).
                            let local = handle
                                .vacuum_root_schema(*date)
                                .ok_or_else(|| {
                                    self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "VacuumPartition for {table:?} at {date} not vacuumable locally: no partition root"
                                        ),
                                    )
                                })
                                .and_then(|(root, schema)| {
                                    crate::vacuum::vacuum_fence_of(
                                        &root,
                                        &schema,
                                        handle.schema_version(),
                                    )
                                    .map_err(|e| {
                                        self.layout_mismatch(
                                            record_seq,
                                            &format!(
                                                "VacuumPartition for {table:?} at {date} not vacuumable locally: {e}"
                                            ),
                                        )
                                    })
                                })?;
                            let local_deleted_txid = local.deleted.as_ref().map(|d| d.txid);
                            let local_deleted_count =
                                local.deleted.as_ref().map_or(0, |d| d.deleted_count as u64);
                            let local_updated_txid = local.updated.as_ref().map(|u| u.txid);
                            // Stored pointer CRCs (#456): bitmap CRC
                            // over the loaded bitmap bytes (the same
                            // value the `.deleted` pointer stores;
                            // whole mode is empty ⇒ 0) and the patch
                            // CRC carried on the loaded updated state.
                            let local_deleted_crc = local
                                .deleted
                                .as_ref()
                                .map_or(0, |d| crate::partition::crc32c_fast(&d.bitmap) as u64);
                            let local_updated_crc =
                                local.updated.as_ref().map_or(0, |u| u.file_crc32c as u64);
                            if local_deleted_txid != *deleted_txid
                                || local_deleted_count != *deleted_count
                                || local_updated_txid != *updated_txid
                                || local_deleted_crc != *deleted_crc32c
                                || local_updated_crc != *updated_crc32c
                            {
                                return Err(self.layout_mismatch(
                                    record_seq,
                                    &format!(
                                        "VacuumPartition for {table:?} at {date}: overlay identity mismatch \
                                         (local deleted_txid={local_deleted_txid:?} deleted_count={local_deleted_count} \
                                         deleted_crc32c={local_deleted_crc:016x} updated_txid={local_updated_txid:?} \
                                         updated_crc32c={local_updated_crc:016x} != recorded \
                                         deleted_txid={deleted_txid:?} deleted_count={deleted_count} \
                                         deleted_crc32c={deleted_crc32c:016x} updated_txid={updated_txid:?} \
                                         updated_crc32c={updated_crc32c:016x})"
                                    ),
                                ));
                            }
                            if self.tx_must_defer_seal(&handle, *date) {
                                self.tx_defer_vacuum(table, *date, record_seq);
                            } else {
                                crate::bg_vacuum::schedule_handle_at(
                                    Arc::clone(&handle),
                                    *date,
                                    false,
                                    record_seq,
                                )?;
                            }
                        }
                    }
                }
            }
            // Schema-change records (design §5.1, kinds 14–16):
            // build+publish in `crate::schema_alter` (task B4),
            // idempotent per §5.2 version/existence rules there.
            RecordKind::AlterTable {
                txid,
                table,
                expected_version,
                final_schema,
                final_cluster_by,
                ops,
            } => {
                crate::schema_alter::apply_alter_table_record(
                    self,
                    *txid,
                    table,
                    *expected_version,
                    final_schema,
                    final_cluster_by.as_deref(),
                    ops,
                    record_seq,
                )?;
                // Dependent materialized views re-validate their
                // defining queries against the new schema (a view
                // whose query no longer plans is marked invalid).
                self.matview_on_source_altered(table);
            }
            RecordKind::RenameTable {
                txid,
                table_id,
                old_name,
                new_name,
            } => {
                // Index definitions follow their table (names
                // unchanged, caches dropped and rebuilt lazily).
                // Retarget BEFORE the rename apply: it swaps handles
                // via `remove_table(old)`, whose index cleanup must
                // find the definitions already pointing at the new
                // name.
                self.rename_indexes_for_table(old_name, new_name);
                crate::schema_alter::apply_rename_table_record(
                    self, *txid, *table_id, old_name, new_name, record_seq,
                )?;
                // Dependent materialized views follow the rename
                // (source lists + defining-query text).
                self.matview_on_source_renamed(old_name, new_name);
                self.catalog_object_renamed_applied(old_name, new_name);
            }
            RecordKind::RepairPartitions {
                txid,
                table,
                schema_version,
            } => {
                crate::schema_alter::apply_repair_record(
                    self,
                    *txid,
                    table,
                    *schema_version,
                    record_seq,
                )?;
            }
            RecordKind::DeleteCommit {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_delete_commit(*txid, table, *schema_version, partitions, record_seq)?;
            }
            RecordKind::UpdateCommit {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_update_commit(*txid, table, *schema_version, partitions, record_seq)?;
            }
            RecordKind::TxDmlCommit(commit) => {
                self.apply_tx_dml_commit(commit, record_seq)?;
            }
            RecordKind::DeleteBegin {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            } => {
                self.apply_delete_begin(
                    record_seq,
                    *txid,
                    table,
                    *schema_version,
                    *now_ns,
                    partitions,
                )?;
            }
            RecordKind::DeleteChunk {
                txid,
                date,
                offset,
                bytes,
            } => {
                self.apply_delete_chunk(record_seq, *txid, *date, *offset, bytes)?;
            }
            RecordKind::DeleteCommitMarker {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_delete_commit_marker(
                    *txid,
                    table,
                    *schema_version,
                    partitions,
                    record_seq,
                )?;
            }
            RecordKind::DeleteAbort { txid } => {
                self.apply_delete_abort(*txid)?;
            }
            RecordKind::Batch { .. } => {
                return Err(Error::CorruptLog("nested Batch entry reached apply".into()));
            }
            RecordKind::RaftMembership { .. } => {
                // Raft-mode membership log entry: column-store no-op
                // (membership is tracked by the Raft state machine).
            }
        }
        Ok(Vec::new())
    }

    /// Fence a replica that cannot apply a record because its local
    /// physical layout differs from the one the record's positions were
    /// computed under (design §1.7/§8.4.5). The reason is persisted, so
    /// a restart skips replay and resyncs from a snapshot instead of
    /// wedging on the same record. We still return `CorruptLog`: apply
    /// stops at this record and nothing from it is published.
    fn layout_mismatch(&self, record_seq: u64, reason: &str) -> Error {
        if let Some(state) = self.replication() {
            // A Raft node has no resync for this yet, so it must not be
            // marked as waiting for one: the error stops it.
            if state.role() == Role::Replica && !state.is_raft_mode() {
                let _ = state.note_layout_fence(record_seq, reason.to_string());
            }
        }
        Error::CorruptLog(reason.to_string())
    }

    /// Rebuild an open chunked DELETE's in-memory staging from this
    /// node's own WAL when replay starts at its `DeleteCommitMarker`
    /// (the persisted `applied_seq` can run ahead of the synced/seal
    /// floors that bound replay, skipping the `DeleteBegin`/`DeleteChunk`
    /// records below the marker). Scans backwards for the matching
    /// Begin, feeds every Chunk for the txid into a local staging copy,
    /// verifies it against the marker's metadata/bitmap lengths, and
    /// only then installs it. Missing or contradictory history returns
    /// `Ok(false)` so the caller keeps its loud `LogGap`.
    fn reconstruct_delete_staging_from_wal(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[super::record::DeletePartitionMeta],
        record_seq: u64,
    ) -> Result<bool> {
        use crate::sql::tx::{DeleteStaging, DeleteStagingPart};
        let Some(state) = self.replication() else {
            return Ok(false);
        };
        let Some(wal) = state.wal() else {
            return Ok(false);
        };
        let first = wal.first_seq();
        if record_seq <= first {
            return Ok(false);
        }
        let entries_of = |kind: &RecordKind| -> Vec<RecordKind> {
            match kind {
                RecordKind::Batch { entries } => entries.clone(),
                other => vec![other.clone()],
            }
        };
        // Newest Begin below the marker must be the one that created it.
        let mut begin_seq = None;
        let mut begin_table = String::new();
        let mut begin_schema = 0u64;
        let mut begin_metas: Vec<super::record::DeletePartitionMeta> = Vec::new();
        let mut seq = record_seq - 1;
        while let Some(record) = wal.read_at(seq)? {
            let mut found_begin = false;
            for entry in entries_of(&record.kind) {
                match entry {
                    RecordKind::DeleteBegin {
                        txid: t,
                        table: tb,
                        schema_version: sv,
                        partitions: metas,
                        ..
                    } if t == txid => {
                        begin_table = tb;
                        begin_schema = sv;
                        begin_metas = metas;
                        begin_seq = Some(seq);
                        found_begin = true;
                    }
                    RecordKind::DeleteAbort { txid: t }
                    | RecordKind::DeleteCommitMarker { txid: t, .. }
                        if t == txid =>
                    {
                        return Ok(false);
                    }
                    _ => {}
                }
            }
            if found_begin {
                break;
            }
            if seq == first {
                break;
            }
            seq -= 1;
        }
        let Some(begin_seq) = begin_seq else {
            return Ok(false);
        };
        if begin_table != table || begin_schema != schema_version {
            return Ok(false);
        }
        let mut parts = std::collections::BTreeMap::new();
        for p in &begin_metas {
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
        let mut cursor = begin_seq;
        while cursor < record_seq {
            let Some(record) = wal.read_at(cursor)? else {
                return Ok(false);
            };
            for entry in entries_of(&record.kind) {
                match entry {
                    RecordKind::DeleteBegin { txid: t, .. } if t == txid => {}
                    RecordKind::DeleteChunk {
                        txid: t,
                        date,
                        offset,
                        bytes,
                    } if t == txid => {
                        let Some(part) = parts.get_mut(&date) else {
                            return Ok(false);
                        };
                        let off = offset as usize;
                        let Some(end) = off.checked_add(bytes.len()) else {
                            return Ok(false);
                        };
                        if end > part.bitmap_len as usize {
                            return Ok(false);
                        }
                        if off == part.received.len() {
                            part.received.extend_from_slice(&bytes);
                        } else if end <= part.received.len() && part.received[off..end] == bytes[..]
                        {
                            // Exact re-delivery: already staged.
                        } else {
                            return Ok(false);
                        }
                    }
                    RecordKind::DeleteAbort { txid: t }
                    | RecordKind::DeleteCommitMarker { txid: t, .. }
                        if t == txid =>
                    {
                        return Ok(false);
                    }
                    _ => {}
                }
            }
            cursor += 1;
        }
        if parts.len() != partitions.len() {
            return Ok(false);
        }
        for p in partitions {
            let Some(part) = parts.get(&p.date) else {
                return Ok(false);
            };
            if part.layout != p.layout
                || part.snapshot_end != p.snapshot_end
                || part.deleted_count != p.deleted_count
                || part.bitmap_len != p.bitmap_len
                || part.received.len() as u64 != p.bitmap_len
            {
                return Ok(false);
            }
        }
        let staging = DeleteStaging {
            table: table.to_string(),
            schema_version,
            first_seq: begin_seq,
            partitions: parts,
        };
        self.install_reconstructed_delete_staging(txid, staging);
        Ok(true)
    }

    /// Prevalidate every layout-fenced entry of a `Batch` before any
    /// entry applies. Mirrors the layout fence of
    /// `apply_delete_commit` / `apply_update_commit`: positions
    /// computed under a different partition layout are refused. Running
    /// the check up front guarantees a mismatch leaves ZERO side
    /// effects from earlier batch entries (for example an already
    /// applied Append or a staged deletion), so the leader rollback can
    /// truncate the record and report a retryable `SchemaChanged`
    /// instead of poisoning the node.
    ///
    /// Missing tables, schema-version mismatches and in-memory handles
    /// are skipped: the per-entry apply paths already treat those as
    /// idempotent no-ops, and mem tables have no partition layouts.
    /// `DeleteCommitMarker` is only checked while its staging exists
    /// (duplicate markers are no-ops).
    fn prevalidate_batch_layouts(&self, entries: &[RecordKind], record_seq: u64) -> Result<()> {
        use crate::partition::current_layout_desc;
        let Some(root) = self.root() else {
            return Ok(());
        };
        let check_layout = |table: &str,
                            schema_version: u64,
                            date: Date,
                            expected: &crate::partition::LayoutDesc,
                            kind: &str|
         -> Result<()> {
            let Ok(handle) = self.lookup_table(table) else {
                return Ok(());
            };
            if handle.is_in_memory() || handle.schema_version() != schema_version {
                return Ok(());
            }
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(root, date),
            }?;
            let part_root = date_root.join(table);
            let live = current_layout_desc(&part_root)?;
            if live != *expected {
                let reason = format!(
                    "{kind} layout mismatch on table {table:?} date {date}: \
                     expected {expected:?}, found {live:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)"
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            Ok(())
        };
        for entry in entries {
            match entry {
                RecordKind::UpdateCommit {
                    txid,
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    for part in partitions {
                        // #474: same already-materialized exemption
                        // as `apply_update_commit` (a successor
                        // publish baked the patches while the
                        // persisted floors reverted below them).
                        let superseded = (|| {
                            let handle = self.lookup_table(table).ok()?;
                            if handle.is_in_memory() || handle.schema_version() != *schema_version {
                                return Some(true);
                            }
                            let date_root = match handle.tier_registry() {
                                Some(tiers) => tiers.date_root(part.date),
                                None => crate::tiering::date_root_on_disk(root, part.date),
                            }
                            .ok()?;
                            let part_root = date_root.join(table);
                            let live = current_layout_desc(&part_root).ok()?;
                            if live == part.layout {
                                return Some(true);
                            }
                            Some(update_commit_superseded_by_publish(
                                self, &handle, table, *txid, part, &live, &part_root, record_seq,
                            ))
                        })()
                        .unwrap_or(false);
                        if superseded {
                            continue;
                        }
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "UpdateCommit",
                        )?;
                    }
                }
                RecordKind::DeleteCommit {
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    for part in partitions {
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "DeleteCommit",
                        )?;
                    }
                }
                RecordKind::DeleteCommitMarker {
                    txid,
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    let Some(staging) = self.peek_delete_staging(*txid) else {
                        continue;
                    };
                    if staging.table != *table || staging.schema_version != *schema_version {
                        continue;
                    }
                    for part in partitions {
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "DeleteCommit",
                        )?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Apply one chunked `DeleteCommitMarker`: assemble each
    /// partition's bitmap from the staging fed by `DeleteBegin` /
    /// `DeleteChunk` records, then run the exact legacy
    /// `DeleteCommit` publish for it. Staging is kept installed (and
    /// the blocked watermark pinned at the Begin seq) until
    /// `apply_log_record_inner_impl` finalizes it AFTER the marker's
    /// checkpoint has persisted the synced/seal floors — releasing it
    /// earlier let a concurrent checkpoint persist `applied_seq` past
    /// the marker while those floors still stopped below it, so a
    /// restart replayed the marker with no Begin staging. A marker for
    /// an already-resolved txid is a duplicate-delivery no-op (staging
    /// was dropped by the first apply).
    fn apply_delete_commit_marker(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[super::record::DeletePartitionMeta],
        record_seq: u64,
    ) -> Result<()> {
        // A chunked DELETE whose staging was never rebuilt (the replay
        // started at its marker because the persisted floors split the
        // transaction) is reconstructed from its own WAL records below,
        // so an already-persisted bad watermark still boots and applies
        // the delete instead of wedging on "without a staged Begin".
        if self.peek_delete_staging(txid).is_none() && !self.delete_is_resolved(txid) {
            let _ = self.reconstruct_delete_staging_from_wal(
                txid,
                table,
                schema_version,
                partitions,
                record_seq,
            )?;
        }
        let Some(staging) = self.peek_delete_staging(txid) else {
            if self.delete_is_resolved(txid) {
                // Duplicate marker: advance the subscription watermark
                // past this seq like a fully-duplicate DeleteCommit.
                if let Ok(handle) = self.lookup_table(table) {
                    handle.publish_deleted_batch_at(&[], record_seq);
                }
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "DeleteCommitMarker seq {record_seq} for tx {txid} on {table:?} \
                 without a staged DeleteBegin (snapshot resync required)"
            )));
        };
        if staging.table != table || staging.schema_version != schema_version {
            return Err(Error::CorruptLog(format!(
                "DeleteCommitMarker for tx {txid} disagrees with staged begin \
                 ({} v{}, marker {table:?} v{schema_version})",
                staging.table, staging.schema_version
            )));
        }
        let mut assembled: Vec<DeletePartitionCommit> = Vec::with_capacity(partitions.len());
        for meta in partitions {
            let part = staging.partitions.get(&meta.date).ok_or_else(|| {
                Error::CorruptLog(format!(
                    "DeleteCommitMarker tx {txid} names unstaged partition {}",
                    meta.date
                ))
            })?;
            if part.layout != meta.layout
                || part.snapshot_end != meta.snapshot_end
                || part.deleted_count != meta.deleted_count
                || part.bitmap_len != meta.bitmap_len
            {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommitMarker tx {txid} partition {} metadata disagrees \
                     with staged begin",
                    meta.date
                )));
            }
            if part.received.len() as u64 != meta.bitmap_len {
                return Err(Error::LogGap(format!(
                    "DeleteCommitMarker tx {txid} partition {} staged {} of {} \
                     bitmap bytes (missing DeleteChunk records)",
                    meta.date,
                    part.received.len(),
                    meta.bitmap_len
                )));
            }
            assembled.push(DeletePartitionCommit {
                date: meta.date,
                layout: meta.layout,
                snapshot_end: meta.snapshot_end,
                deleted_count: meta.deleted_count,
                bitmap: part.received.clone(),
            });
        }
        self.apply_delete_commit(txid, table, schema_version, &assembled, record_seq)?;
        // Staging/blocked-anchor release is deferred until after the
        // marker checkpoint in apply_log_record_inner_impl.
        Ok(())
    }

    /// Apply one `DeleteCommit` (DELETE design §8.3). The WAL record is
    /// the durable marker: bitmaps and pointers are written here, on the
    /// leader and every follower through this one path, and replay is
    /// idempotent. A layout-descriptor mismatch is a fence (reported as
    /// `CorruptLog`, which makes a streaming follower re-bootstrap from
    /// a snapshot) — a bitmap is NEVER applied against a different
    /// layout, because its bits are node-local physical positions
    /// (§1.7/§8.4.5).
    fn apply_delete_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[DeletePartitionCommit],
        record_seq: u64,
    ) -> Result<()> {
        use crate::partition::{
            current_layout_desc, deleted_bitmap_file_name, live_generation_name, DeletedBitmap,
            DeletedPointer, DeletedState,
        };

        // A re-applied commit whose table name was reset later is
        // skipped whole at the apply entry point (durable epoch map). A
        // genuine layout mismatch here still fences for a snapshot.

        // Test-only crash point: the record is already WAL-durable, the
        // in-memory publish has not happened. A restart replays it and
        // the DELETE completes (all-or-nothing, §2.5/§18).
        crate::sql::exec::delete_fault_checkpoint(crate::sql::exec::DELETE_FAULT_AFTER_LOG)?;

        // Missing table (dropped meanwhile): poison-skip no-op, exactly
        // the TX-outcome rule the COPY substrate uses (§8.3). A stale
        // schema version likewise discards the whole commit (ALTER race,
        // §12) rather than applying bits computed against another shape.
        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        if handle.schema_version() != schema_version {
            return Ok(());
        }
        if handle.is_in_memory() {
            // Mem tables have no bitmap files: apply the leader's bitmaps
            // by filtering the current column vectors under one write
            // hold (design §16). Rows appended after each `snapshot_end`
            // are the tail and survive, exactly as on the leader. The
            // WAL applied_seq plus the table's last-delete-txid make
            // replay/re-apply idempotent.
            let mem = handle.mem_table_arc().ok_or_else(|| {
                Error::CorruptLog("DeleteCommit on a mem handle without a mem table".into())
            })?;
            let mut changes: Vec<(crate::types::Date, usize, Vec<u8>)> =
                Vec::with_capacity(partitions.len());
            for part in partitions {
                if part.deleted_count > part.snapshot_end {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?} date {} has deleted_count {} > snapshot_end {}",
                        part.date, part.deleted_count, part.snapshot_end
                    )));
                }
                let physical = handle.row_count_for_date(part.date)?;
                if part.snapshot_end as usize > physical {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                        part.date, part.snapshot_end, physical
                    )));
                }
                changes.push((part.date, part.snapshot_end as usize, part.bitmap.clone()));
            }
            if changes.is_empty() {
                handle.publish_deleted_batch_at(&[], record_seq);
                return Ok(());
            }
            let active = Arc::clone(&handle);
            let verify = move || {
                if active.is_retired()
                    || !self
                        .lookup_table(table)
                        .is_ok_and(|h| Arc::ptr_eq(&h, &active))
                {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?}: table changed before apply"
                    )));
                }
                Ok(())
            };
            mem.publish_delete(handle.schema(), None, txid, &changes, verify)?;
            // Advance the subscription watermark/hub at this commit's seq
            // (mem publish has no WAL publish step of its own).
            handle.publish_deleted_batch_at(&[], record_seq);
            return Ok(());
        }
        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("DeleteCommit on an engine without a data directory".into())
        })?;
        // N2: apply writes bitmap/pointer files directly into each
        // touched partition. Hold tier write guards (ascending date)
        // from before root resolution through the pointer flips so a
        // concurrent MOVE cannot switch the tier under this apply.
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|p| p.date))?;

        // Validate EVERY partition before writing ANY file. The bitmap
        // bits are node-local physical positions, so a mismatch on one
        // partition must never leave a prefix of this commit on disk or
        // published (§2.3/§8.4.5). A mismatch fences this replica (the
        // reason is persisted) and applies nothing.
        type ApplyPlan = (
            crate::types::Date,
            std::path::PathBuf,
            DeletedPointer,
            Vec<u8>,
            Option<DeletedPointer>,
        );
        let mut plans: Vec<ApplyPlan> = Vec::with_capacity(partitions.len());
        for part in partitions {
            // H2: resolve the live tier location (partition may live
            // in warm/cold) instead of hardcoding the hot root.
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(part.date),
                None => crate::tiering::date_root_on_disk(root, part.date),
            }?;
            let part_root = date_root.join(handle.name());
            let live_layout = current_layout_desc(&part_root)?;
            if live_layout != part.layout {
                let reason = format!(
                    "DeleteCommit layout mismatch on table {table:?} date {}: \
                     expected {:?}, found {:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)",
                    part.date, part.layout, live_layout
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            if part.deleted_count > part.snapshot_end {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommit on {table:?} date {} has deleted_count {} > snapshot_end {}",
                    part.date, part.deleted_count, part.snapshot_end
                )));
            }
            let physical = handle.row_count_for_date(part.date)? as u64;
            if part.snapshot_end > physical {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                    part.date, part.snapshot_end, physical
                )));
            }

            // Duplicate/replay of this exact commit is a no-op — do not
            // rewrite the pointer (it may name a later tx on a node whose
            // log overlaps; seq order still makes the last apply win).
            let previous = DeletedPointer::read_from(&part_root)?;
            if previous
                .as_ref()
                .is_some_and(|p| p.txid == txid && p.layout == part.layout)
            {
                continue;
            }

            let gen = live_generation_name(&part_root);
            let (pointer, bitmap_bytes) = if part.bitmap.is_empty() {
                (
                    DeletedPointer::for_whole_partition(txid, gen, part.layout, part.snapshot_end),
                    Vec::new(),
                )
            } else {
                let bm = DeletedBitmap::from_bytes(part.bitmap.clone(), part.snapshot_end as usize)
                    .map_err(|e| {
                        Error::CorruptLog(format!(
                            "DeleteCommit bitmap on {table:?} date {}: {e}",
                            part.date
                        ))
                    })?;
                (
                    DeletedPointer::from_bitmap(txid, gen, part.layout, &bm),
                    part.bitmap.clone(),
                )
            };
            plans.push((part.date, part_root, pointer, bitmap_bytes, previous));
        }

        // All checks passed: write bitmaps/pointers, then publish once.
        let mut targets: Vec<(crate::types::Date, std::sync::Arc<DeletedState>)> =
            Vec::with_capacity(plans.len());
        let mut superseded: Vec<(std::path::PathBuf, u64)> = Vec::new();
        for (date, part_root, pointer, bitmap_bytes, previous) in plans {
            // F7 ordering: the pointer being published indexes
            // snapshot_end column rows, so sync the live column
            // files before any bitmap/pointer byte can become
            // durable — a durable pointer must always imply
            // durable columns (recovery hard-refuses a live
            // pointer whose snapshot_end is past the recovered
            // physical rows, rather than resurrecting deletions,
            // so publishing out of order bricks the next boot).
            // Flush first: buffered appends still in userspace are
            // invisible to a path fsync.
            handle.flush_disk_date(date)?;
            // #382: the leader fsynced these columns under the
            // delete guard before taking `repl_write_lock`; when its
            // in-memory watermark still covers this apply only the
            // fsyncs are skipped. The #388 verify-before-re-certify
            // and the sidecar write run here, immediately before the
            // pointer publishes, so bytes corrupted at any time
            // before this point are refused. Followers and replay
            // have no watermark and do the full sync.
            crate::partition::sync_live_partition_presynced(
                &part_root,
                handle.schema(),
                &pointer.gen_name,
                &pointer.layout,
                pointer.snapshot_end,
            )?;
            // #435 round 2: stage the bitmap (`.tmp` + fsync)
            // outside the guard, then hold the writer guard only
            // across rename -> pointer flip (see
            // `gc_inert_overlay_artifacts`). Tier write guards are
            // already held (tier -> ... -> writer_guard order).
            if !bitmap_bytes.is_empty() {
                crate::partition::stage_deleted_bitmap(&part_root, txid, &bitmap_bytes)?;
            }
            let _writer_entry = crate::partition::writer_guard_entry(&part_root);
            let _writer_guard = _writer_entry.mutex.lock();
            if !bitmap_bytes.is_empty() {
                crate::partition::publish_staged_deleted_bitmap(&part_root, txid, &bitmap_bytes)?;
            }
            pointer.write_atomic(&part_root)?;
            targets.push((
                date,
                std::sync::Arc::new(DeletedState::from_validated(&pointer, bitmap_bytes)),
            ));
            if let Some(prev) = previous {
                if prev.txid != txid && prev.bitmap_len > 0 {
                    superseded.push((part_root, prev.txid));
                }
            }
        }
        crate::sql::exec::delete_fault_checkpoint(
            crate::sql::exec::DELETE_FAULT_BEFORE_APPLY_PUBLISH,
        )?;
        if !targets.is_empty() {
            handle.publish_deleted_batch_at(&targets, record_seq);
            for (part_root, prev_txid) in superseded {
                let _ = std::fs::remove_file(part_root.join(deleted_bitmap_file_name(prev_txid)));
            }
        } else if !partitions.is_empty() {
            // Fully-duplicate delete: nothing to publish, but the
            // subscription watermark must still advance past this seq.
            handle.publish_deleted_batch_at(&[], record_seq);
        }
        Ok(())
    }

    /// Apply one `UpdateCommit` (UPDATE design §7). The WAL record is
    /// the durable marker: successor patch files and `.updated`
    /// pointers are written here, on leader and followers through this
    /// one path, and replay is idempotent. EVERY partition is validated
    /// (layout fence, snapshot bound, schema shape) before ANY file is
    /// written, so a mismatch applies nothing. Symbol values intern
    /// into this node's dictionary.
    fn apply_update_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[UpdatePartitionCommit],
        record_seq: u64,
    ) -> Result<()> {
        use crate::partition::{
            current_layout_desc, encode_updated_patches, live_generation_name,
            updated_patch_file_name, UpdatedColumnPatch, UpdatedPointer, UpdatedState,
        };

        crate::sql::exec::update_fault_checkpoint(crate::sql::exec::UPDATE_FAULT_AFTER_LOG)?;

        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        if handle.schema_version() != schema_version {
            return Ok(());
        }
        let schema = handle.schema().to_vec();
        if handle.is_in_memory() {
            let mem = handle.mem_table_arc().ok_or_else(|| {
                Error::CorruptLog("UpdateCommit on a mem handle without a mem table".into())
            })?;
            let mut changes: crate::sql::catalog::MemUpdateChanges =
                Vec::with_capacity(partitions.len());
            for part in partitions {
                let physical = handle.row_count_for_date(part.date)?;
                if part.snapshot_end as usize > physical {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                        part.date, part.snapshot_end, physical
                    )));
                }
                let mut patches = Vec::with_capacity(part.patches.len());
                for patch in &part.patches {
                    let Some(col_idx) = schema.iter().position(|d| d.name == patch.column) else {
                        return Err(Error::CorruptLog(format!(
                            "UpdateCommit on {table:?}: unknown column {:?}",
                            patch.column
                        )));
                    };
                    patches.push((col_idx, patch.positions.clone(), patch.values.clone()));
                }
                changes.push((part.date, part.snapshot_end as usize, patches));
            }
            if changes.is_empty() {
                handle.publish_updated_batch_at(&[], record_seq);
                return Ok(());
            }
            let active = Arc::clone(&handle);
            let verify = move || {
                if active.is_retired()
                    || !self
                        .lookup_table(table)
                        .is_ok_and(|h| Arc::ptr_eq(&h, &active))
                {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?}: table changed before apply"
                    )));
                }
                Ok(())
            };
            let symbols = self.mem_symbols();
            mem.publish_update(&schema, None, txid, symbols.as_deref(), &changes, verify)?;
            handle.publish_updated_batch_at(&[], record_seq);
            return Ok(());
        }
        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("UpdateCommit on an engine without a data directory".into())
        })?;
        // N2: apply writes patch/pointer files directly into each
        // touched partition; hold tier write guards through the flips
        // so MOVE cannot switch tiers under this apply.
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|p| p.date))?;

        type UpdateApplyPlan = (
            crate::types::Date,
            std::path::PathBuf,
            UpdatedPointer,
            Vec<UpdatedColumnPatch>,
            Option<UpdatedPointer>,
        );
        let mut plans: Vec<UpdateApplyPlan> = Vec::with_capacity(partitions.len());
        for part in partitions {
            // H2: resolve the live tier location (partition may live
            // in warm/cold) instead of hardcoding the hot root.
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(part.date),
                None => crate::tiering::date_root_on_disk(root, part.date),
            }?;
            let part_root = date_root.join(handle.name());
            let live_layout = current_layout_desc(&part_root).map_err(|e| {
                crate::error::with_ctx(e, format!("current_layout_desc({})", part_root.display()))
            })?;
            if live_layout != part.layout {
                // #474: a power-loss cut can keep a successor
                // generation that already baked this update while
                // the persisted floors revert below it. Accept the
                // replay only when a later WAL publish explains
                // the successor AND every patched value is proven
                // present in the live body; anything else fences.
                if update_commit_superseded_by_publish(
                    self,
                    &handle,
                    table,
                    txid,
                    part,
                    &live_layout,
                    &part_root,
                    record_seq,
                ) {
                    continue;
                }
                let reason = format!(
                    "UpdateCommit layout mismatch on table {table:?} date {}: \
                     expected {:?}, found {:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)",
                    part.date, part.layout, live_layout
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            let physical = handle.row_count_for_date(part.date).map_err(|e| {
                crate::error::with_ctx(e, format!("row_count_for_date({table:?},{})", part.date))
            })? as u64;
            if part.snapshot_end > physical {
                return Err(Error::CorruptLog(format!(
                    "UpdateCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                    part.date, part.snapshot_end, physical
                )));
            }
            let previous = UpdatedPointer::read_from(&part_root).map_err(|e| {
                crate::error::with_ctx(e, format!("read .updated in {}", part_root.display()))
            })?;
            if previous
                .as_ref()
                .is_some_and(|p| p.txid == txid && p.layout == part.layout)
            {
                continue;
            }
            let gen = live_generation_name(&part_root);
            let mut patches: Vec<UpdatedColumnPatch> = Vec::with_capacity(part.patches.len());
            for patch in &part.patches {
                let Some(def) = schema.iter().find(|d| d.name == patch.column) else {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?}: unknown column {:?}",
                        patch.column
                    )));
                };
                if patch.values.len() != patch.positions.len() {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?} column {:?}: {} values vs {} positions",
                        patch.column,
                        patch.values.len(),
                        patch.positions.len()
                    )));
                }
                // Text-var patches carry strings directly (issue
                // #226): interning them would pollute the dictionary
                // and `patch_cells_from_values` ignores ids there.
                let symbol_ids = match &patch.values {
                    ColumnData::SymbolStr(strings)
                        if def.is_text_var_column()
                            && matches!(self.backend(), Backend::Disk { .. }) =>
                    {
                        let _ = strings;
                        None
                    }
                    ColumnData::SymbolStr(strings) => {
                        let mut ids = Vec::with_capacity(strings.len());
                        for s in strings {
                            match s {
                                Some(text) => ids.push(match self.backend() {
                                    Backend::Disk { db } => db.intern_symbol(text)?,
                                    Backend::Mem { symbols } => symbols.intern(text)?,
                                }),
                                None => ids.push(SYMBOL_NULL),
                            }
                        }
                        Some(ids)
                    }
                    _ => None,
                };
                let (width, cells) = crate::partition::patch_cells_from_values(
                    def,
                    &patch.values,
                    symbol_ids.as_deref(),
                )
                .map_err(|e| {
                    Error::CorruptLog(format!("UpdateCommit on {table:?} date {}: {e}", part.date))
                })?;
                patches.push(UpdatedColumnPatch::new(
                    patch.column.clone(),
                    width,
                    patch.positions.clone(),
                    cells,
                ));
            }
            // Pointer is derived from the encoded image (length/CRC).
            let bytes = encode_updated_patches(&patches);
            let pointer = UpdatedPointer::from_patches(
                txid,
                gen,
                part.layout,
                part.snapshot_end,
                &patches,
                &bytes,
            );
            plans.push((part.date, part_root, pointer, patches, previous));
        }

        let mut targets: Vec<(crate::types::Date, Arc<UpdatedState>)> =
            Vec::with_capacity(plans.len());
        let mut superseded: Vec<(std::path::PathBuf, u64)> = Vec::new();
        for (date, part_root, pointer, patches, previous) in plans {
            // F7 ordering (see apply_delete_commit): flush writers
            // (buffered appends live in userspace until flushed),
            // then sync live columns before patch/pointer bytes
            // become durable.
            handle.flush_disk_date(date).map_err(|e| {
                crate::error::with_ctx(e, format!("flush_disk_date({table:?},{date})"))
            })?;
            // #382 (see apply_delete_commit): when the leader's
            // pre-lock watermark covers this apply only the column
            // fsyncs are skipped; the #388 verify and the sidecar
            // write stay here, as on every node.
            crate::partition::sync_live_partition_presynced(
                &part_root,
                handle.schema(),
                &pointer.gen_name,
                &pointer.layout,
                pointer.snapshot_end,
            )
            .map_err(|e| {
                crate::error::with_ctx(e, format!("sync_live_partition({})", part_root.display()))
            })?;
            // #435 round 2: stage outside the guard; guard covers
            // only rename -> flip (see apply_delete_commit).
            let bytes = encode_updated_patches(&patches);
            crate::partition::stage_updated_patch_file(&part_root, txid, &bytes).map_err(|e| {
                crate::error::with_ctx(
                    e,
                    format!(
                        "write_updated_patch_file({})",
                        part_root.join(updated_patch_file_name(txid)).display()
                    ),
                )
            })?;
            let _writer_entry = crate::partition::writer_guard_entry(&part_root);
            let _writer_guard = _writer_entry.mutex.lock();
            crate::partition::publish_staged_updated_patch_file(&part_root, txid, &bytes).map_err(
                |e| {
                    crate::error::with_ctx(
                        e,
                        format!(
                            "write_updated_patch_file({})",
                            part_root.join(updated_patch_file_name(txid)).display()
                        ),
                    )
                },
            )?;
            pointer.write_atomic(&part_root).map_err(|e| {
                crate::error::with_ctx(e, format!("write .updated in {}", part_root.display()))
            })?;
            targets.push((
                date,
                Arc::new(UpdatedState::from_validated(&pointer, patches)),
            ));
            if let Some(prev) = previous {
                if prev.txid != txid {
                    superseded.push((part_root, prev.txid));
                }
            }
        }
        crate::sql::exec::update_fault_checkpoint(
            crate::sql::exec::UPDATE_FAULT_BEFORE_APPLY_PUBLISH,
        )?;
        if !targets.is_empty() {
            handle.publish_updated_batch_at(&targets, record_seq);
            for (part_root, prev_txid) in superseded {
                let _ = std::fs::remove_file(part_root.join(updated_patch_file_name(prev_txid)));
            }
        } else if !partitions.is_empty() {
            handle.publish_updated_batch_at(&[], record_seq);
        }
        Ok(())
    }

    /// Apply one atomic explicit-transaction disk DML commit (kind
    /// 38): inserts, tombstone successors, and update patch
    /// successors for every table in the transaction are validated
    /// first (layout fence, schema shape, physical bounds), then
    /// written, then each table's effects publish together under one
    /// publish-gate hold. Replay is idempotent: duplicate pointers
    /// for the same txid skip, and inserts overlap-skip through
    /// `apply_append`. Missing tables and stale schema versions are
    /// poison-skipped exactly like the other commit kinds.
    pub(crate) fn apply_tx_dml_commit(&self, commit: &TxDmlCommit, record_seq: u64) -> Result<()> {
        use crate::partition::{
            current_layout_desc, deleted_bitmap_file_name, encode_updated_patches,
            live_generation_name, updated_patch_file_name, DeletedBitmap, DeletedPointer,
            DeletedState, UpdatedColumnPatch, UpdatedPointer, UpdatedState,
        };

        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("TxDmlCommit on an engine without a data directory".into())
        })?;
        // N2 (#339): Phase 2 writes bitmap/patch/pointer files (and
        // appends) directly into the resolved partitions. Hold tier
        // write guards from before resolution through the flips so a
        // concurrent MOVE cannot switch the tier under this apply —
        // mirroring apply_delete_commit / apply_update_commit. The
        // guards also fail closed (TierUnavailable) before anything
        // is written when the holding tier root is missing.
        let _tier_guards = self.tier_write_guards(commit.tables.iter().flat_map(|t| {
            t.deletes
                .iter()
                .map(|p| p.date)
                .chain(t.updates.iter().map(|p| p.date))
                .chain(t.inserts.iter().map(|p| p.date))
        }))?;

        struct DelPlan {
            date: Date,
            part_root: std::path::PathBuf,
            pointer: DeletedPointer,
            bitmap_bytes: Vec<u8>,
            previous: Option<DeletedPointer>,
        }
        struct UpdPlan {
            date: Date,
            part_root: std::path::PathBuf,
            pointer: UpdatedPointer,
            patches: Vec<UpdatedColumnPatch>,
            previous: Option<UpdatedPointer>,
        }
        struct InsPlan {
            date: Date,
            start_row: u64,
            columns: Vec<ColumnData>,
        }
        struct TablePlan {
            name: String,
            handle: Arc<TableHandle>,
            deletes: Vec<DelPlan>,
            updates: Vec<UpdPlan>,
            inserts: Vec<InsPlan>,
        }

        // Phase 1: resolve and validate EVERY table and partition
        // before writing any file, so a fence/shape error leaves the
        // whole record unpublished and unapplied.
        let mut plans: Vec<TablePlan> = Vec::with_capacity(commit.tables.len());
        for t in &commit.tables {
            let handle = match self.lookup_table(&t.table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if handle.schema_version() != t.schema_version {
                continue;
            }
            if handle.is_in_memory() {
                return Err(Error::CorruptLog(format!(
                    "TxDmlCommit on in-memory table {:?}",
                    t.table
                )));
            }
            let schema = handle.schema().to_vec();

            let mut deletes: Vec<DelPlan> = Vec::with_capacity(t.deletes.len());
            let mut seen_del_dates = std::collections::HashSet::new();
            for part in &t.deletes {
                if !seen_del_dates.insert(part.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate delete partition {}",
                        t.table, part.date
                    )));
                }
                // Tier-aware resolution (#339): a partition moved to
                // warm/cold does not exist under the hot root.
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(part.date),
                    None => crate::tiering::date_root_on_disk(root, part.date),
                }?;
                let part_root = date_root.join(handle.name());
                let live_layout = current_layout_desc(&part_root)?;
                if live_layout != part.layout {
                    let reason = format!(
                        "TxDmlCommit layout mismatch on table {:?} date {}: \
                         expected {:?}, found {:?}; refusing to apply positions from a \
                         different layout (snapshot resync required)",
                        t.table, part.date, part.layout, live_layout
                    );
                    return Err(self.layout_mismatch(record_seq, &reason));
                }
                if part.deleted_count > part.snapshot_end {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} has deleted_count {} > snapshot_end {}",
                        t.table, part.date, part.deleted_count, part.snapshot_end
                    )));
                }
                let physical = handle.physical_row_count_for_date(part.date)? as u64;
                if part.snapshot_end > physical {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} snapshot_end {} > physical rows {}",
                        t.table, part.date, part.snapshot_end, physical
                    )));
                }
                let previous = DeletedPointer::read_from(&part_root)?;
                if previous
                    .as_ref()
                    .is_some_and(|p| p.txid == commit.txid && p.layout == part.layout)
                {
                    continue;
                }
                let gen_name = live_generation_name(&part_root);
                let (pointer, bitmap_bytes) = if part.bitmap.is_empty() {
                    (
                        DeletedPointer::for_whole_partition(
                            commit.txid,
                            gen_name,
                            part.layout,
                            part.snapshot_end,
                        ),
                        Vec::new(),
                    )
                } else {
                    let bm =
                        DeletedBitmap::from_bytes(part.bitmap.clone(), part.snapshot_end as usize)
                            .map_err(|e| {
                                Error::CorruptLog(format!(
                                    "TxDmlCommit bitmap on {:?} date {}: {e}",
                                    t.table, part.date
                                ))
                            })?;
                    (
                        DeletedPointer::from_bitmap(commit.txid, gen_name, part.layout, &bm),
                        part.bitmap.clone(),
                    )
                };
                deletes.push(DelPlan {
                    date: part.date,
                    part_root,
                    pointer,
                    bitmap_bytes,
                    previous,
                });
            }

            let mut updates: Vec<UpdPlan> = Vec::with_capacity(t.updates.len());
            let mut seen_upd_dates = std::collections::HashSet::new();
            for part in &t.updates {
                if !seen_upd_dates.insert(part.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate update partition {}",
                        t.table, part.date
                    )));
                }
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(part.date),
                    None => crate::tiering::date_root_on_disk(root, part.date),
                }?;
                let part_root = date_root.join(handle.name());
                let live_layout = current_layout_desc(&part_root)?;
                if live_layout != part.layout {
                    let reason = format!(
                        "TxDmlCommit layout mismatch on table {:?} date {}: \
                         expected {:?}, found {:?}; refusing to apply positions from a \
                         different layout (snapshot resync required)",
                        t.table, part.date, part.layout, live_layout
                    );
                    return Err(self.layout_mismatch(record_seq, &reason));
                }
                let physical = handle.physical_row_count_for_date(part.date)? as u64;
                if part.snapshot_end > physical {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} snapshot_end {} > physical rows {}",
                        t.table, part.date, part.snapshot_end, physical
                    )));
                }
                let previous = UpdatedPointer::read_from(&part_root)?;
                if previous
                    .as_ref()
                    .is_some_and(|p| p.txid == commit.txid && p.layout == part.layout)
                {
                    continue;
                }
                let gen_name = live_generation_name(&part_root);
                let mut patches: Vec<UpdatedColumnPatch> = Vec::with_capacity(part.patches.len());
                for patch in &part.patches {
                    let Some(def) = schema.iter().find(|d| d.name == patch.column) else {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit on {:?}: unknown column {:?}",
                            t.table, patch.column
                        )));
                    };
                    if patch.values.len() != patch.positions.len() {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit on {:?} column {:?}: {} values vs {} positions",
                            t.table,
                            patch.column,
                            patch.values.len(),
                            patch.positions.len()
                        )));
                    }
                    // Text-var patches: see the UpdateCommit arm.
                    let symbol_ids = match &patch.values {
                        ColumnData::SymbolStr(strings)
                            if def.is_text_var_column()
                                && matches!(self.backend(), Backend::Disk { .. }) =>
                        {
                            let _ = strings;
                            None
                        }
                        ColumnData::SymbolStr(strings) => {
                            let mut ids = Vec::with_capacity(strings.len());
                            for s in strings {
                                match s {
                                    Some(text) => ids.push(match self.backend() {
                                        Backend::Disk { db } => db.intern_symbol(text)?,
                                        Backend::Mem { symbols } => symbols.intern(text)?,
                                    }),
                                    None => ids.push(SYMBOL_NULL),
                                }
                            }
                            Some(ids)
                        }
                        _ => None,
                    };
                    let (width, cells) = crate::partition::patch_cells_from_values(
                        def,
                        &patch.values,
                        symbol_ids.as_deref(),
                    )
                    .map_err(|e| {
                        Error::CorruptLog(format!(
                            "TxDmlCommit on {:?} date {}: {e}",
                            t.table, part.date
                        ))
                    })?;
                    patches.push(UpdatedColumnPatch::new(
                        patch.column.clone(),
                        width,
                        patch.positions.clone(),
                        cells,
                    ));
                }
                let bytes = encode_updated_patches(&patches);
                let pointer = UpdatedPointer::from_patches(
                    commit.txid,
                    gen_name,
                    part.layout,
                    part.snapshot_end,
                    &patches,
                    &bytes,
                );
                updates.push(UpdPlan {
                    date: part.date,
                    part_root,
                    pointer,
                    patches,
                    previous,
                });
            }

            let mut inserts: Vec<InsPlan> = Vec::with_capacity(t.inserts.len());
            let mut seen_ins_dates = std::collections::HashSet::new();
            for ins in &t.inserts {
                if !seen_ins_dates.insert(ins.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate insert partition {}",
                        t.table, ins.date
                    )));
                }
                if ins.columns.len() != schema.len() {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} has {} columns, schema has {}",
                        t.table,
                        ins.columns.len(),
                        schema.len()
                    )));
                }
                let rows = ins.columns.first().map_or(0, ColumnData::len);
                if rows == 0 {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} date {} has zero rows",
                        t.table, ins.date
                    )));
                }
                if ins.columns.iter().any(|c| ColumnData::len(c) != rows) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} date {} has ragged columns",
                        t.table, ins.date
                    )));
                }
                for (def, col) in schema.iter().zip(ins.columns.iter()) {
                    if col.column_type() != def.ty {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit insert on {:?} column {:?} type {:?} != schema {:?}",
                            t.table,
                            def.name,
                            col.column_type(),
                            def.ty
                        )));
                    }
                    if matches!(col, ColumnData::Symbol(_)) {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit insert on {:?} carries raw symbol indexes",
                            t.table
                        )));
                    }
                }
                let current = handle.physical_row_count_for_date(ins.date)? as u64;
                if ins.start_row > current {
                    return Err(Error::LogGap(format!(
                        "TxDmlCommit insert on {:?} partition {} start_row={} ahead of current rows={}",
                        t.table, ins.date, ins.start_row, current
                    )));
                }
                // Closed-partition fence (#358), Phase 1: an insert that
                // would LAND new rows in a closed/compressed partition
                // is refused here, before any file is written, so the
                // whole record stays unapplied and a leader can roll its
                // WAL record back instead of poisoning (see
                // `rollback_failed_leader_record`). Fully-overlapping
                // inserts are exempt: their rows are already on disk
                // (idempotent replay of a landed record whose partition
                // was closed by a later record).
                if ins.start_row + rows as u64 > current
                    && (handle.is_closed(ins.date) || handle.partition_is_compressed(ins.date))
                {
                    return Err(Error::PartitionClosed(ins.date));
                }
                inserts.push(InsPlan {
                    date: ins.date,
                    start_row: ins.start_row,
                    columns: ins.columns.clone(),
                });
            }

            plans.push(TablePlan {
                name: t.table.clone(),
                handle,
                deletes,
                updates,
                inserts,
            });
        }

        // Phase 2: write files and publish each table's combined
        // effects under one publish-gate hold.
        for plan in plans {
            let mut visible: Vec<(Date, usize)> = Vec::new();
            for ins in plan.inserts {
                if let Some((_, date, rows)) = self.apply_append(
                    &plan.name,
                    ins.date,
                    ins.start_row,
                    &ins.columns,
                    record_seq,
                )? {
                    match visible.iter_mut().find(|(d, _)| *d == date) {
                        Some((_, existing)) => {
                            if rows > *existing {
                                *existing = rows;
                            }
                        }
                        None => visible.push((date, rows)),
                    }
                }
            }

            let mut deleted_targets: Vec<(Date, Arc<DeletedState>)> = Vec::new();
            let mut superseded_del: Vec<(std::path::PathBuf, u64)> = Vec::new();
            for d in plan.deletes {
                let DelPlan {
                    date,
                    part_root,
                    pointer,
                    bitmap_bytes,
                    previous,
                } = d;
                // #435 round 2: stage outside the guard; guard
                // covers only rename -> flip (see apply_delete_commit).
                if !bitmap_bytes.is_empty() {
                    crate::partition::stage_deleted_bitmap(&part_root, commit.txid, &bitmap_bytes)?;
                }
                let _writer_entry = crate::partition::writer_guard_entry(&part_root);
                let _writer_guard = _writer_entry.mutex.lock();
                if !bitmap_bytes.is_empty() {
                    crate::partition::publish_staged_deleted_bitmap(
                        &part_root,
                        commit.txid,
                        &bitmap_bytes,
                    )?;
                }
                pointer.write_atomic(&part_root)?;
                deleted_targets.push((
                    date,
                    Arc::new(DeletedState::from_validated(&pointer, bitmap_bytes)),
                ));
                if let Some(prev) = previous {
                    if prev.txid != commit.txid && prev.bitmap_len > 0 {
                        superseded_del.push((part_root, prev.txid));
                    }
                }
            }

            // F7 ordering (slowcpu1): symbols interned while planning
            // this record sit in the dictionary BufWriter; the patch
            // files written below reference their codes, so the
            // dictionary must be flushed BEFORE any patch/pointer
            // byte lands — exactly the ordering `apply_update_commit`
            // gets from `flush_disk_date`. Without it a crash (or a
            // reopen while this engine is still alive) reads the
            // patch codes against a dictionary file that lacks the
            // new entry and yields NULLs (the dev-03
            // update_replication failure).
            if !plan.updates.is_empty() {
                self.flush_replayed_symbols()?;
            }
            let mut updated_targets: Vec<(Date, Arc<UpdatedState>)> = Vec::new();
            let mut superseded_upd: Vec<(std::path::PathBuf, u64)> = Vec::new();
            for u in plan.updates {
                let UpdPlan {
                    date,
                    part_root,
                    pointer,
                    patches,
                    previous,
                } = u;
                // #435 round 2: stage outside the guard; guard
                // covers only rename -> flip (see apply_delete_commit).
                let bytes = encode_updated_patches(&patches);
                crate::partition::stage_updated_patch_file(&part_root, commit.txid, &bytes)?;
                let _writer_entry = crate::partition::writer_guard_entry(&part_root);
                let _writer_guard = _writer_entry.mutex.lock();
                crate::partition::publish_staged_updated_patch_file(
                    &part_root,
                    commit.txid,
                    &bytes,
                )?;
                pointer.write_atomic(&part_root)?;
                updated_targets.push((
                    date,
                    Arc::new(UpdatedState::from_validated(&pointer, patches)),
                ));
                if let Some(prev) = previous {
                    if prev.txid != commit.txid {
                        superseded_upd.push((part_root, prev.txid));
                    }
                }
            }

            plan.handle.publish_tx_dml_batch_at(
                &visible,
                &deleted_targets,
                &updated_targets,
                record_seq,
            );
            for (part_root, prev_txid) in superseded_del {
                let _ = std::fs::remove_file(part_root.join(deleted_bitmap_file_name(prev_txid)));
            }
            for (part_root, prev_txid) in superseded_upd {
                let _ = std::fs::remove_file(part_root.join(updated_patch_file_name(prev_txid)));
            }
        }
        Ok(())
    }

    /// heal-marker lifecycle, append side: this Append (or landed
    /// TxCommit partition) just landed (or was verified as already
    /// landed) ending at `end_row`. If its partition carries a heal
    /// marker and this
    /// record is above the marker floor:
    /// * `seq <= horizon` (SM catch-up re-apply of an append the
    ///   heal cut): ADVANCE the marker to `(seq, end_row)` so the
    ///   offline cross-check's bounded exemption keeps tracking
    ///   the true proven end mid-catch-up — and, once catch-up
    ///   completes, a later column tamper moves the physical
    ///   count off the advanced `proven_end` and fails loudly.
    /// * `seq > horizon` (a genuinely new write): CLEAR the
    ///   entry — from here the partition verifies with FULL
    ///   checks. This is what makes post-heal tampering
    ///   detectable even when `proven_end == 0` (there the
    ///   freshly-healed and the converged-then-zeroed column
    ///   files are byte-identical, so only the marker's lifetime
    ///   can distinguish them).
    ///   Best-effort: failures are logged; the next startup heal
    ///   re-derives provenance. The unmarked common case is one
    ///   cached hash lookup.
    fn advance_heal_proof(&self, table: &str, date: Date, seq: u64, end_row: u64) {
        let Some(root) = self.root() else { return };
        let date_s = date.to_string();
        let Some((floor, _end, horizon)) =
            crate::partition::heal_proof_cached(root, table, &date_s)
        else {
            return;
        };
        if seq <= floor {
            return;
        }
        if seq <= horizon {
            if let Err(e) = crate::partition::write_heal_proof(
                root,
                &[(table.to_string(), date_s, seq, end_row, horizon)],
            ) {
                eprintln!(
                    "[repl] heal-proof advance for {table:?} {date} failed ({e}); \
                     marker remains at floor {floor}"
                );
            }
        } else if let Err(e) =
            crate::partition::clear_heal_proof_partitions(root, &[(table.to_string(), date_s)])
        {
            eprintln!(
                "[repl] heal-proof expiry for {table:?} {date} failed ({e}); \
                 marker remains at floor {floor}"
            );
        }
    }

    /// heal-marker lifecycle, rewrite side: a
    /// vacuum/seal/compress/close record rewrites the partition
    /// wholesale, so any heal provenance for it expires here and
    /// the partition verifies with full checks from now on.
    /// Recurses into batches. Best-effort (logged).
    fn clear_heal_proof_for_kind(&self, kind: &RecordKind) {
        let Some(root) = self.root() else { return };
        let mut keys: Vec<(String, String)> = Vec::new();
        fn collect(kind: &RecordKind, keys: &mut Vec<(String, String)>) {
            match kind {
                RecordKind::Batch { entries } => {
                    for e in entries {
                        collect(e, keys);
                    }
                }
                RecordKind::VacuumPartition { table, date, .. }
                | RecordKind::CompressPartition { table, date, .. }
                | RecordKind::SealPartition { table, date, .. }
                | RecordKind::ClosePartition { table, date } => {
                    keys.push((table.clone(), date.to_string()));
                }
                _ => {}
            }
        }
        collect(kind, &mut keys);
        if keys.is_empty() {
            return;
        }
        keys.sort();
        keys.dedup();
        let live: Vec<(String, String)> = keys
            .into_iter()
            .filter(|(t, d)| crate::partition::heal_proof_cached(root, t, d).is_some())
            .collect();
        if !live.is_empty() {
            if let Err(e) = crate::partition::clear_heal_proof_partitions(root, &live) {
                eprintln!("[repl] heal-proof clear on rewrite record failed ({e})");
            }
        }
    }

    /// Re-establish a materialized-view staging table that this
    /// node's catalog no longer holds although its CREATE record
    /// sits in the local WAL below `before_seq`.
    ///
    /// How the gap opens (raft restart mid-refresh): a follower
    /// applies `CREATE_TABLE __mvstage_src_…`, is killed before the
    /// staging `APPEND`/`MatViewPublish`, and restarts. Raft-mode
    /// open never replays the WAL: discovery sweeps every staging
    /// directory the persisted matview records do not name as
    /// `current_physical` (an unsubmitted refresh build looks like
    /// a crash orphan), so the table is neither on disk nor in the
    /// catalog, while the persisted applied watermark already
    /// covers its CREATE — openraft therefore never re-delivers
    /// the CREATE, only the APPEND, which then finds no table.
    /// With the schema epoch persisted the append was silently
    /// dropped (the view then publishes stale contents); without
    /// it (epoch persist lost in the set-applied/commit window)
    /// the append fail-stopped the node as a LogGap claiming no
    /// CREATE in the log. The WAL is the authority that proves the
    /// lifecycle: scan it backwards from the append for the
    /// nearest lifecycle record naming this staging table. A
    /// CREATE (with no intervening DROP/publish/rename) rebuilds
    /// the handle exactly as the CREATE apply does; anything else
    /// (or no CREATE retained) falls through to the existing
    /// unknown-table handling. Failure-path only: the hot path
    /// never scans.
    fn reconstruct_matview_staging_table(
        &self,
        table: &str,
        before_seq: u64,
    ) -> Option<(Arc<TableHandle>, u64)> {
        if !crate::sql::matview::is_matview_staging(table) || before_seq == 0 {
            return None;
        }
        let state = self.replication()?;
        let wal = state.wal()?;
        let first = wal.first_seq().max(1);
        // (seq, schema, cluster_by, primary_key) of the CREATE found.
        type FoundCreate = (u64, Vec<crate::types::ColumnDef>, Option<String>, Vec<u32>);
        let mut found: Option<FoundCreate> = None;
        let mut hi = before_seq - 1;
        'scan: while hi >= first {
            let lo = hi.saturating_sub(511).max(first);
            let frames = wal.read_range_raw(lo, hi).ok()?;
            if frames.is_empty() {
                return None;
            }
            for frame in frames.iter().rev() {
                let rec = match crate::repl::log::decode_frame_bytes(frame) {
                    Ok(Some(r)) => r,
                    _ => return None,
                };
                let entries: Vec<&RecordKind> = match &rec.kind {
                    RecordKind::Batch { entries } => entries.iter().rev().collect(),
                    other => vec![other],
                };
                for entry in entries {
                    match entry {
                        RecordKind::CreateTable {
                            name,
                            schema,
                            cluster_by,
                            primary_key,
                        } if name == table => {
                            found = Some((
                                rec.seq,
                                schema.clone(),
                                cluster_by.clone(),
                                primary_key.clone(),
                            ));
                            break 'scan;
                        }
                        RecordKind::DropTable { name } if name == table => return None,
                        RecordKind::MatViewPublish { physical, .. } if physical == table => {
                            return None
                        }
                        RecordKind::RenameTable {
                            old_name, new_name, ..
                        } if old_name == table || new_name == table => return None,
                        _ => {}
                    }
                }
            }
            if lo == first {
                break;
            }
            hi = lo - 1;
        }
        let (create_seq, schema, cluster_by, primary_key) = found?;
        let mut schema_owned = schema.clone();
        crate::types::normalize_column_ids(&mut schema_owned);
        let pk_names = crate::sql::keyed::primary_key_names(&schema_owned, &primary_key);
        // Best-effort: a deferred DROP of this generation may still
        // be pending (issue #240); detach it so the heal does not
        // seed from the damaged files it is about to replay over.
        let _ = self.resolve_pending_drop_for_create(table);
        let handle = self
            .make_table_handle_cluster_pk(
                table.to_string(),
                schema_owned.clone(),
                cluster_by.clone(),
                pk_names,
            )
            .ok()?;
        if !self.register_table(Arc::clone(&handle)) {
            let existing = self.lookup_table(table).ok()?;
            return (existing.schema() == schema_owned.as_slice())
                .then_some((existing, create_seq));
        }
        let _ = handle.ensure_epoch_partition();
        if !primary_key.is_empty() {
            if let Some(root) = self.root() {
                let _ = crate::sql::keyed::write_primary_key_file(root, table, &primary_key);
            }
        }
        // Re-commit the epoch the restart lost/swept so later
        // dropped-table replays keep skipping correctly.
        let _ = self.commit_schema_epochs(
            &state,
            &RecordKind::CreateTable {
                name: table.to_string(),
                schema,
                cluster_by,
                primary_key,
            },
            create_seq,
        );
        eprintln!(
            "[repl] reconstructed matview staging table {table:?} from its \
             CREATE_TABLE record at seq {create_seq} (restart orphan sweep \
             had removed it before seq {before_seq} applied)"
        );
        self.lookup_table(table)
            .ok()
            .or(Some(handle))
            .map(|h| (h, create_seq))
    }

    /// Rebuild a matview staging table swept away by the restart
    /// orphan sweep, for a `MatViewPublish` that names it, replaying
    /// the staging APPENDs the WAL holds between its CREATE and the
    /// publish record at `publish_seq`.
    ///
    /// The window: a follower applies `CREATE_TABLE __mvstage_…` and
    /// its staging `APPEND` batch, is killed before `MatViewPublish`
    /// applies, and restarts in raft mode. Discovery deletes every
    /// staging directory the persisted matview records do not name
    /// (the persisted record still names the previous generation),
    /// while the persisted applied watermark already covers the
    /// CREATE and APPENDs, so openraft re-delivers only the PUBLISH.
    /// Without this rebuild the publish stored the new definition
    /// over a missing physical table (reads serve the stale previous
    /// generation, or nothing after the next restart sweeps that
    /// too) — silently divergent from every node that applied the
    /// staging writes. A from-scratch replay of the same records
    /// ends with the staging rows published, so the rebuild replays
    /// exactly those appends, in WAL order and under their original
    /// record seqs, ending identical on every node.
    ///
    /// Returns `Ok(None)` when no WAL CREATE proves the table (the
    /// caller then lets `apply_matview_publish` fail loudly before
    /// storing anything). A CREATE whose intervening records cannot
    /// be replayed faithfully (a lifecycle record naming the table,
    /// an unsupported record touching it, an undecodable frame, a
    /// divergent append) is an `Err`: loud, never a partial publish.
    /// The leader's refresh path emits only the CREATE, one APPEND
    /// batch, and the PUBLISH for a staging table, so anything else
    /// naming it between CREATE and PUBLISH is outside the proven
    /// shape and must not be guessed at. Failure-path only: the
    /// publish hot path never scans.
    fn reconstruct_matview_staging_for_publish(
        &self,
        table: &str,
        publish_seq: u64,
    ) -> Result<Option<Arc<TableHandle>>> {
        let Some((handle, create_seq)) = self.reconstruct_matview_staging_table(table, publish_seq)
        else {
            return Ok(None);
        };
        // The CREATE handle is registered (empty). Replay the WAL
        // forward from that CREATE to just before the publish,
        // applying this table's APPENDs under their original seqs
        // and publishing each record's visible watermarks as the
        // ordinary apply path did. Streaming (no collection): an
        // error unregisters the partial build so no half-replayed
        // staging table stays registered.
        let replay = (|| -> Result<usize> {
            let state = self
                .replication()
                .ok_or_else(|| Error::LogGap("staging reconstruction without repl state".into()))?;
            let wal = state
                .wal()
                .ok_or_else(|| Error::LogGap("staging reconstruction without WAL".into()))?;
            let mut seen_create = false;
            let mut replayed_rows: usize = 0;
            let mut seq = create_seq;
            while seq < publish_seq {
                let hi = (seq + 511).min(publish_seq - 1);
                let frames = wal.read_range_raw(seq, hi).map_err(|e| {
                    Error::LogGap(format!("staging replay read {table:?} at {seq}: {e}"))
                })?;
                if frames.is_empty() {
                    return Err(Error::LogGap(format!(
                        "staging replay for {table:?}: WAL range {seq}..={hi} is empty \
                         before publish at {publish_seq}"
                    )));
                }
                let mut last_seq = seq;
                for frame in &frames {
                    let rec = crate::repl::log::decode_frame_bytes(frame)
                        .map_err(|e| {
                            Error::LogGap(format!(
                                "staging replay for {table:?}: undecodable WAL frame \
                                 in {seq}..={hi}: {e}"
                            ))
                        })?
                        .ok_or_else(|| {
                            Error::LogGap(format!(
                                "staging replay for {table:?}: empty WAL frame in {seq}..={hi}"
                            ))
                        })?;
                    last_seq = rec.seq;
                    let entries: Vec<&RecordKind> = match &rec.kind {
                        RecordKind::Batch { entries } => entries.iter().collect(),
                        other => vec![other],
                    };
                    let mut targets: Vec<(Date, usize)> = Vec::new();
                    for entry in entries {
                        match entry {
                            RecordKind::CreateTable { name, .. } if name == table => {
                                if seen_create {
                                    return Err(Error::LogGap(format!(
                                        "staging replay for {table:?}: second CREATE_TABLE \
                                         at seq {} before publish at {publish_seq}",
                                        rec.seq
                                    )));
                                }
                                seen_create = true;
                            }
                            RecordKind::Append {
                                table: t,
                                date,
                                start_row,
                                columns,
                            } if t == table => {
                                if !seen_create {
                                    continue;
                                }
                                if let Some((_, d, rows)) =
                                    self.apply_append(t, *date, *start_row, columns, rec.seq)?
                                {
                                    replayed_rows += rows.saturating_sub(
                                        match targets.iter().find(|(td, _)| *td == d) {
                                            Some((_, prev)) => *prev,
                                            None => 0,
                                        },
                                    );
                                    match targets.iter_mut().find(|(td, _)| *td == d) {
                                        Some((_, prev)) => *prev = (*prev).max(rows),
                                        None => targets.push((d, rows)),
                                    }
                                }
                            }
                            _ => {
                                let mut names: Vec<&str> = Vec::new();
                                record_table_names(entry, &mut names);
                                if seen_create && names.contains(&table) {
                                    return Err(Error::LogGap(format!(
                                        "staging replay for {table:?}: unsupported record \
                                         at seq {} naming the staging table between its \
                                         CREATE and publish at {publish_seq}; refusing a \
                                         partial reconstruction",
                                        rec.seq
                                    )));
                                }
                            }
                        }
                    }
                    if !targets.is_empty() {
                        handle.publish_visible_batch_at(&targets, rec.seq);
                    }
                }
                if last_seq < hi {
                    return Err(Error::LogGap(format!(
                        "staging replay for {table:?}: WAL range {seq}..={hi} yielded \
                         frames only through {last_seq} before publish at {publish_seq}"
                    )));
                }
                seq = hi + 1;
            }
            if !seen_create {
                return Err(Error::LogGap(format!(
                    "staging replay for {table:?}: CREATE_TABLE not found in WAL \
                     before publish at {publish_seq}"
                )));
            }
            Ok(replayed_rows)
        })();
        match replay {
            Ok(rows) => {
                eprintln!(
                    "[repl] reconstructed matview staging table {table:?} for publish \
                     at seq {publish_seq} (restart orphan sweep had removed it after \
                     its APPENDs applied; replayed {rows} WAL rows)"
                );
                Ok(self.lookup_table(table).ok().or(Some(handle)))
            }
            Err(e) => {
                let _ = self.remove_table(table);
                Err(e)
            }
        }
    }

    /// Positionally apply one Append. Returns the publish target
    /// `(handle, date, visible_rows)` for the caller to publish
    /// after the whole record applied (see
    /// `apply_log_record_inner`), or `None` when nothing was
    /// appended. All position arithmetic is PHYSICAL: intra-record
    /// appends to the same partition (physical but unpublished)
    /// must chain, and overlap verification reads physical rows.
    /// Feed the checkpoint byte-bound trigger (#397 Step 1b, plan
    /// §8): approximate the on-disk bytes this append landed and add
    /// them to the state's dirty-bytes counter. O(columns) in
    /// vector lengths (plus symbol string lengths), never per-row IO.
    fn record_append_dirty(&self, columns: &[ColumnData]) {
        let Some(state) = self.replication() else {
            return;
        };
        let mut bytes: u64 = 0;
        for col in columns {
            let width = col.width() as u64;
            bytes += (col.len() as u64) * if width == 0 { 24 } else { width };
            if let ColumnData::SymbolStr(values) = col {
                bytes += values
                    .iter()
                    .map(|v| v.as_ref().map_or(0, |s| s.len() as u64))
                    .sum::<u64>();
            }
        }
        if bytes > 0 {
            state.record_checkpoint_dirty_bytes(bytes);
        }
    }

    pub(crate) fn apply_append(
        &self,
        table: &str,
        date: Date,
        start_row: u64,
        columns: &[ColumnData],
        record_seq: u64,
    ) -> Result<Option<PublishTarget>> {
        let handle = match self.lookup_table(table) {
            Ok(handle) => handle,
            Err(_) => match self.reconstruct_matview_staging_table(table, record_seq) {
                Some((handle, _)) => handle,
                None => {
                    // A replay that reaches an Append for a table which has
                    // since been dropped is a no-op: the DROP later in the
                    // same suffix removes it again. A node that never saw
                    // the CREATE, however, must fail loudly. Only a WAL can
                    // prove the lifecycle was seen; on a stream-less engine
                    // an unknown Append is always a genuine gap (the
                    // original Append behaviour). Schema-record helpers
                    // intentionally treat no-WAL as replay, so gate here.
                    let has_wal = self
                        .replication()
                        .as_ref()
                        .is_some_and(|s| s.wal().is_some());
                    if has_wal && table_lifecycle_known(self, table, 0, record_seq) {
                        return Ok(None);
                    }
                    return Err(Error::LogGap(format!(
                        "Append to unknown table {table:?} at {date} start_row={start_row}: \
                     no CREATE in this node's log"
                    )));
                }
            },
        };
        // #397 Step 1c piece-skip (§5.2 step 5): a piece at or below
        // this partition's certified manifest lsn is already reflected
        // in the generation the manifest names (the boot cut truncated
        // the files to the certified lengths) — skip it whole, BEFORE
        // the shape/overlap guards below consult it. This is what
        // closes the pre-ALTER Append hole (seed 3019): certify-before-
        // rewrite (schema_alter) leaves lsn covering the piece, so the
        // superseded-shape guards never see it. Live records always
        // carry seq > lsn; synthetic seq 0 never skips. The existing
        // guards stay on for every piece the manifest does not cover.
        if record_seq > 0 {
            if let Ok(Some(part_root)) = self.tx_partition_root(table, date) {
                if let Some((lsn, rows)) =
                    crate::manifest_recovery::cached_manifest_lsn(&part_root, handle.table_id())
                {
                    // Only skip when the certified rows are PHYSICALLY
                    // present: if a successor generation was torn below
                    // the certified count, fall through to the guards
                    // below, which refuse loudly instead of silently
                    // dropping acked rows (seed 3019's torn 03.10).
                    let piece_end =
                        start_row.saturating_add(columns.first().map_or(0, |c| c.len() as u64));
                    let physically_present = piece_end <= rows
                        && handle
                            .physical_row_count_for_date(date)
                            .map(|cur| (cur as u64) >= piece_end)
                            .unwrap_or(false);
                    if record_seq <= lsn && physically_present {
                        eprintln!(
                            "[bootcut] skipping Append piece for {table:?} at {date} \
                             (seq {record_seq} <= manifest lsn {lsn}, certified rows {rows})"
                        );
                        return Ok(Some((Arc::clone(&handle), date, rows as usize)));
                    }
                }
            }
        }
        // A record at or below the applied watermark is a re-apply. A
        // stale generation (name reset later) is already skipped whole
        // at the apply entry point via the durable epoch map. `replay`
        // here only relaxes the poison-skip row-count guard: a replay's
        // effects — including any later DELETE/seal that removed its
        // rows — are already reflected on disk, so there is nothing
        // left to land even when the partition is short. It is O(1)
        // (applied_seq comparison), never a log scan. On a live stream
        // the guard still protects acknowledged rows from being dropped.
        let replay = self
            .replication()
            .as_ref()
            .is_some_and(|s| record_seq <= s.applied_seq());
        // Validate column count/types against the schema. Poison-
        // skip (design §5.2): a shape mismatch against a handle at
        // schema v>1 means an ALTER_TABLE earlier in the log changed
        // the shape after this Append was written — discard the
        // statement whole (Ok(None), nothing written) instead of
        // fail-stopping the node. v1 mismatches stay CorruptLog:
        // with no ALTER to explain them they are real divergence.
        // Leader paths recheck the fresh handle schema before
        // reserving/logging (exec.rs `SchemaChanged`), so a live
        // leader INSERT never silently lands here.
        //
        // The skip is only replay-safe when the Append's rows are
        // ALREADY on disk (review fix 3): an ALTER publishes a
        // generation whose column files were all fsynced before the
        // CURRENT flip, so after a crash a partition holding
        // `>= start_row + n` physical rows provably contains this
        // Append's rows (converted). Fewer rows means the Append
        // never durably landed anywhere — skipping would drop
        // acknowledged rows silently, so fail loudly instead.
        // For a replay (`replay` above) the row-count guard no longer
        // applies: the state already includes this record and every
        // later DELETE/seal that removed its rows, so there is nothing
        // left to land even when the partition is short. The guard
        // still protects live streaming, where a short partition means
        // the rows never arrived and must not be skipped away.
        let poison_skip = handle.schema_version() > 1;
        let n = row_count_of(columns) as u64;
        if columns.len() != handle.schema().len() {
            if replay || poison_skip {
                let current = handle.physical_row_count_for_date(date)? as u64;
                if replay || current >= start_row + n {
                    eprintln!(
                        "[repl] discarding Append to {table:?} at {date} start_row={start_row}: \
                         {} columns vs schema v{} with {} columns (ALTER superseded it; \
                         {current} rows already on disk)",
                        columns.len(),
                        handle.schema_version(),
                        handle.schema().len()
                    );
                    return Ok(None);
                }
                return Err(Error::CorruptLog(format!(
                    "Append to {table:?} at {date} start_row={start_row} ({n} rows, old shape) \
                     is superseded by schema v{} but its rows are not on disk \
                     (partition holds {current} rows); refusing to drop rows silently",
                    handle.schema_version()
                )));
            }
            return Err(Error::CorruptLog(format!(
                "Append to {table:?} has {} columns, schema has {}",
                columns.len(),
                handle.schema().len()
            )));
        }
        for (def, col) in handle.schema().iter().zip(columns.iter()) {
            if col.column_type() != def.ty {
                if replay || poison_skip {
                    let current = handle.physical_row_count_for_date(date)? as u64;
                    if replay || current >= start_row + n {
                        eprintln!(
                            "[repl] discarding Append to {table:?} at {date} start_row={start_row}: \
                             column {:?} type {:?} != schema {:?} (ALTER superseded it; \
                             {current} rows already on disk)",
                            def.name,
                            col.column_type(),
                            def.ty
                        );
                        return Ok(None);
                    }
                    return Err(Error::CorruptLog(format!(
                        "Append to {table:?} at {date} start_row={start_row} ({n} rows, old shape) \
                         is superseded by schema v{} but its rows are not on disk \
                         (partition holds {current} rows); refusing to drop rows silently",
                        handle.schema_version()
                    )));
                }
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
                | ColumnData::Short(_)
                | ColumnData::Int(_)
                | ColumnData::Long(_)
                | ColumnData::Real(_)
                | ColumnData::Float(_)
                | ColumnData::Numeric8(_)
                | ColumnData::Numeric16(_)
                | ColumnData::NumericVar(_)
                | ColumnData::Timestamp(_)
                | ColumnData::Uuid(_) => {}
                ColumnData::Symbol(_) => {
                    return Err(Error::CorruptLog(
                        "Append carries raw symbol indexes; refusing".into(),
                    ))
                }
            }
        }
        // Physical, not visible: earlier entries of this record may
        // already have landed rows in this partition that are not
        // published yet.
        let current = replay_physical_count(&handle, date).map_err(|e| {
            crate::error::with_ctx(e, format!("replay_physical_count({table:?},{date})"))
        })?;
        if start_row > current {
            return Err(Error::LogGap(format!(
                "Append to {table:?} partition {date} start_row={start_row} ahead of current rows={current}"
            )));
        }
        // Overlapping prefix: verify it against stored rows before
        // skipping/appending (see `verify_overlapping_prefix`). This
        // both rejects divergent records loudly and re-interns
        // symbols whose dictionary tail was lost in a crash window,
        // so replay heals the dictionary instead of leaving a
        // permanent NULL symbol. Legitimate idempotent replay —
        // including replay of a pre-seal Append after a seal has
        // physically reordered the partition — passes verification.
        let mut fully_overlapping = start_row + n <= current;
        let mut overlap: u64 = if fully_overlapping {
            n
        } else {
            current - start_row
        };
        if overlap > 0 {
            match self.verify_overlapping_prefix(
                &handle,
                table,
                date,
                start_row,
                current,
                overlap as usize,
                columns,
            ) {
                Ok(()) => self.flush_replayed_symbols()?,
                Err(e) => {
                    // Superseded-append discard (#53): this Append was
                    // written before an ALTER sequence whose final shape
                    // coincidentally matches the record's positional
                    // count/types (e.g. DROP a LONG column then ADD a
                    // LONG column with a default), so the shape checks
                    // passed but values differ by column identity. The
                    // handle is already post-ALTER (`poison_skip`) and
                    // the record is fully overlapping — its rows are on
                    // disk in final converted form — so discarding loses
                    // nothing, while failing would brick every restart.
                    // Partial overlaps still fail/heal below (their tail
                    // cannot be landed in the new shape), as do v1
                    // records (no ALTER explains a divergence there).
                    // This takes precedence over the F4 torn-tail heal
                    // only in the fully-overlapping post-ALTER case,
                    // where relanding the old-shape record under the new
                    // schema would corrupt column identity; F4 still
                    // governs v1 and partial-overlap torn tails.
                    if poison_skip && fully_overlapping && matches!(e, Error::CorruptLog(_)) {
                        eprintln!(
                            "[repl] discarding superseded Append to {table:?} at {date} \
                             start_row={start_row}: fully overlapping replay record \
                             diverged from on-disk rows after ALTER ({e}); \
                             {current} rows already on disk"
                        );
                        return Ok(None);
                    }
                    // F4 (durability audit): startup replay refusing
                    // to boot on a torn column tail. The record is
                    // power-loss durable in the WAL but its column
                    // append lost a page to the crash, so the stored
                    // overlap diverges. When — and only when — this
                    // is an uncheckpointed record replayed at
                    // startup (see `torn_tail_healable`), the WAL is
                    // the authority for the tail: cut the partition
                    // back to this record's start row and re-land
                    // the whole record below. Divergence anywhere
                    // else (live stream, checkpointed records,
                    // sealed body) stays a loud CorruptLog.
                    if !matches!(e, Error::CorruptLog(_))
                        || !self.torn_tail_healable(&handle, date, start_row, record_seq)
                    {
                        return Err(crate::error::with_ctx(
                            e,
                            format!("verify_overlapping_prefix({table:?},{date})"),
                        ));
                    }
                    // Boot/replay heal (#414): startup replay only
                    // (`torn_tail_healable`), previous incarnation
                    // drained — the one live-replay shape allowed
                    // to cut below the published watermark.
                    handle.truncate_partition_date_at_boot(date, start_row)?;
                    replay_verify_invalidate(&handle, date);
                    eprintln!(
                        "[repl] healed torn Append tail on {table:?} at {date} \
                         start_row={start_row} (record seq {record_seq}): truncated \
                         partition to the record start and re-landing from the WAL"
                    );
                    fully_overlapping = false;
                    overlap = 0;
                }
            }
        }
        if fully_overlapping {
            // Idempotent skip (verified): publish target is this
            // record's proven end (`start_row + n`), NOT the physical
            // count. Physical rows beyond the proven end can be
            // surplus from a torn-ahead column tail (entries this
            // node's log does not hold — raft_powerloss cuts 28/54/
            // 59): publishing `current` would make those unproven
            // rows visible and permanently divergent. Monotonic
            // publish makes a smaller target a no-op when already
            // visible, heals a watermark left behind by a crash
            // between append and publish (the re-applied record's
            // own end is exactly the landed end when there is no
            // surplus), and later records raise the watermark to
            // their own proven ends.
            // A keyed table's index still learns these keys
            // (idempotent re-insert; covers replay after a crash
            // that lost the in-memory index increment).
            if handle.is_keyed() {
                let rows = crate::sql::keyed::column_data_rows(
                    handle.schema(),
                    columns,
                    &self.symbol_snapshot(),
                )?;
                let keys: Vec<Vec<u8>> = rows
                    .iter()
                    .map(|r| crate::sql::keyed::encode_key(r, &handle.primary_key_indexes()))
                    .collect();
                handle.pk_index().insert_keys(&keys);
            }
            self.advance_heal_proof(table, date, record_seq, start_row + n);
            return Ok(Some((Arc::clone(&handle), date, (start_row + n) as usize)));
        }
        let skip = overlap as usize;
        let mem_symbols = self.mem_symbols();
        if skip == 0 {
            // Common case (fresh append at the physical tail): write
            // straight from the record's columns. The owned path
            // deep-cloned every column vector — `SymbolStr` strings
            // included — only for the writer to immediately replace
            // the symbol columns with interned indexes.
            if columns.is_empty() || n == 0 {
                return Ok(None);
            }
            handle
                .append_columns_data_borrowed(date, columns, mem_symbols.as_deref())
                .map_err(|e| {
                    crate::error::with_ctx(
                        e,
                        format!("append_columns_data_borrowed({table:?},{date})"),
                    )
                })?;
            self.record_append_dirty(columns);
            replay_verify_invalidate(&handle, date);
        } else {
            let to_append = slice_columns_tail(columns, skip);
            if to_append.is_empty() || row_count_of(&to_append) == 0 {
                return Ok(None);
            }
            self.record_append_dirty(&to_append);
            handle
                .append_columns_data(date, to_append, mem_symbols.as_deref())
                .map_err(|e| {
                    crate::error::with_ctx(e, format!("append_columns_data({table:?},{date})"))
                })?;
            replay_verify_invalidate(&handle, date);
        }
        // Physical rows now end at start_row + n (the overlap prefix
        // was already present; the tail appended the rest).
        // Maintain the keyed table's live-key index with the keys
        // this Append actually landed (tail rows only; the overlap
        // prefix was indexed when it first landed).
        if handle.is_keyed() {
            let rows = crate::sql::keyed::column_data_rows(
                handle.schema(),
                columns,
                &self.symbol_snapshot(),
            )?;
            let keys: Vec<Vec<u8>> = rows
                .iter()
                .skip(skip)
                .map(|r| crate::sql::keyed::encode_key(r, &handle.primary_key_indexes()))
                .collect();
            handle.pk_index().insert_keys(&keys);
        }
        self.advance_heal_proof(table, date, record_seq, start_row + n);
        Ok(Some((handle, date, (start_row + n) as usize)))
    }

    /// Intern every symbol string in `columns` in the leader's
    /// original order (column-major over the whole record, exactly
    /// as `Table::materialize` interns on first apply), returning the
    /// dictionary indexes per column (`None` entries for non-symbol
    /// columns). Re-interning a symbol whose dictionary tail was
    /// lost to a crash re-appends it — at its original index when
    /// replay proceeds in log order — which is what heals dict-loss
    /// during replay; verification then compares those indexes
    /// against the stored column.
    pub(crate) fn intern_record_symbols(
        &self,
        columns: &[ColumnData],
        schema: &[crate::types::ColumnDef],
    ) -> Result<Vec<Option<Vec<u32>>>> {
        let mut out = Vec::with_capacity(columns.len());
        for (ci, col) in columns.iter().enumerate() {
            // Declared TEXT/VARCHAR on a disk table (issue #226):
            // never interned, on leader or follower. `None` here
            // means "written as strings" (see `record_row_keys`).
            let text_var = matches!(self.backend(), Backend::Disk { .. })
                && schema.get(ci).is_some_and(|d| d.is_text_var_column());
            match col {
                ColumnData::SymbolStr(_) if text_var => out.push(None),
                ColumnData::SymbolStr(values) => {
                    let mut idxs = Vec::with_capacity(values.len());
                    for v in values {
                        match v {
                            Some(s) => idxs.push(match self.backend() {
                                Backend::Disk { db } => db.intern_symbol(s)?,
                                Backend::Mem { symbols } => symbols.intern(s)?,
                            }),
                            None => idxs.push(SYMBOL_NULL),
                        }
                    }
                    out.push(Some(idxs));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    /// Make replay-healed dictionary entries durable (disk backend;
    /// a dirty-check no-op when nothing was re-interned).
    pub(crate) fn flush_replayed_symbols(&self) -> Result<()> {
        match self.backend() {
            Backend::Disk { db } => db.flush(),
            Backend::Mem { .. } => Ok(()),
        }
    }

    /// F4 (durability audit) heal gate for a divergent overlapping
    /// Append found during startup replay: the overlap may be
    /// truncated away and re-landed from the WAL only when ALL of
    /// these hold:
    ///
    /// * we are inside `replay_wal` on this thread (the
    ///   [`ReplayVerifyGuard`] thread-local is installed) — a live
    ///   stream never heals: divergence there is a divergent log
    ///   and stays `CorruptLog`;
    /// * the record is past the startup checkpoint floor
    ///   ([`ReplState::replay_floor`]): at/below the floor the
    ///   durable bytes are checkpointed state (F3 checksums guard
    ///   them) and replay must never rewrite them from the log;
    /// * the overlap does not reach into a sealed clustered body
    ///   (no parted index, or the record starts at/after
    ///   `body_rows` in the post-seal tail): the body's storage
    ///   order is permuted, so truncating to `start_row` would cut
    ///   the sealed generation.
    fn torn_tail_healable(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
        start_row: u64,
        record_seq: u64,
    ) -> bool {
        if !replay_verify_enabled() {
            return false;
        }
        let Some(state) = self.replication() else {
            return false;
        };
        if record_seq <= state.replay_floor() {
            return false;
        }
        match self.sealed_parted_index(handle, date) {
            Ok(None) => true,
            Ok(Some((_, pi))) => start_row >= pi.body_rows() as u64,
            Err(_) => false,
        }
    }

    /// Verify the overlapping prefix of an Append against stored
    /// rows. `overlap` rows of `columns` (from row 0) claim to
    /// already be stored at `start_row` in this partition.
    ///
    /// * Unsealed partition (or a post-seal tail record,
    ///   `start_row >= body_rows`): storage order is append order,
    ///   so the prefix must match positionally, cell for cell.
    /// * Sealed partition with `start_row < body_rows`: a seal has
    ///   physically reordered the body by `(sym, ts)`, so positional
    ///   comparison against pre-seal offsets is meaningless and
    ///   legitimate replay must not error. The prefix is split at
    ///   `body_rows`: rows claiming body positions must be a
    ///   sub-multiset of the sealed **body**, rows past it are the
    ///   post-seal tail and must match positionally. Body membership
    ///   is checked structurally (see `verify_sealed_body`): group by
    ///   cluster symbol, binary-search the timestamp inside the
    ///   symbol's contiguous `.parted` slice, and multiset-compare
    ///   only the candidate stored rows — O(record rows × log n),
    ///   never a whole-partition key map. (Rows are append-only and
    ///   seals only permute them, so a genuinely replayed record's
    ///   rows are all still present in the body segment they were
    ///   appended to.)
    ///
    /// The probe and every stored-row read below use ONE pinned
    /// snapshot of the partition (disk) or one read guard held
    /// across both (mem), so a seal publish landing mid-verification
    /// cannot mix a pre-seal probe with post-seal rows (#224).
    ///
    /// Any mismatch is a divergent log: fail loudly with
    /// `CorruptLog` and do not advance `applied_seq` (the caller
    /// only advances it after apply succeeds).
    fn verify_overlapping_prefix(
        &self,
        handle: &Arc<TableHandle>,
        table: &str,
        date: Date,
        start_row: u64,
        current: u64,
        overlap: usize,
        columns: &[ColumnData],
    ) -> Result<()> {
        let _ = current;
        let interned = self.intern_record_symbols(columns, handle.schema())?;
        let divergent = |detail: String| {
            Error::CorruptLog(format!(
                "divergent overlapping Append to {table:?} partition {date} \
                 start_row={start_row}: {detail}"
            ))
        };
        let record_keys = record_row_keys(columns, &interned, 0..overlap)?;
        if handle.is_in_memory() {
            return self.verify_overlapping_prefix_mem(
                handle,
                date,
                start_row,
                overlap,
                &record_keys,
                &divergent,
            );
        }
        // ONE pinned physical snapshot feeds both the sealed probe
        // and every stored-row read below (#224). The previous code
        // probed the parted index through one snapshot acquisition
        // and read the stored rows through a second, independent
        // one; a background seal publish landing between the two
        // (Append records deliberately do not wait for a
        // non-vacuum seal) mixed the pre-seal probe (`None`) with
        // the post-seal reordered rows, false-diverging a
        // legitimate replay with CorruptLog. A physical snapshot
        // pins its generation (files, `.attrs` and parted metadata
        // under the table lock), so probe and rows always describe
        // the same generation whichever side of a publish this
        // verification lands on.
        let part = self.verify_partition_snapshot(handle, date)?;
        let sealed = self.sealed_parted_index_in_partition(handle, &part)?;
        overlap_verify_pause_after_probe();
        if let Some((cluster_idx, pi)) = sealed {
            let body_rows = pi.body_rows();
            if body_rows > 0 && (body_rows as u64) > start_row {
                return self.verify_sealed_overlap_disk(
                    handle,
                    &part,
                    start_row,
                    overlap,
                    &record_keys,
                    cluster_idx,
                    &pi,
                    &divergent,
                );
            }
        }
        let lo = start_row as usize;
        let stored = Self::row_keys_from_partition(&part, handle.schema(), lo..lo + overlap)?;
        for i in 0..overlap {
            if stored[i] != record_keys[i] {
                return Err(divergent(format!(
                    "record row {i} {:?} != stored row {} {:?}",
                    record_keys[i],
                    lo + i,
                    stored[i]
                )));
            }
        }
        Ok(())
    }

    /// In-memory arm of [`Self::verify_overlapping_prefix`]: one
    /// partitions read guard covers the parted-index probe and
    /// every row read. A mem seal permutes the columns and
    /// publishes its parted index under the partitions write lock
    /// (see `MemTable::seal_partition`), so the guard makes the
    /// probe + reads atomic against a seal publish (#224).
    fn verify_overlapping_prefix_mem<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        divergent: &F,
    ) -> Result<()> {
        let guard = handle
            .mem_guard()
            .ok_or_else(|| Error::CorruptLog("internal: mem table without mem guard".into()))?;
        let cols = guard.get(&date).ok_or_else(|| {
            Error::CorruptLog(format!(
                "internal: overlapping Append to absent mem partition {date}"
            ))
        })?;
        let sealed = self.sealed_parted_index_mem(handle, date)?;
        overlap_verify_pause_after_probe();
        if let Some((cluster_idx, pi)) = sealed {
            let body_rows = pi.body_rows();
            if body_rows > 0 && (body_rows as u64) > start_row {
                return self.verify_sealed_overlap_mem(
                    handle,
                    cols,
                    start_row,
                    overlap,
                    record_keys,
                    cluster_idx,
                    &pi,
                    divergent,
                );
            }
        }
        let lo = start_row as usize;
        for (i, rec) in record_keys.iter().enumerate().take(overlap) {
            let mut row = Vec::with_capacity(cols.len());
            for col in cols.iter() {
                row.push(mem_cell_key(col, lo + i)?);
            }
            if row != *rec {
                return Err(divergent(format!(
                    "record row {i} {:?} != stored row {} {:?}",
                    rec,
                    lo + i,
                    row
                )));
            }
        }
        Ok(())
    }

    /// Sealed probe for an in-memory table, mirroring
    /// [`Self::sealed_parted_index_compute`]: only a configured
    /// cluster column seals a mem partition.
    fn sealed_parted_index_mem(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        let Some(col) = handle.cluster_by() else {
            return Ok(None);
        };
        let schema = handle.schema();
        let Some(idx) = schema.iter().position(|c| c.name == col) else {
            return Err(Error::CorruptLog(format!(
                "cluster column {col:?} not in schema of {:?}",
                handle.name()
            )));
        };
        Ok(handle.parted_index_for(date)?.map(|pi| (idx, pi)))
    }

    /// The one physical snapshot a disk verification reads
    /// (#224): in startup replay, the cached snapshot (invalidated
    /// per-partition when an apply lands rows and wholesale at
    /// non-append-only records); live, a fresh pinned physical
    /// snapshot. Either way the returned partition is
    /// generation-pinned for the whole verification.
    fn verify_partition_snapshot(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Arc<Partition>> {
        if replay_verify_enabled() {
            let key = replay_cache_key(handle, date);
            return REPLAY_VERIFY_CACHE.with(|c| {
                let mut guard = c.borrow_mut();
                let map = guard.as_mut().expect("replay verify cache enabled");
                if map.len() >= 32 && !map.contains_key(&key) {
                    map.clear();
                }
                let entry = map.entry(key).or_insert(ReplayVerifyEntry {
                    count: None,
                    pi: None,
                    snap: None,
                });
                if entry.snap.is_none() {
                    entry.snap = Some(handle.disk_snapshot_physical(date)?);
                }
                Ok(Arc::clone(
                    &entry.snap.as_ref().expect("snapshot just stored").partition,
                ))
            });
        }
        Ok(handle.disk_snapshot_physical(date)?.partition)
    }

    /// Sealed probe against ONE already-acquired partition
    /// snapshot (#224), mirroring
    /// [`Self::sealed_parted_index_compute`] but reading the
    /// parted index from `part` itself — never a second snapshot
    /// acquisition that a concurrent seal publish could straddle.
    fn sealed_parted_index_in_partition(
        &self,
        handle: &Arc<TableHandle>,
        part: &Partition,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        let schema = handle.schema();
        let idx_of = |name: &str| schema.iter().position(|c| c.name == name);
        if let Some(col) = handle.cluster_by() {
            let Some(idx) = idx_of(col) else {
                return Err(Error::CorruptLog(format!(
                    "cluster column {col:?} not in schema of {:?}",
                    handle.name()
                )));
            };
            return Ok(part.parted_index(col)?.map(|pi| (idx, pi)));
        }
        if let Some((col, pi)) = part.cluster_parted_index()? {
            let Some(idx) = idx_of(&col) else {
                return Err(Error::CorruptLog(format!(
                    "cluster column {col:?} not in schema of {:?}",
                    handle.name()
                )));
            };
            return Ok(Some((idx, pi)));
        }
        Ok(None)
    }

    /// `(cluster column index, parted index)` for a sealed
    /// partition, from table config or (offline-converted, disk
    /// only) the partition's persisted `.attrs` cluster line.
    /// `None` = not (yet) sealed clustered.
    fn sealed_parted_index(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        if replay_verify_enabled() {
            let key = replay_cache_key(handle, date);
            let hit = REPLAY_VERIFY_CACHE.with(|c| {
                c.borrow()
                    .as_ref()
                    .and_then(|m| m.get(&key))
                    .and_then(|e| e.pi.clone())
            });
            if let Some(pi) = hit {
                return Ok(pi);
            }
            let pi = self.sealed_parted_index_compute(handle, date)?;
            REPLAY_VERIFY_CACHE.with(|c| {
                if let Some(map) = c.borrow_mut().as_mut() {
                    if map.len() >= 32 && !map.contains_key(&key) {
                        map.clear();
                    }
                    map.entry(key)
                        .or_insert(ReplayVerifyEntry {
                            count: None,
                            pi: None,
                            snap: None,
                        })
                        .pi = Some(pi.clone());
                }
            });
            return Ok(pi);
        }
        self.sealed_parted_index_compute(handle, date)
    }

    fn sealed_parted_index_compute(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        let schema = handle.schema();
        let idx_of = |name: &str| schema.iter().position(|c| c.name == name);
        if let Some(col) = handle.cluster_by() {
            let Some(idx) = idx_of(col) else {
                return Err(Error::CorruptLog(format!(
                    "cluster column {col:?} not in schema of {:?}",
                    handle.name()
                )));
            };
            return Ok(handle.parted_index_for(date)?.map(|pi| (idx, pi)));
        }
        if !handle.is_in_memory() {
            let snap = handle.disk_snapshot(date)?;
            if let Some((col, pi)) = snap.partition.cluster_parted_index()? {
                let Some(idx) = idx_of(&col) else {
                    return Err(Error::CorruptLog(format!(
                        "cluster column {col:?} not in schema of {:?}",
                        handle.name()
                    )));
                };
                return Ok(Some((idx, pi)));
            }
        }
        Ok(None)
    }

    /// Sealed-prefix verification split at `body_rows` (disk arm):
    /// the body part goes to `verify_sealed_body`; the tail part
    /// (record rows claiming positions `>= body_rows`) must match
    /// the stored tail positionally, exactly like the unsealed
    /// branch. Every read comes from the ONE pinned snapshot the
    /// caller already probed (#224) — the sealed body being
    /// verified may include rows appended earlier in this record,
    /// which the physical snapshot includes.
    fn verify_sealed_overlap_disk<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        part: &Partition,
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        cluster_idx: usize,
        pi: &Arc<PartedIndex>,
        divergent: &F,
    ) -> Result<()> {
        let body_rows = pi.body_rows();
        let start = start_row as usize;
        debug_assert!(start < body_rows);
        let body_overlap = overlap.min(body_rows - start);
        let schema = handle.schema();
        let slices: Vec<ColumnSlice<'_>> = schema
            .iter()
            .map(|def| part.column(&def.name))
            .collect::<Result<Vec<_>>>()?;
        let row_key = |r: usize| -> Result<Vec<CellKey>> {
            let mut row = Vec::with_capacity(slices.len());
            for slice in &slices {
                row.push(slice_cell_key(slice, r)?);
            }
            Ok(row)
        };
        if overlap > body_overlap {
            for (k, rec) in record_keys[body_overlap..].iter().enumerate() {
                let stored = row_key(body_rows + k)?;
                if stored != *rec {
                    return Err(divergent(format!(
                        "record row {} {:?} != stored tail row {} {:?}",
                        body_overlap + k,
                        rec,
                        body_rows + k,
                        stored
                    )));
                }
            }
        }
        if body_overlap == 0 {
            return Ok(());
        }
        let body_keys = &record_keys[..body_overlap];
        let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
        let ts_at = |r: usize| -> Result<i64> {
            match ts_idx {
                Some(ti) => match slice_cell_key(&slices[ti], r)? {
                    CellKey::Int(v) => Ok(v),
                    other => Err(divergent(format!(
                        "stored timestamp cell at row {r} is {other:?}, not an integer"
                    ))),
                },
                None => Err(divergent(
                    "internal: timestamp probe on a schema without a timestamp column".to_string(),
                )),
            }
        };
        self.verify_sealed_body(
            body_keys,
            &row_key,
            &ts_at,
            cluster_idx,
            ts_idx,
            pi,
            divergent,
        )
    }

    /// Sealed-prefix verification split at `body_rows` (mem arm):
    /// like [`Self::verify_sealed_overlap_disk`] but reading the
    /// caller's guard-held columns, so probe and rows stay atomic
    /// against a mem seal publish (#224).
    fn verify_sealed_overlap_mem<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        cols: &[MemColumn],
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        cluster_idx: usize,
        pi: &Arc<PartedIndex>,
        divergent: &F,
    ) -> Result<()> {
        let body_rows = pi.body_rows();
        let start = start_row as usize;
        debug_assert!(start < body_rows);
        let body_overlap = overlap.min(body_rows - start);
        let row_key = |r: usize| -> Result<Vec<CellKey>> {
            let mut row = Vec::with_capacity(cols.len());
            for col in cols.iter() {
                row.push(mem_cell_key(col, r)?);
            }
            Ok(row)
        };
        if overlap > body_overlap {
            for (k, rec) in record_keys[body_overlap..].iter().enumerate() {
                let stored = row_key(body_rows + k)?;
                if stored != *rec {
                    return Err(divergent(format!(
                        "record row {} {:?} != stored tail row {} {:?}",
                        body_overlap + k,
                        rec,
                        body_rows + k,
                        stored
                    )));
                }
            }
        }
        if body_overlap == 0 {
            return Ok(());
        }
        let body_keys = &record_keys[..body_overlap];
        let ts_idx = handle.schema().iter().position(|c| c.is_timestamp_column());
        let ts_at = |r: usize| -> Result<i64> {
            match ts_idx {
                Some(ti) => match mem_cell_key(&cols[ti], r)? {
                    CellKey::Int(v) => Ok(v),
                    other => Err(divergent(format!(
                        "stored timestamp cell at row {r} is {other:?}, not an integer"
                    ))),
                },
                None => Err(divergent(
                    "internal: timestamp probe on a schema without a timestamp column".to_string(),
                )),
            }
        };
        self.verify_sealed_body(
            body_keys,
            &row_key,
            &ts_at,
            cluster_idx,
            ts_idx,
            pi,
            divergent,
        )
    }

    /// Check that every record body row (the first `body_keys.len()`
    /// record rows, claiming pre-seal positions `< body_rows`) is
    /// present in the sealed body with exact duplicate counts,
    /// without materialising keys for the whole partition:
    ///
    /// * group record rows by their cluster-symbol cell — every
    ///   stored row with that symbol lives in the one contiguous
    ///   `.parted` slice for it (`null_slice` for NULL symbols);
    /// * with a timestamp column (the seal order is
    ///   `(sym, ts, old_pos)`, so timestamps are non-decreasing
    ///   inside each slice): sort each group's rows by ts,
    ///   binary-search the ts run inside the slice, and
    ///   multiset-compare only those candidate stored rows;
    /// * without a timestamp column: multiset-compare against the
    ///   symbol's whole slice (still bounded by that slice, not the
    ///   partition).
    ///
    /// Decomposition is exact: a candidate stored row can only match
    /// a record row sharing its symbol and ts cells, both of which
    /// are part of every row key, so the (symbol, ts) groups
    /// partition both sides and per-group sub-multiset containment
    /// is equivalent to whole-body containment — including duplicate
    /// counts within each run.
    fn verify_sealed_body<F: Fn(String) -> Error>(
        &self,
        body_keys: &[Vec<CellKey>],
        row_key: &dyn Fn(usize) -> Result<Vec<CellKey>>,
        ts_at: &dyn Fn(usize) -> Result<i64>,
        cluster_idx: usize,
        ts_idx: Option<usize>,
        pi: &PartedIndex,
        divergent: &F,
    ) -> Result<()> {
        let mut groups: HashMap<CellKey, Vec<usize>> = HashMap::new();
        for (i, row) in body_keys.iter().enumerate() {
            let sym = row
                .get(cluster_idx)
                .cloned()
                .ok_or_else(|| divergent(format!("record row {i} has no cluster cell")))?;
            groups.entry(sym).or_default().push(i);
        }
        for (sym, idxs) in groups {
            let slice = match &sym {
                CellKey::SymIdx(id) => pi.slice(*id),
                CellKey::SymNull => pi.null_slice(),
                other => {
                    return Err(divergent(format!(
                        "cluster cell {other:?} is not a symbol key"
                    )))
                }
            };
            if let Some(ti) = ts_idx {
                // Sort this group's record rows by ts value.
                let mut keyed: Vec<(i64, usize)> = Vec::with_capacity(idxs.len());
                for &i in &idxs {
                    let v = match body_keys[i].get(ti) {
                        Some(CellKey::Int(v)) => *v,
                        other => {
                            return Err(divergent(format!(
                                "record row {i} timestamp cell {other:?} is not an integer"
                            )))
                        }
                    };
                    keyed.push((v, i));
                }
                keyed.sort_by_key(|&(v, _)| v);
                let mut run_start = 0usize;
                while run_start < keyed.len() {
                    let v = keyed[run_start].0;
                    let mut run_end = run_start + 1;
                    while run_end < keyed.len() && keyed[run_end].0 == v {
                        run_end += 1;
                    }
                    let lo = ts_lower_bound(ts_at, &slice, v, false)?;
                    let hi = ts_lower_bound(ts_at, &slice, v, true)?;
                    if lo >= hi {
                        let i = keyed[run_start].1;
                        return Err(divergent(format!(
                            "record row {i} {:?} (ts={v}) is not present in the \
                             sealed body slice {slice:?} for symbol {sym:?}",
                            body_keys[i]
                        )));
                    }
                    let mut counts: HashMap<Vec<CellKey>, usize> = HashMap::new();
                    for r in lo..hi {
                        *counts.entry(row_key(r)?).or_insert(0) += 1;
                    }
                    for &(_, i) in &keyed[run_start..run_end] {
                        match counts.get_mut(&body_keys[i]) {
                            Some(c) if *c > 0 => *c -= 1,
                            _ => {
                                return Err(divergent(format!(
                                    "record row {i} {:?} is not present in the \
                                     sealed body (ts={v} run at stored rows \
                                     {lo}..{hi} of symbol {sym:?}'s slice {slice:?})",
                                    body_keys[i]
                                )))
                            }
                        }
                    }
                    run_start = run_end;
                }
            } else {
                let mut counts: HashMap<Vec<CellKey>, usize> = HashMap::new();
                for r in slice.clone() {
                    *counts.entry(row_key(r)?).or_insert(0) += 1;
                }
                for &i in &idxs {
                    match counts.get_mut(&body_keys[i]) {
                        Some(c) if *c > 0 => *c -= 1,
                        _ => {
                            return Err(divergent(format!(
                                "record row {i} {:?} is not present in the \
                                 sealed body slice {slice:?} for symbol {sym:?} \
                                 (no timestamp column to narrow by)",
                                body_keys[i]
                            )))
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Owned comparable keys for stored rows `range` of one pinned
    /// disk partition snapshot (#224). Symbol cells compare by
    /// dictionary index — the record side was interned through the
    /// same dictionary, so a healed dictionary makes the indexes
    /// directly comparable. In startup replay the caller passes
    /// the replay cache's snapshot (invalidated per-partition when
    /// an apply lands rows and cleared wholesale at
    /// non-append-only records; see the cache notes above), so the
    /// snapshot is built once per unchanged partition and reused
    /// across records.
    fn row_keys_from_partition(
        part: &Partition,
        schema: &[crate::types::ColumnDef],
        range: Range<usize>,
    ) -> Result<Vec<Vec<CellKey>>> {
        let slices: Vec<ColumnSlice<'_>> = schema
            .iter()
            .map(|def| part.column(&def.name))
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(range.end.saturating_sub(range.start));
        for r in range {
            let mut row = Vec::with_capacity(slices.len());
            for slice in &slices {
                row.push(slice_cell_key(slice, r)?);
            }
            out.push(row);
        }
        Ok(out)
    }

    /// Append entry whose `LogGap` message matches the given apply error:
    /// `(table, date, start_row)`. Batches are checked entry-by-entry.
    fn append_target_matching(kind: &RecordKind, msg: &str) -> Option<(String, Date, u64)> {
        if let RecordKind::Append {
            table,
            date,
            start_row,
            ..
        } = kind
        {
            let needle = format!(
                "Append to {table:?} partition {date} start_row={start_row} ahead of current rows="
            );
            if msg.contains(&needle) {
                return Some((table.clone(), *date, *start_row));
            }
        }
        None
    }

    /// Whether a record (or any entry of a Batch) creates `table`.
    fn record_creates_table(kind: &RecordKind, table: &str) -> bool {
        match kind {
            RecordKind::CreateTable { name, .. } => name == table,
            RecordKind::Batch { entries } => {
                entries.iter().any(|e| Self::record_creates_table(e, table))
            }
            _ => false,
        }
    }

    /// Decide whether a startup replay `LogGap` may be healed by
    /// discarding and rebuilding one table generation from its CREATE
    /// record in the WAL. Requires proof from the durable epoch map and
    /// an actual `CreateTable` at that exact WAL seq (never guesses via
    /// RENAME or a compacted-away CREATE).
    fn startup_heal_candidate(
        &self,
        record: &LogRecord,
        err: &Error,
        state: &Arc<super::state::ReplState>,
        wal: &Arc<super::log::Wal>,
        applied: u64,
        healed: &mut std::collections::HashSet<(String, u64)>,
    ) -> Result<Option<(String, u64)>> {
        let Error::LogGap(msg) = err else {
            return Ok(None);
        };
        let target = match &record.kind {
            RecordKind::Batch { entries } => entries
                .iter()
                .find_map(|e| Self::append_target_matching(e, msg)),
            other => Self::append_target_matching(other, msg),
        };
        let Some((table, _date, _start_row)) = target else {
            return Ok(None);
        };
        let Some((epoch_seq, id)) = state.name_epoch(&table) else {
            return Ok(None);
        };
        if id == 0 || epoch_seq == 0 || epoch_seq < wal.first_seq() || epoch_seq >= record.seq {
            return Ok(None);
        }
        let rewind_to = epoch_seq - 1;
        if rewind_to >= applied {
            return Ok(None);
        }
        if healed.contains(&(table.clone(), epoch_seq)) {
            return Ok(None);
        }
        let creates = match wal.read_at(epoch_seq)? {
            Some(rec) => Self::record_creates_table(&rec.kind, &table),
            None => false,
        };
        if !creates {
            return Ok(None);
        }
        healed.insert((table.clone(), epoch_seq));
        Ok(Some((table, epoch_seq)))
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
        let _lock = self.repl_write_lock().lock();
        // #397 Step 1b (plan §4.2 rule 6): no manifest certification
        // while this loop applies records — replayed pieces may be
        // shape-skipped/converted against a newer generation, and
        // certifying them would poison the Step 1c cut. The guard
        // clears just before the single end-of-replay checkpoint
        // below, which certifies replay-written bytes only.
        let _replay_guard = state.begin_replay();
        // #397 Step 1c: manifests are static during replay (rule 6 —
        // nothing certifies while this loop applies), so drop any
        // piece-skip cache a previous replay/live apply on this thread
        // loaded and re-read the certified lsns as they are now.
        crate::manifest_recovery::clear_manifest_lsn_cache();
        // Cut the landed rows of unresolved txs first: visible counts
        // load from file lengths, and the replay below re-lands them.
        self.recover_open_txs_from_wal()?;
        // A fenced replica must not replay the record it could not
        // apply: the tree will be replaced wholesale by a snapshot at
        // a seq >= the fence, so replaying here would either wedge
        // startup again or apply positions against the wrong layout.
        if state.needs_snapshot() {
            return Ok(0);
        }
        let mut applied = state.applied_seq();
        // A seal/vacuum/close record whose background publish had
        // not landed when the data watermark checkpointed past it
        // must replay even though `applied_seq` already covers it:
        // start at the seal floor and let `is_on_disk` skip every
        // non-seal record up to the data floor positionally. The
        // already-published case is safe too — the epoch/desc
        // fences in those records' apply turn a re-applied publish
        // into a no-op.
        let seal_floor = state.seal_replay_floor();
        if seal_floor < applied {
            applied = seal_floor;
        }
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
        // Share per-partition snapshots across consecutive replay
        // records (dropped on every exit via the guard).
        let _verify_guard = ReplayVerifyGuard::new();
        // Batched WAL reads: `read_range_raw` holds the WAL lock for
        // one span read per segment run (frames are contiguous on
        // disk), instead of an open+seek+read per record in
        // `read_at`. On a never-checkpointed multi-million-record
        // WAL the per-record path dominated restart time; the
        // applies run outside the WAL lock exactly as before.
        const REPLAY_CHUNK: u64 = 512;
        let mut count = 0usize;
        // Guard: heal a damaged table generation at most once per
        // (table, CREATE epoch) during this replay, so a persistent
        // gap fails loudly instead of looping.
        let mut healed_generations: std::collections::HashSet<(String, u64)> = Default::default();
        'restart: loop {
            let mut restart = false;
            'replay: loop {
                let next = applied + 1;
                let last = wal.last_seq();
                if next > last {
                    break 'replay;
                }
                let to = next.saturating_add(REPLAY_CHUNK - 1).min(last);
                let frames = wal.read_range_raw(next, to)?;
                if frames.is_empty() {
                    return Err(Error::LogGap(format!(
                        "WAL replay missing seq {next} (first={}, last={last})",
                        wal.first_seq(),
                    )));
                }
                for frame in &frames {
                    let record = match crate::repl::log::decode_frame_bytes(frame)? {
                        Some(r) => r,
                        None => {
                            let missing = applied + 1;
                            return Err(Error::LogGap(format!(
                                "WAL replay missing seq {missing} (first={}, last={last})",
                                wal.first_seq(),
                            )));
                        }
                    };
                    match self.apply_log_record_locked_from_wal(&record) {
                        Ok(()) => {}
                        Err(_) if state.needs_snapshot() => {
                            // A layout mismatch fenced this node during replay.
                            // Stop here (applied_seq stays below the offending
                            // record); startup succeeds and the follower asks
                            // the leader for a snapshot instead of failing on
                            // every restart (design §8.4.5).
                            break 'replay;
                        }
                        Err(e) => {
                            // Startup recovery (F-R1): an Append that is
                            // ahead of the partition's physical rows means
                            // this table generation's on-disk state is
                            // damaged (typically an interrupted DROP left a
                            // half-deleted partition). If the durable epoch
                            // map names a CREATE epoch for this table and
                            // the WAL at that exact seq is a CreateTable for
                            // it, discard the damaged generation and replay
                            // it from the CREATE. Never guess and never run
                            // on a live stream (this function is startup
                            // replay only).
                            if let Some((table, epoch_seq)) = self.startup_heal_candidate(
                                &record,
                                &e,
                                &state,
                                &wal,
                                applied,
                                &mut healed_generations,
                            )? {
                                let rewind_to = epoch_seq - 1;
                                eprintln!(
                                    "[repl] startup recovery: table {table:?} partition state \
                                     is behind WAL (record seq {}); discarding damaged \
                                     generation and replaying from CREATE at seq {epoch_seq}",
                                    record.seq
                                );
                                if let Ok(handle) = self.lookup_table(&table) {
                                    if !handle.is_in_memory() {
                                        if let Some(root) = self.root() {
                                            let root = root.to_path_buf();
                                            handle.remove_disk_partitions(&root)?;
                                        }
                                    }
                                    drop(handle);
                                }
                                self.remove_table(&table);
                                replay_verify_clear_all();
                                state.rewind_applied_for_recovery(rewind_to)?;
                                self.clear_tx_registry();
                                self.load_replay_scope()?;
                                applied = rewind_to;
                                restart = true;
                                break 'replay;
                            }
                            // Defence in depth (#358): a TxDmlCommit
                            // retained in the WAL by a pre-fix build
                            // whose insert hits a closed partition can
                            // never apply at its log position. Refuse
                            // the open naming the exact record instead
                            // of the bare io error — skipping it silently
                            // would break the record's cross-partition
                            // atomicity and every positional successor.
                            if let Error::PartitionClosed(date) = e {
                                let is_txdml = match &record.kind {
                                    RecordKind::TxDmlCommit(_) => true,
                                    RecordKind::Batch { entries } => entries
                                        .iter()
                                        .any(|en| matches!(en, RecordKind::TxDmlCommit(_))),
                                    _ => false,
                                };
                                if is_txdml {
                                    return Err(Error::CorruptLog(format!(
                                        "WAL replay refused record seq {} \
                                         (TxDmlCommit): insert partition {date} \
                                         is closed (late rows for a \
                                         closed/compressed date are refused); \
                                         record retained unshipped by a \
                                         pre-fix build — refusing to open the \
                                         data directory; truncate the WAL \
                                         after seq {} to roll this \
                                         never-applied transaction back, or \
                                         restore from backup",
                                        record.seq,
                                        record.seq - 1
                                    )));
                                }
                                return Err(Error::PartitionClosed(date));
                            }
                            return Err(e);
                        }
                    }
                    applied = record.seq;
                    count += 1;
                    if count > 10_000_000 {
                        break 'replay;
                    }
                }
            }
            if !restart {
                break 'restart;
            }
        }
        // Design §2.4 step 4: on a node that takes writes, a tx still
        // open after the whole log was abandoned by its client. A
        // replica keeps it: its leader may still be streaming chunks.
        if state.is_write_allowed() {
            self.abort_open_txs()?;
        }
        if applied > state.applied_seq() {
            state.set_applied(applied)?;
        }
        // End of replay: certification resumes for the bytes replay
        // itself wrote/verified (rule 6), still subject to the
        // writer's generation-change abort and prefix verify.
        drop(_replay_guard);
        if count > 0 {
            // Once per startup replay, not per record. The data goes to
            // disk before the state says it did.
            self.checkpoint_applied()?;
        }
        Ok(count)
    }

    /// Startup heal for the Raft power-loss class where column files
    /// are AHEAD of the surviving log (raft_powerloss cut 28 shape):
    /// a follower live-applied entries whose WAL frames were then
    /// lost to the cut, so its column files hold rows from log
    /// entries no surviving log contains. Torn-append recovery only
    /// equalizes column lengths (to the minimum), the visible
    /// watermark is seeded from those physical lengths, and
    /// positional re-apply published the surplus — so the node
    /// served rows no leader could prove, permanently divergent
    /// contents on an otherwise-converged Raft log.
    ///
    /// Fix: scan the surviving local WAL once and fold the
    /// APPLIED-proven physical end each `(table, partition)` is
    /// proven to have at the startup applied floor (persisted
    /// `applied_seq` raised to purge/snapshot coverage — the same
    /// watermark the Raft SM reports; `Append`/`TxDmlCommit`
    /// inserts carry absolute `start_row`s, so the proof needs no
    /// knowledge of the purged prefix). Any partition whose
    /// physical rows exceed its applied-proven end is truncated
    /// back to that end. Rows above the floor belong to entries
    /// that are either uncommitted on this log (the next leader
    /// may truncate them), committed-but-not-yet-applied here
    /// (the SM re-applies them after startup and re-lands their
    /// rows), or applied-but-not-yet-persisted (the persisted
    /// `applied_seq` can lag the persisted synced watermark when
    /// a checkpoint persisted while an open tx clamped the durable
    /// applied value; #371/#383 — the heal floor includes
    /// `synced_seq`, so fsynced-and-certified rows are proven at
    /// their absolute ends and only rows above every persisted
    /// watermark are cut) —
    /// cutting the unlanded surplus is safe in both directions, and it
    /// stops the visible watermark (seeded from physical files at
    /// open) from ever exceeding what the applied log proves.
    /// Partitions of a table created above coverage with no
    /// append in the surviving log at all are proven to 0.
    ///
    /// Why trusting persisted `synced_seq` in the floor is safe
    /// (#392 round 4): `mark_synced_to` is the only path that
    /// advances it, capped at the in-memory applied seq; in Raft
    /// mode that seq advances only on SM-delivered committed
    /// entries (or snapshot install, which zeroes synced first and
    /// bases applied at the snapshot's committed seq). A persisted
    /// pair with applied < synced therefore requires an open
    /// transaction's blocked watermark in (applied, synced] at
    /// persist time, with every record up to synced already landed
    /// by the SM — it cannot name uncommitted or foreign rows
    /// (the review's S1/S2/S3 hand-built `.repl_state` shapes have
    /// no WAL record that could have produced them, and fix-heal
    /// epoch/mode discipline refuses Raft opens on manual data).
    /// Experiment B (round 4: tracker in persisted writes over the
    /// Raft integration suites) found no execution with persisted
    /// synced above the highest SM-committed seq. Checkpoints also
    /// fsync the registered tier roots before certifying (#392 S5),
    /// so synced covers tier-resident column files too.
    ///
    /// Conservative by construction: a partition is truncated only
    /// on exact proof. Record kinds that rewrite physical rows in
    /// ways the fold cannot model exactly (vacuum, compression,
    /// ALTER, repair, chunked explicit transactions) mark their
    /// partition "unknown" and are skipped; tombstone deletes and
    /// sparse updates never move the physical end and leave the
    /// proof intact. A cut never reaches into a sealed clustered
    /// body. Truncation is a no-op when physical <= proven, and a
    /// scan failure abandons the heal (no truncation) rather than
    /// guessing — SM apply remains the authority and fails loudly
    /// on its own. Startup-only: the live stream never heals.
    pub fn heal_excess_rows_beyond_log(&self, coverage_seq: u64) -> Result<()> {
        // #397 Step 1c: Raft SM re-apply after this heal consults the
        // piece-skip cache on its own thread; clear ours so the heal
        // thread itself never acts on a pre-restart snapshot.
        crate::manifest_recovery::clear_manifest_lsn_cache();
        let Some(state) = self.replication() else {
            return Ok(());
        };
        // #392 S5: keep the registered tier roots current so the
        // next checkpoint certifies them too.
        self.refresh_sync_roots(&state);
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        if state.needs_snapshot() {
            // Fenced: the tree will be replaced wholesale by a
            // snapshot install; truncating towards the local log
            // would fight the coming replacement.
            return Ok(());
        }
        // #397 Step 2a remainder: (re)derive the manifest floor
        // here too — the Raft startup path reaches `applied_state`
        // through this heal, and the heal's own manifest subset
        // below only covers fold-proven partitions.
        self.refresh_certified_floor();
        let _lock = self.repl_write_lock().lock();
        // Proven floor (#383): persisted `applied_seq` raised to
        // purge/snapshot coverage AND to the persisted data-synced
        // watermark. `synced_seq` is persisted evidence the apply
        // landed and its column writes were fsynced before the
        // checkpoint that persisted it; it legitimately exceeds
        // the durable `applied_seq` when an open tx's blocked
        // watermark clamped the latter at persist time. Rows from
        // entries above every persisted watermark are cut here
        // and re-landed by SM re-apply iff they commit (their seqs
        // exceed the replay floor, so re-delivery is never
        // skipped); rows at/below synced must NOT be cut, because
        // replay skips them as already on disk and they would be
        // lost permanently. No per-write cost: both watermarks
        // already exist in `.repl_state`.
        let applied_floor = state
            .applied_seq()
            .max(coverage_seq)
            .max(state.persisted_synced_seq());
        // (table, date) -> proven physical end (`Some`), or unknown
        // (`None`): present-but-unknown partitions are never cut.
        let mut proven: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx_tables: HashMap<u64, String> = HashMap::new();
        let mut created_after_coverage: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let first = wal.first_seq();
        let last = wal.last_seq();
        if last == 0 || last < first {
            return Ok(());
        }
        const SCAN_CHUNK: u64 = 512;
        let mut seq = first;
        let mut scan_complete = true;
        while seq <= last {
            let to = seq.saturating_add(SCAN_CHUNK - 1).min(last);
            let frames = match wal.read_range_raw(seq, to) {
                Ok(f) => f,
                Err(e) => {
                    eprintln!(
                        "[repl] startup heal: WAL scan failed at seq {seq} ({e}); \
                         abandoning excess-row heal (no truncation)"
                    );
                    scan_complete = false;
                    break;
                }
            };
            if frames.is_empty() {
                eprintln!(
                    "[repl] startup heal: WAL scan missing seq {seq}; \
                     abandoning excess-row heal (no truncation)"
                );
                scan_complete = false;
                break;
            }
            for frame in &frames {
                match crate::repl::log::decode_frame_bytes(frame) {
                    Ok(Some(record)) => fold_proven_rows_inner(
                        &record.kind,
                        record.seq,
                        applied_floor,
                        coverage_seq,
                        &mut proven,
                        &mut tx_tables,
                        &mut created_after_coverage,
                    ),
                    Ok(None) => {
                        scan_complete = false;
                        eprintln!(
                            "[repl] startup heal: undecodable WAL frame in scan; \
                             abandoning excess-row heal (no truncation)"
                        );
                        break;
                    }
                    Err(e) => {
                        scan_complete = false;
                        eprintln!(
                            "[repl] startup heal: WAL frame decode failed ({e}); \
                             abandoning excess-row heal (no truncation)"
                        );
                        break;
                    }
                }
            }
            if !scan_complete {
                break;
            }
            seq = to.saturating_add(1);
        }
        if !scan_complete {
            return Ok(());
        }
        // Zero-proof partitions: a table created above coverage
        // holds rows only from appends in this scan, so any of its
        // physical partitions with no append proof is proven to 0
        // rows (the cut took every append frame — its surplus must
        // not survive as visible rows).
        for table in &created_after_coverage {
            let handle = match self.lookup_table(table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if let Ok(dates) = handle.list_dates() {
                for date in dates {
                    proven.entry((table.clone(), date)).or_insert(Some(0));
                }
            }
        }
        // #397 Step 2a (first part): partitions the fold proves
        // (`Some`) heal as before, but a partition with a strict
        // manifest covering the heal floor (§5.2 cut: same
        // generation, schema pin matches, prefix CRCs verify,
        // `lsn >= applied_floor`, WAL covers the persisted
        // applied watermark — the 1c `cut_floor` gate) is cut to
        // the manifest-certified row count instead, with no
        // `.healproof` marker: the manifest is its provenance.
        // This also covers fold-poisoned (`None`) partitions the
        // fold could never cut (vacuum/compress/ALTER/TxChunk
        // rewrites) whenever their manifest certifies them. The
        // fold remains the fallback for uncertified partitions;
        // deleting it wholesale needs the derived-floor replay
        // resume (plan §5.2 step 6 wiring) — see the 2a report.
        let mut targets: Vec<((String, Date), Option<u64>)> = proven.into_iter().collect();
        targets.sort();
        // Pass 1: measure every proven partition first, so the
        // heal-provenance marker (F3) can be published BEFORE any
        // column file is cut. marker_ok=false (marker write
        // failed) vetoes truncations: cutting rows without
        // provenance would recreate the verify-data rc=1 shape.
        let root: Option<std::path::PathBuf> = self.root().map(std::path::Path::to_path_buf);
        let pre_marker = match &root {
            Some(r) => crate::partition::read_heal_proof(r),
            None => HashMap::new(),
        };
        // §5.2 manifest proof for one partition: strict manifest
        // (same generation + schema pin), `lsn >= applied_floor`,
        // prefix CRCs re-verified now, and the WAL covering the
        // persisted applied watermark (the 1c `cut_floor` gate —
        // never cut rows replay cannot re-land). Returns
        // `(certified_rows, manifest_lsn)`.
        let wal_covers = root
            .as_ref()
            .is_some_and(|r| crate::manifest_recovery::wal_covers_applied(r, state.applied_seq()));
        let mut manifest_lsns: Vec<u64> = Vec::new();
        let manifest_proof = |table: &str,
                              date: Date,
                              handle: &crate::sql::catalog::TableHandle|
         -> Option<(u64, u64, crate::manifest_recovery::BootCut)> {
            if !wal_covers {
                return None;
            }
            let r = root.as_ref()?;
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(r, date),
            }
            .ok()?;
            let part = date_root.join(table);
            let storage = crate::partition::resolve_storage_dir(&part);
            let schema = handle.schema();
            let cut =
                crate::manifest_recovery::prepare_boot_cut(&part, &storage, schema, 0).ok()??;
            if !cut.strict || cut.manifest.lsn < applied_floor {
                return None;
            }
            crate::manifest_recovery::verify_boot_cut_prefix(&cut, &storage, schema).ok()?;
            let rows = cut.target_rows as u64;
            let lsn = cut.manifest.lsn;
            Some((rows, lsn, cut))
        };
        // plan: table, date, proven rows, physical rows, manifest-covered, cut
        let mut plan: Vec<(
            String,
            Date,
            u64,
            u64,
            bool,
            Option<crate::manifest_recovery::BootCut>,
        )> = Vec::new();
        for ((table, date), fold_proof) in targets {
            let handle = match self.lookup_table(&table) {
                Ok(h) => h,
                Err(e) => {
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         lookup failed ({e}); skipping excess-row truncation"
                    );
                    continue;
                }
            };
            let physical = match handle.physical_row_count_for_date(date) {
                Ok(n) => n as u64,
                Err(e) => {
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         physical row count failed ({e}); skipping"
                    );
                    continue;
                }
            };
            match manifest_proof(&table, date, &handle) {
                Some((certified_rows, lsn, cut))
                    if fold_proof.is_none_or(|f| certified_rows <= f) =>
                {
                    manifest_lsns.push(lsn);
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         manifest-certified cut to {certified_rows} rows (manifest lsn={lsn} \
                         >= heal floor {applied_floor}; fold proof {:?})",
                        fold_proof
                    );
                    plan.push((table, date, certified_rows, physical, true, Some(cut)));
                }
                Some((certified_rows, lsn, _cut)) => {
                    // The fold proves FEWER rows than the manifest
                    // certifies at its lsn: the manifest was blessed
                    // over bytes replay never proved (end-of-replay
                    // checkpoint sampling lengths incl. surplus).
                    // The tighter fold proof wins and keeps its
                    // `.healproof` provenance — never trust the
                    // looser certified count over the log proof.
                    manifest_lsns.push(lsn);
                    let proven_rows = fold_proof.expect("fold proof present in this arm");
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         fold proof {proven_rows} tighter than manifest rows \
                         {certified_rows} (lsn={lsn}); fold proof wins"
                    );
                    plan.push((table, date, proven_rows, physical, false, None));
                }
                None => {
                    let Some(proven_rows) = fold_proof else {
                        continue;
                    };
                    plan.push((table, date, proven_rows, physical, false, None));
                }
            }
        }
        if !manifest_lsns.is_empty() {
            eprintln!(
                "[repl] startup heal: derived certified_global_floor={} \
                 (min over {} manifest-covered partition lsns, applied floor {applied_floor}; \
                 stored floor {} now feeds applied_state/retention, §5.2 step 6)",
                crate::manifest_recovery::certified_global_floor(&manifest_lsns, applied_floor),
                manifest_lsns.len(),
                state.certified_floor()
            );
        }
        let mut marker_ok = true;
        // Horizon = last seq in the surviving WAL at heal time:
        // SM re-apply advances the marker up to it; the first
        // applied append above it clears the entry (round-3
        // bounded lifecycle — see `HealProofEntry`).
        // Manifest-covered partitions carry their provenance in
        // the manifest itself: no `.healproof` entry is written
        // for them (2a). Fold-cut partitions keep the marker.
        let marker_entries: Vec<(String, String, u64, u64, u64)> = plan
            .iter()
            .filter(|(_, _, proven_rows, physical, manifest_covered, _)| {
                physical > proven_rows && !manifest_covered
            })
            .map(|(t, d, p, _, _, _)| (t.clone(), d.to_string(), applied_floor, *p, last))
            .collect();
        if !marker_entries.is_empty() {
            if let Some(r) = &root {
                if let Err(e) = crate::partition::write_heal_proof(r, &marker_entries) {
                    eprintln!(
                        "[repl] startup heal: heal-proof marker write failed ({e}); \
                         abandoning excess-row truncation (no unprovenanced cuts)"
                    );
                    marker_ok = false;
                }
            }
            // No root (in-memory engine): no files, no marker, no
            // offline verifier — the cut proceeds unmarked.
        }
        // Pass 2: cut. After each successful cut, rewrite the
        // partition's `.checksums` sidecar from the truncated
        // bytes (unique staging + atomic rename inside
        // `write_partition_checksums`), so the offline verifier
        // never sees ShorterThanRecorded for a healed partition.
        // A partition carrying a PRE-EXISTING marker whose rows
        // are already at/below the proof gets the same sidecar
        // rewrite: that is the crash-during-heal completion path
        // (kill after the marker, before/during the cut or the
        // sidecar rewrite) — this heal is idempotent, so the next
        // startup finishes exactly those steps.
        //
        // The rewrite fires ONLY when a sidecar already exists:
        // an absent sidecar verifies clean as Unverified, and
        // creating one on the healed node alone would diverge
        // its file tree from peers that checkpointed nothing
        // (byte-identical-tree invariant).
        // Partition root for the certified-state restore (#459):
        // same tier-aware resolution as `rewrite_sidecar` below.
        let part_path_for =
            |table: &str, date: Date, handle: &TableHandle| -> Option<std::path::PathBuf> {
                let r = root.as_ref()?;
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(date),
                    None => crate::tiering::date_root_on_disk(r, date),
                }
                .ok()?;
                Some(date_root.join(table))
            };
        let rewrite_sidecar = |table: &str, date: Date, handle: &TableHandle| {
            let Some(r) = &root else { return };
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(r, date),
            };
            // #343: unconfigured tier — skip the heal rewrite (never
            // write a sidecar into the hot tree for a tiered date).
            let Ok(date_root) = date_root else { return };
            let part = date_root.join(table);
            let storage = crate::partition::resolve_storage_dir(&part);
            if !storage.is_dir() {
                return;
            }
            if !storage.join(crate::partition::CHECKSUMS_FILE).exists() {
                return;
            }
            // #388: trusted form — this heal just cut (or verified
            // already-cut) bytes against its WAL proof above, so
            // the sidecar rewrite is this operation's own
            // provenance, not a checkpoint re-certifying disk bytes.
            if let Err(e) =
                crate::partition::write_partition_checksums_trusted(&storage, handle.schema())
            {
                eprintln!(
                    "[repl] startup heal: table {table:?} partition {date}: \
                     post-heal sidecar rewrite failed ({e}); will retry next startup"
                );
            }
        };
        // #468: when the fold proof cuts a partition BELOW its
        // manifest-certified row count (the fold wins over a
        // manifest blessed over unproven surplus), the manifest no
        // longer describes the live files: reads would refuse a
        // legitimately healed partition forever ("shorter than the
        // manifest-certified N"). Drop the superseded `.manifest`
        // after the cut lands — the heal marker + trusted sidecar
        // carry provenance until the next checkpoint re-certifies.
        // Idempotent: a crash between cut and drop replays the
        // same fold proof next startup and drops it then.
        let drop_superseded_manifest =
            |table: &str, date: Date, handle: &TableHandle, proven_rows: u64| {
                let Some(part) = part_path_for(table, date, handle) else {
                    return;
                };
                if let Ok(Some(m)) = crate::manifest::PartitionManifest::read_from(&part) {
                    if m.rows > proven_rows {
                        let _ = std::fs::remove_file(part.join(".manifest"));
                        eprintln!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             dropped superseded manifest (certified {} rows > \
                             log-proven {proven_rows}); next checkpoint re-certifies",
                            m.rows
                        );
                    }
                }
            };
        let mut stale_clears: Vec<(String, String)> = Vec::new();
        for (table, date, proven_rows, physical, manifest_covered, cut) in plan {
            let handle = match self.lookup_table(&table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if physical <= proven_rows {
                // #468: crash-during-heal completion — a prior heal
                // cut the files but died before dropping the
                // superseded manifest (fold proof below certified);
                // finish the drop now (no-op when the manifest
                // certifies at/below the proven rows).
                drop_superseded_manifest(&table, date, &handle, proven_rows);
                // #459 §5.2 step 3: even with no surplus to cut, a
                // manifest-covered partition's overlay pointers are
                // restored from the certified pointer bytes — a
                // newer uncertified on-disk pointer (snapshot_end
                // within the certified rows) must not survive.
                if manifest_covered {
                    if let (Some(cut), Some(part_path)) =
                        (&cut, part_path_for(&table, date, &handle))
                    {
                        match crate::manifest_recovery::restore_certified_state(&part_path, cut) {
                            Ok(()) => handle.invalidate_date_bg(date),
                            Err(e) => eprintln!(
                                "[repl] startup heal: table {table:?} partition {date}: \
                                 certified overlay restore failed ({e}); partition left as-is"
                            ),
                        }
                    }
                }
                if pre_marker.contains_key(&(table.clone(), date.to_string())) {
                    rewrite_sidecar(&table, date, &handle);
                    if manifest_covered {
                        // The manifest supersedes any fold-era
                        // provenance marker for this partition.
                        stale_clears.push((table.clone(), date.to_string()));
                        continue;
                    }
                }
                // Legacy/expired marker (round-3): horizon already
                // at/below its floor (no catch-up appends remain
                // for it to track) yet the applied floor has since
                // moved past it — expire it now so this partition
                // verifies with full checks. New-format markers
                // with horizon > floor keep the advance path.
                if let Some((mfloor, _mend, mhorizon)) =
                    pre_marker.get(&(table.clone(), date.to_string()))
                {
                    if *mhorizon <= *mfloor && applied_floor > *mfloor {
                        stale_clears.push((table.clone(), date.to_string()));
                    }
                }
                continue;
            }
            if !marker_ok && !manifest_covered {
                continue;
            }
            // Never cut into a live tombstone/update overlay: the
            // overlay's `snapshot_end` indexes physical rows, so
            // truncating below it would leave a committed pointer
            // whose snapshot_end exceeds the recovered physical
            // rows (the seed-13 `.updated` corruption shape,
            // #362). The proof fold models every row-landing kind,
            // so this should be unreachable; if it ever fires, the
            // surplus stays (loudly logged) instead of corrupting
            // the partition. A snapshot that cannot even be taken
            // (e.g. an already-corrupt overlay) likewise vetoes
            // the cut.
            // #459: for a manifest-covered partition the certified
            // overlay boundaries govern (snapshot_end <= certified
            // rows by manifest invariant); probing the on-disk
            // pointer would let a rogue uncertified pointer veto
            // (or survive) the certified cut. Certified payloads
            // are verified explicitly just before the truncate.
            if !manifest_covered && !handle.is_in_memory() {
                let overlay_end = match handle.disk_snapshot(date) {
                    Ok(snap) => {
                        let upd = snap.updated.as_ref().map_or(0, |u| u.snapshot_end);
                        let del = snap.deleted.as_ref().map_or(0, |d| d.snapshot_end);
                        Some(upd.max(del) as u64)
                    }
                    Err(e) => {
                        eprintln!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             overlay snapshot probe failed ({e}); skipping truncation"
                        );
                        None
                    }
                };
                match overlay_end {
                    Some(end) if end > proven_rows => {
                        eprintln!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             {physical} physical rows exceed log-proven {proven_rows} but a \
                             live overlay indexes {end} rows; skipping truncation"
                        );
                        continue;
                    }
                    Some(_) => {}
                    None => continue,
                }
            }
            match self.sealed_parted_index(&handle, date) {
                Ok(Some((_, pi))) if (proven_rows as usize) < pi.body_rows() => {
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         {physical} physical rows exceed log-proven {proven_rows} but the \
                         cut reaches into the sealed body ({} rows); skipping",
                        pi.body_rows()
                    );
                    continue;
                }
                Ok(_) => {}
                Err(e) => {
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         sealed-body probe failed ({e}); skipping"
                    );
                    continue;
                }
            }
            // #459: certified overlay payloads must verify BEFORE
            // the cut — truncating first and failing the restore
            // would leave a rogue on-disk pointer beside cut columns.
            if manifest_covered {
                if let (Some(cut), Some(part_path)) = (&cut, part_path_for(&table, date, &handle)) {
                    if let Err(e) =
                        crate::manifest_recovery::verify_certified_overlay_payloads(&part_path, cut)
                    {
                        eprintln!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             certified overlay payload verification failed ({e}); \
                             skipping truncation"
                        );
                        continue;
                    }
                }
            }
            // Boot heal (#414 exempt): runs at node start, after
            // the previous incarnation drained on shutdown, so
            // cutting below the seeded published-looking physical
            // count strands no mapping.
            match handle.truncate_partition_date_at_boot(date, proven_rows) {
                Ok(actual) => {
                    eprintln!(
                        "[repl] startup heal: table {table:?} partition {date}: truncated \
                         {physical} physical rows to the log-proven {proven_rows} \
                         ({actual} rows remain; surplus rows belonged to entries absent \
                         from the surviving log and will re-land iff the leader \
                         replicates them)"
                    );
                    // #459 §5.2 step 3: restore the certified
                    // overlay pointers (or remove uncertified ones
                    // the manifest certifies none of) + `.closed` /
                    // `CURRENT` / `.attrs` from the manifest, then
                    // drop any overlay state seeded from the rogue
                    // on-disk pointers.
                    if manifest_covered {
                        if let (Some(cut), Some(part_path)) =
                            (&cut, part_path_for(&table, date, &handle))
                        {
                            match crate::manifest_recovery::restore_certified_state(&part_path, cut)
                            {
                                Ok(()) => handle.invalidate_date_bg(date),
                                Err(e) => eprintln!(
                                    "[repl] startup heal: table {table:?} partition {date}: \
                                     certified overlay restore failed ({e})"
                                ),
                            }
                        }
                    }
                    rewrite_sidecar(&table, date, &handle);
                    // #468: fold proof below the manifest-certified
                    // count supersedes the manifest (see helper).
                    drop_superseded_manifest(&table, date, &handle, proven_rows);
                    if manifest_covered
                        && pre_marker.contains_key(&(table.clone(), date.to_string()))
                    {
                        stale_clears.push((table.clone(), date.to_string()));
                    }
                }
                Err(e) => eprintln!(
                    "[repl] startup heal: table {table:?} partition {date}: \
                     truncation to {proven_rows} rows failed ({e}); skipping"
                ),
            }
        }
        if !stale_clears.is_empty() {
            if let Some(r) = &root {
                if let Err(e) = crate::partition::clear_heal_proof_partitions(r, &stale_clears) {
                    eprintln!(
                        "[repl] startup heal: stale heal-marker expiry failed ({e}); \
                         will retry next startup"
                    );
                }
            }
        }
        Ok(())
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
        // Atomic-statement record capture (keyed upsert / CTAS
        // publish): buffer instead of logging/applying; the flush
        // replays the buffer as one Batch frame. Pending SeqAlloc
        // marks stay pending and are prepended at flush time.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(kind);
            return Ok(LogRecord::new(0, 0, RecordKind::Noop));
        }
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
        // Serial high-water reservations made while building this (or a
        // concurrently building) statement are logged HERE, under the same
        // repl write lock and in the same atomic batch as the rows that
        // consume them — never by a direct `wal.append` in the allocator
        // (review issue 4). `applied_seq` therefore covers every SeqAlloc
        // as soon as the statement applies, and a failed write's tail
        // truncation rolls the marker back together with its rows.
        let ops = self.sequences.pending();
        let mut pending: Vec<RecordKind> = ops.iter().map(|op| op.into_record()).collect();
        let kind = if pending.is_empty() {
            kind
        } else {
            match kind {
                RecordKind::Batch { entries } => {
                    pending.extend(entries);
                    RecordKind::Batch { entries: pending }
                }
                other => {
                    pending.push(other);
                    RecordKind::Batch { entries: pending }
                }
            }
        };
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
            Ok(()) => {
                self.sequences.mark_logged(&ops);
                // Keep the WAL bounded even when every follower is dead:
                // startup replay is too early to help a long-running
                // leader. Throttled to at most one directory scan/second.
                if !raft_mode {
                    state.maybe_apply_retention();
                }
                // Bound restart replay (throttled; the write lock is
                // already held by our caller, as `mark_synced`
                // requires). Raft mode checkpoints through its own
                // snapshot machinery.
                if !raft_mode {
                    self.maybe_checkpoint_applied_locked();
                }
                Ok(record)
            }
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
        // A serial INSERT is logged as a batch of `[SeqAlloc..., Append...]`.
        // Sequence records write no partitions, so they do not turn a
        // rollback-able all-Append statement into an OutcomeUnknown poison
        // case (a `setval` in the same statement behaves the same way).
        let all_append = match &record.kind {
            RecordKind::Append { .. } => true,
            RecordKind::Batch { entries } => entries.iter().all(|e| {
                matches!(
                    e,
                    RecordKind::Append { .. }
                        | RecordKind::SeqAlloc { .. }
                        | RecordKind::SeqSetVal { .. }
                )
            }),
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
        // Layout-fenced generated commits (leader rollback): a Batch /
        // UpdateCommit / DeleteCommit(Marker) / TxDmlCommit whose layout
        // prevalidation (Phase 1 validates every partition before any
        // file is written) raced a seal/vacuum publish before logging. The
        // prevalidation runs before ANY batch entry applies, so nothing
        // from this record touched disk or memory; drop any chunked
        // DELETE staging named by the marker, truncate the WAL record,
        // and report a retryable SchemaChanged — never poison the
        // leader (and never retain an unrollback-able kind 22 whose
        // replay at restart would fence).
        let layout_fence = matches!(
            &orig,
            Error::CorruptLog(msg)
                if msg.starts_with("UpdateCommit layout mismatch")
                    || msg.starts_with("DeleteCommit layout mismatch")
                    || msg.starts_with("TxDmlCommit layout mismatch")
        );
        if layout_fence {
            let retry_msg = match &orig {
                Error::CorruptLog(msg) => msg.clone(),
                _ => "captured statement layout mismatch".to_string(),
            };
            match wal.truncate_after(record.seq - 1) {
                Ok(()) => {
                    match &record.kind {
                        RecordKind::DeleteCommitMarker { txid, .. } => {
                            if self.peek_delete_staging(*txid).is_some() {
                                self.finish_delete_staging(*txid);
                            }
                        }
                        RecordKind::Batch { entries } => {
                            for entry in entries {
                                if let RecordKind::DeleteCommitMarker { txid, .. } = entry {
                                    if self.peek_delete_staging(*txid).is_some() {
                                        self.finish_delete_staging(*txid);
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                    return Err(Error::SchemaChanged(format!(
                        "{retry_msg}; retry the statement"
                    )));
                }
                Err(rb) => {
                    return poison(
                        state,
                        format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                        format!(
                            "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                             failed ({rb}); record seq {} retained unshipped; node poisoned \
                             until restart",
                            record.seq
                        ),
                    );
                }
            }
        }
        // Closed-partition refusal (#358): a TxDmlCommit (possibly in a
        // Batch with SeqAlloc/SeqSetVal bookkeeping) whose Phase-1 fence
        // refused an insert into a closed/compressed partition. Phase 1
        // validates every partition before any file is written, so
        // nothing from this record landed; truncate the WAL record and
        // return the clean PartitionClosed (55000) — never poison, and
        // never retain a record whose replay at restart would refuse
        // the whole data directory.
        let closed_txdml = matches!(orig, Error::PartitionClosed(_))
            && match &record.kind {
                RecordKind::TxDmlCommit(_) => true,
                RecordKind::Batch { entries } => entries
                    .iter()
                    .any(|e| matches!(e, RecordKind::TxDmlCommit(_))),
                _ => false,
            };
        if closed_txdml {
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
                        crate::sql::constraints::remove_constraints_file(&root, name);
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
        // ALTER_TABLE / RENAME_TABLE (review fix 1): the publish
        // itself undoes every converted partition while holding
        // the commit lock (schema_alter rollback), swapping the
        // catalog only on full success. When the on-disk state
        // verifiably matches the pre-statement generation, the
        // statement applied nowhere: drop the WAL record and
        // report the original error WITHOUT poisoning, exactly
        // like the Append/CreateTable rollbacks above. Anything
        // else (partial conversion, unreadable schema) keeps the
        // poison-until-restart behavior below.
        let clean_alter = match &record.kind {
            RecordKind::AlterTable {
                table,
                expected_version,
                ..
            } => match self.lookup_table(table) {
                Ok(h) if h.is_in_memory() => true,
                _ => self.root().is_some_and(|root| {
                    crate::schema_alter::alter_partitions_at_version(root, table, *expected_version)
                }),
            },
            RecordKind::RenameTable { new_name, .. } => self
                .root()
                .is_some_and(|root| crate::schema_alter::rename_fully_undone(root, new_name)),
            _ => false,
        };
        if clean_alter {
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
        // Serial writer: barrier first so no pipelined INSERT record
        // can sit appended-but-unapplied ahead of this record (the
        // follower would apply them in WAL order, the leader would
        // not — divergence).
        let state = self.replication();
        let _barrier = match &state {
            Some(s) => Some(s.pipeline_barrier_begin()?),
            None => None,
        };
        let _lock = self.repl_write_lock().lock();
        self.log_and_apply_locked(kind)
    }

    /// Submit one pipelined INSERT statement to the WAL
    /// (the group-commit design notes steps 1–2): reserve
    /// positional `start_row`s, preflight, prepend pending `SeqAlloc`
    /// marks and append the frame WITHOUT waiting for the fsync.
    /// The caller MUST hold the pipeline submit lock (so WAL seq
    /// order equals reservation order) and MUST drop it before
    /// [`Self::pipeline_finish_insert`].
    ///
    /// Failure rule (design §3.2 step 4, PostgreSQL-style): a
    /// preflight failure, or a WAL append failure that indexed
    /// nothing (`wal.last_seq()` unchanged), rewinds the reservation
    /// and returns the clean error — nothing was logged, the
    /// statement is retryable, and the next submit reseeds/reuses
    /// the counters. A failure after the record was indexed poisons
    /// the pipeline and the node and returns
    /// [`Error::OutcomeUnknown`]; the record is retained (later
    /// frames may already follow it, so truncation is unsafe).
    pub(crate) fn pipeline_submit_insert(
        &self,
        table: &str,
        partitions: Vec<(Date, Vec<ColumnData>)>,
    ) -> Result<LogRecord> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let handle = self.lookup_table(table)?;
        // Canonical-coordinate seed barrier: a VACUUMING seal of a
        // touched partition scheduled between the caller's pre-wait
        // and this submit must publish before the seed below reads
        // the physical count, or the reservation would name
        // pre-vacuum positions the apply barrier then (correctly)
        // refuses. The caller holds the submit lock here; waiting
        // under it is the rare raced case only (the pre-wait in
        // `exec.rs` covers the common one without holding the lock),
        // and the publish never needs the submit lock.
        if let Some(root) = self.root() {
            let targets: Vec<(String, Date)> = partitions
                .iter()
                .map(|(d, _)| (table.to_string(), *d))
                .collect();
            crate::bg_seal::wait_pending_vacuum(root, &targets);
            crate::bg_vacuum::wait_pending_vacuum(root, &targets);
            crate::bg_compress::wait_pending_compress(root, &targets);
        }
        let mut specs: Vec<(String, Date, u64)> = Vec::with_capacity(partitions.len());
        for (date, columns) in &partitions {
            let rows = columns.first().map_or(0, ColumnData::len) as u64;
            specs.push((table.to_string(), *date, rows));
        }
        // Lazy seed: the physical-count read runs only when the
        // reservation counter for a key is missing (pipeline idle /
        // first touch), never per statement mid-flight.
        let starts = state.pipeline_reserve(&specs, &|_t, d| {
            handle.physical_row_count_for_date(d).map(|n| n as u64)
        })?;
        let reservations: Vec<(String, Date, u64)> = specs
            .iter()
            .map(|(t, d, rows)| (t.clone(), *d, *rows))
            .collect();
        // Build the Append entries with the reserved starts.
        let mut appends: Vec<RecordKind> = Vec::with_capacity(partitions.len());
        for ((date, columns), start_row) in partitions.into_iter().zip(starts) {
            appends.push(RecordKind::Append {
                table: table.to_string(),
                date,
                start_row,
                columns,
            });
        }
        // SeqAlloc marks: snapshot under the submit lock, prepend to
        // the batch, and only mark logged once the frame is indexed.
        // A duplicate mark (two in-flight statements from the same
        // block) is safe: apply is idempotent max-set.
        let marks = self.sequences.pending();
        let kind = if marks.is_empty() && appends.len() == 1 {
            appends.into_iter().next().unwrap_or(RecordKind::Noop)
        } else {
            let mut entries: Vec<RecordKind> =
                marks.iter().copied().map(|op| op.into_record()).collect();
            entries.extend(appends);
            RecordKind::Batch { entries }
        };
        // Preflight exactly as the serial path (deterministic
        // failures surface before anything is logged).
        if let Err(e) = self.preflight_appends(&kind) {
            state.pipeline_rewind(&reservations);
            return Err(e);
        }
        // Record capture: buffer the batch and rewind the positional
        // reservation (same-table writers are fenced by the upsert's
        // delete+commit guards until the flush, so no other statement
        // can claim the rewound start rows in between). The flush
        // logs the captured Append with its reserved start_row.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(kind);
            state.pipeline_rewind(&reservations);
            return Ok(LogRecord::new(0, 0, RecordKind::Noop));
        }
        let prev_last = wal.last_seq();
        match wal.append_no_wait(kind, state.term()) {
            Ok(record) => {
                self.sequences.mark_logged(&marks);
                state.pipeline_note_submitted(record.seq);
                Ok(record)
            }
            Err(e) => {
                if wal.last_seq() == prev_last {
                    // Nothing indexed: clean failure, rewind.
                    state.pipeline_rewind(&reservations);
                    Err(e)
                } else {
                    // Indexed but failed (e.g. Always + fsync fault):
                    // the record stays in the WAL; poison the node
                    // and report outcome-unknown. In-flight count is
                    // completed here (no ticket is handed out).
                    state.poison_apply(format!(
                        "pipelined wal append failed ({e}) after indexing seq {}; \
                         record retained unapplied",
                        prev_last + 1
                    ));
                    state.pipeline_complete();
                    Err(Error::OutcomeUnknown(format!(
                        "wal append failed ({e}); outcome unknown: record seq {} was \
                         indexed but not synced; record retained unapplied; node \
                         poisoned until restart",
                        prev_last + 1
                    )))
                }
            }
        }
    }

    /// Finish one pipelined INSERT submitted by
    /// [`Self::pipeline_submit_insert`] (`the group-commit design notes`
    /// §3.2 steps 2–4): wait for the shared group fsync, wait for the
    /// apply turn, then apply under `repl_write_lock` in WAL order.
    /// Holds NO submit lock, so concurrent submitters keep feeding
    /// the fsync wave. Any failure after logging poisons the node
    /// and returns [`Error::OutcomeUnknown`] for this statement;
    /// every other in-flight statement of the wave observes the
    /// poison at its fsync/turn wait and also returns
    /// OutcomeUnknown — no success is ever reported for a record
    /// that was not applied. Returns the record's seq on success
    /// (the caller then runs the ack-mode wait off-lock).
    pub(crate) fn pipeline_finish_insert(&self, record: LogRecord) -> Result<u64> {
        // Record capture: the submit was buffered (and rewound), so
        // there is nothing to fsync or apply yet — the flush owns it.
        if crate::sql::keyed::capture_active() {
            return Ok(record.seq);
        }
        // No seal can land between this statement's reservation and
        // its apply: every seal-logging path takes the pipeline
        // barrier (draining this statement) before logging its seal
        // record, and append apply itself never seals.
        let seq = self.pipeline_finish_insert_inner(record)?;
        // Idle drain: with nothing in flight, drop the positional
        // counters. This must NEVER take the submit lock: a
        // multi-ticket shipper (chunked DELETE) finishes its tickets
        // one by one on this thread, and a barrier that grabbed the
        // submit lock after the first ticket's apply waits for
        // `in_flight == 0` — tickets only this thread can finish.
        // Blocking here on the submit lock would deadlock that
        // drain (and, for single-ticket INSERTs, merely stall every
        // finisher behind a snapshot barrier). `pipeline_clear_if_idle`
        // re-checks `in_flight == 0` under the inner lock — the same
        // lock every reserve increments under — so the check is
        // authoritative without the submit lock: a reserve either
        // landed first (in_flight > 0, no clear) or lands after the
        // clear and reseeds. The next submission then reseeds from
        // current physical counts, including any shrink a logged
        // seal's vacuum caused while this pipeline was busy; a
        // barrier in between would have cleared them anyway, this
        // just does not wait for one. Busy pipelines skip the clear
        // untouched.
        if let Some(state) = self.replication() {
            state.pipeline_clear_if_idle();
        }
        // Bound restart replay on long plain-INSERT runs (throttled;
        // see `maybe_checkpoint_applied`).
        self.maybe_checkpoint_applied();
        Ok(seq)
    }

    fn pipeline_finish_insert_inner(&self, record: LogRecord) -> Result<u64> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        // Exactly-once completion ticket: every exit below disarms it
        // after completing explicitly; a panic between submission and
        // completion still completes on unwind instead of stranding
        // the in-flight count (later barriers would hang on it).
        let mut ticket = PipelineTicketGuard {
            state: Arc::clone(&state),
            done: false,
        };
        // Shared group fsync (off-lock).
        if let Err(e) = wal.wait_synced_through(record.seq) {
            state.poison_apply(format!(
                "pipelined wal fsync failed ({e}) for seq {}; records retained \
                 unapplied",
                record.seq
            ));
            state.pipeline_complete();
            ticket.done = true;
            return Err(Error::OutcomeUnknown(format!(
                "wal fsync failed ({e}); outcome unknown: seq {} may or may not \
                 be durable; node poisoned until restart",
                record.seq
            )));
        }
        // Apply turn (off-lock): all earlier records applied first,
        // so dictionary assignment and visibility stay in WAL order.
        if let Err(e) = state.wait_pipeline_turn(record.seq) {
            state.pipeline_complete();
            ticket.done = true;
            return Err(e);
        }
        let _lock = self.repl_write_lock().lock();
        if let Some(reason) = state.apply_poison() {
            state.pipeline_complete();
            ticket.done = true;
            return Err(Error::OutcomeUnknown(format!(
                "apply not attempted for seq {}: leader apply state poisoned \
                 ({reason}); outcome unknown, restart required",
                record.seq
            )));
        }
        match self.apply_log_record_inner(&record, true) {
            Ok(()) => {
                state.pipeline_complete();
                ticket.done = true;
                // Keep the WAL bounded with a dead follower, as the
                // serial path does. Later records still in flight are
                // above `applied_seq`, which retention never drops.
                state.maybe_apply_retention();
                Ok(record.seq)
            }
            Err(e) => {
                state.poison_apply(format!(
                    "pipelined apply failed for seq {}: {e}",
                    record.seq
                ));
                state.pipeline_complete();
                ticket.done = true;
                Err(Error::OutcomeUnknown(format!(
                    "apply failed ({e}); outcome unknown: record seq {} retained \
                     unapplied in WAL order; node poisoned until restart; \
                     re-read and reconcile after restart",
                    record.seq
                )))
            }
        }
    }

    /// Wait for the configured ack mode for `seq` (leader write path).
    pub(crate) fn wait_ack_mode(&self, seq: u64) -> Result<()> {
        // Record capture: ack waits happen at the atomic flush.
        if crate::sql::keyed::capture_active() {
            return Ok(());
        }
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
        if state.needs_snapshot() {
            return Err(Error::Repl(
                "cannot promote while a layout fence requires a snapshot resync".into(),
            ));
        }
        let _barrier = state.pipeline_barrier_begin()?;
        let _lock = self.repl_write_lock().lock();
        let term = state.bump_term()?;
        state.set_role(crate::repl::Role::Leader)?;
        if state.wal().is_some() {
            let wal = state
                .wal()
                .ok_or_else(|| Error::Repl("wal missing".into()))?;
            // Drop any appended-but-unapplied tail (a follower frame
            // racing this promotion): appending TermStart at
            // wal_last+1 and applying it would jump `applied_seq`
            // over those records, silently skipping their data
            // while keeping their seqs — acked-looking history with
            // holes. Truncating reuses the seqs from applied+1;
            // this node never acked the tail (ack follows apply),
            // and peers rejoining under the probe resync if their
            // history differs at the reused seqs.
            let applied = state.applied_seq();
            if wal.last_seq() > applied {
                wal.truncate_after(applied)?;
            }
            let record = wal.append(RecordKind::TermStart { term }, term)?;
            self.apply_log_record_inner(&record, true)?;
            // The old leader's clients are gone.
            self.abort_open_txs()?;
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
        let _barrier = state.pipeline_barrier_begin()?;
        let _lock = self.repl_write_lock().lock();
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
                let _barrier = state.pipeline_barrier_begin()?;
                let _lock = self.repl_write_lock().lock();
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

/// Every chunked-DELETE commit marker txid in `kind` (including Batch
/// entries). Their staging anchors are finalized only after the record's
/// checkpoint has persisted the post-marker synced/seal floors.
fn collect_delete_marker_txids(kind: &RecordKind, out: &mut Vec<u64>) {
    match kind {
        RecordKind::DeleteCommitMarker { txid, .. } => out.push(*txid),
        RecordKind::Batch { entries } => {
            for entry in entries {
                collect_delete_marker_txids(entry, out);
            }
        }
        _ => {}
    }
}

fn removes_a_table_name(kind: &RecordKind) -> bool {
    match kind {
        RecordKind::Batch { entries } => entries.iter().any(removes_a_table_name),
        other => removed_table_name(other).is_some(),
    }
}

/// The name a record takes away from its table, if it does.
pub(crate) fn removed_table_name(kind: &RecordKind) -> Option<&str> {
    match kind {
        RecordKind::DropTable { name } => Some(name),
        RecordKind::RenameTable { old_name, .. } => Some(old_name),
        _ => None,
    }
}

/// RAII clear of a state's detached-checkpoint in-flight mark at
/// worker exit (see [`Engine::spawn_throttled_checkpoint`]).
struct CheckpointInFlightGuard(Arc<crate::repl::ReplState>);

impl Drop for CheckpointInFlightGuard {
    fn drop(&mut self) {
        self.0.clear_checkpoint_in_flight();
    }
}

/// Make durable exactly the files under the data root `root` (then
/// every directory, deepest first, so each directory entry is
/// persisted after the file it names).
///
/// This replaces a whole-filesystem `syncfs(root)`: `syncfs`
/// flushes EVERY dirty page on the filesystem holding the data
/// dir — including unrelated processes' pages on a busy shared
/// host — and a single call was measured stalling a writer for
/// ~700 ms after a large COPY dirtied hundreds of MB of cache.
/// Everything a checkpoint certifies lives under `root` (column
/// files, generation dirs, `.repl_state`, the WAL tree — WAL
/// durability itself is owned by `Wal`'s own fsyncs before ack),
/// so syncing the tree covers it without the unrelated flush.
/// Files/dirs that vanish mid-walk (concurrent GC/seal publish)
/// are skipped; a missing `root` is an error, as `syncfs`'s open
/// was. Non-regular entries (symlinks, fifos, sockets) are skipped.
/// v1 targets Linux; elsewhere this does nothing.
pub(crate) fn sync_filesystem(root: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::io::ErrorKind;

        // A missing root is a genuine error (callers treat the
        // checkpoint as failed); children vanishing mid-walk race
        // with GC/seal publishes and are skipped below.
        let root_meta = std::fs::symlink_metadata(root)?;
        if !root_meta.is_dir() {
            return Err(Error::Io(std::io::Error::new(
                ErrorKind::NotADirectory,
                format!("sync root {} is not a directory", root.display()),
            )));
        }
        let mut dirs: Vec<std::path::PathBuf> = Vec::new();
        let mut files: Vec<std::path::PathBuf> = Vec::new();
        let mut stack: Vec<std::path::PathBuf> = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            dirs.push(dir.clone());
            let entries = match std::fs::read_dir(&dir) {
                Ok(rd) => rd,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = match entry {
                    Ok(e) => e,
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                let ty = match entry.file_type() {
                    Ok(t) => t,
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                if ty.is_dir() {
                    stack.push(entry.path());
                } else if ty.is_file() {
                    files.push(entry.path());
                }
            }
        }
        // Files first (fdatasync via a read-only fd flushes data +
        // the metadata needed to retrieve it), directories after,
        // deepest first, so a persisted dentry never precedes the
        // synced file it names within this call.
        for path in &files {
            match std::fs::OpenOptions::new().read(true).open(path) {
                Ok(f) => f.sync_all()?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
        for path in &dirs {
            match std::fs::File::open(path) {
                Ok(f) => f.sync_all()?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    #[cfg(not(unix))]
    let _ = root;
    Ok(())
}

/// Whether two `Append` column sets have the same shape for
/// grouping: same column count and the same `ColumnData` variant
/// per column (so concatenation preserves every entry's per-column
/// type exactly; anything else must take the per-entry path, which
/// reports the mismatch the same way it always has).
fn append_columns_same_shape(a: &[ColumnData], b: &[ColumnData]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| std::mem::discriminant(x) == std::mem::discriminant(y))
}

/// Concatenate same-shape `Append` column sets (see
/// [`append_columns_same_shape`]) column-by-column into one column
/// set, rows in entry order. `None` if any shape differs (the
/// caller then falls back to per-entry apply).
fn concat_append_columns(runs: &[&[ColumnData]]) -> Option<Vec<ColumnData>> {
    let first = runs.first()?;
    let mut out: Vec<ColumnData> = first.to_vec();
    for cols in &runs[1..] {
        if cols.len() != out.len() {
            return None;
        }
        for (dst, src) in out.iter_mut().zip(cols.iter()) {
            match (&mut *dst, src) {
                (ColumnData::Bool(a), ColumnData::Bool(b)) => a.extend_from_slice(b),
                (ColumnData::Short(a), ColumnData::Short(b)) => a.extend_from_slice(b),
                (ColumnData::Int(a), ColumnData::Int(b)) => a.extend_from_slice(b),
                (ColumnData::Long(a), ColumnData::Long(b)) => a.extend_from_slice(b),
                (ColumnData::Real(a), ColumnData::Real(b)) => a.extend_from_slice(b),
                (ColumnData::Float(a), ColumnData::Float(b)) => a.extend_from_slice(b),
                (ColumnData::Symbol(a), ColumnData::Symbol(b)) => a.extend_from_slice(b),
                (ColumnData::SymbolStr(a), ColumnData::SymbolStr(b)) => a.extend(b.iter().cloned()),
                (ColumnData::Timestamp(a), ColumnData::Timestamp(b)) => a.extend_from_slice(b),
                _ => return None,
            }
        }
    }
    Some(out)
}

/// One hashable, comparable cell value used to compare a replayed
/// record row against a stored row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CellKey {
    Bool(u8),
    Int(i64),
    Float(u64),
    SymIdx(u32),
    SymNull,
    /// Numeric coefficient at the column scale (`None` = NULL); the
    /// tier is fixed per column, so raw coefficients compare equal.
    Numeric(Option<i128>),
    /// Variable-tier numeric value, canonicalised to a value-key
    /// string (unbounded coefficients do not fit `i128`).
    NumericBig(Option<String>),
    /// Text-var string value (issue #226; `None` = NULL). Compared
    /// by exact string equality, like the numeric-big key.
    Text(Option<String>),
    /// UUID raw bytes (`None` = the all-zero NULL sentinel).
    Uuid(Option<crate::uuid::Uuid>),
}

/// Canonical bits for a float cell: all NaNs (the float NULL) collapse
/// to one key and +0.0/-0.0 compare equal.
fn float_key_bits(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

/// First index in `slice` whose stored timestamp is `>= v`
/// (`upper == false`) or `> v` (`upper == true`), by binary search
/// over the sealed slice (timestamps are non-decreasing inside a
/// symbol slice by the `(sym, ts, old_pos)` seal order). `ts_at`
/// reads one stored timestamp cell.
fn ts_lower_bound(
    ts_at: &dyn Fn(usize) -> Result<i64>,
    slice: &Range<usize>,
    v: i64,
    upper: bool,
) -> Result<usize> {
    let mut lo = slice.start;
    let mut hi = slice.end;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let t = ts_at(mid)?;
        let advance = if upper { t <= v } else { t < v };
        if advance {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

fn sym_cell_key(idx: u32) -> CellKey {
    if idx == SYMBOL_NULL {
        CellKey::SymNull
    } else {
        CellKey::SymIdx(idx)
    }
}

fn missing_cell(col_idx: usize, row: usize) -> Error {
    Error::CorruptLog(format!(
        "overlapping Append verification: column {col_idx} has no stored row {row}"
    ))
}

/// Keys for `range` rows of a record being replayed. `interned` holds
/// the dictionary indexes produced by interning the record's symbol
/// strings (in leader order); other columns read directly.
fn record_row_keys(
    columns: &[ColumnData],
    interned: &[Option<Vec<u32>>],
    range: Range<usize>,
) -> Result<Vec<Vec<CellKey>>> {
    let mut out = Vec::with_capacity(range.end.saturating_sub(range.start));
    for r in range {
        let mut row = Vec::with_capacity(columns.len());
        for (ci, col) in columns.iter().enumerate() {
            let key = match col {
                ColumnData::Bool(v) => v
                    .get(r)
                    .map(|&x| CellKey::Bool(x))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Long(v) | ColumnData::Timestamp(v) => v
                    .get(r)
                    .map(|&x| CellKey::Int(x))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Short(v) => v
                    .get(r)
                    .map(|&x| CellKey::Int(if x == SHORT_NULL { LONG_NULL } else { x as i64 }))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Int(v) => v
                    .get(r)
                    .map(|&x| CellKey::Int(if x == INT_NULL { LONG_NULL } else { x as i64 }))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Real(v) => v
                    .get(r)
                    .map(|&x| CellKey::Float(float_key_bits(f64::from(x))))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Float(v) => v
                    .get(r)
                    .map(|&x| CellKey::Float(float_key_bits(x)))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Numeric8(v) => v
                    .get(r)
                    .map(|&x| CellKey::Numeric((x != NUMERIC8_NULL).then(|| i128::from(x))))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Numeric16(v) => v
                    .get(r)
                    .map(|&x| CellKey::Numeric((x != NUMERIC16_NULL).then_some(x)))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::NumericVar(v) => v
                    .get(r)
                    .map(|d| CellKey::NumericBig(d.as_ref().map(|x| x.canonical_key())))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::Symbol(v) => v
                    .get(r)
                    .map(|&x| sym_cell_key(x))
                    .ok_or_else(|| missing_cell(ci, r))?,
                ColumnData::SymbolStr(values) => {
                    match interned.get(ci).and_then(|o| o.as_ref()) {
                        // Interned SYMBOL column: compare dictionary ids.
                        Some(idxs) => {
                            let idx = idxs.get(r).ok_or_else(|| missing_cell(ci, r))?;
                            sym_cell_key(*idx)
                        }
                        // Text-var column (issue #226): not interned;
                        // compare the strings themselves.
                        None => CellKey::Text(
                            values.get(r).cloned().ok_or_else(|| missing_cell(ci, r))?,
                        ),
                    }
                }
                ColumnData::Uuid(v) => v
                    .get(r)
                    .map(|&u| CellKey::Uuid((!u.is_null()).then_some(u)))
                    .ok_or_else(|| missing_cell(ci, r))?,
            };
            row.push(key);
        }
        out.push(row);
    }
    Ok(out)
}

fn mem_cell_key(col: &MemColumn, row: usize) -> Result<CellKey> {
    let key = match col {
        MemColumn::Bool(v) => v.get(row).map(|&x| CellKey::Bool(x)),
        MemColumn::Long(v) | MemColumn::Timestamp(v) => v.get(row).map(|&x| CellKey::Int(x)),
        MemColumn::Float(v) => v.get(row).map(|&x| CellKey::Float(float_key_bits(x))),
        MemColumn::Symbol(v) => v.get(row).map(|&x| sym_cell_key(x)),
        MemColumn::Short(v) => v
            .get(row)
            .map(|&x| CellKey::Int(if x == SHORT_NULL { LONG_NULL } else { x as i64 })),
        MemColumn::Int(v) => v
            .get(row)
            .map(|&x| CellKey::Int(if x == INT_NULL { LONG_NULL } else { x as i64 })),
        MemColumn::Real(v) => v
            .get(row)
            .map(|&x| CellKey::Float(float_key_bits(f64::from(x)))),
        MemColumn::Numeric8 { coeff, .. } => coeff
            .get(row)
            .map(|&x| CellKey::Numeric((x != NUMERIC8_NULL).then(|| i128::from(x)))),
        MemColumn::Numeric16 { coeff, .. } => coeff
            .get(row)
            .map(|&x| CellKey::Numeric((x != NUMERIC16_NULL).then_some(x))),
        MemColumn::NumericVar { values, .. } => values
            .get(row)
            .map(|d| CellKey::NumericBig(d.as_ref().map(|x| x.canonical_key()))),
        MemColumn::Uuid(v) => v
            .get(row)
            .map(|&u| CellKey::Uuid((!u.is_null()).then_some(u))),
    };
    key.ok_or_else(|| missing_cell(0, row))
}

fn slice_cell_key(slice: &ColumnSlice<'_>, row: usize) -> Result<CellKey> {
    let key = match slice {
        ColumnSlice::Bool(v) => v.get(row).map(|&x| CellKey::Bool(x)),
        ColumnSlice::Long(v) | ColumnSlice::Timestamp(v) => v.get(row).map(|&x| CellKey::Int(x)),
        ColumnSlice::Float(v) => v.get(row).map(|&x| CellKey::Float(float_key_bits(x))),
        ColumnSlice::Symbol(v) => v.get(row).map(|&x| sym_cell_key(x)),
        ColumnSlice::Short(v) => v
            .get(row)
            .map(|&x| CellKey::Int(if x == SHORT_NULL { LONG_NULL } else { x as i64 })),
        ColumnSlice::Int(v) => v
            .get(row)
            .map(|&x| CellKey::Int(if x == INT_NULL { LONG_NULL } else { x as i64 })),
        ColumnSlice::Real(v) => v
            .get(row)
            .map(|&x| CellKey::Float(float_key_bits(f64::from(x)))),
        ColumnSlice::Numeric8 { coeff, .. } => coeff
            .get(row)
            .map(|&x| CellKey::Numeric((x != NUMERIC8_NULL).then(|| i128::from(x)))),
        ColumnSlice::Numeric16 { coeff, .. } => coeff
            .get(row)
            .map(|&x| CellKey::Numeric((x != NUMERIC16_NULL).then_some(x))),
        ColumnSlice::NumericVar { offsets, blob } => {
            let (Some(&lo), Some(&hi)) = (offsets.get(row), offsets.get(row + 1)) else {
                return Err(missing_cell(0, row));
            };
            let d = if lo == hi {
                None
            } else {
                Some(crate::decimal::Decimal::from_var_blob(
                    blob.get(lo as usize..hi as usize)
                        .ok_or_else(|| missing_cell(0, row))?,
                )?)
            };
            Some(CellKey::NumericBig(d.map(|x| x.canonical_key())))
        }
        ColumnSlice::TextVar { offsets, blob, .. } => {
            let (Some(&lo), Some(&hi)) = (offsets.get(row), offsets.get(row + 1)) else {
                return Err(missing_cell(0, row));
            };
            let span = blob
                .get(lo as usize..hi as usize)
                .ok_or_else(|| missing_cell(0, row))?;
            Some(CellKey::Text(crate::types::text_var_decode_at(span, blob)?))
        }
        ColumnSlice::Uuid(v) => v
            .get(row)
            .map(|&u| CellKey::Uuid((!u.is_null()).then_some(u))),
    };
    key.ok_or_else(|| missing_cell(0, row))
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;
    use crate::repl::state::{ReplConfig, ReplMode, ReplState};
    use crate::{Engine, EngineOptions};

    /// Serializes the checkpoint tests below that arm process-global
    /// fault/hook state (`CHECKPOINT_PAUSE_HOOK`, the epoch-marker
    /// fault, the deferred-sync fault): two of them failed once each
    /// in the same gate run (`checkpoint_worker_certifies_only_sampled_prefix`
    /// timing out waiting for its worker to park, and
    /// `checkpointed_bit_rot_detected_by_verify_table_and_reopen`
    /// failing at open) while a sibling checkpoint test held one of
    /// those globals. The hook itself is root-keyed, but the fault
    /// switches are plain statics, so the tests that arm any of them
    /// (or checkpoint while another arms one) must not overlap.
    /// `chunked_delete_marker_replay_survives_split_watermark` is in
    /// the set for the same reason: with the epoch-marker fault armed
    /// by a sibling, its marker checkpoint persists nothing.
    static CHECKPOINT_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Regression test for the finisher/barrier deadlock that hung
    /// `backup_snapshot` under snapshot load (traced cycle: a
    /// chunked-DELETE shipper finished its first ticket, its
    /// finisher wrapper blocked re-acquiring the submit lock to
    /// clear idle counters, and the snapshot barrier — holding the
    /// submit lock while draining `in_flight` to zero — waited on
    /// the shipper's remaining tickets, finishable only by the
    /// blocked shipper thread). The interleaving is forced
    /// deterministically: the shipper submits three tickets, then
    /// finishes them (via the production `pipeline_finish_insert`)
    /// while this thread holds the submit lock exactly as a
    /// draining barrier does. With the fix the finishes complete
    /// under the held lock; without it the first finish blocks and
    /// the test fails on timeout (loudly, without hanging).
    #[test]
    fn pipeline_finisher_never_blocks_on_submit_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(
            dir.path().to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "finisher-deadlock-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                dir.path(),
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("leader WAL open");

        let (submitted_tx, submitted_rx) = mpsc::channel::<Vec<u64>>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let (finished_tx, finished_rx) = mpsc::channel::<u64>();
        let shipper = {
            let engine = Arc::clone(&engine);
            let state = Arc::clone(&state);
            let wal = Arc::clone(&wal);
            std::thread::Builder::new()
                .name("finisher-test-shipper".to_string())
                .spawn(move || {
                    // Submit three tickets the way the chunked-DELETE
                    // shipper does: submit lock held across the submit
                    // loop, released before finishing.
                    let mut records = Vec::new();
                    {
                        let _submit = state.pipeline_submit_lock();
                        for _ in 0..3 {
                            state.pipeline_reserve_slot();
                            let record = wal
                                .append_no_wait(RecordKind::Noop, state.term())
                                .expect("append ticket");
                            state.pipeline_note_submitted(record.seq);
                            records.push(record);
                        }
                    }
                    let seqs: Vec<u64> = records.iter().map(|r| r.seq).collect();
                    submitted_tx.send(seqs).expect("report submitted");
                    // Wait until the test thread holds the submit lock
                    // (exactly what a draining barrier holds), so the
                    // interleaving is deterministic.
                    go_rx.recv().expect("go signal");
                    for record in records {
                        let seq = engine
                            .pipeline_finish_insert(record)
                            .expect("finish ticket");
                        finished_tx.send(seq).expect("report finished");
                    }
                })
                .expect("spawn shipper")
        };

        let seqs = submitted_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("shipper submitted its tickets");
        assert_eq!(seqs.len(), 3);

        // Hold the submit lock the way `pipeline_barrier_begin` does
        // while draining in-flight tickets to zero.
        let submit = state.pipeline_submit_lock();
        go_tx.send(()).expect("release shipper to finish");

        let mut finished = Vec::new();
        let mut blocked = false;
        while finished.len() < seqs.len() {
            match finished_rx.recv_timeout(Duration::from_secs(10)) {
                Ok(seq) => finished.push(seq),
                Err(_) => {
                    blocked = true;
                    break;
                }
            }
        }
        let finished_before_release = finished.len();
        drop(submit);
        if blocked {
            // Release the stranded shipper so the test process can
            // exit cleanly, then fail loudly instead of hanging.
            while finished.len() < seqs.len() {
                match finished_rx.recv_timeout(Duration::from_secs(10)) {
                    Ok(seq) => finished.push(seq),
                    Err(_) => break,
                }
            }
            let _ = shipper.join();
            panic!(
                "deadlock regression: finisher blocked on the submit lock \
                 while a barrier held it draining in_flight \
                 (finished {finished_before_release} of {} tickets before release)",
                seqs.len()
            );
        }
        shipper.join().expect("shipper thread");
        assert_eq!(finished, seqs, "every ticket finished in order");

        // The production barrier now drains immediately.
        let (barrier_tx, barrier_rx) = mpsc::channel::<()>();
        let barrier = {
            let state = Arc::clone(&state);
            std::thread::Builder::new()
                .name("finisher-test-barrier".to_string())
                .spawn(move || {
                    let _barrier = state.pipeline_barrier_begin().expect("barrier");
                    barrier_tx.send(()).expect("report barrier");
                })
                .expect("spawn barrier")
        };
        barrier_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("barrier drained promptly after finishes");
        barrier.join().expect("barrier thread");
        assert!(
            state.applied_seq() >= *seqs.last().expect("last seq"),
            "all tickets applied"
        );
    }

    /// F4 (durability audit): startup replay must not refuse to
    /// boot when an uncheckpointed Append's column tail was torn
    /// by a crash (WAL record durable, stored overlap diverged).
    /// Replay truncates the partition back to the record's start
    /// row and re-lands the record from the WAL, so the node boots
    /// with the WAL's rows. The same divergence on a live stream
    /// (`apply_log_record` outside `replay_wal`) stays a loud
    /// `CorruptLog` — healing is startup-replay-only — and a
    /// record at/below the checkpoint floor is never rewritten
    /// from the log (checkpointed bytes are F3's checksums'
    /// territory, not replay's).
    #[test]
    fn torn_append_tail_healed_by_startup_replay_only() {
        use std::io::{Seek, SeekFrom, Write as _};
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "f4-torn-tail".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (engine, state)
        };
        // Phase 1 (the pre-crash process): WAL-append Create+Append
        // and apply both. `mark` checkpoints (raises the persisted
        // replay floor past the Append) before the "crash" drop.
        let build = |root: &Path, mark: bool| -> LogRecord {
            let (engine, state) = open(root);
            let wal = state.wal().expect("wal open");
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "trades".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("append create");
            engine.apply_log_record(&create).expect("apply create");
            let append = wal
                .append_no_wait(
                    RecordKind::Append {
                        table: "trades".to_string(),
                        date,
                        start_row: 0,
                        columns: vec![
                            ColumnData::Timestamp(vec![
                                1_765_440_000_000_000_000,
                                1_765_440_000_000_000_001,
                            ]),
                            ColumnData::SymbolStr(vec![
                                Some("AAPL".to_string()),
                                Some("MSFT".to_string()),
                            ]),
                            ColumnData::Float(vec![1.5, 2.5]),
                        ],
                    },
                    1,
                )
                .expect("append rows");
            engine.apply_log_record(&append).expect("apply append");
            if mark {
                state.mark_synced().expect("mark synced");
            }
            append
        };
        // Simulate the torn tail: row 0 of `px` holds garbage bytes
        // where the WAL says 1.5 (same length — a torn page, not a
        // torn length).
        let flip_px = |root: &Path| {
            let px = root.join("2026.12.11").join("trades").join("px");
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&px)
                .expect("open px");
            f.seek(SeekFrom::Start(0)).expect("seek px");
            f.write_all(&999.0f64.to_le_bytes()).expect("flip px row 0");
        };
        let px_texts = |engine: &Engine| -> Vec<Option<String>> {
            match engine
                .execute("SELECT px FROM trades ORDER BY ts")
                .expect("query px")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        };
        let original = vec![Some("1.5".to_string()), Some("2.5".to_string())];

        // Happy path: uncheckpointed torn tail healed at startup.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let _ = build(dir.path(), false);
            flip_px(dir.path());
            let (engine, state) = open(dir.path());
            // Force the crash-before-any-checkpoint startup floors
            // (a clean phase-1 drop may have persisted a checkpoint;
            // the real F4 crash persisted none).
            state.set_replay_scope(0, 0, 0, std::collections::HashSet::new());
            engine
                .replay_wal()
                .expect("startup replay must heal the torn tail, not refuse boot");
            assert_eq!(
                px_texts(&engine),
                original,
                "healed rows must come from the WAL record"
            );
        }

        // Negative: the same divergence on a live stream is never
        // healed — it stays a loud CorruptLog. The flip lands AFTER
        // open (whose startup replay would legitimately heal), so
        // the divergence is only ever seen by `apply_log_record`.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let append_rec = build(dir.path(), false);
            let (engine, _state) = open(dir.path());
            flip_px(dir.path());
            let err = engine
                .apply_log_record(&append_rec)
                .expect_err("live-stream divergence must be refused");
            // Refusal is the property: either the divergent-overlap
            // comparison or F3's checksum verdict (its visible
            // snapshot probe surfaces first on this path) — both
            // loud, neither heals on a live stream.
            assert!(
                matches!(&err, Error::CorruptLog(m) if m.contains("divergent"))
                    || matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
                "expected divergent-overlap/refusal error, got {err:?}"
            );
        }

        // Negative: a checkpointed (at/below-floor) record's bytes
        // are never rewritten by replay — the flipped row survives
        // (detecting it is F3's checksum job, not F4 healing).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let append_rec = build(dir.path(), true);
            flip_px(dir.path());
            let (engine, state) = open(dir.path());
            // Checkpointed at startup: replay floor covers the
            // Append (seq 2 was applied + mark_synced in phase 1).
            state.set_replay_scope(
                append_rec.seq,
                append_rec.seq,
                append_rec.seq,
                std::collections::HashSet::new(),
            );
            engine
                .replay_wal()
                .expect("replay skips below-floor record");
            let texts = px_texts(&engine);
            assert_eq!(texts.len(), 2, "rows still served: {texts:?}");
            assert_ne!(
                texts[0],
                Some("1.5".to_string()),
                "below-floor bytes must NOT be healed from the WAL: {texts:?}"
            );
        }
    }

    /// #459 §5.2 step 3: a manifest-certified heal cut must restore
    /// the certified `.deleted` pointer bytes (or remove the pointer
    /// when the manifest certifies none). A newer uncertified
    /// whole-partition pointer with `snapshot_end` equal to the
    /// certified rows must not survive the cut — on the pre-fix tree
    /// it deletes every certified row (fresh-boot live rows 0).
    /// Two cases: certified overlay present / absent (N=2).
    #[test]
    fn heal_manifest_cut_restores_certified_deleted_pointer_468() {
        use std::io::Write as _;

        use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let mut cases_run = 0usize;
        for certified_overlay in [false, true] {
            cases_run += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path();
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "heal-468-overlay".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            let wal = state.wal().expect("wal");
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "trades".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("create");
            engine.apply_log_record(&create).expect("apply create");
            let append = |start_row: u64, base: i64| RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row,
                columns: vec![
                    ColumnData::Timestamp(vec![base, base + 1]),
                    ColumnData::Float(vec![base as f64, (base + 1) as f64]),
                ],
            };
            for rec in [
                wal.append_no_wait(append(0, 10), 1).expect("append 1"),
                wal.append_no_wait(append(2, 12), 1).expect("append 2"),
            ] {
                engine.apply_log_record(&rec).expect("apply append");
            }
            if certified_overlay {
                engine
                    .execute("DELETE FROM trades WHERE px = 10")
                    .expect("certified delete row 0");
            }
            engine.checkpoint_applied().expect("checkpoint");
            let part_root = root.join("2026.12.11").join("trades");
            let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
                .expect("read manifest")
                .expect("manifest");
            assert_eq!(manifest.rows, 4, "certified rows");
            if certified_overlay {
                assert!(manifest.deleted.is_some(), "certified overlay present");
            } else {
                assert!(manifest.deleted.is_none(), "no certified overlay");
            }
            // Poison the fold after certification, then forge a
            // surplus row and a rogue whole-partition `.deleted`.
            wal.append_no_wait(
                RecordKind::VacuumPartition {
                    table: "trades".to_string(),
                    date,
                    source_desc: crate::partition::LayoutDesc::default(),
                    deleted_txid: None,
                    deleted_count: 0,
                    updated_txid: None,
                    deleted_crc32c: 0,
                    updated_crc32c: 0,
                    post_body_rows: 0,
                    post_parted_crc: 0,
                },
                1,
            )
            .expect("vacuum record");
            drop(wal);
            let storage = crate::partition::resolve_storage_dir(&part_root);
            for col in ["ts", "px"] {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(storage.join(col))
                    .expect("open col");
                f.write_all(&99i64.to_le_bytes()).expect("forge row");
            }
            let rogue = crate::partition::DeletedPointer::for_whole_partition(
                99,
                "-".to_string(),
                Default::default(),
                4,
            );
            rogue.write_atomic(&part_root).expect("write rogue pointer");
            engine
                .lookup_table("trades")
                .expect("lookup trades")
                .drop_disk_writers();
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            let px_len = std::fs::metadata(storage.join("px")).expect("meta").len();
            assert_eq!(px_len, 32, "manifest cut to 4 certified rows");
            let on_disk_deleted = crate::partition::load_deleted_state(&part_root, 4)
                .ok()
                .flatten();
            let want_live = if certified_overlay { 3 } else { 4 };
            let live_after_fresh_boot = on_disk_deleted
                .as_ref()
                .map_or(4, |d| (0..4usize).filter(|r| !d.is_deleted(*r)).count());
            assert_eq!(
                live_after_fresh_boot, want_live,
                "certified pointer restored (certified_overlay={certified_overlay})"
            );
            let rows_now = match engine
                .execute("SELECT px FROM trades ORDER BY px")
                .expect("query")
            {
                QueryResult::Rows(rs) => rs.to_text_rows().len(),
                other => panic!("unexpected {other:?}"),
            };
            assert_eq!(rows_now, want_live, "in-process rows after heal");
        }
        eprintln!(
            "heal_manifest_cut_restores_certified_deleted_pointer_468 cases examined: N={cases_run}"
        );
    }

    /// Regression (raft_powerloss cut 28): column files ahead of
    /// the surviving WAL must be cut back to the log-proven end at
    /// startup. Phase 1 applies Create + two Appends (4 physical
    /// rows); the "power cut" is simulated by truncating the WAL
    /// back to seq 2, so only the first Append (2 rows) is proven.
    /// `heal_excess_rows_beyond_log` must truncate the partition to
    /// 2 rows. Negative: a VACUUM record after the Appends poisons
    /// the proof (whole-partition rewrite the fold cannot model),
    /// so the same surplus is left untouched.
    #[test]
    fn startup_heal_truncates_rows_beyond_log_proven_end() {
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "excess-heal".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (engine, state)
        };
        let rows = |engine: &Engine| -> Vec<Option<String>> {
            match engine
                .execute("SELECT px FROM trades ORDER BY ts")
                .expect("query")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        };
        let append = |start_row: u64, base: i64| RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(vec![base, base + 1]),
                ColumnData::Float(vec![base as f64, (base + 1) as f64]),
            ],
        };
        // Phase 1: Create + Append(0..2) + Append(2..4), all applied.
        // Optionally append a VACUUM record (never applied — the
        // fold only reads it) to poison the proof.
        let build = |root: &Path, vacuum_after: bool, keep_seq: u64| {
            let (engine, state) = open(root);
            let wal = state.wal().expect("wal open");
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "trades".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("append create");
            engine.apply_log_record(&create).expect("apply create");
            for rec in [
                wal.append_no_wait(append(0, 10), 1).expect("append 1"),
                wal.append_no_wait(append(2, 12), 1).expect("append 2"),
            ] {
                engine.apply_log_record(&rec).expect("apply append");
            }
            if vacuum_after {
                wal.append_no_wait(
                    // Source desc equal to the live (unsealed,
                    // epoch-0) layout with no overlay identities:
                    // replay treats this record as an
                    // already-published no-op instead of fencing.
                    RecordKind::VacuumPartition {
                        table: "trades".to_string(),
                        date,
                        source_desc: crate::partition::LayoutDesc::default(),
                        deleted_txid: None,
                        deleted_count: 0,
                        updated_txid: None,
                        deleted_crc32c: 0,
                        updated_crc32c: 0,
                        post_body_rows: 0,
                        post_parted_crc: 0,
                    },
                    1,
                )
                .expect("append vacuum");
            }
            // The cut: WAL tail beyond `keep_seq` is lost, the
            // column files keep all 4 applied rows.
            wal.truncate_after(keep_seq).expect("truncate wal tail");
            drop(wal);
            drop(engine);
        };

        // Happy path: unproven surplus rows (2) are cut at startup.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 2);
            // Pre-cut sidecar over all 4 rows: the heal must
            // refresh it to the truncated bytes.
            let storage0 = crate::partition::resolve_storage_dir(
                &dir.path().join("2026.12.11").join("trades"),
            );
            crate::partition::write_partition_checksums(&storage0, &schema)
                .expect("pre-cut sidecar");
            let (engine, state) = open(dir.path());
            // Deterministic applied floor: applied through seq 2
            // (the surviving Append), coverage 0.
            state.force_set_applied_persisted(2).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine),
                vec![Some("10".to_string()), Some("11".to_string())],
                "only the log-proven rows may remain"
            );
            // Idempotent: a second heal is a no-op.
            engine.heal_excess_rows_beyond_log(0).expect("heal again");
            assert_eq!(rows(&engine).len(), 2);
            // F3: provenance marker + refreshed sidecar landed.
            let proof = crate::partition::read_heal_proof(dir.path());
            assert_eq!(
                proof.get(&("trades".to_string(), "2026.12.11".to_string())),
                Some(&(2, 2, 2)),
                "heal marker must record (floor=2, proven_end=2): {proof:?}"
            );
            let storage = crate::partition::resolve_storage_dir(
                &dir.path().join("2026.12.11").join("trades"),
            );
            let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
                .expect("verify sidecar");
            assert!(
                report
                    .columns
                    .iter()
                    .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
                "post-heal sidecar must verify Ok (no ShorterThanRecorded): {report:?}"
            );
        }

        // Absent-sidecar path: with no pre-existing `.checksums`
        // the heal must NOT create one (a heal-only sidecar would
        // diverge this node's file tree from peers — the
        // raft_cluster byte-identical invariant), and the
        // truncated partition still verifies clean (Unverified).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 2);
            let storage = crate::partition::resolve_storage_dir(
                &dir.path().join("2026.12.11").join("trades"),
            );
            let _ = std::fs::remove_file(storage.join(crate::partition::CHECKSUMS_FILE));
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            let had_sidecar = storage.join(crate::partition::CHECKSUMS_FILE).exists();
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine),
                vec![Some("10".to_string()), Some("11".to_string())],
                "only the log-proven rows may remain"
            );
            assert_eq!(
                storage.join(crate::partition::CHECKSUMS_FILE).exists(),
                had_sidecar,
                "heal must not create a sidecar where none existed"
            );
            if !had_sidecar {
                let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
                    .expect("verify sidecar");
                assert!(
                    report.is_clean(),
                    "no-sidecar healed partition must verify clean: {report:?}"
                );
            }
        }

        // F4 crash phases (round 2): kill after the marker but
        // before/during the cut must be completed idempotently by
        // the next startup heal — rows cut, columns equal, sidecar
        // refreshed. Phase C: all columns already cut, sidecar
        // still records the pre-cut length.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 2);
            let part = dir.path().join("2026.12.11").join("trades");
            let storage = crate::partition::resolve_storage_dir(&part);
            crate::partition::write_partition_checksums(&storage, &schema)
                .expect("pre-cut sidecar");
            crate::partition::write_heal_proof(
                dir.path(),
                &[("trades".to_string(), "2026.12.11".to_string(), 2, 2, 2)],
            )
            .expect("marker");
            for col in ["ts", "px"] {
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .open(storage.join(col))
                    .expect("open col");
                f.set_len(16).expect("cut col"); // 2 rows * 8 bytes
            }
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            engine
                .heal_excess_rows_beyond_log(0)
                .expect("heal completes");
            assert_eq!(rows(&engine).len(), 2, "rows already at proven end");
            let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
                .expect("verify sidecar");
            assert!(
                report
                    .columns
                    .iter()
                    .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
                "crash-completed heal must refresh the stale sidecar: {report:?}"
            );
        }

        // F4 phase B: kill between columns (only `ts` cut). Open
        // recovery equalizes column lengths before the heal (the
        // production order); the heal then completes the sidecar.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 2);
            let part = dir.path().join("2026.12.11").join("trades");
            let storage = crate::partition::resolve_storage_dir(&part);
            crate::partition::write_partition_checksums(&storage, &schema)
                .expect("pre-cut sidecar");
            crate::partition::write_heal_proof(
                dir.path(),
                &[("trades".to_string(), "2026.12.11".to_string(), 2, 2, 2)],
            )
            .expect("marker");
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(storage.join("ts"))
                .expect("open ts");
            f.set_len(16).expect("cut ts only");
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            engine
                .heal_excess_rows_beyond_log(0)
                .expect("heal completes");
            assert_eq!(
                rows(&engine),
                vec![Some("10".to_string()), Some("11".to_string())],
                "between-columns kill must converge to the proven rows"
            );
            let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
                .expect("verify sidecar");
            assert!(
                report
                    .columns
                    .iter()
                    .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
                "between-columns heal must refresh the sidecar: {report:?}"
            );
        }

        // marker lifecycle: heal with the second Append
        // still in the surviving WAL (keep_seq=3, horizon=3,
        // floor=2). #371: the seq-3 append is modelled as TORN
        // here (partition cut to 3 physical rows, below its
        // absolute end 4) so the heal still cuts to the floor
        // proof 2 — a fully landed seq-3 append at/below the heal
        // floor (applied or synced watermark) is proven exactly
        // and kept (see `startup_heal_synced_floor_proof_383`).
        // Catch-up
        // apply of seq 3 ADVANCES the marker
        // to (3, 4, 3); the first fresh append (seq 4 > horizon)
        // CLEARS it — full checks from then on.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 3);
            // Torn BEFORE open (visible watermark seeds from the
            // truncated lengths), with the persisted applied at 3
            // so open-replay does not repair seq 3 back to 4 rows
            // before the heal sees it; the heal floor is then
            // rewound to 2.
            let storage = crate::partition::resolve_storage_dir(
                &dir.path().join("2026.12.11").join("trades"),
            );
            for col in ["ts", "px"] {
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .open(storage.join(col))
                    .expect("open col");
                f.set_len(24).expect("torn cut col"); // 3 rows * 8 bytes
            }
            let pre = ReplState::new(
                dir.path().to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "excess-heal".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            pre.set_applied(3).expect("applied 3");
            pre.mark_synced_to(3).expect("synced 3");
            drop(pre);
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(rows(&engine).len(), 2, "heal cuts to proven 2");
            let proof = crate::partition::read_heal_proof(dir.path());
            assert_eq!(
                proof.get(&("trades".to_string(), "2026.12.11".to_string())),
                Some(&(2, 2, 3)),
                "marker must record (floor=2, proven=2, horizon=3): {proof:?}"
            );
            let catchup = crate::repl::LogRecord::new(3, 1, append(2, 12));
            engine.apply_log_record(&catchup).expect("catch-up apply");
            assert_eq!(rows(&engine).len(), 4);
            let proof = crate::partition::read_heal_proof(dir.path());
            assert_eq!(
                proof.get(&("trades".to_string(), "2026.12.11".to_string())),
                Some(&(3, 4, 3)),
                "catch-up append must advance the marker: {proof:?}"
            );
            let fresh = crate::repl::LogRecord::new(4, 1, append(4, 14));
            engine.apply_log_record(&fresh).expect("fresh apply");
            assert_eq!(rows(&engine).len(), 6);
            let proof = crate::partition::read_heal_proof(dir.path());
            assert!(
                proof.is_empty(),
                "first post-horizon append must clear the marker: {proof:?}"
            );
        }

        // Zero-proof (cut-54 shape): the cut keeps only the CREATE
        // (seq 1) — no Append survives, so the table created above
        // coverage is proven to 0 rows and every surplus row goes.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path(), false, 1);
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(1).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine).len(),
                0,
                "no surviving Append may keep surplus rows visible"
            );
        }

        // Negative: VACUUM after the Appends poisons the proof, so
        // the surplus rows are left untouched (never guessed).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            // Keep seqs 1..=4 (Create, both Appends, VACUUM): the
            // proof is poisoned, so no truncation may happen.
            build(dir.path(), true, 4);
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(rows(&engine).len(), 4, "unknown proof must never truncate");
        }
    }

    /// #397 Step 2a first part: a manifest-certified partition the
    /// fold cannot prove (a VACUUM record in the surviving WAL
    /// poisons its proof to unknown) is still cut to the certified
    /// row count at startup heal — by the §5.2 manifest rule, with
    /// no `.healproof` marker. Pre-2a the fold alone retains the
    /// forged surplus rows.
    #[test]
    fn startup_heal_manifest_cut_poisoned_fold_partition_397() {
        use std::io::Write;

        use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "manifest-heal-397".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("wal");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("create");
        engine.apply_log_record(&create).expect("apply create");
        let append = |start_row: u64, base: i64| RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(vec![base, base + 1]),
                ColumnData::Float(vec![base as f64, (base + 1) as f64]),
            ],
        };
        for rec in [
            wal.append_no_wait(append(0, 10), 1).expect("append 1"),
            wal.append_no_wait(append(2, 12), 1).expect("append 2"),
        ] {
            engine.apply_log_record(&rec).expect("apply append");
        }
        // Certify: manifest rows=4, lsn=applied=3.
        engine.checkpoint_applied().expect("checkpoint");
        let part_root = root.join("2026.12.11").join("trades");
        let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
            .expect("read manifest")
            .expect("manifest certified");
        assert_eq!(manifest.rows, 4, "certified rows");
        assert_eq!(manifest.lsn, 3, "certified lsn == applied");
        // Poison the fold: a VACUUM record after the appends.
        wal.append_no_wait(
            RecordKind::VacuumPartition {
                table: "trades".to_string(),
                date,
                source_desc: crate::partition::LayoutDesc::default(),
                deleted_txid: None,
                deleted_count: 0,
                updated_txid: None,
                deleted_crc32c: 0,
                updated_crc32c: 0,
                post_body_rows: 0,
                post_parted_crc: 0,
            },
            1,
        )
        .expect("vacuum record");
        drop(wal);
        // Forge surplus rows directly in the column files (a
        // foreign tail no WAL record proves).
        let storage = crate::partition::resolve_storage_dir(&part_root);
        for col in ["ts", "px"] {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(storage.join(col))
                .expect("open col");
            f.write_all(&99i64.to_le_bytes()).expect("forge row");
            f.write_all(&99i64.to_le_bytes()).expect("forge row");
        }
        // Drop the cached writer so the heal measures physical
        // file lengths (the startup shape: no writer exists yet),
        // not the writer's in-memory count.
        engine
            .lookup_table("trades")
            .expect("lookup trades")
            .drop_disk_writers();
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        for col in ["ts", "px"] {
            assert_eq!(
                std::fs::metadata(storage.join(col)).expect("meta").len(),
                32,
                "{col} cut to the certified 4 rows"
            );
        }
        match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query")
        {
            QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows().len(), 4, "4 live rows"),
            other => panic!("expected rows, got {other:?}"),
        }
        let proof = crate::partition::read_heal_proof(root);
        assert!(
            !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
            "manifest cut writes no healproof marker: {proof:?}"
        );
        eprintln!(
            "manifest-heal-397 cases examined: N=1 (poisoned fold, manifest cut exact, no healproof)"
        );
    }

    /// #362: rows landed ONLY by a chunked-tx COPY commit
    /// (`TxBegin`/`TxChunk`/`TxCommit`, Segment placement) are
    /// log-proven at their committed absolute end. The startup
    /// heal must NOT truncate them to the zero-proof (0) on
    /// restart — that silently dropped acked COPY rows on the
    /// restarted node (seeds 10/22) and, under a live `.updated`
    /// overlay, left a pointer beyond the recovered physical
    /// rows (seed 13). Edge (#371/#383): with persisted applied
    /// BELOW the commit seq but the persisted SYNCED watermark
    /// covering it, the rows are proven at their absolute end and
    /// kept; only a TORN land (physical below the committed end,
    /// floor below the commit) is still cut to the first-seen
    /// start.
    #[test]
    fn startup_heal_keeps_copy_committed_rows() {
        use std::path::Path;

        use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
        use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "copy-heal".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (engine, state)
        };
        let rows = |engine: &Engine| -> Vec<Option<String>> {
            match engine
                .execute("SELECT px FROM trades ORDER BY ts")
                .expect("query")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        };
        // Build: Create(1) + TxBegin(2) + TxChunk(3) + TxCommit(4),
        // all applied through the normal apply path.
        let build = |root: &Path| {
            let (engine, state) = open(root);
            let wal = state.wal().expect("wal open");
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "trades".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("append create");
            engine.apply_log_record(&create).expect("apply create");
            let begin = wal
                .append_no_wait(
                    RecordKind::TxBegin {
                        txid: 77,
                        table: "trades".to_string(),
                        schema_version: 1,
                        purpose: TxPurpose::Copy,
                    },
                    1,
                )
                .expect("append begin");
            engine.apply_log_record(&begin).expect("apply begin");
            let chunk = wal
                .append_no_wait(
                    RecordKind::TxChunk {
                        txid: 77,
                        chunk_seq: 0,
                        partitions: vec![TxPartitionChunk {
                            date,
                            placement: TxPlacement::Segment,
                            start_row: 0,
                            columns: vec![
                                ColumnData::Timestamp(vec![100, 101]),
                                ColumnData::Float(vec![1.5, 2.5]),
                            ],
                        }],
                    },
                    1,
                )
                .expect("append chunk");
            engine.apply_log_record(&chunk).expect("apply chunk");
            let commit = wal
                .append_no_wait(
                    RecordKind::TxCommit {
                        txid: 77,
                        table: "trades".to_string(),
                        schema_version: 1,
                        partitions: vec![TxPartitionCommit {
                            date,
                            placement: TxPlacement::Segment,
                            start_row: 0,
                            row_count: 2,
                        }],
                    },
                    1,
                )
                .expect("append commit");
            engine.apply_log_record(&commit).expect("apply commit");
            assert_eq!(rows(&engine).len(), 2, "COPY rows live before restart");
            drop(wal);
            drop(engine);
        };

        // Applied floor covers the commit: COPY rows are proven
        // and survive the startup heal untouched.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path());
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(4).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine),
                vec![Some("1.5".to_string()), Some("2.5".to_string())],
                "COPY-committed rows must survive the startup heal (#362)"
            );
        }

        // Edge (#371/#383), REACHABLE shape (#392 round 4): the COPY
        // commit lands, then a SECOND tx begins and stays open. A
        // checkpoint during that tx persists durable applied
        // clamped below the open begin with synced at the applied
        // tip — the heal floor's synced term covers the commit, so
        // the rows are proven and kept with no marker. Written by
        // the real `checkpoint_applied` during real applies, no
        // hand-set watermarks; assertions pin the blocked-clamp
        // shape (synced > applied, synced >= commit seq). (The old (applied=2,
        // synced=4) fixture needed blocked_before=3 over a WAL
        // whose only tx began at 2 — no execution writes that
        // file.)
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let (engine, state) = open(dir.path());
            let wal = state.wal().expect("wal open");
            let rec = |kind: RecordKind| {
                let r = wal.append_no_wait(kind, 1).expect("append");
                engine.apply_log_record(&r).expect("apply");
                r
            };
            rec(RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            });
            rec(RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![100]),
                    ColumnData::Float(vec![1.0]),
                ],
            });
            rec(RecordKind::TxBegin {
                txid: 77,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            });
            rec(RecordKind::TxChunk {
                txid: 77,
                chunk_seq: 0,
                partitions: vec![TxPartitionChunk {
                    date,
                    placement: TxPlacement::Segment,
                    start_row: 1,
                    columns: vec![
                        ColumnData::Timestamp(vec![102, 103]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                }],
            });
            let commit_rec = rec(RecordKind::TxCommit {
                txid: 77,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![TxPartitionCommit {
                    date,
                    placement: TxPlacement::Segment,
                    start_row: 1,
                    row_count: 2,
                }],
            });
            // Second tx opens and stays open across the checkpoint.
            rec(RecordKind::TxBegin {
                txid: 78,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            });
            engine
                .checkpoint_applied()
                .expect("checkpoint during open tx");
            // Pin the SHAPE on the persisted mirrors the checkpoint
            // just wrote, before any reopen replay can move them:
            // synced strictly above applied (the durable clamp
            // below the open tx's begin), synced covering the
            // COPY commit.
            let pre_applied = state.persisted_applied_seq();
            let pre_synced = state.persisted_synced_seq();
            assert!(
                pre_synced > pre_applied,
                "checkpoint during open tx must persist the blocked-clamp \
                 shape: synced {pre_synced} vs applied {pre_applied}"
            );
            assert!(
                pre_synced >= commit_rec.seq,
                "synced {pre_synced} must cover the COPY commit at seq {}",
                commit_rec.seq
            );
            drop(wal);
            drop(engine);
            drop(state);
            let (engine, state) = open(dir.path());
            assert!(
                state.persisted_synced_seq() >= commit_rec.seq,
                "synced {} must cover the COPY commit at seq {}",
                state.persisted_synced_seq(),
                commit_rec.seq
            );
            // (The clamp itself was asserted on the pre-drop
            // mirrors above; the Manual reopen replays and
            // re-persists, so the loaded pair may have converged.)
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine),
                vec![
                    Some("1".to_string()),
                    Some("1.5".to_string()),
                    Some("2.5".to_string())
                ],
                "synced-covered COPY rows must survive the heal (#371/#383)"
            );
            let proof = crate::partition::read_heal_proof(dir.path());
            assert!(
                !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
                "no heal marker may be written for exactly-proven rows: {proof:?}"
            );
        }

        // Torn edge (#371): floor below the commit AND the
        // partition holds only 1 of the commit's 2 rows (torn
        // land). The chain entry (end 2) is beyond the physical
        // count, so the proof stays at the first-seen start (0)
        // and the torn row is still cut; SM re-apply re-lands
        // the whole commit in Raft mode.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path());
            // Torn BEFORE open (visible seeds from truncated
            // lengths), persisted applied pre-forced to the
            // commit seq so open-replay does not repair the tear;
            // heal floor rewound to 2 below.
            let storage = crate::partition::resolve_storage_dir(
                &dir.path().join("2026.12.11").join("trades"),
            );
            for col in ["ts", "px"] {
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .open(storage.join(col))
                    .expect("open col");
                f.set_len(8).expect("torn cut col"); // 1 row * 8 bytes
            }
            let pre = ReplState::new(
                dir.path().to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "copy-heal".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            pre.set_applied(4).expect("applied 4");
            pre.mark_synced_to(4).expect("synced 4");
            drop(pre);
            let (engine, state) = open(dir.path());
            state.force_set_applied_persisted(2).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine).len(),
                0,
                "torn above-floor COPY rows must still be cut by the heal"
            );
        }

        // Overlay edge (#371/#383, the veto-firing shape): COPY rows
        // whose commit is at the persisted applied floor (4,
        // ordinary persist — round 4: the synced-covered variant is
        // the reachable edge above), under a live `.updated`
        // overlay (snapshot_end=2). The heal floor proves the end
        // exactly (2), so the heal keeps rows AND writes no marker
        // — the pass-2 veto is not needed. Pre-fix this proved 0,
        // fired the veto, and still wrote a marker.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build(dir.path());
            // Live overlay over both COPY rows, applied through
            // the normal path (records seq 5.. in the WAL).
            let (engine0, _state0) = open(dir.path());
            engine0
                .execute("UPDATE trades SET px = 9.5 WHERE px = 1.5")
                .expect("overlay update");
            drop(engine0);
            drop(_state0);
            // Ordinary persist at the commit: applied floor (4)
            // covers it, synced need not (force zeroes synced).
            {
                let pre = ReplState::new(
                    dir.path().to_path_buf(),
                    ReplConfig {
                        mode: ReplMode::Manual,
                        node_id: "copy-heal".to_string(),
                        initial_role: Some(Role::Leader),
                        ..Default::default()
                    },
                )
                .expect("repl state");
                pre.force_set_applied_persisted(4).expect("floor");
                drop(pre);
            }
            let (engine, state) = open(dir.path());
            // The Manual reopen replays the UPDATE record and
            // re-persists, so assert the covering property rather
            // than the exact forced pair: the applied floor covers
            // the commit (seq 4) either way.
            assert!(
                state.persisted_applied_seq() >= 4,
                "applied floor must cover commit: {}",
                state.persisted_applied_seq()
            );
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows(&engine),
                vec![Some("9.5".to_string()), Some("2.5".to_string())],
                "overlaid synced-covered COPY rows must survive exactly (#371/#383)"
            );
            let proof = crate::partition::read_heal_proof(dir.path());
            assert!(
                !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
                "overlay veto shape must not write a heal marker post-fix: {proof:?}"
            );
        }
    }

    /// `fold_proven_rows`: appends at/below the applied floor set
    /// absolute ends; tombstone deletes keep the proof; rewrites
    /// poison it and only a later at-or-below-floor append
    /// re-establishes it; appends above the floor never extend
    /// the proof (the first one for a partition proves only its
    /// `start_row`); chunked txs poison only their table (or
    /// everything when the txid is unknown); a post-coverage
    /// CREATE is tracked for the zero-proof rule.
    #[test]
    fn fold_proven_rows_absolute_ends_poison_and_reestablish() {
        use crate::repl::record::{TxDmlCommit, TxDmlTableCommit, TxPurpose};

        const FLOOR: u64 = 10;
        let date = Date::new(2026, 12, 11).expect("date");
        let key = ("trades".to_string(), date);
        let mut proven: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx_tables: HashMap<u64, String> = HashMap::new();
        let mut created: std::collections::HashSet<String> = Default::default();
        let app = |start_row: u64, n: usize| RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![ColumnData::Long(vec![0; n])],
        };

        fold_proven_rows(
            &app(0, 2),
            1,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(2)));
        fold_proven_rows(
            &app(2, 3),
            2,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(5)));

        // Tombstone delete: physical end unchanged, proof kept.
        fold_proven_rows(
            &RecordKind::DeleteCommit {
                txid: 1,
                table: "trades".to_string(),
                schema_version: 1,
                now_ns: 0,
                partitions: vec![],
            },
            3,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(5)));

        // Vacuum poisons; a later at-or-below-floor Append
        // re-establishes the absolute end.
        fold_proven_rows(
            &RecordKind::VacuumPartition {
                table: "trades".to_string(),
                date,
                source_desc: crate::partition::LayoutDesc {
                    epoch: 0,
                    body_rows: 5,
                    parted_crc: 0,
                    body_crc: 0,
                    codec_crc: 0,
                },
                deleted_txid: Some(9),
                deleted_count: 1,
                updated_txid: None,
                deleted_crc32c: 0xabcd,
                updated_crc32c: 0,
                post_body_rows: 4,
                post_parted_crc: 0x1234,
            },
            4,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&None));
        fold_proven_rows(
            &app(5, 1),
            5,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(6)));

        // TxDmlCommit insert proof is absolute too.
        fold_proven_rows(
            &RecordKind::TxDmlCommit(TxDmlCommit {
                txid: 2,
                now_ns: 0,
                tables: vec![TxDmlTableCommit {
                    table: "trades".to_string(),
                    schema_version: 1,
                    deletes: vec![],
                    updates: vec![],
                    inserts: vec![crate::repl::record::TxDmlInsertPartition {
                        date,
                        start_row: 6,
                        columns: vec![ColumnData::Long(vec![0; 4])],
                    }],
                }],
            }),
            6,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(10)));

        // An append above the floor never extends the proof.
        fold_proven_rows(
            &app(10, 2),
            11,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&Some(10)));

        // Known-txid chunk poisons only its table; a Batch append
        // above the floor inside the poisoned window does NOT
        // re-establish the proof.
        fold_proven_rows(
            &RecordKind::TxBegin {
                txid: 7,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            },
            12,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        fold_proven_rows(
            &RecordKind::TxChunk {
                txid: 7,
                chunk_seq: 0,
                partitions: vec![],
            },
            13,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&None));
        fold_proven_rows(
            &RecordKind::Batch {
                entries: vec![app(10, 2)],
            },
            14,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&None));

        // Unknown-txid abort poisons everything (conservative).
        fold_proven_rows(
            &RecordKind::TxAbort { txid: 999 },
            15,
            FLOOR,
            0,
            &mut proven,
            &mut tx_tables,
            &mut created,
        );
        assert_eq!(proven.get(&key), Some(&None));

        // First append for a partition above the floor proves
        // only its start_row (the applied prefix ends there), and
        // a CREATE above coverage is tracked for zero-proof.
        let mut proven2: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx2: HashMap<u64, String> = HashMap::new();
        let mut created2: std::collections::HashSet<String> = Default::default();
        fold_proven_rows(
            &app(30, 5),
            20,
            FLOOR,
            0,
            &mut proven2,
            &mut tx2,
            &mut created2,
        );
        assert_eq!(proven2.get(&key), Some(&Some(30)));
        fold_proven_rows(
            &RecordKind::CreateTable {
                name: "newt".to_string(),
                schema: vec![],
                cluster_by: None,
                primary_key: vec![],
            },
            21,
            FLOOR,
            0,
            &mut proven2,
            &mut tx2,
            &mut created2,
        );
        assert!(
            created2.contains("newt"),
            "post-coverage CREATE must be tracked for zero-proof"
        );
        assert!(
            proven2.keys().all(|(t, _)| t != "newt"),
            "no append proof may exist for the just-created table"
        );

        // #362: a chunked-tx (COPY) commit lands at the absolute
        // end start_row + row_count per partition. Chunks poison,
        // the commit re-establishes — a COPY-only partition must
        // end proven to its committed rows, never zero-proof.
        let mut proven3: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx3: HashMap<u64, String> = HashMap::new();
        let mut created3: std::collections::HashSet<String> = Default::default();
        let tx_commit = |start_row: u64, row_count: u64| RecordKind::TxCommit {
            txid: 42,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![crate::repl::record::TxPartitionCommit {
                date,
                placement: crate::repl::record::TxPlacement::Segment,
                start_row,
                row_count,
            }],
        };
        fold_proven_rows(
            &RecordKind::TxBegin {
                txid: 42,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            },
            1,
            FLOOR,
            0,
            &mut proven3,
            &mut tx3,
            &mut created3,
        );
        fold_proven_rows(
            &RecordKind::TxChunk {
                txid: 42,
                chunk_seq: 0,
                partitions: vec![],
            },
            2,
            FLOOR,
            0,
            &mut proven3,
            &mut tx3,
            &mut created3,
        );
        fold_proven_rows(
            &tx_commit(0, 3),
            3,
            FLOOR,
            0,
            &mut proven3,
            &mut tx3,
            &mut created3,
        );
        assert_eq!(
            proven3.get(&key),
            Some(&Some(3)),
            "COPY commit at/below floor proves start_row + row_count"
        );
        // A later COPY commit for the same partition extends the
        // absolute end; a commit above the floor does not.
        fold_proven_rows(
            &tx_commit(3, 2),
            4,
            FLOOR,
            0,
            &mut proven3,
            &mut tx3,
            &mut created3,
        );
        assert_eq!(proven3.get(&key), Some(&Some(5)));
        fold_proven_rows(
            &tx_commit(5, 7),
            20, // above FLOOR
            FLOOR,
            0,
            &mut proven3,
            &mut tx3,
            &mut created3,
        );
        assert_eq!(
            proven3.get(&key),
            Some(&Some(5)),
            "commit above the floor must not extend the proof"
        );
        // First-seen commit above the floor proves only its start.
        let mut proven4: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx4: HashMap<u64, String> = HashMap::new();
        let mut created4: std::collections::HashSet<String> = Default::default();
        fold_proven_rows(
            &tx_commit(4, 2),
            20,
            FLOOR,
            0,
            &mut proven4,
            &mut tx4,
            &mut created4,
        );
        assert_eq!(proven4.get(&key), Some(&Some(4)));
    }

    /// #383 round 3: the heal floor is the strongest PERSISTED proof
    /// — `max(applied_seq, coverage, persisted_synced_seq)`. Rows at
    /// or below the floor are proven at their absolute ends (the
    /// synced watermark certifies landed + fsynced applies above a
    /// blocked-clamped persisted `applied_seq` — exactly the rows
    /// main's applied-only floor cut and then never re-landed,
    /// because replay skips them as on-disk). Rows ABOVE every
    /// persisted watermark are cut even when their payload matches
    /// or a leader applied them locally: payload/length matching
    /// cannot prove commit (P1b/P2a/P2b below), and their seqs
    /// exceed the replay floor, so committed entries re-land via
    /// SM re-apply. Shapes ported from rev371_attack.rs (A1–A7)
    /// and review-heal-proof-371-r2.md (P1b/P2a/P2b).
    #[test]
    fn startup_heal_synced_floor_proof_383() {
        use crate::{ColumnDef, ColumnType, QueryResult};

        const D1: &str = "2026.12.11";
        const D2: &str = "2026.12.12";
        const D3: &str = "2026.12.13";

        fn open383(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Raft,
                    node_id: "heal383".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (engine, state)
        }
        fn app383(date: &str, start: u64, px: Vec<f64>, ts0: i64) -> RecordKind {
            let dt = Date::parse(date).expect("date");
            let n = px.len() as u64;
            RecordKind::Append {
                table: "trades".to_string(),
                date: dt,
                start_row: start,
                columns: vec![
                    ColumnData::Timestamp((0..n).map(|i| ts0 + i as i64).collect()),
                    ColumnData::Float(px),
                ],
            }
        }
        fn appn383(date: &str, start: u64, n: u64, px0: i64, ts0: i64) -> RecordKind {
            app383(
                date,
                start,
                (0..n).map(|i| (px0 + i as i64) as f64).collect(),
                ts0,
            )
        }
        fn create383() -> RecordKind {
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
                    ColumnDef::new("px", ColumnType::Float).expect("c"),
                ],
                cluster_by: None,
                primary_key: Vec::new(),
            }
        }
        fn build383(root: &std::path::Path, recs: Vec<(RecordKind, bool)>, persist: u64) {
            let (engine, state) = open383(root);
            let wal = state.wal().expect("wal");
            for (kind, apply) in recs {
                let rec = wal.append_no_wait(kind, 1).expect("append");
                if apply {
                    engine.apply_log_record(&rec).expect("apply");
                }
            }
            state.set_applied(persist).expect("set applied");
            state.mark_synced_to(persist).expect("mark synced");
            drop(wal);
            drop(engine);
            drop(state);
        }
        fn dup_last383(root: &std::path::Path, date: &str, copies: usize) {
            let dir = crate::partition::resolve_storage_dir(&root.join(date).join("trades"));
            for col in ["ts", "px"] {
                let p = dir.join(col);
                let bytes = std::fs::read(&p).expect("read col");
                let tail = bytes[bytes.len() - 8..].to_vec();
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&p)
                    .expect("open col append");
                use std::io::Write as _;
                for _ in 0..copies {
                    f.write_all(&tail).expect("write dup");
                }
            }
        }
        fn rows383(engine: &Engine) -> Vec<Option<String>> {
            match engine
                .execute("SELECT px FROM trades ORDER BY ts")
                .expect("query")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        }
        fn clean383(root: &std::path::Path) -> bool {
            crate::verify_data_dir(root)
                .map(|rs| rs.iter().all(|(_, r)| r.is_clean()))
                .unwrap_or(false)
        }
        fn marker383(root: &std::path::Path) -> String {
            crate::partition::read_heal_proof(root)
                .iter()
                .map(|((t, d), e)| format!("{t} {d} {e:?}"))
                .collect::<Vec<_>>()
                .join(";")
        }
        /// Heal with NO synced coverage (force zeroes synced): only
        /// records at/below `floor` are proven.
        fn heal383_force(root: &std::path::Path, floor: u64) -> (Vec<Option<String>>, String) {
            let (engine, state) = open383(root);
            state.force_set_applied_persisted(floor).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            let rows = rows383(&engine);
            let marker = marker383(root);
            drop(engine);
            drop(state);
            (rows, marker)
        }
        /// Heal in a production-shaped persist: `low==high` is the
        /// ordinary (applied=synced) checkpoint file; `low<high` is
        /// the open-tx blocked-clamp crash shape (persisted applied
        /// clamped to `low` while persisted synced covers `high`),
        /// used only with a TxBegin at `low+1` in the WAL. Writes
        /// that exact `.repl_state`, then reopens fresh so the
        /// watermarks are the loaded persisted ones.
        fn heal383_synced(
            root: &std::path::Path,
            low: u64,
            high: u64,
        ) -> (Vec<Option<String>>, String) {
            {
                let pre = ReplState::new(
                    root.to_path_buf(),
                    ReplConfig {
                        mode: ReplMode::Raft,
                        node_id: "heal383".to_string(),
                        initial_role: Some(Role::Leader),
                        ..Default::default()
                    },
                )
                .expect("pre state");
                pre.force_set_applied_persisted(low).expect("force low");
                pre.set_applied(high).expect("set applied high");
                // low==high: ordinary persist (blocked=0, the file
                // any checkpoint writes). low<high: the blocked-clamp
                // crash shape — callers guarantee an open tx began at
                // low+1 in the WAL (its registry pins blocked there,
                // tx.rs `tx_rebuild_blocked`), so this is exactly the
                // file real execution persists at a checkpoint during
                // that tx. Round 4 (#392): shapes with no such record
                // in the WAL (S1/S2/S3) cannot be produced and are no
                // longer fixtured here.
                pre.set_blocked_before(if low < high { low + 1 } else { 0 });
                pre.mark_synced_to(high).expect("mark synced high");
                drop(pre);
            }
            let (engine, state) = open383(root);
            assert_eq!(
                state.persisted_applied_seq(),
                low,
                "construction: persisted applied clamped to low"
            );
            assert_eq!(
                state.persisted_synced_seq(),
                high,
                "construction: persisted synced covers high"
            );
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            let rows = rows383(&engine);
            let marker = marker383(root);
            drop(engine);
            drop(state);
            (rows, marker)
        }

        // A1: never-applied append above every watermark; torn
        // full-length dup tail reaches its end but is cut.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 3, 30, 100), false),
                ],
                2,
            );
            dup_last383(dir.path(), D1, 3);
            let (rows, marker) = heal383_force(dir.path(), 2);
            assert_eq!(
                rows,
                vec![Some("1".to_string()), Some("2".to_string())],
                "A1: uncommitted full-length tail must be cut: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "A1 verify-data clean");
        }
        // A2: same with TermStart (conflicting tail after term change).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (RecordKind::TermStart { term: 2 }, true),
                    (appn383(D1, 2, 3, 30, 100), false),
                ],
                2,
            );
            dup_last383(dir.path(), D1, 3);
            let (rows, marker) = heal383_force(dir.path(), 2);
            assert_eq!(
                rows,
                vec![Some("1".to_string()), Some("2".to_string())],
                "A2: conflicting-term dirty tail must be cut: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "A2 verify-data clean");
        }
        // P1b (#383): a leader locally applied its own UNCOMMITTED
        // append (payload matches exactly) — above every persisted
        // watermark it must still be cut. Round-2 payload
        // corroboration kept these rows.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 3, 30, 100), true), // locally applied, uncommitted
                ],
                2,
            );
            let (rows, marker) = heal383_force(dir.path(), 2);
            assert_eq!(
                rows,
                vec![Some("1".to_string()), Some("2".to_string())],
                "P1b: locally-applied uncommitted append must be cut: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "P1b verify-data clean");
        }
        // P2a (#383): uncommitted -0.0 record; foreign +0.0 tail
        // (canonical CellKey equality collapses the sign).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (app383(D1, 2, vec![-0.0; 3], 100), false),
                ],
                2,
            );
            dup_last383(dir.path(), D1, 3); // ts tail; px replaced below
                                            // Overwrite the px tail rows with +0.0 bits.
            let dirp = crate::partition::resolve_storage_dir(&dir.path().join(D1).join("trades"));
            let mut pxbytes = std::fs::read(dirp.join("px")).expect("read px");
            for i in 0..3 {
                let off = (2 + i) * 8;
                pxbytes[off..off + 8].copy_from_slice(&0.0f64.to_le_bytes());
            }
            std::fs::write(dirp.join("px"), &pxbytes).expect("write px");
            let (rows, marker) = heal383_force(dir.path(), 2);
            assert_eq!(
                rows,
                vec![Some("1".to_string()), Some("2".to_string())],
                "P2a: -0.0/+0.0 uncommitted tail must be cut: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "P2a verify-data clean");
        }
        // P2b (#383): uncommitted NaN record; foreign non-canonical
        // NaN-bit tail (canonical CellKey equality collapses NaN bits).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (app383(D1, 2, vec![f64::NAN; 3], 100), false),
                ],
                2,
            );
            dup_last383(dir.path(), D1, 3);
            let dirp = crate::partition::resolve_storage_dir(&dir.path().join(D1).join("trades"));
            let mut pxbytes = std::fs::read(dirp.join("px")).expect("read px");
            for i in 0..3 {
                let off = (2 + i) * 8;
                pxbytes[off..off + 8]
                    .copy_from_slice(&f64::from_bits(0x7ff0_0000_0000_0001).to_le_bytes());
            }
            std::fs::write(dirp.join("px"), &pxbytes).expect("write px");
            let (rows, marker) = heal383_force(dir.path(), 2);
            assert_eq!(
                rows,
                vec![Some("1".to_string()), Some("2".to_string())],
                "P2b: NaN-bit uncommitted tail must be cut: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "P2b verify-data clean");
        }
        // A3: landed chain across 3 partitions / 5 records, all at
        // or below the persisted watermarks ((6,6) ordinary persist
        // — round 4: no open tx in this WAL, so (1,6) could never
        // be written) — kept exactly, no marker.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 2, 10, 200), true),
                    (appn383(D2, 0, 3, 20, 300), true),
                    (appn383(D2, 3, 1, 30, 400), true),
                    (appn383(D3, 0, 5, 40, 500), true),
                ],
                1,
            );
            let (rows, marker) = heal383_synced(dir.path(), 6, 6);
            assert_eq!(
                rows.len(),
                13,
                "A3 landed rows kept: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "A3 verify-data clean");
            assert!(marker.is_empty(), "A3 no marker: {marker:?}");
        }
        // A4: A3 shape (watermarks (6,6) cover all) + one torn
        // surplus row on D2: surplus cut, acked kept.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 2, 10, 200), true),
                    (appn383(D2, 0, 3, 20, 300), true),
                    (appn383(D2, 3, 1, 30, 400), true),
                    (appn383(D3, 0, 5, 40, 500), true),
                ],
                6,
            );
            dup_last383(dir.path(), D2, 1);
            let (rows, _marker) = heal383_synced(dir.path(), 6, 6);
            assert_eq!(rows.len(), 13, "A4 torn row cut, acked kept: {rows:?}");
            assert!(clean383(dir.path()), "A4 verify-data clean");
        }
        // A7: live overlay + landed appends (watermarks (4,4)) +
        // surplus row: surplus cut, overlay rows kept.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 2, 10, 200), true),
                ],
                3,
            );
            {
                let (engine, _state) = open383(dir.path());
                engine
                    .execute("UPDATE trades SET px = 9.5 WHERE px = 1.0")
                    .expect("overlay update");
            }
            dup_last383(dir.path(), D1, 1);
            let (rows, _marker) = heal383_synced(dir.path(), 4, 4);
            assert_eq!(rows.len(), 4, "A7 surplus cut, overlay rows kept: {rows:?}");
            assert!(
                rows.contains(&Some("9.5".to_string())),
                "A7 overlay visible: {rows:?}"
            );
            assert!(clean383(dir.path()), "A7 verify-data clean");
        }
        // B1: content-identical twin records at the same window;
        // the watermarks (3,3) cover the committed twin (seq 3)
        // only. Physical rows are the committed twin's; kept
        // exactly. The uncommitted twin (seq 4) adds nothing above
        // the floor.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (appn383(D1, 2, 3, 30, 200), true),
                    (appn383(D1, 2, 3, 30, 200), false),
                ],
                2,
            );
            let (rows, marker) = heal383_synced(dir.path(), 3, 3);
            let mut px: Vec<f64> = rows
                .iter()
                .map(|r| r.as_ref().expect("px").parse::<f64>().expect("f64"))
                .collect();
            px.sort_by(|a, b| a.partial_cmp(b).expect("f64 order"));
            assert_eq!(
                px,
                vec![1.0, 2.0, 30.0, 31.0, 32.0],
                "B1 twin rows exact: {rows:?} marker={marker:?}"
            );
            assert!(clean383(dir.path()), "B1 verify-data clean");
            assert!(marker.is_empty(), "B1 no marker: {marker:?}");
        }
        // Synced-window proof (what main loses), REACHABLE shape
        // (#392 round 4): Create(1), Append(2), TxBegin(3) left OPEN
        // (its registry pins blocked_before=3), committed Append(4)
        // and Append(5) land after it. A checkpoint persist during
        // the open tx writes applied=2 (durable clamp) with
        // synced=5 — build383's mark_synced_to(5) does exactly that
        // persist, no hand-written watermarks. Seq-4/5 rows landed
        // + fsynced + certified. Main's applied-only floor (2) cut
        // them, and replay then SKIPPED their re-delivery (seq <=
        // replay_floor = synced, `is_on_disk`) — acked rows lost
        // permanently. The synced heal floor proves them.
        {
            use crate::repl::record::TxPurpose;
            let dir = tempfile::tempdir().expect("tempdir");
            let begin383 = |txid: u64| RecordKind::TxBegin {
                txid,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            };
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (begin383(77), true),
                    (appn383(D1, 2, 2, 10, 200), true),
                    (appn383(D1, 4, 2, 20, 300), true),
                ],
                5,
            );
            let (engine, state) = open383(dir.path());
            assert_eq!(state.persisted_applied_seq(), 2, "blocked-clamped applied");
            assert_eq!(state.persisted_synced_seq(), 5, "synced covers seqs 4-5");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows383(&engine),
                vec![
                    Some("1".to_string()),
                    Some("2".to_string()),
                    Some("10".to_string()),
                    Some("11".to_string()),
                    Some("20".to_string()),
                    Some("21".to_string()),
                ],
                "synced-window acked rows must survive the heal"
            );
            assert!(
                marker383(dir.path()).is_empty(),
                "synced-window heal must write no marker"
            );
            // Why cutting them (main) loses them forever: replay
            // regards seq <= synced as already on disk and skips
            // re-delivery; only seqs above the replay floor land.
            let kind4 = appn383(D1, 2, 2, 10, 200);
            assert!(
                state.is_on_disk(4, &kind4),
                "seq 4 <= synced replay floor: re-delivery would be skipped"
            );
            let kind6 = appn383(D1, 6, 2, 30, 400);
            assert!(
                !state.is_on_disk(6, &kind6),
                "seq 6 > synced replay floor: re-delivery lands"
            );
            drop(engine);
            drop(state);
        }
        // Above-synced landed rows are cut, then RE-LANDED by
        // re-apply (seq > replay floor, never skipped): the safe
        // direction, exercised end-to-end here.
        {
            use crate::repl::record::TxPurpose;
            let dir = tempfile::tempdir().expect("tempdir");
            // Same reachable shape as the synced-window case, but
            // the checkpoint only certified up to seq 3: build383's
            // mark_synced_to(3) persists (applied=2 clamped by the
            // open TxBegin(3), synced=3) directly.
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (appn383(D1, 0, 2, 1, 100), true),
                    (
                        RecordKind::TxBegin {
                            txid: 77,
                            table: "trades".to_string(),
                            schema_version: 1,
                            purpose: TxPurpose::Copy,
                        },
                        true,
                    ),
                    (appn383(D1, 2, 2, 10, 200), true),
                    (appn383(D1, 4, 2, 20, 300), true),
                ],
                3,
            );
            let (engine, state) = open383(dir.path());
            assert_eq!(state.persisted_applied_seq(), 2, "blocked-clamped applied");
            assert_eq!(state.persisted_synced_seq(), 3);
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows383(&engine),
                vec![Some("1".to_string()), Some("2".to_string())],
                "seq-4/5 rows above synced floor are cut at heal"
            );
            for (seq, kind) in [
                (4u64, appn383(D1, 2, 2, 10, 200)),
                (5u64, appn383(D1, 4, 2, 20, 300)),
            ] {
                let redeliver = crate::repl::LogRecord::new(seq, 1, kind);
                engine
                    .apply_log_record(&redeliver)
                    .expect("re-land above-synced seq");
            }
            assert_eq!(
                rows383(&engine),
                vec![
                    Some("1".to_string()),
                    Some("2".to_string()),
                    Some("10".to_string()),
                    Some("11".to_string()),
                    Some("20".to_string()),
                    Some("21".to_string()),
                ],
                "re-delivered seq 4 must re-land exactly"
            );
            drop(engine);
            drop(state);
        }
        // TxCommit marker advance (#383): a COPY-only partition
        // healed to the understated proof 0 (floor below the tx
        // begin, no synced coverage) writes marker (1, 0, 4);
        // catch-up re-apply of the TxCommit must ADVANCE it to
        // (4, 2, 4) exactly like an Append land. Before this fix
        // TxCommit land never advanced heal provenance, so the
        // stale proven-0 marker survived convergence.
        {
            use crate::repl::record::{
                TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose,
            };
            let dir = tempfile::tempdir().expect("tempdir");
            let dt = Date::parse(D1).expect("date");
            let begin = RecordKind::TxBegin {
                txid: 77,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            };
            let chunk = RecordKind::TxChunk {
                txid: 77,
                chunk_seq: 0,
                partitions: vec![TxPartitionChunk {
                    date: dt,
                    placement: TxPlacement::Segment,
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![100, 101]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                }],
            };
            let commit = RecordKind::TxCommit {
                txid: 77,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![TxPartitionCommit {
                    date: dt,
                    placement: TxPlacement::Segment,
                    start_row: 0,
                    row_count: 2,
                }],
            };
            build383(
                dir.path(),
                vec![
                    (create383(), true),
                    (begin.clone(), true),
                    (chunk.clone(), true),
                    (commit.clone(), true),
                ],
                4,
            );
            let (engine, state) = open383(dir.path());
            state.force_set_applied_persisted(1).expect("floor");
            engine.heal_excess_rows_beyond_log(0).expect("heal");
            assert_eq!(
                rows383(&engine).len(),
                0,
                "heal cuts COPY rows to proven 0 below the floor"
            );
            let proof = crate::partition::read_heal_proof(dir.path());
            assert_eq!(
                proof.get(&("trades".to_string(), D1.to_string())),
                Some(&(1, 0, 4)),
                "marker must record (floor=1, proven=0, horizon=4): {proof:?}"
            );
            for (seq, kind) in [(2u64, begin), (3u64, chunk), (4u64, commit)] {
                let rec = crate::repl::LogRecord::new(seq, 1, kind);
                engine.apply_log_record(&rec).expect("catch-up apply");
            }
            assert_eq!(
                rows383(&engine),
                vec![Some("1.5".to_string()), Some("2.5".to_string())],
                "catch-up TxCommit must re-land the COPY rows"
            );
            let proof = crate::partition::read_heal_proof(dir.path());
            assert_eq!(
                proof.get(&("trades".to_string(), D1.to_string())),
                Some(&(4, 2, 4)),
                "TxCommit land must advance the heal marker to (4, 2, 4): {proof:?}"
            );
            drop(engine);
            drop(state);
        }
    }

    /// F3 (durability audit): after a checkpoint writes the
    /// `.checksums` sidecar, a flipped byte in a checkpointed raw
    /// column file is detected instead of served silently:
    /// `VERIFY TABLE` reports the mismatch, and after reopen the
    /// partition is refused with `CorruptColumnFile` (SQLSTATE
    /// XX001 at the pgwire layer) rather than serving wrong rows.
    /// Before F3 the reopen served the corrupted double forever.
    #[test]
    fn checkpointed_bit_rot_detected_by_verify_table_and_reopen() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        use std::io::{Seek, SeekFrom, Write as _};
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "f3-bitrot".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (engine, state)
        };

        // Phase 1: create + append via WAL, apply, checkpoint.
        {
            let (engine, state) = open(&root);
            let wal = state.wal().expect("wal open");
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "trades".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("append create");
            engine.apply_log_record(&create).expect("apply create");
            let append = wal
                .append_no_wait(
                    RecordKind::Append {
                        table: "trades".to_string(),
                        date,
                        start_row: 0,
                        columns: vec![
                            ColumnData::Timestamp(vec![
                                1_765_440_000_000_000_000,
                                1_765_440_000_000_000_001,
                            ]),
                            ColumnData::SymbolStr(vec![
                                Some("AAPL".to_string()),
                                Some("MSFT".to_string()),
                            ]),
                            ColumnData::Float(vec![1.5, 2.5]),
                        ],
                    },
                    1,
                )
                .expect("append rows");
            engine.apply_log_record(&append).expect("apply append");
            engine.checkpoint_applied().expect("checkpoint");
        }
        let sidecar = root.join("2026.12.11").join("trades").join(".checksums");
        assert!(sidecar.exists(), "checkpoint must write the sidecar");

        // Bit rot lands while the server is down.
        {
            let px = root.join("2026.12.11").join("trades").join("px");
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&px)
                .expect("open px");
            f.seek(SeekFrom::Start(0)).expect("seek px");
            let mut byte = [0u8; 1];
            use std::io::Read as _;
            f.read_exact(&mut byte).expect("read px byte");
            f.seek(SeekFrom::Start(0)).expect("seek px back");
            f.write_all(&[byte[0] ^ 0xFF]).expect("flip px byte");
        }

        // Reopen: recovery refuses the partition; VERIFY TABLE
        // reports the mismatch; SELECT surfaces CorruptColumnFile
        // instead of the wrong double.
        let (engine, _state) = open(&root);
        match engine.execute("VERIFY TABLE trades").expect("verify table") {
            QueryResult::Rows(rs) => {
                let rows = rs.to_text_rows();
                assert!(
                    rows.iter().any(|r| r
                        == &vec![
                            Some("2026.12.11".to_string()),
                            Some("px".to_string()),
                            Some("mismatch".to_string()),
                        ]),
                    "VERIFY TABLE must report px mismatch, got {rows:?}"
                );
            }
            other => panic!("VERIFY TABLE must return rows, got {other:?}"),
        }
        let err = engine
            .execute("SELECT px FROM trades")
            .expect_err("query on bit-rotted partition must fail");
        assert!(
            matches!(&err, Error::CorruptColumnFile(_)),
            "expected CorruptColumnFile (XX001), got {err:?}"
        );
    }

    /// F7 ordering (powerloss monotonic cuts): a tombstone/update
    /// pointer must not become durable before the column bytes it
    /// indexes. With the deferred-sync fault armed (the primitive
    /// `sync_live_partition` fails), standalone DELETE/UPDATE must
    /// fail BEFORE publishing any pointer. Previously they
    /// published fsynced bitmaps/pointers while column tails could
    /// still tear short of snapshot_end on power loss — the next
    /// boot then hard-refused (`snapshot_end exceeds recovered
    /// physical rows`) on a directory whose acked work was intact
    /// in the WAL-less journal sense.
    #[test]
    fn delete_update_sync_columns_before_publishing_pointer() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        use crate::QueryResult;

        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("disk engine"));
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00','AAA',1.5), \
                 ('2026-12-11 10:00:01','BBB',2.5), \
                 ('2026-12-11 10:00:02','CCC',3.5)",
            )
            .expect("seed");
        let part = dir.path().join("2026.12.11").join("t");
        let syms = |engine: &Engine| -> Vec<String> {
            match engine
                .execute("SELECT sym FROM t ORDER BY ts")
                .expect("select")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r[0].clone().expect("sym"))
                    .collect(),
                other => panic!("select must return rows, got {other:?}"),
            }
        };

        crate::partition::set_deferred_sync_fault(true);
        let res = engine.execute("DELETE FROM t WHERE sym = 'BBB'");
        let ures = engine.execute("UPDATE t SET px = 9.5 WHERE sym = 'AAA'");
        crate::partition::set_deferred_sync_fault(false);
        assert!(
            res.is_err(),
            "DELETE must fail when pre-publish column sync fails: {res:?}"
        );
        assert!(
            ures.is_err(),
            "UPDATE must fail when pre-publish column sync fails: {ures:?}"
        );
        assert_eq!(syms(&engine), ["AAA", "BBB", "CCC"], "nothing published");
        assert!(
            !part.join(".deleted").exists(),
            "tombstone pointer must not be published"
        );
        assert!(
            !part.join(".updated").exists(),
            "update pointer must not be published"
        );

        // Clean retry works once the fault clears.
        engine
            .execute("DELETE FROM t WHERE sym = 'BBB'")
            .expect("delete after disarm");
        assert_eq!(syms(&engine), ["AAA", "CCC"]);
        engine
            .execute("UPDATE t SET px = 9.5 WHERE sym = 'AAA'")
            .expect("update after disarm");
        match engine
            .execute("SELECT px FROM t WHERE sym = 'AAA'")
            .expect("px")
        {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("9.5"));
            }
            other => panic!("select must return rows, got {other:?}"),
        }
    }

    /// Perf fix (durability round 2): the throttled periodic
    /// checkpoint must run OFF the writer path. Claiming it returns
    /// immediately, and a detached worker then (a) refreshes the
    /// `.checksums` sidecar and (b) advances the persisted
    /// `synced_seq` watermark to at most the seq sampled at spawn.
    /// Before the fix the claiming INSERT thread itself ran the
    /// O(tree) checksum sweep + whole-filesystem `syncfs` under
    /// the repl write lock.
    #[test]
    fn throttled_checkpoint_runs_detached_and_advances_watermark() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        use crate::{ColumnData, ColumnDef, ColumnType};
        use std::path::Path;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "async-ckpt".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("wal open");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let append = wal
            .append_no_wait(
                RecordKind::Append {
                    table: "trades".to_string(),
                    date,
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![1_765_440_000_000_000_000]),
                        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                        ColumnData::Float(vec![1.5]),
                    ],
                },
                1,
            )
            .expect("append rows");
        engine.apply_log_record(&append).expect("apply append");
        // Push applied progress past the claim floor (1024) so the
        // throttled checkpoint is due on the next writer call.
        let mut last_seq = append.seq;
        for _ in 0..1030 {
            let r = wal
                .append_no_wait(RecordKind::Noop, 1)
                .expect("append noop");
            engine.apply_log_record(&r).expect("apply noop");
            last_seq = r.seq;
        }
        let sidecar: &Path = &root.join("2026.12.11").join("trades").join(".checksums");
        assert!(!sidecar.exists(), "no checkpoint yet: no sidecar");

        // The claim itself must not block on the checkpoint proper.
        let t0 = std::time::Instant::now();
        engine.maybe_checkpoint_applied_locked();
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(5),
            "throttled checkpoint claim blocked the writer: {:?}",
            t0.elapsed()
        );

        // The detached worker refreshes the sidecar and certifies
        // the sampled seq; poll briefly for both effects.
        let state_path = root.join(".repl_state");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut synced_ok = false;
        while std::time::Instant::now() < deadline {
            if sidecar.exists() {
                if let Ok(text) = std::fs::read_to_string(&state_path) {
                    if text.contains(&format!("synced_seq={last_seq}")) {
                        synced_ok = true;
                        break;
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert!(
            sidecar.exists(),
            "detached checkpoint must write the sidecar"
        );
        assert!(
            synced_ok,
            "detached checkpoint must advance synced_seq to {last_seq}; state file: {}",
            std::fs::read_to_string(&state_path).unwrap_or_default()
        );
    }

    /// Regression (#209): a pure-insert `TxDmlCommit` must NOT run
    /// the synchronous apply-time checkpoint (O(tree bytes) sidecar
    /// CRC sweep + whole-tree sync on every COMMIT, and the sidecar
    /// rewrite invalidated the checksum-verdict memo so the next
    /// BEGIN re-read every column file). It lands through the same
    /// idempotent `apply_append` as a plain Append, which never
    /// checkpoints at apply time; the WAL owns durability and
    /// startup replay checkpoints once at the end. Deterministic
    /// counter assertion, not timing: the persisted `synced_seq`
    /// watermark must not advance and no `.checksums` sidecar may
    /// appear across pure-insert commits, while an explicit
    /// checkpoint (the replay-end form) still certifies them.
    /// Pre-fix this fails: the first TxDmlCommit checkpoints
    /// synchronously, advancing `synced_seq` and writing the sidecar.
    #[test]
    fn pure_insert_txdml_commit_skips_sync_checkpoint() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        use crate::repl::record::{TxDmlInsertPartition, TxDmlTableCommit};
        use crate::{ColumnData, ColumnDef, ColumnType};
        use std::path::Path;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
            ColumnDef::new("px", ColumnType::Float).expect("c"),
        ];
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "txdml-ckpt".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("wal open");
        let state_path = root.join(".repl_state");
        let synced = |root: &Path| -> u64 {
            let text = std::fs::read_to_string(root.join(".repl_state")).expect("state file");
            text.lines()
                .find_map(|l| l.strip_prefix("synced_seq="))
                .and_then(|v| v.trim().parse().ok())
                .expect("synced_seq field")
        };
        let sidecar: &Path = &root.join("2026.12.11").join("trades").join(".checksums");

        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let append = wal
            .append_no_wait(
                RecordKind::Append {
                    table: "trades".to_string(),
                    date,
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![
                            1_765_440_000_000_000_000,
                            1_765_440_000_100_000_000,
                        ]),
                        ColumnData::SymbolStr(vec![
                            Some("AAPL".to_string()),
                            Some("MSFT".to_string()),
                        ]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                },
                1,
            )
            .expect("append rows");
        engine.apply_log_record(&append).expect("apply append");
        // The plain Append must not have checkpointed either: the
        // watermark still lags the applied Append.
        let synced_after_append = synced(&root);
        assert!(
            synced_after_append < append.seq,
            "plain Append must not checkpoint at apply time (synced={synced_after_append}, append seq={})",
            append.seq
        );
        let _ = create.seq;

        let insert_commit = |txid: u64, start_row: u64| {
            RecordKind::TxDmlCommit(TxDmlCommit {
                txid,
                now_ns: 1,
                tables: vec![TxDmlTableCommit {
                    table: "trades".to_string(),
                    schema_version: 1,
                    deletes: Vec::new(),
                    updates: Vec::new(),
                    inserts: vec![TxDmlInsertPartition {
                        date,
                        start_row,
                        columns: vec![
                            ColumnData::Timestamp(vec![1_765_440_000_200_000_000]),
                            ColumnData::SymbolStr(vec![Some("NVDA".to_string())]),
                            ColumnData::Float(vec![3.5]),
                        ],
                    }],
                }],
            })
        };
        let count = |engine: &Engine| -> i64 {
            match engine.execute("SELECT COUNT(*) FROM trades") {
                Ok(crate::QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first())
                {
                    Some(crate::Value::Long(n)) => *n,
                    other => panic!("unexpected count value {other:?}"),
                },
                other => panic!("unexpected count result {other:?}"),
            }
        };

        // Two pure-insert commits in a row: rows land and are
        // visible, but neither may checkpoint synchronously.
        let mut last_seq = append.seq;
        for (txid, start_row) in [(77u64, 2u64), (78u64, 3u64)] {
            let rec = wal
                .append_no_wait(insert_commit(txid, start_row), 1)
                .expect("append txdml");
            engine.apply_log_record(&rec).expect("apply txdml");
            last_seq = rec.seq;
            assert_eq!(
                synced(&root),
                synced_after_append,
                "pure-insert TxDmlCommit must not advance synced_seq \
                 (synchronous O(tree) checkpoint per COMMIT, #209)"
            );
            assert!(
                !sidecar.exists(),
                "pure-insert TxDmlCommit must not rewrite .checksums sidecars"
            );
        }
        assert_eq!(count(&engine), 4, "both TxDmlCommit inserts landed");

        // The replay-end certification still works on demand:
        // checkpoint_applied certifies the partition manifest (#397
        // Step 1b) and its `.checksums` cache, and certifies the
        // applied prefix (startup replay calls it once at the end).
        // (Oracle note: before Step 1b this asserted only the
        // sidecar; the manifest is now the certification record and
        // the sidecar remains its Stage-1 cache — see the Step 1b
        // report §"Oracle changes".)
        engine.checkpoint_applied().expect("checkpoint");
        assert_eq!(synced(&root), last_seq);
        assert!(sidecar.exists(), "checkpoint must write the sidecar");
        let manifest_path = sidecar.with_file_name(".manifest");
        assert!(
            manifest_path.exists(),
            "checkpoint must write the partition manifest (#397 Step 1b)"
        );
        let manifest =
            crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join("trades"))
                .expect("read manifest")
                .expect("manifest present");
        assert_eq!(manifest.rows, 4, "manifest certifies all landed rows");
        assert_eq!(manifest.lsn, last_seq, "manifest lsn = certified applied");
        let _ = &state_path;
    }

    /// Bounded checkpoint sync (perf fix): `sync_filesystem` syncs
    /// exactly the data tree (nested files + directories) instead
    /// of `syncfs`-ing the whole filesystem, errors on a missing
    /// or non-directory root, and skips non-regular entries.
    #[test]
    fn sync_filesystem_syncs_bounded_tree() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(root.join("2026.12.11").join("t").join("gen-000001"))
            .expect("dirs");
        std::fs::write(root.join("2026.12.11/t/gen-000001/px"), b"12345678").expect("file");
        std::fs::write(root.join(".repl_state"), b"mode=manual\n").expect("state");
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                root.join("2026.12.11/t/gen-000001/px"),
                root.join("2026.12.11/t/link"),
            )
            .expect("symlink");
        }
        sync_filesystem(&root).expect("bounded tree sync");
        assert!(
            sync_filesystem(&root.join("missing")).is_err(),
            "missing root must error (as syncfs's open did)"
        );
        assert!(
            sync_filesystem(&root.join(".repl_state")).is_err(),
            "non-directory root must error"
        );
    }

    /// #392 S5: a registered tier root outside the engine root must
    /// be fsynced before `synced_seq` certifies. A missing tier root
    /// fails certification (watermark unchanged); once present the
    /// same call certifies; clearing the roots restores the plain
    /// single-root path.
    #[test]
    fn sync_roots_missing_tier_root_blocks_certification_392() {
        use crate::repl::state::{ReplConfig, ReplMode};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let tier = dir.path().join("tier-cold");
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "s5-tier-sync".to_string(),
                ..Default::default()
            },
        )
        .expect("repl state");
        state.set_applied(2).expect("set applied 2");
        state.set_sync_roots(vec![tier.clone(), root.clone()]);
        assert!(
            !state.sync_and_mark_synced_to(2),
            "missing tier root must refuse certification"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            0,
            "failed certification must not advance synced"
        );
        std::fs::create_dir_all(&tier).expect("tier root");
        assert!(
            state.sync_and_mark_synced_to(2),
            "present tier root certifies"
        );
        assert_eq!(state.persisted_synced_seq(), 2);
        state.set_applied(3).expect("set applied 3");
        state.set_sync_roots(vec![]);
        assert!(
            state.sync_and_mark_synced_to(3),
            "no extra roots: plain path"
        );
        assert_eq!(state.persisted_synced_seq(), 3);
    }

    /// #382 step 2: the scoped checkpoint releases the seal-publish
    /// guard before its fsync loop, so a waiting seal publish is
    /// not held behind a slow checkpoint sync. With the one-shot
    /// delay armed inside the fsync loop, acquiring
    /// `seal_publish_guard` from another thread must succeed well
    /// inside the delay window (pre-fix it waits out the delay).
    #[test]
    fn checkpoint_sync_releases_seal_publish_before_fsync_loop_382() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(
            dir.path().to_path_buf(),
            crate::repl::state::ReplConfig {
                mode: crate::repl::state::ReplMode::Manual,
                node_id: "stall382-step2".to_string(),
                initial_role: Some(Role::Leader),
                ack_mode: crate::AckMode::Local,
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                dir.path(),
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.5)")
            .expect("seed");

        let eng = Arc::clone(&engine);
        let checkpoint = std::thread::spawn(move || {
            set_checkpoint_sync_delay_ms(10_000);
            eng.checkpoint_applied()
        });
        std::thread::sleep(std::time::Duration::from_millis(700));

        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let publisher = std::thread::spawn(move || {
            let _guard = crate::cluster::seal_publish_guard();
            let _ = tx.send(());
        });
        let acquired = rx.recv_timeout(std::time::Duration::from_secs(1));
        assert!(
            acquired.is_ok(),
            "seal_publish_guard must be released before the checkpoint fsync loop (#382 step 2)"
        );
        publisher.join().expect("publisher thread");
        set_checkpoint_sync_delay_ms(0);
        checkpoint
            .join()
            .expect("checkpoint thread")
            .expect("checkpoint completes");
    }

    /// #392 S5 engine wiring: `checkpoint_applied` refreshes the
    /// tier roots from the engine's registry and refuses to certify
    /// while a tier tree cannot be synced; with the tree back, the
    /// same checkpoint certifies again.
    #[test]
    fn checkpoint_applied_refuses_certify_when_tier_root_missing_392() {
        use crate::repl::state::{ReplConfig, ReplMode};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "s5-engine".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    tiers: vec![("cold".to_string(), tier.clone())],
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .checkpoint_applied()
            .expect("checkpoint with tier present");
        let synced_ok = state.persisted_synced_seq();
        assert!(synced_ok > 0, "checkpoint must certify with tier present");
        std::fs::remove_dir_all(&tier).expect("remove tier root");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5)")
            .expect("insert");
        assert!(
            engine.checkpoint_applied().is_err(),
            "checkpoint must fail while the tier root is missing"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_ok,
            "failed checkpoint must not advance synced"
        );
        std::fs::create_dir_all(&tier).expect("recreate tier root");
        engine
            .checkpoint_applied()
            .expect("checkpoint recovers once tier root is back");
        assert!(state.persisted_synced_seq() > synced_ok);
    }

    /// #446: a tier move that switches location and deletes the
    /// source copy while the synchronous checkpoint's manifest
    /// certification is parked between capture and its overlay
    /// payload read must not lose the UPDATE overlay or fail the
    /// checkpoint (on the base this is exactly the leader's
    /// `overlay payload ... unreadable — refusing to certify`
    /// failed-stop). The acknowledged update must read back from the
    /// live (warm) copy, and a genuinely missing payload under an
    /// unchanged live pointer must still be refused.
    #[test]
    fn tier_move_during_certify_keeps_update_overlay_446() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let warm = dir.path().join("tier-warm");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&warm).expect("warm");
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "tier-update-446".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    tiers: vec![("warm".to_string(), warm.clone())],
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:01:00', 2.5)",
            )
            .expect("insert");
        let date = crate::types::Date::new(2026, 12, 11).expect("date");
        let part_root = root.join("2026.12.11").join("trades");

        // Park the UPDATE's checkpoint certification after capture,
        // before the overlay-payload read.
        let (parked_tx, parked_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        crate::manifest_writer::set_certify_pause_hook(
            part_root.clone(),
            Box::new(move || {
                let _ = parked_tx.send(());
                let _ = release_rx.recv();
            }),
        );
        // Drive the apply the way the raft SM thread does — a
        // hand-built UpdateCommit through log_and_apply_locked — so
        // no originator scan snapshot pin is alive during certify
        // (an execute()-driven UPDATE keeps its scan pin in frame
        // and would mask the race).
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let handle = engine.lookup_table("trades").expect("handle");
        let layout = handle
            .current_layout_desc_for_date(date)
            .expect("live layout");
        let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
        let record = crate::repl::RecordKind::UpdateCommit {
            txid: 446_001,
            table: "trades".to_string(),
            schema_version: handle.schema_version(),
            now_ns: 0,
            partitions: vec![crate::repl::UpdatePartitionCommit {
                date,
                layout,
                snapshot_end: physical,
                patches: vec![crate::repl::UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![0],
                    values: crate::types::ColumnData::Float(vec![9.5]),
                }],
            }],
        };
        let eng = Arc::clone(&engine);
        let updater = std::thread::spawn(move || {
            let _lock = eng.repl_write_lock().lock();
            eng.log_and_apply_locked(record)
        });
        // `#397 Step 2a oracle change:` a positional UPDATE commit no
        // longer checkpoints synchronously inside apply, so the
        // updater thread now completes without ever parking in
        // certification. Before: this thread parked inside the
        // synchronous checkpoint, still holding the hand-built apply
        // context, when `parked_rx` fired. After: join the updater,
        // then explicitly drive the detached checkpoint worker
        // (64 MiB byte-bound claim, same forcing as
        // `apply_checkpoint_scoped_to_dirty_partitions`) and park
        // THAT worker at the same hook. The #446 race under test is
        // unchanged: certification has captured the hot copy and
        // pauses before the overlay-payload read, while the tier
        // move below switches and deletes that captured source.
        let updated = updater
            .join()
            .expect("updater thread")
            .expect("UPDATE apply must succeed before deferred certification (#446)");
        let _ = updated;
        state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
        engine.maybe_checkpoint_applied();
        parked_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("certification parked after capture (#446 hook, detached worker)");

        // Move the partition hot -> warm while certification is
        // parked: the mover switches location and tries to delete
        // the captured hot source.
        let tiers = engine.tier_registry().expect("tier registry");
        let outcome = tiers
            .move_date(
                date,
                "warm",
                crate::tiering::MoveOptions {
                    rate_bytes_per_sec: 0,
                    pin_wait: Duration::from_millis(300),
                    finalize_check: None,
                },
            )
            .expect("tier move while certify parked");
        eprintln!("446 tier-move outcome while parked: {outcome:?} (N=1 race)");
        let _ = release_tx.send(());
        // Drain the detached certification worker before reading the
        // live copy, so no late publish can race the asserts below.
        let drain_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < drain_deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            !state.checkpoint_in_flight_for_test(),
            "detached checkpoint worker did not drain within 60s after release"
        );

        // The acknowledged update reads back from the live copy.
        let rows = match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("select after move")
        {
            crate::QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect::<Vec<Option<String>>>(),
            other => panic!("expected rows, got {other:?}"),
        };
        assert_eq!(
            rows,
            vec![Some("9.5".to_string()), Some("2.5".to_string())],
            "acknowledged UPDATE must survive the tier move"
        );
        let warm_part = warm.join("2026.12.11").join("trades");
        assert!(
            warm_part.join(".updated").is_file(),
            "live warm copy must carry the .updated pointer"
        );
        let payloads: Vec<std::path::PathBuf> = std::fs::read_dir(&warm_part)
            .expect("warm part")
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                let n = p
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                n.starts_with(".upd-") && n.ends_with(".bin")
            })
            .collect();
        assert_eq!(payloads.len(), 1, "warm copy payloads: {payloads:?}");

        // Genuine loss (payload gone, pointer unchanged, no move)
        // must still refuse certification — the fix must not mask
        // corruption by skipping every missing payload.
        std::fs::remove_file(&payloads[0]).expect("delete warm payload");
        let err = engine
            .checkpoint_applied()
            .expect_err("missing payload under a live pointer must refuse");
        assert!(
            err.to_string().contains("overlay payload"),
            "expected overlay-payload refusal, got: {err}"
        );
        eprintln!("446 cases examined: N=2 (move-during-certify race preserved, genuine payload loss refused)");
    }

    // ---- #399: checkpoint_applied must verify-before-certify
    // tier-resident bytes (both certification records), not only the
    // hot root. Each case corrupts one recorded byte of a tiered
    // partition before the checkpoint and expects a refusal with the
    // synced watermark and both certification records untouched.
    fn tier399_open(
        root: &std::path::Path,
        tier: Option<&std::path::Path>,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        use crate::repl::state::{ReplConfig, ReplMode};
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "tier-verify-399".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let tiers: Vec<(String, std::path::PathBuf)> = match tier {
            Some(t) => vec![("cold".to_string(), t.to_path_buf())],
            None => Vec::new(),
        };
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    tiers,
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    }

    /// Baseline: create + insert + hot checkpoint, then move the
    /// 2026.12.11 date to the cold tier (real MOVE) and checkpoint
    /// once on the tier so stamps + both records live under the tier.
    fn tier399_setup_tiered(
        root: &std::path::Path,
        tier: &std::path::Path,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        let (engine, state) = tier399_open(root, Some(tier));
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:00:01', 2.5)",
            )
            .expect("insert");
        engine
            .checkpoint_applied()
            .expect("baseline hot checkpoint");
        engine
            .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
            .expect("move date to cold tier");
        assert!(
            tier.join("2026.12.11").join("trades").is_dir(),
            "partition must be tier-resident after MOVE"
        );
        engine.checkpoint_applied().expect("tier checkpoint");
        (engine, state)
    }

    fn tier399_find_col_file(part_root: &std::path::Path) -> std::path::PathBuf {
        let sidecar = std::fs::read_to_string(part_root.join(".checksums")).expect("tier sidecar");
        let colname = sidecar
            .lines()
            .find(|l| !l.starts_with('#') && !l.is_empty())
            .and_then(|l| l.split_whitespace().next())
            .expect("column name in tier sidecar")
            .to_string();
        fn find(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
            for entry in std::fs::read_dir(dir).ok()?.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if let Some(found) = find(&path, name) {
                        return Some(found);
                    }
                } else if entry.file_name() == name {
                    return Some(path);
                }
            }
            None
        }
        // The sidecar may already be deleted (manifest-only case):
        // fall back to the first schema column file name.
        find(part_root, &colname).unwrap_or_else(|| {
            find(part_root, "ts")
                .unwrap_or_else(|| panic!("column file {colname} under {part_root:?}"))
        })
    }

    fn tier399_flip_first_byte(path: &std::path::Path) {
        let mut bytes = std::fs::read(path).expect("read tier column");
        assert!(!bytes.is_empty(), "column file must be non-empty");
        bytes[0] ^= 0xFF;
        std::fs::write(path, &bytes).expect("write corrupted column");
    }

    #[test]
    fn checkpoint_applied_refuses_corrupt_tier_bytes_399() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        let part = tier.join("2026.12.11").join("trades");
        let synced_before = state.persisted_synced_seq();
        assert!(synced_before > 0, "tier checkpoint must certify");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
        let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        let err = engine
            .checkpoint_applied()
            .expect_err("checkpoint must refuse corrupted tier-resident bytes (#399)");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388/#399 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
            sidecar_before,
            "refused checkpoint must leave tier sidecar untouched"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("tier manifest after"),
            manifest_before,
            "refused checkpoint must leave tier manifest untouched"
        );
        eprintln!("tier399: N=1 configured-tier corrupt byte refused");
    }

    #[test]
    fn checkpoint_applied_refuses_corrupt_tier_bytes_399_manual_root() {
        // The exact registration mechanism of the #399 report:
        // partition moved under a tier root registered with
        // set_sync_roots, bytes corrupted, then checkpoint_applied.
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_open(&root, None);
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:00:01', 2.5)",
            )
            .expect("insert");
        engine
            .checkpoint_applied()
            .expect("baseline hot checkpoint");
        let synced_before = state.persisted_synced_seq();
        assert!(synced_before > 0);
        std::fs::rename(root.join("2026.12.11"), tier.join("2026.12.11"))
            .expect("move date dir to tier root");
        state.set_sync_roots(vec![tier.clone()]);
        let part = tier.join("2026.12.11").join("trades");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
        let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        let err = engine
            .checkpoint_applied()
            .expect_err("checkpoint must refuse corrupted tier bytes under a manually registered sync root (#399)");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388/#399 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
            sidecar_before,
            "refused checkpoint must leave tier sidecar untouched"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("tier manifest after"),
            manifest_before,
            "refused checkpoint must leave tier manifest untouched"
        );
        eprintln!("tier399: N=1 manual-root corrupt byte refused");
    }

    #[test]
    fn checkpoint_applied_refuses_corrupt_tier_sidecar_only_399() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        let part = tier.join("2026.12.11").join("trades");
        let synced_before = state.persisted_synced_seq();
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
        let victim = tier399_find_col_file(&part);
        std::fs::remove_file(part.join(".manifest")).expect("drop tier manifest");
        tier399_flip_first_byte(&victim);
        let err = engine.checkpoint_applied().expect_err(
            "checkpoint must refuse corrupted tier bytes on sidecar record alone (#399)",
        );
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388/#399 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(state.persisted_synced_seq(), synced_before);
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
            sidecar_before
        );
        assert!(
            !part.join(".manifest").exists(),
            "refused checkpoint must not publish a manifest over corrupt bytes"
        );
        eprintln!("tier399: N=1 sidecar-only corrupt byte refused");
    }

    #[test]
    fn checkpoint_applied_refuses_corrupt_tier_manifest_only_399() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        let part = tier.join("2026.12.11").join("trades");
        let synced_before = state.persisted_synced_seq();
        let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
        let victim = tier399_find_col_file(&part);
        std::fs::remove_file(part.join(".checksums")).expect("drop tier sidecar");
        tier399_flip_first_byte(&victim);
        let err = engine.checkpoint_applied().expect_err(
            "checkpoint must refuse corrupted tier bytes on manifest record alone (#399)",
        );
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388/#399 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(state.persisted_synced_seq(), synced_before);
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("tier manifest after"),
            manifest_before
        );
        assert!(
            !part.join(".checksums").exists(),
            "refused checkpoint must not publish a sidecar over corrupt bytes"
        );
        eprintln!("tier399: N=1 manifest-only corrupt byte refused");
    }

    #[test]
    fn sync_and_mark_synced_refuses_corrupt_tier_bytes_399() {
        // Retention-sync certification (sync_and_mark_synced_to)
        // fsyncs tier roots and advances synced_seq the same way;
        // it must refuse over corrupted tier bytes too.
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:05:00', 9.5)")
            .expect("append past tier checkpoint");
        let synced_before = state.persisted_synced_seq();
        let applied = state.applied_seq_now();
        assert!(applied > synced_before, "append must be uncertified");
        let part = tier.join("2026.12.11").join("trades");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        assert!(
            !state.sync_and_mark_synced_to(applied),
            "retention sync must refuse to certify corrupted tier bytes (#399)"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused retention sync must not advance synced_seq"
        );
        eprintln!("tier399: N=1 retention-sync corrupt byte refused");
    }

    /// #449: a byte flipped through a shared mmap is invisible to
    /// inode stamps on tmpfs (stamps unchanged, bytes changed) —
    /// the falsification of the #443 stamp-trust basis. The
    /// whole-tree sync gate must nonetheless refuse (it CRC-checks
    /// every recorded prefix; no stamp shortcut), on any
    /// filesystem. The independent CRC recovery oracle is asserted
    /// to detect the flip first, so a pass cannot be vacuous.
    /// `checkpoint_applied` must never (re)certify the flipped tier
    /// partition: its sidecar+manifest stay byte-identical whether
    /// the flip dirtied it (stamp changed, ext4: certify refuses) or
    /// not (stamp unchanged, tmpfs: partition not in the dirty set,
    /// so this checkpoint does not recertify it and the floor
    /// advance publishes no new per-partition record for it — the
    /// #449 floor rule).
    #[test]
    #[cfg(unix)]
    fn sync_and_mark_refuses_mmap_flipped_tier_bytes_449() {
        use std::os::unix::fs::MetadataExt as _;
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00', 3.5)")
            .expect("hot live insert");
        let part = tier.join("2026.12.11").join("trades");
        let victim = tier399_find_col_file(&part);
        let stamp = |p: &std::path::Path| {
            let m = std::fs::metadata(p).expect("victim metadata");
            (
                m.dev(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            )
        };
        let orig = std::fs::read(&victim).expect("victim before");
        let before = stamp(&victim);
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&victim)
                .expect("victim open for mmap");
            unsafe {
                let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
                m[0] ^= 0xFF;
                m.flush().expect("victim mmap flush");
            }
        }
        let after = stamp(&victim);
        let stamp_equal = before == after;
        let now = std::fs::read(&victim).expect("victim after");
        assert_ne!(now[0], orig[0], "mmap flip must change the byte on disk");
        // CRC oracle capability (negative control): recovery's
        // sidecar check must detect the flipped recorded prefix.
        let storage = victim.parent().expect("victim storage");
        let schema = crate::types::parse_schema_file_text(
            &std::fs::read_to_string(storage.join(".schema")).expect("schema text"),
        )
        .expect("schema parse")
        .columns;
        let report = crate::partition::verify_partition_checksums_report(storage, &schema)
            .expect("crc oracle report");
        assert!(
            report.corruption().is_some(),
            "CRC oracle must detect the mmap-flipped recorded prefix"
        );
        let synced_before = state.persisted_synced_seq();
        let applied = state.applied_seq_now();
        assert!(applied > synced_before, "live insert must be uncertified");
        assert!(
            !state.sync_and_mark_synced_to(applied),
            "whole-tree sync must refuse mmap-flipped tier bytes by CRC (#449)"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused sync must not advance synced_seq"
        );
        // checkpoint_applied never (re)certifies the flipped tier
        // partition: both of its records stay byte-identical.
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar");
        let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest");
        let cp = engine.checkpoint_applied();
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
            sidecar_before,
            "checkpoint_applied must not recertify the mmap-flipped tier sidecar"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("tier manifest after"),
            manifest_before,
            "checkpoint_applied must not recertify the mmap-flipped tier manifest"
        );
        if stamp_equal {
            // Tier not dirtied: not (re)certified this round, and
            // the floor advance over the dirty hot partition's
            // record publishes nothing new for the tier partition.
            assert!(
                cp.is_ok(),
                "stamp-unchanged tier is outside this checkpoint's dirty set: {cp:?}"
            );
        } else {
            assert!(
                cp.is_err(),
                "stamp-changed tier partition must be dirty-certified and refuse"
            );
            assert_eq!(state.persisted_synced_seq(), synced_before);
        }
        eprintln!("tier449: N=1 mmap tier flip refused by sync CRC (stamp_equal={stamp_equal})");
    }

    /// #446×#399: the off-lock verify passes pin the captured
    /// `(date, tier)` location for the whole capture+CRC window,
    /// so a tier MOVE finalizing mid-verify cannot delete the
    /// captured copy under the reads (the #446 ENOENT race on the
    /// #399 path). While the pin is held the move switches the
    /// live location but the tier source copy survives and still
    /// verifies by CRC; after the pin drops, certification/sync
    /// complete against the live hot copy.
    #[test]
    fn verify_holds_tier_pin_across_move_446() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        let part = tier.join("2026.12.11").join("trades");
        assert!(part.is_dir(), "partition starts tier-resident");
        let reg = engine.tier_registry().expect("engine tier registry");
        let date = crate::types::Date::parse("2026.12.11").expect("date parse");
        let pin = reg
            .pin_for_root(date, &tier)
            .expect("pin for the captured tier root (#446)");
        engine
            .execute("MOVE PARTITION '2026-12-11' TO TIER hot")
            .expect("move to hot while pin held");
        assert!(
            root.join("2026.12.11").join("trades").is_dir(),
            "live copy must switch to hot"
        );
        assert!(
            part.is_dir(),
            "pinned tier source copy must survive until the pin drops (#446)"
        );
        let verified = crate::manifest_writer::verify_partition_prefixes(&part, Some(&reg))
            .expect("pinned tier copy must still verify by CRC");
        assert!(verified, "pinned tier copy is present and clean");
        drop(pin);
        engine
            .checkpoint_applied()
            .expect("checkpoint completes the move after pin drop");
        let applied = state.applied_seq_now();
        assert!(
            state.sync_and_mark_synced_to(applied),
            "quiescent whole-tree sync must succeed after the move settles"
        );
        eprintln!("tier446x399: N=1 pinned tier copy verified across MOVE, sync recovered");
    }

    /// #439/#449 (review probes rev399_a, rev399r3_g5): the
    /// post-vacuum checkpoint (`bg_seal::checkpoint_after_vacuum`)
    /// verify-before-certifies exactly the partition its publish
    /// (re)certified — its focus. Clean focus bytes advance
    /// synced_seq; a corrupted FOCUS recorded byte refuses. A
    /// corrupted NON-focus (tier) byte is not reread by the vacuum
    /// checkpoint (it keeps its old certification; the floor
    /// advance publishes no new per-partition record for it), so
    /// the vacuum checkpoint advances over it while the whole-tree
    /// gates refuse: `sync_and_mark_synced_to` (full CRC) and
    /// `checkpoint_applied` (the pwrite flip dirties the tier
    /// partition, whose Strict certify then refuses).
    ///
    /// Oracle change vs rounds 2–3, explained: rounds 2–3 verified
    /// the whole tree in the post-vacuum checkpoint, so this test
    /// expected a corrupt tier byte to refuse it. #449's rule
    /// scopes post-vacuum verification to the focus partition
    /// (whole-tree reread was the #443 speed blocker, and
    /// non-focus partitions are not (re)certified here), so the
    /// expected outcome for the non-focus case flips to "advances,
    /// tier records untouched" — asserted below, not assumed.
    #[test]
    fn checkpoint_after_vacuum_refuses_corrupt_tier_bytes_439() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = tier399_setup_tiered(&root, &tier);
        fn tier399_walk_bytes(p: &std::path::Path) -> u64 {
            if let Ok(md) = std::fs::metadata(p) {
                if md.is_file() {
                    return md.len();
                }
            }
            if let Ok(rd) = std::fs::read_dir(p) {
                return rd.flatten().map(|e| tier399_walk_bytes(&e.path())).sum();
            }
            0
        }
        // Hot partition for the vacuum path to resolve its engine.
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00', 3.5)")
            .expect("hot insert");
        engine.checkpoint_applied().expect("hot checkpoint");
        let clean_before = state.persisted_synced_seq();
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:01', 4.5)")
            .expect("hot insert 2");
        let applied_clean = state.applied_seq_now();
        assert!(applied_clean > clean_before, "clean control needs progress");
        let vac_root = root.join("2026.12.12").join("trades");
        let t0 = std::time::Instant::now();
        crate::bg_seal::checkpoint_after_vacuum(&vac_root);
        let vac_ms = t0.elapsed().as_millis();
        let clean_after = state.persisted_synced_seq();
        let tier_bytes = tier399_walk_bytes(&tier);
        eprintln!(
            "tier439: N=1 clean vacuum synced {clean_before}->{clean_after} applied={applied_clean} \
             vacuum_ms={vac_ms} tier_bytes={tier_bytes}"
        );
        assert!(
            clean_after > clean_before,
            "clean post-vacuum checkpoint must advance synced_seq"
        );
        // Corrupt FOCUS (hot vacuum) bytes: verify-before-certify
        // refuses, synced_seq unchanged (#439 hole, #449). The
        // byte is flipped back afterwards (XOR is its own inverse)
        // so the rest of the test runs on clean focus bytes.
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:02', 5.5)")
            .expect("hot insert 3");
        let synced_focus = state.persisted_synced_seq();
        let focus_victim = tier399_find_col_file(&vac_root);
        tier399_flip_first_byte(&focus_victim);
        crate::bg_seal::checkpoint_after_vacuum(&vac_root);
        assert_eq!(
            state.persisted_synced_seq(),
            synced_focus,
            "post-vacuum checkpoint must refuse corrupt FOCUS bytes (#439/#449)"
        );
        tier399_flip_first_byte(&focus_victim);
        eprintln!("tier439: N=1 post-vacuum corrupt FOCUS byte refused, synced unchanged");
        // Corrupt NON-focus tier bytes (#449 scoping): the
        // whole-tree sync gate refuses (full CRC), the synchronous
        // checkpoint refuses (pwrite flip dirties the tier
        // partition; its Strict certify verifies the recorded
        // prefix first), but the post-vacuum checkpoint — which
        // (re)certifies only its clean focus partition — advances
        // the floor and leaves the tier records untouched.
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:03', 6.5)")
            .expect("hot insert 4");
        let synced_before = state.persisted_synced_seq();
        let applied = state.applied_seq_now();
        assert!(applied > synced_before);
        let part = tier.join("2026.12.11").join("trades");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        let tier_sidecar = std::fs::read(part.join(".checksums")).expect("tier sidecar");
        let tier_manifest = std::fs::read(part.join(".manifest")).expect("tier manifest");
        assert!(
            !state.sync_and_mark_synced_to(applied),
            "whole-tree retention sync must refuse corrupt tier bytes (full CRC, #449)"
        );
        assert_eq!(state.persisted_synced_seq(), synced_before);
        assert!(
            engine.checkpoint_applied().is_err(),
            "checkpoint_applied must refuse corrupt tier bytes (#439 control)"
        );
        crate::bg_seal::checkpoint_after_vacuum(&vac_root);
        assert_eq!(
            state.persisted_synced_seq(),
            applied,
            "post-vacuum checkpoint certifies only its (clean) focus; floor advances (#449)"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
            tier_sidecar,
            "post-vacuum checkpoint must not recertify the non-focus tier partition"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("tier manifest after"),
            tier_manifest,
            "post-vacuum checkpoint must not recertify the non-focus tier partition"
        );
        eprintln!("tier439: N=1 post-vacuum non-focus corrupt tier byte not reread, synced advanced, tier records untouched");
    }

    /// #443: the incremental verify must not transiently refuse
    /// certification merely because a concurrent append landed
    /// mid-verify. Writer thread appends (with pauses) while the
    /// main thread calls `sync_and_mark_synced_to` N=20 times;
    /// per-partition capture-retry absorbs the races, and a
    /// quiescent sync afterwards must succeed.
    #[test]
    fn sync_and_mark_under_concurrent_appends_443() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let (engine, state) = tier399_open(&root, None);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, v DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11T10:00:00', 1.5)")
            .expect("insert");
        engine.checkpoint_applied().expect("baseline checkpoint");
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let eng_w = Arc::clone(&engine);
        let writer = std::thread::spawn(move || {
            let mut n = 0usize;
            while !stop_w.load(std::sync::atomic::Ordering::Relaxed) && n < 400 {
                let stmt = format!(
                    "INSERT INTO t VALUES ('2026-12-11T10:00:{:02}', {})",
                    (n % 60) + 1,
                    n as f64
                );
                if eng_w.execute(&stmt).is_ok() {
                    n += 1;
                } else {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(3));
            }
            n
        });
        let (mut ok, mut fail) = (0usize, 0usize);
        for _ in 0..20 {
            if state.sync_and_mark_synced_to(state.applied_seq_now()) {
                ok += 1;
            } else {
                fail += 1;
            }
            std::thread::yield_now();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let writes = writer.join().expect("writer join");
        let applied = state.applied_seq_now();
        let recovered = state.sync_and_mark_synced_to(applied);
        eprintln!(
            "tier443: N=20 concurrent-append syncs ok={ok} fail={fail} writes={writes} recovered={recovered}"
        );
        assert!(writes > 0 && applied > 0, "appends must progress");
        assert_eq!(
            fail, 0,
            "transient append races must not refuse certification (#443)"
        );
        assert!(recovered, "quiescent sync must recover");
    }

    /// #412/#397 Step 1b: a checkpoint sampled while a transaction is
    /// open (the open-COPY window: `blocked_before_seq` pinned) must
    /// certify NO rows beyond the recorded lsn — the writer defers
    /// certification entirely while blocked (rows on disk may include
    /// the open transaction's uncommitted tail), and the persisted
    /// `.repl_state` applied seq stops at durable while synced keeps
    /// its uncapped replay-floor value (#412 floor-tolerant
    /// invariant). Clearing the block lets the next checkpoint
    /// certify in full at the applied seq, and a restart in the
    /// blocked window reloads the floor pair whose next
    /// certification does not trip the invariant.
    /// (Oracle note: an earlier Step 1b draft certified at the capped
    /// lsn with live rows; the leader's rows-beyond-lsn note replaced
    /// that with deferral — this test pins the stronger semantics.)
    #[test]
    fn checkpoint_manifest_caps_lsn_below_blocked_before_412() {
        use crate::repl::state::{ReplConfig, ReplMode};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-412-cap".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), ('2026-12-11T10:01:00', 2.5)")
            .expect("insert");
        let applied = state.applied_seq_now();
        assert!(applied >= 2, "create+insert applied, got {applied}");
        let part_root = root.join("2026.12.11").join("trades");
        // Open-transaction window: durable stops at applied-1.
        state.set_blocked_before(applied);
        engine.checkpoint_applied().expect("checkpoint under block");
        let manifest =
            crate::manifest::PartitionManifest::read_from(&part_root).expect("read manifest");
        assert!(
            manifest.is_none(),
            "no manifest rows may be certified while a transaction is open (#412): {manifest:?}"
        );
        // Persisted applied stops at durable (below the block); the
        // persisted synced watermark intentionally runs uncapped —
        // it is the restart replay/heal floor (#412 floor-tolerant
        // invariant; see `mark_synced_to`).
        assert_eq!(
            state.persisted_applied_seq(),
            applied - 1,
            "persisted applied capped below the open transaction"
        );
        {
            let (synced, inmem_applied, floor) = state.synced_applied_floors();
            assert!(
                synced <= inmem_applied.max(floor),
                "in-memory pair synced {synced} <= max(applied {inmem_applied}, floor {floor})"
            );
        }
        // Restart view of the pair (the #412 panic shape): the
        // loaded synced floor exceeds the capped applied seq;
        // certification after reopen must not trip the invariant.
        drop(engine);
        drop(state);
        let reopened = ReplState::new(root.clone(), ReplConfig::default()).expect("reopen");
        {
            let (synced, inmem_applied, floor) = reopened.synced_applied_floors();
            assert!(
                synced <= inmem_applied.max(floor),
                "reopened pair synced {synced} <= max(applied {inmem_applied}, floor {floor})"
            );
            assert_eq!(floor, synced, "replay floor is the loaded synced");
        }
        reopened
            .mark_synced_to(u64::MAX)
            .expect("certification after restart must not trip the invariant");
        drop(reopened);
        // Block clears on a fresh open (blocked_before is in-memory
        // only): the next checkpoint certifies in full.
        let (engine, state) = {
            let state = ReplState::new(
                root.clone(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "ckpt-412-cap".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("reopen state");
            let _ = state.set_role(Role::Leader);
            let engine = Arc::new(
                Engine::open_with_options(
                    &root,
                    EngineOptions {
                        replication: Some(Arc::clone(&state)),
                        ..Default::default()
                    },
                )
                .expect("reopen engine"),
            );
            (engine, state)
        };
        engine
            .checkpoint_applied()
            .expect("checkpoint after block clears");
        let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
            .expect("read manifest")
            .expect("manifest certified after block clears");
        assert_eq!(manifest.rows, 2);
        assert_eq!(
            manifest.lsn,
            state.applied_seq_now(),
            "full certification at the applied seq once unblocked"
        );
        eprintln!("412-cap: deferred-under-block + persisted-pair + reopen + full-after-clear N=4");
    }

    /// #397 Step 1b (plan §4.2 rule 6): while a replay loop is in
    /// progress a checkpoint must certify NO manifest (replayed
    /// pieces may be shape-skipped against a newer generation);
    /// after the replay guard clears, the end-of-replay checkpoint
    /// certifies replay-written bytes normally. N=2 checks (during,
    /// after).
    #[test]
    fn checkpoint_during_replay_certifies_nothing_397() {
        use crate::repl::state::{ReplConfig, ReplMode};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-replay-guard".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5)")
            .expect("insert");
        let part_root = root.join("2026.12.11").join("trades");
        {
            let _guard = state.begin_replay();
            engine
                .checkpoint_applied()
                .expect("checkpoint during replay");
            let manifest =
                crate::manifest::PartitionManifest::read_from(&part_root).expect("read manifest");
            assert!(
                manifest.is_none(),
                "no manifest may be certified during replay (rule 6): {manifest:?}"
            );
        }
        engine
            .checkpoint_applied()
            .expect("checkpoint after replay");
        let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
            .expect("read manifest")
            .expect("manifest certified after replay guard clears");
        assert_eq!(manifest.rows, 1);
        eprintln!("replay-guard: N=2 checks (during replay, after replay)");
    }

    /// Merge safety (integ/safety1): the detached periodic
    /// checkpoint must certify ONLY the `applied_seq` it sampled
    /// before its sync work. A root-keyed pause hook parks the
    /// worker after the sample; more records are applied while it
    /// is parked (rows arriving during the sync); after release the
    /// persisted `synced_seq` must equal the sample, never the
    /// later applied seq — so a power cut cannot make `synced` run
    /// ahead of the data this sync covered.
    #[test]
    fn checkpoint_worker_certifies_only_sampled_prefix() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-sampled-prefix".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("wal open");
        // Push applied progress past the claim floor (1024 seqs).
        let mut last_seq = 0;
        for _ in 0..1030 {
            let r = wal
                .append_no_wait(RecordKind::Noop, 1)
                .expect("append noop");
            engine.apply_log_record(&r).expect("apply noop");
            last_seq = r.seq;
        }
        // Park the detached worker between sampling and certifying.
        let (sampled_tx, sampled_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        set_checkpoint_pause_hook(
            root.clone(),
            Box::new(move || {
                let _ = sampled_tx.send(());
                let _ = release_rx.recv();
            }),
        );
        engine.maybe_checkpoint_applied();
        sampled_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("checkpoint worker must sample then park at the hook");
        // More rows arrive while the sync is notionally running.
        let mut later_seq = last_seq;
        for _ in 0..5 {
            let r = wal
                .append_no_wait(RecordKind::Noop, 1)
                .expect("append noop during sync");
            engine.apply_log_record(&r).expect("apply noop during sync");
            later_seq = r.seq;
        }
        assert!(
            state.applied_seq_now() >= later_seq && later_seq > last_seq,
            "applied must have advanced past the sample: {} > {last_seq}",
            state.applied_seq_now()
        );
        release_tx.send(()).expect("release checkpoint worker");
        // The worker may now only certify the sampled prefix.
        let synced = |state: &ReplState| -> u64 {
            let txt = std::fs::read_to_string(state.state_path()).unwrap_or_default();
            txt.lines()
                .find_map(|l| l.strip_prefix("synced_seq="))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let mut marked = synced(&state);
        while marked != last_seq && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
            marked = synced(&state);
        }
        assert_eq!(
            marked, last_seq,
            "worker must certify only its sampled prefix ({last_seq}), \
             not records applied during the sync (applied {later_seq})"
        );
        // No second claim was made: the watermark must not creep.
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            synced(&state),
            last_seq,
            "synced must stay at the sampled prefix without a new checkpoint"
        );
    }

    /// #431 (reviewer repro, round 2): a manifest must never certify
    /// rows from records beyond its recorded `lsn`. The detached
    /// checkpoint worker samples its candidate, parks at the pause
    /// hook, and a concurrent INSERT lands before capture. Pre-fix
    /// the writer capped the manifest at the stale pre-lock
    /// candidate while capturing the new row (`rows=3 lsn=2`).
    /// Post-fix the effective lsn comes from the lock sample taken
    /// in the same hold as the capture, so `rows=3` implies
    /// `lsn >= applied_after`. N=1 deterministic case.
    #[test]
    fn manifest_never_certifies_rows_beyond_lsn_431() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = Arc::new(
            ReplState::new(
                root.clone(),
                crate::repl::state::ReplConfig {
                    mode: crate::repl::state::ReplMode::Manual,
                    node_id: "lsn-431".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state"),
        );
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), ('2026-12-11T10:01:00', 2.5)")
            .expect("insert 2");
        let applied_before = state.applied_seq_now();

        let (sampled_tx, sampled_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        set_checkpoint_pause_hook(
            root.clone(),
            Box::new(move || {
                let _ = sampled_tx.send(());
                let _ = release_rx.recv();
            }),
        );
        // Byte-bound claim bypasses the progress/interval gates.
        state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
        engine.maybe_checkpoint_applied();
        sampled_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("detached worker parked after candidate sample");

        // A concurrent INSERT lands AFTER the candidate was sampled.
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11T10:02:00', 3.5)")
            .expect("insert 3 during checkpoint");
        let applied_after = state.applied_seq_now();
        assert!(applied_after > applied_before, "applied advanced");

        release_tx.send(()).expect("release worker");

        let part = root.join("2026.12.11").join("trades");
        let deadline = Instant::now() + Duration::from_secs(60);
        let manifest = loop {
            if let Ok(Some(m)) = crate::manifest::PartitionManifest::read_from(&part) {
                break m;
            }
            assert!(
                Instant::now() < deadline,
                "no manifest published within 60s"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        eprintln!(
            "431 manifest rows={} lsn={} applied_before={applied_before} applied_after={applied_after} N=1",
            manifest.rows, manifest.lsn
        );
        assert!(
            !(manifest.rows == 3 && manifest.lsn < applied_after),
            "MANIFEST CERTIFIES ROWS BEYOND ITS LSN: rows={} lsn={} (insert 3 at seq {})",
            manifest.rows,
            manifest.lsn,
            applied_after
        );
        assert_eq!(
            manifest.rows, 3,
            "capture after release must see all three rows"
        );
        assert!(
            manifest.lsn >= applied_after,
            "manifest lsn {} must cover the last captured record {}",
            manifest.lsn,
            applied_after
        );
    }

    /// W3/syncfs regression (finance1, kept through the merge): a
    /// claimed periodic checkpoint must not run the filesystem sync
    /// on the writer thread. The merged worker runs detached,
    /// refreshes sidecars best-effort, honours the epoch-marker
    /// fault gate, and certifies exactly the prefix it sampled.
    /// While the epoch-marker fault is armed the watermark must
    /// not advance (the gate mirrors the synchronous checkpoint).
    #[test]
    fn periodic_checkpoint_marks_sampled_prefix_off_writer_thread() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(
            dir.path().to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-async-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                dir.path(),
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let synced = |state: &ReplState| -> u64 {
            let txt = std::fs::read_to_string(state.state_path()).unwrap_or_default();
            txt.lines()
                .find_map(|l| l.strip_prefix("synced_seq="))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        };
        // Enough applied progress for a claim (1024 seqs), then arm
        // the fault: the claimed checkpoint runs on its thread but
        // must mark nothing.
        state.set_applied_for_test(2048).expect("set applied");
        set_epoch_marker_fault(true);
        engine.maybe_checkpoint_applied();
        // Wait for the gated worker to exit (its in-flight post is
        // claimed synchronously by the spawn path) instead of
        // sleeping with the process-global fault armed — parallel
        // tests' checkpoints must not observe a long armed window.
        let armed_deadline = std::time::Instant::now() + Duration::from_secs(10);
        while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < armed_deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !state.checkpoint_in_flight_for_test(),
            "gated checkpoint worker must exit promptly"
        );
        let synced_while_armed = synced(&state);
        set_epoch_marker_fault(false);
        assert_eq!(synced_while_armed, 0, "armed fault must suppress marking");
        // A fresh claim (more progress + interval elapsed) marks
        // the sampled prefix from the detached thread.
        state.set_applied_for_test(3072).expect("set applied");
        std::thread::sleep(Duration::from_millis(2_100));
        engine.maybe_checkpoint_applied();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut marked = synced(&state);
        while marked == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
            marked = synced(&state);
        }
        assert_eq!(
            marked, 3072,
            "detached checkpoint must certify the sampled prefix"
        );
    }

    /// F-R1 regression (cut427 shape): the durable epoch map and WAL
    /// carry a table generation (CREATE at seq2, appends) whose persisted
    /// watermark stops before a later Append, while an interrupted DROP
    /// left only `.schema` on disk (column files gone). Startup replay
    /// used to fail with `LogGap ... start_row=3 ahead of current
    /// rows=0`; it must now discard the damaged generation, rewind to
    /// the CREATE epoch and replay it from the WAL, booting with every
    /// acknowledged row exactly once. A second restart is idempotent,
    /// and an epoch that does NOT point at a CreateTable still refuses
    /// loudly instead of guessing.
    #[test]
    fn startup_replay_rebuilds_partially_deleted_table_from_create() {
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("id", ColumnType::Long).expect("c"),
        ];
        let date = Date::new(1970, 1, 1).expect("date");
        let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: node.to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            state
        };
        let open_engine = |root: &Path, state: &Arc<ReplState>| -> Result<Arc<Engine>> {
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(state)),
                    ..Default::default()
                },
            )
            .map(Arc::new)
        };
        let build_damaged = |root: &Path, node: &str| -> Arc<ReplState> {
            let state = make_state(root, node);
            let engine = open_engine(root, &state).expect("phase1 open");
            let wal = state.wal().expect("wal");
            let next = |kind: RecordKind| -> LogRecord {
                wal.append_no_wait(kind, 1).expect("wal append")
            };
            let create_t = next(RecordKind::CreateTable {
                name: "t".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            });
            engine.apply_log_record(&create_t).expect("apply create t");
            let create_t2 = next(RecordKind::CreateTable {
                name: "t2".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            });
            engine
                .apply_log_record(&create_t2)
                .expect("apply create t2");
            let append0 = next(RecordKind::Append {
                table: "t2".to_string(),
                date,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![1, 2, 3]),
                    ColumnData::Long(vec![1, 2, 3]),
                ],
            });
            engine.apply_log_record(&append0).expect("apply t2 rows");
            let append_t = next(RecordKind::Append {
                table: "t".to_string(),
                date,
                start_row: 0,
                columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![10])],
            });
            engine.apply_log_record(&append_t).expect("apply t row");
            // Persist applied=4 / synced=4, then log the 4th t2 row at
            // seq5 WITHOUT applying it (the crash cut landed before it
            // could be applied to a surviving partition).
            state.mark_synced().expect("mark synced");
            let _late = next(RecordKind::Append {
                table: "t2".to_string(),
                date,
                start_row: 3,
                columns: vec![ColumnData::Timestamp(vec![4]), ColumnData::Long(vec![4])],
            });
            drop(engine);
            // Simulate the interrupted DROP: remove every file in t2's
            // partition except `.schema`.
            let t2_dir = root.join("1970.01.01").join("t2");
            for entry in std::fs::read_dir(&t2_dir).expect("read t2 dir") {
                let p = entry.expect("entry").path();
                if p.file_name().and_then(|n| n.to_str()) == Some(".schema") {
                    continue;
                }
                if p.is_dir() {
                    let _ = std::fs::remove_dir_all(&p);
                } else {
                    std::fs::remove_file(&p).expect("remove t2 file");
                }
            }
            assert!(t2_dir.join(".schema").is_file());
            assert!(!t2_dir.join("ts").exists());
            state
        };
        let ids = |engine: &Engine, table: &str| -> Vec<String> {
            match engine
                .execute(&format!("SELECT id FROM {table} ORDER BY id"))
                .expect("query")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        };

        // Happy path.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        drop(build_damaged(&root, "fr1-heal"));
        let state = make_state(&root, "fr1-heal");
        let engine =
            open_engine(&root, &state).expect("startup replay must heal the damaged generation");
        assert_eq!(ids(&engine, "t2"), vec!["1", "2", "3", "4"]);
        assert_eq!(ids(&engine, "t"), vec!["10"]);
        assert!(state.applied_seq() >= 5);
        drop(engine);
        // Second restart: no duplicates / no re-replay loop.
        let state = make_state(&root, "fr1-heal");
        let engine = open_engine(&root, &state).expect("second restart");
        assert_eq!(ids(&engine, "t2"), vec!["1", "2", "3", "4"]);
        assert_eq!(ids(&engine, "t"), vec!["10"]);

        // Negative: epoch map points at seq3 (an Append, not a
        // CreateTable) -> refuse loudly instead of guessing a rebuild.
        let dir2 = tempfile::tempdir().expect("tempdir");
        let root2 = dir2.path().to_path_buf();
        drop(build_damaged(&root2, "fr1-invalid-epoch"));
        let state_path = root2.join(".repl_state");
        let text = std::fs::read_to_string(&state_path).expect("read state");
        let bad = text.replace("name_epoch=7432\t2\t", "name_epoch=7432\t3\t");
        assert_ne!(bad, text, "expected t2 epoch line in state:\n{text}");
        // Strip the stale CRC trailer and recompute a fresh one
        // over the rewritten body (the loader requires it; the
        // epoch fault below must be what refuses the boot).
        let bad_body: String = bad
            .lines()
            .filter(|l| !l.starts_with("crc="))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let bad = format!(
            "{bad_body}crc={:08x}\n",
            crate::repl::log::crc32c(bad_body.as_bytes())
        );
        std::fs::write(&state_path, bad).expect("write bad state");
        let state = make_state(&root2, "fr1-invalid-epoch");
        let err = match open_engine(&root2, &state) {
            Ok(_) => panic!("unproven epoch must refuse to boot"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, Error::LogGap(m) if m.contains("ahead of current rows=0")),
            "expected LogGap from replay, got {err:?}"
        );
    }

    /// Regression: a raft-mode restart between a matview staging
    /// CREATE and its APPEND leaves the staging table swept away
    /// by discovery while the persisted applied watermark already
    /// covers the CREATE, so openraft re-delivers only the APPEND.
    /// The append must reconstruct the staging table from its
    /// CREATE record in the local WAL and land its rows — with the
    /// schema epoch persisted it previously dropped the rows
    /// silently; with the epoch persist lost (fault-armed CREATE)
    /// it previously fail-stopped as `LogGap … no CREATE in this
    /// node's log`. N=4 cases: both restart variants, a genuine
    /// no-CREATE gap (must still LogGap), and an ordinary
    /// dropped-table append (must still skip silently).
    #[test]
    fn raft_restart_mid_refresh_staging_append_reconstructs_from_wal() {
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("qty", ColumnType::Long).expect("c"),
        ];
        let date = Date::new(1970, 1, 1).expect("date");
        let staging = "__mvstage_src_999_0";
        let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
            ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Raft,
                    node_id: node.to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state")
        };
        let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
            Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(state)),
                        ..Default::default()
                    },
                )
                .expect("open"),
            )
        };
        let create_kind = || RecordKind::CreateTable {
            name: staging.to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        };
        let append_kind = || RecordKind::Append {
            table: staging.to_string(),
            date,
            start_row: 0,
            columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![7])],
        };
        // One restart scenario: apply CREATE (epoch commit faulted
        // away when `fault_epoch`), checkpoint the watermark past
        // the CREATE (as a concurrent checkpoint persisting
        // `applied_seq` does), drop the engine (the kill), reopen
        // in raft mode (discovery sweep, no WAL replay), then
        // deliver only the APPEND — openraft's view, since its
        // applied watermark already covers the CREATE. The row
        // must land exactly once.
        let scenario = |label: &str, fault_epoch: bool| {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "probe");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal phase1");
            let create = wal.append_no_wait(create_kind(), 1).expect("append create");
            if fault_epoch {
                set_epoch_marker_fault(true);
            }
            let r1 = engine.apply_log_record(&create);
            if fault_epoch {
                set_epoch_marker_fault(false);
            }
            r1.expect("phase1 create apply");
            state.mark_synced().expect("mark synced");
            drop(engine);
            drop(state);
            drop(wal);
            let state2 = make_state(&root, "probe");
            let engine2 = open_engine(&root, &state2);
            assert!(
                !engine2.table_exists(staging),
                "{label}: discovery sweep must have removed the staging table"
            );
            let wal2 = state2.wal().expect("wal phase2");
            let append = wal2
                .append_no_wait(append_kind(), 1)
                .expect("append append");
            engine2
                .apply_log_record(&append)
                .unwrap_or_else(|e| panic!("{label}: staging append after restart failed: {e:?}"));
            let rows = match engine2
                .execute(&format!("SELECT qty FROM {staging}"))
                .expect("query reconstructed staging")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                    .collect::<Vec<_>>(),
                other => panic!("{label}: expected rows, got {other:?}"),
            };
            assert_eq!(rows, vec!["7"], "{label}: append rows must land once");
            eprintln!("PROBE {label}: reconstructed, rows={rows:?}");
            drop(engine2);
            drop(state2);
        };
        let mut n = 0;
        scenario("epoch-persisted", false);
        n += 1;
        scenario("epoch-lost", true);
        n += 1;

        // Edge 1: a staging append with no CREATE anywhere in the
        // WAL is a genuine gap and must still fail loudly.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "probe-gap");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal");
            let append = wal.append_no_wait(append_kind(), 1).expect("append append");
            let err = engine.apply_log_record(&append).expect_err("gap must fail");
            assert!(
                matches!(&err, Error::LogGap(m) if m.contains("no CREATE in this node's log")),
                "expected LogGap no-CREATE, got {err:?}"
            );
            n += 1;
        }

        // Edge 2: an ordinary table created and dropped earlier in
        // the log keeps the silent-skip replay behaviour (the
        // reconstruction is staging-only).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "probe-drop");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal");
            let mk_append = |table: &str| RecordKind::Append {
                table: table.to_string(),
                date,
                start_row: 0,
                columns: vec![ColumnData::Timestamp(vec![10]), ColumnData::Long(vec![7])],
            };
            let create = wal
                .append_no_wait(
                    RecordKind::CreateTable {
                        name: "ordinary_t".to_string(),
                        schema: schema.clone(),
                        cluster_by: None,
                        primary_key: Vec::new(),
                    },
                    1,
                )
                .expect("append create");
            engine.apply_log_record(&create).expect("apply create");
            let drop = wal
                .append_no_wait(
                    RecordKind::DropTable {
                        name: "ordinary_t".to_string(),
                    },
                    1,
                )
                .expect("append drop");
            engine.apply_log_record(&drop).expect("apply drop");
            let append = wal
                .append_no_wait(mk_append("ordinary_t"), 1)
                .expect("append append");
            engine
                .apply_log_record(&append)
                .expect("dropped-table append must skip silently");
            n += 1;
        }
        eprintln!("raft_restart_mid_refresh_staging_append_reconstructs_from_wal N={n}");
        assert_eq!(n, 4, "every case must have run");
    }

    /// Regression: a raft restart after the staging APPENDs applied
    /// but before `MatViewPublish` applies leaves the publish
    /// naming a physical table the restart orphan sweep deleted.
    /// The publish must rebuild that staging table from the WAL
    /// (CREATE + its APPENDs, replayed in order) and swap it in —
    /// exactly the state a from-scratch replay ends in — never
    /// store the new definition over a missing table while reads
    /// silently serve the stale generation (or nothing). N=5 cases:
    /// create-window rebuild over two appends (+ idempotent
    /// re-apply and a second restart), refresh-window rebuild over
    /// a live old generation, a genuine no-CREATE gap (must fail
    /// loudly and store nothing), and an empty staging publish.
    #[test]
    fn raft_restart_after_staging_append_publish_reconstructs_from_wal() {
        use std::path::Path;

        use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
            ColumnDef::new("qty", ColumnType::Long).expect("c"),
        ];
        let day1 = Date::new(1970, 1, 1).expect("date");
        let day2 = Date::new(1970, 1, 2).expect("date");
        let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
            ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Raft,
                    node_id: node.to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state")
        };
        let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
            Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(state)),
                        ..Default::default()
                    },
                )
                .expect("open"),
            )
        };
        let create_kind = |name: &str| RecordKind::CreateTable {
            name: name.to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        };
        let append_kind = |name: &str, date: Date, ts: i64, qty: i64| RecordKind::Append {
            table: name.to_string(),
            date,
            start_row: 0,
            columns: vec![ColumnData::Timestamp(vec![ts]), ColumnData::Long(vec![qty])],
        };
        let publish_kind = |name: &str, physical: &str| RecordKind::MatViewPublish {
            name: name.to_string(),
            physical: physical.to_string(),
            populated: true,
            auto_refresh_secs: 0,
            last_refresh_ms: 1,
            invalid: String::new(),
            query: "SELECT qty FROM src".to_string(),
            sources: vec!["src".to_string()],
            key_columns: Vec::new(),
            watermarks: Vec::new(),
        };
        let qty_rows = |engine: &Engine, table: &str| -> Vec<String> {
            match engine
                .execute(&format!("SELECT qty FROM {table} ORDER BY qty"))
                .unwrap_or_else(|e| panic!("query {table} failed: {e:?}"))
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                    .collect(),
                other => panic!("expected rows from {table}, got {other:?}"),
            }
        };
        let mut n = 0;

        // Case 1: CREATE window — CREATE + two APPENDs applied, kill,
        // restart (sweep), then only the PUBLISH is delivered.
        {
            let staging = "__mvstage_src_555_0";
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "pub-create");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal phase1");
            for kind in [
                create_kind(staging),
                append_kind(staging, day1, 10, 7),
                append_kind(staging, day2, 86_400_000_000_000, 8),
            ] {
                let rec = wal.append_no_wait(kind, 1).expect("append phase1");
                engine.apply_log_record(&rec).expect("phase1 apply");
            }
            state.mark_synced().expect("mark synced");
            drop(engine);
            drop(state);
            drop(wal);
            let state2 = make_state(&root, "pub-create");
            let engine2 = open_engine(&root, &state2);
            assert!(
                !engine2.table_exists(staging),
                "discovery sweep must have removed the staging table"
            );
            let wal2 = state2.wal().expect("wal phase2");
            let publish = wal2
                .append_no_wait(publish_kind("mv_pub", staging), 1)
                .expect("append publish");
            engine2
                .apply_log_record(&publish)
                .unwrap_or_else(|e| panic!("publish after restart must reconstruct, got: {e:?}"));
            assert_eq!(
                qty_rows(&engine2, "mv_pub"),
                vec!["7", "8"],
                "rebuilt publish must serve both replayed appends"
            );
            assert_eq!(
                engine2
                    .matview_def("mv_pub")
                    .expect("def stored")
                    .current_physical,
                staging,
                "stored def must name the rebuilt physical table"
            );
            n += 1;
            // Idempotent re-apply of the same PUBLISH record: the
            // generation is already swapped in, rows must not change.
            engine2
                .apply_log_record(&publish)
                .expect("re-applied publish must be a no-op");
            assert_eq!(qty_rows(&engine2, "mv_pub"), vec!["7", "8"]);
            n += 1;
            drop(engine2);
            drop(state2);
            drop(wal2);
            // Second restart: discovery maps the rebuilt generation
            // onto the logical name from the persisted record.
            let state3 = make_state(&root, "pub-create");
            let engine3 = open_engine(&root, &state3);
            assert_eq!(qty_rows(&engine3, "mv_pub"), vec!["7", "8"]);
        }

        // Case 2: REFRESH window — old generation live, new staging
        // appended, kill, restart, publish must swap to the new
        // rows, not silently keep serving the old ones.
        {
            let old_staging = "__mvstage_src_111_0";
            let new_staging = "__mvstage_src_222_0";
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "pub-refresh");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal phase1");
            for kind in [
                create_kind(old_staging),
                append_kind(old_staging, day1, 10, 1),
                publish_kind("mv_ref", old_staging),
                create_kind(new_staging),
                append_kind(new_staging, day1, 10, 2),
            ] {
                let rec = wal.append_no_wait(kind, 1).expect("append phase1");
                engine.apply_log_record(&rec).expect("phase1 apply");
            }
            assert_eq!(qty_rows(&engine, "mv_ref"), vec!["1"]);
            state.mark_synced().expect("mark synced");
            drop(engine);
            drop(state);
            drop(wal);
            let state2 = make_state(&root, "pub-refresh");
            let engine2 = open_engine(&root, &state2);
            assert!(
                !engine2.table_exists(new_staging),
                "sweep must have removed the unsubmitted staging build"
            );
            assert_eq!(
                qty_rows(&engine2, "mv_ref"),
                vec!["1"],
                "old generation serves until the publish applies"
            );
            let wal2 = state2.wal().expect("wal phase2");
            let publish = wal2
                .append_no_wait(publish_kind("mv_ref", new_staging), 1)
                .expect("append publish");
            engine2.apply_log_record(&publish).unwrap_or_else(|e| {
                panic!("refresh publish after restart must reconstruct, got: {e:?}")
            });
            assert_eq!(
                qty_rows(&engine2, "mv_ref"),
                vec!["2"],
                "publish must serve the rebuilt generation, not stale rows"
            );
            drop(engine2);
            drop(state2);
            drop(wal2);
            let state3 = make_state(&root, "pub-refresh");
            let engine3 = open_engine(&root, &state3);
            assert_eq!(qty_rows(&engine3, "mv_ref"), vec!["2"]);
            n += 1;
        }

        // Case 3: genuine gap — PUBLISH naming a staging table with
        // no CREATE anywhere in the WAL must fail loudly and store
        // no definition.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "pub-gap");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal");
            let publish = wal
                .append_no_wait(publish_kind("mv_gap", "__mvstage_src_999_9"), 1)
                .expect("append publish");
            let err = engine
                .apply_log_record(&publish)
                .expect_err("publish with no backing table and no CREATE must fail");
            assert!(
                matches!(&err, Error::LogGap(m) if m.contains("physical table")
                    && m.contains("missing")),
                "expected loud LogGap for missing physical table, got {err:?}"
            );
            assert!(
                engine.matview_def("mv_gap").is_none(),
                "no definition may be stored for a publish with no backing table"
            );
            n += 1;
        }

        // Case 4: empty staging generation (CREATE only, no APPENDs)
        // swept at restart rebuilds to an empty published view.
        {
            let staging = "__mvstage_src_777_0";
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = make_state(&root, "pub-empty");
            let engine = open_engine(&root, &state);
            let wal = state.wal().expect("wal phase1");
            let rec = wal
                .append_no_wait(create_kind(staging), 1)
                .expect("append create");
            engine.apply_log_record(&rec).expect("phase1 create");
            state.mark_synced().expect("mark synced");
            drop(engine);
            drop(state);
            drop(wal);
            let state2 = make_state(&root, "pub-empty");
            let engine2 = open_engine(&root, &state2);
            assert!(!engine2.table_exists(staging));
            let wal2 = state2.wal().expect("wal phase2");
            let publish = wal2
                .append_no_wait(publish_kind("mv_empty", staging), 1)
                .expect("append publish");
            engine2
                .apply_log_record(&publish)
                .expect("empty publish must reconstruct");
            assert_eq!(
                qty_rows(&engine2, "mv_empty"),
                Vec::<String>::new(),
                "empty generation must publish as an empty view"
            );
            n += 1;
        }

        eprintln!("raft_restart_after_staging_append_publish_reconstructs_from_wal N={n}");
        assert_eq!(n, 5, "every case must have run");
    }

    /// F-R1 kill -9 regression: a chunked DELETE's staging anchor must
    /// stay pinned through the marker's apply (so a concurrent
    /// persist cannot record `applied_seq` past the marker while the
    /// synced/seal floors still stop at the last chunk), AND a data
    /// dir already left in that split state (`applied_seq=marker`,
    /// `synced_seq=seal_synced_seq=last chunk`) must still boot by
    /// rebuilding the staging from the WAL Begin/Chunks instead of
    /// failing with "DeleteCommitMarker ... without a staged
    /// DeleteBegin".
    #[test]
    fn chunked_delete_marker_replay_survives_split_watermark() {
        // Serialized with the other checkpoint/fault tests: the
        // process-global epoch-marker fault (armed briefly by
        // `periodic_checkpoint_marks_sampled_prefix_off_writer_thread`)
        // interacts with the checkpoint worker this test's restart
        // paths can spawn, so keep the same exclusion.
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        use std::path::Path;

        use crate::QueryResult;

        let make_state = |root: &Path, node: &str| -> Arc<ReplState> {
            let state = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: node.to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(Role::Leader);
            state
        };
        let open_engine = |root: &Path, state: &Arc<ReplState>| -> Arc<Engine> {
            Arc::new(
                Engine::open_with_options(
                    root,
                    EngineOptions {
                        replication: Some(Arc::clone(state)),
                        ..Default::default()
                    },
                )
                .expect("engine open"),
            )
        };
        let ids = |engine: &Engine| -> Vec<String> {
            match engine
                .execute("SELECT id FROM t ORDER BY id")
                .expect("select ids")
            {
                QueryResult::Rows(rs) => rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten().unwrap_or_default())
                    .collect(),
                other => panic!("expected rows, got {other:?}"),
            }
        };
        let state_field = |text: &str, key: &str| -> u64 {
            text.lines()
                .find_map(|l| l.strip_prefix(&format!("{key}=")))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or_else(|| panic!("missing {key} in state:\n{text}"))
        };
        let set_fields = |text: &str, fields: &[(&str, u64)]| -> String {
            let mut out = String::new();
            for line in text.lines() {
                if let Some((k, _)) = line.split_once('=') {
                    if let Some((_, v)) = fields.iter().find(|(key, _)| *key == k.trim()) {
                        out.push_str(&format!("{k}={v}\n"));
                        continue;
                    }
                }
                out.push_str(line);
                out.push('\n');
            }
            out
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = make_state(&root, "split-watermark");
        let engine = open_engine(&root, &state);
        engine
            .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5), \
                 (3,'2026-12-11 10:00:02','CCC',3.5)",
            )
            .expect("insert");
        engine
            .execute("DELETE FROM t WHERE id = 2")
            .expect("chunked delete");
        assert_eq!(ids(&engine), ["1", "3"]);
        let state_path = root.join(".repl_state");
        let wal = state.wal().expect("wal");
        let marker_seq = state.applied_seq();
        let marker_rec = wal
            .read_at(marker_seq)
            .expect("read marker")
            .expect("marker record");
        assert!(
            matches!(marker_rec.kind, RecordKind::DeleteCommitMarker { .. }),
            "last record must be the delete marker, got {:?}",
            marker_rec.kind
        );
        let mut begin_seq = None;
        let mut last_chunk = None;
        for seq in 1..marker_seq {
            if let Some(rec) = wal.read_at(seq).expect("read wal") {
                match rec.kind {
                    RecordKind::DeleteBegin { .. } => begin_seq = Some(seq),
                    RecordKind::DeleteChunk { .. } => last_chunk = Some(seq),
                    _ => {}
                }
            }
        }
        let begin_seq = begin_seq.expect("DeleteBegin in WAL");
        let last_chunk = last_chunk.expect("DeleteChunk in WAL");
        assert!(begin_seq < last_chunk && last_chunk < marker_seq);
        let text = std::fs::read_to_string(&state_path).expect("read state");
        let applied = state_field(&text, "applied_seq");
        let synced = state_field(&text, "synced_seq");
        let seal = state_field(&text, "seal_synced_seq");
        // `#397 Step 2a oracle change:` the marker no longer
        // checkpoints synchronously (the O(tree) walk per delete
        // commit measured 273/535/1064 ms at 1.1/2.2/4.3 GB), so
        // this test's first-state asserts were rewritten: the
        // unblocked `applied_seq` persist is KEPT (the next boot
        // must not re-iterate settled records and rewrite
        // `.checksums`), while the synced/seal floors lag at or
        // below the last chunk until the throttled checkpoint
        // certifies them. (An earlier 2a draft advanced the seal
        // floor past `synced_seq` instead; that broke the
        // `seal_synced_seq <= synced_seq` state audit pinned by
        // `raft_diverge_362`'s verify-data, so restart replay now
        // skips already-applied positional records via the
        // persisted-applied floor — see `is_on_disk`.)
        // Before: synced==seal==marker_seq.
        // After: applied==marker_seq, synced/seal <= last_chunk.
        // The restart and forged-split halves below are unchanged:
        // they are the safety property (boot exact from the split
        // state), and they pass under both policies.
        assert_eq!(
            applied, marker_seq,
            "unblocked watermark must be persisted after the marker \
             so the next boot does not re-iterate settled records \
             and rewrite `.checksums`:\n{text}"
        );
        assert!(
            synced <= last_chunk && seal <= last_chunk,
            "#397 2a: marker floors defer to the throttled checkpoint \
             (synced={synced}, seal={seal}, last_chunk={last_chunk}, \
             marker={marker_seq}):\n{text}"
        );
        drop(engine);
        drop(state);

        // Natural restart from that pinned state boots cleanly.
        let state = make_state(&root, "split-watermark");
        let engine = open_engine(&root, &state);
        assert_eq!(ids(&engine), ["1", "3"]);
        drop(engine);
        drop(state);

        // Legacy/bad split state (exact shape preserved from kill -9):
        // applied_seq already past the marker while synced/seal floors
        // stop at the last chunk, so replay starts AT the marker.
        let text = std::fs::read_to_string(&state_path).expect("read state");
        let bad = set_fields(
            &text,
            &[
                ("applied_seq", marker_seq),
                ("synced_seq", last_chunk),
                ("seal_synced_seq", last_chunk),
            ],
        );
        // Strip the stale CRC trailer and recompute a fresh one
        // over the rewritten body (the loader requires it).
        let bad_body: String = bad
            .lines()
            .filter(|l| !l.starts_with("crc="))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let bad = format!(
            "{bad_body}crc={:08x}\n",
            crate::repl::log::crc32c(bad_body.as_bytes())
        );
        std::fs::write(&state_path, bad).expect("write split state");
        let state = make_state(&root, "split-watermark");
        let engine = open_engine(&root, &state);
        assert_eq!(
            ids(&engine),
            ["1", "3"],
            "replay at marker must rebuild staging from WAL and keep the delete"
        );
        drop(engine);
        drop(state);
        // Idempotent second restart.
        let state = make_state(&root, "split-watermark");
        let engine = open_engine(&root, &state);
        assert_eq!(ids(&engine), ["1", "3"]);
    }

    /// #332 round 4: the synchronous apply checkpoint is scoped
    /// to files dirtied since the last certified seq (stat-diff),
    /// instead of sweeping+syncing the whole tree per positional
    /// commit (round-3 time-window coalescing broke snapshot/
    /// replay fidelity). A delete touching only t1 must rewrite
    /// t1's `.checksums` sidecar and advance the synced floor
    /// (both now via the driven detached worker, #397 Step 2a),
    /// while t2's sidecar (unchanged files) is NOT rewritten.
    /// Chunked-delete marker staging finishes synchronously at
    /// its apply (no deferral). N = 2 partitions examined.
    #[test]
    fn apply_checkpoint_scoped_to_dirty_partitions() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-scoped-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine open"),
        );
        engine
            .execute("CREATE TABLE t1 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create t1");
        engine
            .execute("CREATE TABLE t2 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create t2");
        engine
            .execute(
                "INSERT INTO t1 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
            )
            .expect("insert t1");
        engine
            .execute(
                "INSERT INTO t2 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
            )
            .expect("insert t2");
        let synced_field = |engine_root: &std::path::Path| -> u64 {
            let text =
                std::fs::read_to_string(engine_root.join(".repl_state")).expect("read state file");
            text.lines()
                .find_map(|l| l.strip_prefix("synced_seq="))
                .and_then(|v| v.trim().parse().ok())
                .expect("synced_seq field")
        };
        let sidecar = |table: &str| -> (String, Option<(u64, i64, u32)>) {
            let p = root.join("2026.12.11").join(table).join(".checksums");
            let text = std::fs::read_to_string(&p).unwrap_or_default();
            let stamp = std::fs::metadata(&p).ok().map(|m| {
                use std::os::unix::fs::MetadataExt;
                (m.len(), m.mtime(), m.mtime_nsec() as u32)
            });
            (text, stamp)
        };
        // `#397 round-2 oracle change:` certification of a delete
        // is no longer synchronous. Round 2 removed the second
        // synchronous checkpoint under `repl_write_lock` (the
        // review measured DELETE latency +51%..+73% for it, #382);
        // the delete's synchronous checkpoint now defers
        // manifest/sidecar certification (`blocked_before` still
        // pinned) and the detached checkpoint worker certifies at
        // its next claim. So drive that worker explicitly (the
        // 64 MiB byte-bound claim bypasses the progress/interval
        // gates — same forcing as the #431 test) and poll for its
        // published state instead of asserting it at DELETE
        // return. The scoped property under test is unchanged:
        // dirty t1 re-certified, clean t2 sidecar untouched. The
        // detached sweep publishes both partitions' manifests,
        // but `ensure_sidecar` leaves an unchanged sidecar's
        // bytes — and therefore its stamp — in place, so the t2
        // stamp assertions below still prove scoping in effect.
        let drive_checkpoint_until = |cond: &dyn Fn() -> bool| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                if cond() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "detached checkpoint worker did not certify within 60s"
                );
                if !state.checkpoint_in_flight_for_test() {
                    state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
                    engine.maybe_checkpoint_applied();
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            // Drain any still-running sweep before stamps are
            // read, so a late publish cannot move a stamp after
            // it was sampled.
            while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        };
        // Baseline: a positional delete on t2 certifies both
        // partitions' then-current state (via the detached worker).
        engine
            .execute("DELETE FROM t2 WHERE id = 2")
            .expect("baseline delete t2");
        drive_checkpoint_until(&|| {
            let (t1, _) = sidecar("t1");
            let (t2, _) = sidecar("t2");
            !t1.is_empty() && !t2.is_empty()
        });
        let (t1_before, t1_stamp_before) = sidecar("t1");
        let (t2_before, t2_stamp_before) = sidecar("t2");
        assert!(
            !t1_before.is_empty() && !t2_before.is_empty(),
            "both sidecars must exist after baseline checkpoint"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
        // Delete on t1 only: t1 sidecar rewritten + synced floor
        // advances past the marker; t2 sidecar untouched.
        engine
            .execute("DELETE FROM t1 WHERE id = 2")
            .expect("delete t1");
        let seq = state.applied_seq();
        let rec = state
            .wal()
            .expect("wal")
            .read_at(seq)
            .expect("read marker")
            .expect("marker record");
        let txid = match rec.kind {
            RecordKind::DeleteCommitMarker { txid, .. } => txid,
            other => panic!("expected marker at {seq}, got {other:?}"),
        };
        assert!(
            engine.peek_delete_staging(txid).is_none(),
            "marker staging must finish synchronously at its checkpoint (no deferral)"
        );
        // `#397 Step 2a oracle change:` before, the synced floor
        // was still synchronous here (the delete's own checkpoint
        // synced the files and `mark_synced` covered the marker at
        // DELETE return). Positional commits no longer checkpoint
        // at all, so the floor defers with the certification:
        // assert it has NOT covered the delete yet, and (after the
        // driven worker below) that it eventually does.
        assert!(
            synced_field(&root) < seq,
            "synced floor must defer past the delete ({} < seq {})",
            synced_field(&root),
            seq
        );
        // Round-2: drive the deferred certification to completion.
        drive_checkpoint_until(&|| {
            let (_, stamp) = sidecar("t1");
            if stamp.is_some() && stamp != t1_stamp_before {
                return true;
            }
            // Fallback for a byte-identical sidecar (see below):
            // t1's manifest lsn covering the delete marker's seq
            // proves a post-delete checkpoint certified t1.
            let part = root.join("2026.12.11").join("t1");
            matches!(
                crate::manifest::PartitionManifest::read_from(&part),
                Ok(Some(m)) if m.lsn >= seq
            )
        });
        // The stamp condition above can fire on the apply-time
        // sidecar rewrite alone, before any worker ran; drive
        // until the floor itself covers the delete.
        drive_checkpoint_until(&|| synced_field(&root) >= seq);
        assert!(
            synced_field(&root) >= seq,
            "driven checkpoint must eventually cover the delete (synced {} < seq {})",
            synced_field(&root),
            seq
        );
        let (t1_after, t1_stamp_after) = sidecar("t1");
        let (t2_after, t2_stamp_after) = sidecar("t2");
        // t1 must be RE-certified by a checkpoint covering the
        // delete. Normally its sidecar is rewritten (stamp
        // moves); but `ensure_sidecar` leaves a byte-identical
        // sidecar untouched (a positional delete can leave
        // column bytes unchanged), in which case t1's manifest
        // lsn advancing past the marker is the certification
        // proof. Either signal alone would also pass spuriously
        // only if a post-delete checkpoint ran — which is the
        // property under test.
        let _ = t1_before;
        let _ = &t1_after;
        let t1_manifest =
            crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join("t1"))
                .expect("read t1 manifest after delete")
                .expect("t1 manifest must exist after delete checkpoint");
        assert!(
            t1_stamp_after != t1_stamp_before || t1_manifest.lsn >= seq,
            "t1 must be re-certified covering the delete (stamp {:?} -> {:?}, manifest lsn {} < seq {})",
            t1_stamp_before,
            t1_stamp_after,
            t1_manifest.lsn,
            seq
        );
        assert_eq!(t2_after, t2_before, "t2 sidecar content must be untouched");
        assert_eq!(
            t2_stamp_after, t2_stamp_before,
            "t2 sidecar must NOT be rewritten by a t1-only checkpoint (scoped checkpoint)"
        );
        eprintln!(
            "332r4: N=2 partitions examined (t1 rewritten, t2 untouched; t1 manifest lsn={}, t1 stamp moved={}, t2 stamp moved={})",
            t1_manifest.lsn,
            t1_stamp_after != t1_stamp_before,
            t2_stamp_after != t2_stamp_before
        );
    }

    /// #332 round 5: the scoped checkpoint must detect a file
    /// REPLACED (new inode) with same-length content and restored
    /// mtime — the advisor's check case for the `(dev, ino)` stamp
    /// component. Generation publishes rename new files over old
    /// paths; if the stamp missed the replacement, the partition
    /// sidecar would keep certifying the OLD bytes' CRCs. Since
    /// #388 landed (merge with main), detection surfaces as a
    /// REFUSAL: the dirty partition's rewrite verifies the recorded
    /// prefix CRC first, so flipped bytes refuse re-certification
    /// ("checksum mismatch", old sidecar untouched) instead of
    /// being silently re-certified. A stamp that missed the
    /// replacement would let the checkpoint succeed — that is the
    /// failure this test guards. N=2 files examined.
    #[test]
    fn apply_checkpoint_detects_replaced_file_same_size_restored_mtime() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-replaced-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine open"),
        );
        for t in ["t1", "t2"] {
            engine
                .execute(&format!(
                    "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
                ))
                .expect("create table");
            engine
                .execute(&format!(
                    "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
                ))
                .expect("insert rows");
        }
        // Baseline checkpoint certifies the current files.
        engine
            .execute("DELETE FROM t2 WHERE id = 2")
            .expect("baseline delete t2");
        engine.checkpoint_applied().expect("baseline checkpoint");
        let sidecar_text = |table: &str| -> String {
            std::fs::read_to_string(root.join("2026.12.11").join(table).join(".checksums"))
                .unwrap_or_default()
        };
        fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
            for entry in std::fs::read_dir(dir).ok()?.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if let Some(found) = find_file(&path, name) {
                        return Some(found);
                    }
                } else if entry.file_name() == name {
                    return Some(path);
                }
            }
            None
        }
        let mut replaced = 0usize;
        for t in ["t1", "t2"] {
            let before = sidecar_text(t);
            assert!(!before.is_empty(), "sidecar must exist for {t}");
            // First data line of the sidecar names a column file.
            let colname = before
                .lines()
                .find(|l| !l.starts_with('#') && !l.is_empty())
                .and_then(|l| l.split_whitespace().next())
                .expect("column name in sidecar")
                .to_string();
            let part = root.join("2026.12.11").join(t);
            let path = find_file(&part, &colname)
                .unwrap_or_else(|| panic!("column file {colname} for {t}"));
            let bytes = std::fs::read(&path).expect("read column file");
            assert!(!bytes.is_empty(), "column file must be non-empty");
            let (mtime_s, mtime_ns) = {
                use std::os::unix::fs::MetadataExt;
                let m = std::fs::metadata(&path).expect("metadata");
                (m.mtime(), m.mtime_nsec())
            };
            let mut flipped = bytes.clone();
            flipped[0] ^= 0xFF;
            let tmp = path.with_extension("tmp-repl");
            std::fs::write(&tmp, &flipped).expect("write replacement");
            std::fs::rename(&tmp, &path).expect("rename replacement over original");
            // Restore the ORIGINAL mtime (same size, same mtime:
            // only dev/ino/ctime can tell this file apart).
            let when = format!("@{mtime_s}.{mtime_ns:09}");
            let st = std::process::Command::new("touch")
                .args(["-d", &when])
                .arg(&path)
                .status()
                .expect("run touch");
            assert!(st.success(), "touch -d to restore mtime failed");
            // Certify: the checkpoint must notice the replacement —
            // under #388 that surfaces as a refusal to re-certify
            // the flipped prefix, leaving the old sidecar untouched.
            // (Stamps are restored on error, so the t2 iteration
            // still detects its own replacement independently.)
            let err = engine.checkpoint_applied().expect_err(
                "checkpoint must refuse same-size replacement with flipped bytes (#388)",
            );
            assert!(
                err.to_string().contains("checksum mismatch"),
                "expected #388 checksum-mismatch refusal, got: {err}"
            );
            assert_eq!(
                sidecar_text(t),
                before,
                "refused checkpoint must leave {t}'s sidecar untouched"
            );
            replaced += 1;
        }
        assert_eq!(replaced, 2, "both partitions replaced");
        eprintln!("332r5: N=2 replaced files detected+refused (same size, restored mtime, #388)");
    }

    /// #332 round 5: `forget_synced` (data dir/log replaced) must
    /// clear checkpoint stamps: they describe the discarded tree
    /// and must never certify files in the replacement tree.
    /// N=2 checks (stored map, then empty after forget).
    /// #332 send-back (leader decision): a recorded column file
    /// that VANISHES from an otherwise unchanged partition must be
    /// detected by the scoped checkpoint: the partition is marked
    /// dirty via its deleted files, the sidecar rewrite hits
    /// main's #388 refusal ("recorded in .checksums … is missing"),
    /// and the old sidecar stays untouched. Without the
    /// deleted-file dirty union the checkpoint would succeed
    /// silently around the hole. Case B (partition dropped
    /// wholesale) must NOT refuse. N=2 cases examined.
    #[test]
    fn apply_checkpoint_refuses_when_recorded_file_vanishes() {
        let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "ckpt-vanished-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine open"),
        );
        for t in ["t1", "t2"] {
            engine
                .execute(&format!(
                    "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
                ))
                .expect("create table");
            engine
                .execute(&format!(
                    "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
                ))
                .expect("insert rows");
        }
        engine
            .execute("DELETE FROM t2 WHERE id = 2")
            .expect("baseline delete t2");
        engine.checkpoint_applied().expect("baseline checkpoint");
        fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
            for entry in std::fs::read_dir(dir).ok()?.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if let Some(found) = find_file(&path, name) {
                        return Some(found);
                    }
                } else if entry.file_name() == name {
                    return Some(path);
                }
            }
            None
        }
        // Case B first (independent order): whole t2 partition
        // removed — checkpoint must succeed (nothing to recertify).
        std::fs::remove_dir_all(root.join("2026.12.11").join("t2")).expect("remove t2 partition");
        engine
            .checkpoint_applied()
            .expect("checkpoint after wholesale partition removal must succeed");
        // Case A: one recorded t1 column file vanishes.
        let sidecar_path = root.join("2026.12.11").join("t1").join(".checksums");
        let before = std::fs::read(&sidecar_path).expect("read t1 sidecar");
        let colname = String::from_utf8_lossy(&before)
            .lines()
            .find(|l| !l.starts_with('#') && !l.is_empty())
            .and_then(|l| l.split_whitespace().next())
            .expect("column name in sidecar")
            .to_string();
        let victim = find_file(&root.join("2026.12.11").join("t1"), &colname)
            .unwrap_or_else(|| panic!("column file {colname} for t1"));
        std::fs::remove_file(&victim).expect("delete recorded column file");
        let err = engine
            .checkpoint_applied()
            .expect_err("checkpoint must refuse when a recorded file vanished (#388)");
        assert!(
            err.to_string().contains("missing"),
            "expected #388 missing-file refusal, got: {err}"
        );
        assert_eq!(
            std::fs::read(&sidecar_path).expect("reread t1 sidecar"),
            before,
            "refused checkpoint must leave the old sidecar untouched"
        );
        eprintln!("332sb: N=2 cases (dropped partition ok, vanished recorded file refused)");
    }

    #[test]
    fn forget_synced_clears_checkpoint_stamps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "forget-stamps-test".to_string(),
                initial_role: Some(Role::Replica),
                ..Default::default()
            },
        )
        .expect("repl state");
        let mut stamps: crate::repl::state::CheckpointStamps = std::collections::HashMap::new();
        stamps.insert(
            root.join("2026.12.11").join("t1").join("id"),
            (0, 0, 0, 0, 0, 0, 0),
        );
        state.store_checkpoint_stamps(stamps);
        state.forget_synced();
        assert!(
            state.take_checkpoint_stamps().is_empty(),
            "forget_synced must clear checkpoint stamps"
        );
        eprintln!("332r5: N=2 stamp checks (cleared by forget_synced)");
    }

    #[test]
    fn leader_layout_mismatch_rolls_back_wal_and_staging_without_poison() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "leader-layout-rollback-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0)",
            )
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);

        let handle = engine.lookup_table("cap").expect("handle");
        let date = Date::new(2026, 1, 5).expect("date");
        let live = handle.current_layout_desc_for_date(date).expect("layout");
        let mut stale = live;
        stale.epoch += 1;
        let schema_version = handle.schema_version();
        let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
        let wal = state.wal().expect("wal");

        let _lock = engine.repl_write_lock().lock();

        let prev_seq = wal.last_seq();
        let update = crate::repl::RecordKind::UpdateCommit {
            txid: 601,
            table: "cap".to_string(),
            schema_version,
            now_ns: 0,
            partitions: vec![crate::repl::UpdatePartitionCommit {
                date,
                layout: stale,
                snapshot_end: physical,
                patches: vec![crate::repl::UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![1],
                    values: crate::types::ColumnData::Float(vec![9.0]),
                }],
            }],
        };
        let err = engine
            .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, update])
            .expect_err("stale UpdateCommit must fail");
        assert!(
            matches!(err, Error::SchemaChanged(_)),
            "expected SchemaChanged, got {err:?}"
        );
        assert!(
            state.apply_poison().is_none(),
            "leader poisoned: {:?}",
            state.apply_poison()
        );
        assert_eq!(
            wal.last_seq(),
            prev_seq,
            "failed UpdateCommit must be truncated"
        );

        let meta = crate::repl::DeletePartitionMeta {
            date,
            layout: stale,
            snapshot_end: physical,
            deleted_count: 0,
            bitmap_len: 0,
        };
        engine
            .log_and_apply_locked(crate::repl::RecordKind::DeleteBegin {
                txid: 77,
                table: "cap".to_string(),
                schema_version,
                now_ns: 0,
                partitions: vec![meta.clone()],
            })
            .expect("DeleteBegin");
        assert!(
            engine.peek_delete_staging(77).is_some(),
            "DeleteBegin must stage tx 77"
        );
        let seq_after_begin = wal.last_seq();
        let marker = crate::repl::RecordKind::DeleteCommitMarker {
            txid: 77,
            table: "cap".to_string(),
            schema_version,
            now_ns: 0,
            partitions: vec![meta],
        };
        let err = engine
            .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, marker])
            .expect_err("stale DeleteCommitMarker must fail");
        assert!(
            matches!(err, Error::SchemaChanged(_)),
            "expected SchemaChanged, got {err:?}"
        );
        assert!(
            engine.peek_delete_staging(77).is_none(),
            "marker rollback must drop staging"
        );
        assert_eq!(
            wal.last_seq(),
            seq_after_begin,
            "failed marker must be truncated"
        );
        assert!(
            state.apply_poison().is_none(),
            "leader poisoned after marker: {:?}",
            state.apply_poison()
        );

        drop(_lock);

        engine
            .execute("INSERT INTO cap VALUES ('2026-01-05 11:00:00', 'CCC', 3.0)")
            .expect("insert after rollback");
        assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 3);
    }

    /// CompressPartition replay after a lagged checkpoint: the record
    /// must accept (a) the exact post-event layout, (b) the post-event
    /// layout persisted over a raw generation flipped by a later
    /// ALTER, and (c) an epoch already superseded by a later logged
    /// layout event (a SEAL after the COMPRESS bumps epoch+1 over the
    /// compressed generation, rewriting body_crc). A same-epoch
    /// codec mismatch and an epoch ahead of the live layout are
    /// genuinely different layouts and must still fence.
    #[test]
    fn compress_replay_accepts_applied_and_superseded_but_fences_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "compress-replay-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
            )
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);

        let date = Date::new(2026, 1, 5).expect("date");
        let handle = engine.lookup_table("cap").expect("handle");
        let source_desc = handle
            .current_layout_desc_for_date(date)
            .expect("source layout");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("compress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let post = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("post layout");
        assert_eq!(post.epoch, source_desc.epoch + 1, "compress bumps epoch");
        assert_ne!(post.codec_crc, 0, "compress sets codec_crc");

        let record = |expected_desc: crate::partition::LayoutDesc| {
            crate::repl::RecordKind::CompressPartition {
                table: "cap".to_string(),
                date,
                source_desc,
                expected_desc,
                suite: crate::compress::SUITE_VERSION,
                plan_id: expected_desc.codec_crc,
            }
        };

        // (a) Exact post-event replay over the compressed generation.
        engine
            .log_and_apply_locked(record(post))
            .expect("exact post-event replay must be idempotent");

        // (c) A later SEAL-after-COMPRESS bumped the epoch past the
        // record's expected epoch and rewrote body_crc with the
        // run-based derivation from the live generation (the healed
        // on-disk state a lagged-checkpoint restart replays
        // against): accept, do not fail-stop. This runs while the
        // live generation is still the compressed one, which is the
        // generation the seal heal derives from.
        let part_root = root.join("2026.01.05").join("cap");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let parted = crate::attributes::PartedIndex::load(&storage, "sym")
            .expect("parted load")
            .expect("parted present");
        let mut bumped = post;
        bumped.epoch += 1;
        bumped.body_crc = crate::partition::body_crc(
            parted.offsets(),
            &crate::partition::dictionary_strings(&part_root),
        );
        bumped
            .write_atomic(&part_root)
            .expect("write bumped layout");
        engine
            .log_and_apply_locked(record(post))
            .expect("superseded-epoch replay must be idempotent");
        // Restore the post-event descriptor for case (b).
        post.write_atomic(&part_root).expect("restore post layout");

        // (b) A later ALTER flips a rebuilt raw generation over the
        // compressed one (`.layout` still names the post-event
        // descriptor): replaying the compress record accepts it.
        engine
            .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
            .expect("alter");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        engine
            .log_and_apply_locked(record(post))
            .expect("post-event layout over raw generation must replay");

        // Negative: same epoch as live, different codec_crc — a
        // genuinely different layout. Must fence loudly.
        let mut bad_codec = bumped;
        bad_codec.codec_crc ^= 1;
        let err = engine
            .log_and_apply_locked(record(bad_codec))
            .expect_err("same-epoch codec mismatch must fence");
        assert!(
            err.to_string().contains("CompressPartition"),
            "unexpected error: {err}"
        );

        // Negative: expected epoch ahead of the live layout — this
        // compress never applied here. Must fence loudly.
        let mut future = bumped;
        future.epoch += 1;
        let err = engine
            .log_and_apply_locked(record(future))
            .expect_err("epoch ahead of live layout must fence");
        assert!(
            err.to_string().contains("CompressPartition"),
            "unexpected error: {err}"
        );
    }

    /// Compressed-table fixture for the replay-fence tests below:
    /// returns the tempdir, root, engine, partition date, and the
    /// raw source / compressed post layout descriptors.
    fn compress_replay_setup() -> (
        tempfile::TempDir,
        std::path::PathBuf,
        Arc<Engine>,
        Date,
        crate::partition::LayoutDesc,
        crate::partition::LayoutDesc,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "compress-replay-fence-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
            )
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let date = Date::new(2026, 1, 5).expect("date");
        let source = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("source layout");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("compress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let post = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("post layout");
        (dir, root, engine, date, source, post)
    }

    fn compress_replay_record(
        date: Date,
        source: crate::partition::LayoutDesc,
        expected: crate::partition::LayoutDesc,
    ) -> crate::repl::RecordKind {
        crate::repl::RecordKind::CompressPartition {
            table: "cap".to_string(),
            date,
            source_desc: source,
            expected_desc: expected,
            suite: crate::compress::SUITE_VERSION,
            plan_id: expected.codec_crc,
        }
    }

    fn compress_replay_write(root: &std::path::Path, desc: crate::partition::LayoutDesc) {
        desc.write_atomic(&root.join("2026.01.05").join("cap"))
            .expect("write layout");
    }

    /// Replay the FIRST CompressPartition record for `date` whose
    /// expected_desc is `expected`, read back from the WAL at its
    /// original seq (the crash-restart position: later records are
    /// already in the WAL after it, which is exactly what the
    /// supersession lookahead scans). Resets the persisted floor to
    /// just before the record first, as a lagged checkpoint would
    /// leave it.
    fn replay_first_compress(
        engine: &Engine,
        date: Date,
        expected: crate::partition::LayoutDesc,
    ) -> Result<()> {
        let state = engine.replication().expect("repl state");
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        fn matches(kind: &RecordKind, date: Date, expected: &crate::partition::LayoutDesc) -> bool {
            match kind {
                RecordKind::CompressPartition {
                    date: d,
                    expected_desc,
                    ..
                } => *d == date && expected_desc == expected,
                RecordKind::Batch { entries } => entries.iter().any(|e| matches(e, date, expected)),
                _ => false,
            }
        }
        let mut found = None;
        for seq in 1..=last {
            let rec = wal.read_at(seq).expect("read").expect("record");
            if matches(&rec.kind, date, &expected) {
                found = Some(rec);
                break;
            }
        }
        let rec = found.expect("first compress record must be in the WAL");
        state
            .force_set_applied_persisted(rec.seq - 1)
            .expect("crash floor");
        engine.apply_log_record(&rec)
    }

    fn assert_compress_fences(
        engine: &Engine,
        date: Date,
        source: crate::partition::LayoutDesc,
        expected: crate::partition::LayoutDesc,
        what: &str,
    ) {
        let err = engine
            .log_and_apply_locked(compress_replay_record(date, source, expected))
            .expect_err(what);
        assert!(
            err.to_string().contains("CompressPartition"),
            "unexpected error for {what}: {err}"
        );
    }

    /// An epoch-ahead layout from a different codec/plan is not the
    /// seal-heal supersession: replay must fence, not silently accept.
    #[test]
    fn compress_replay_fences_epoch_ahead_different_codec() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        let mut live = post;
        live.epoch += 1;
        live.codec_crc ^= 0x1234_5678;
        live.body_crc ^= 0xdead_beef;
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "different codec at epoch ahead must fence",
        );
    }

    /// A seal/vacuum rebuild that removed tombstones produces a
    /// genuinely different body at a later epoch: replaying the
    /// earlier compress record against it must fence.
    #[test]
    fn compress_replay_fences_seal_vacuum_tombstone_supersession() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        for sql in [
            "DELETE FROM cap WHERE px = 2.0",
            "VACUUM TABLE cap FOR DATE '2026-01-05'",
            "SEAL TABLE cap",
        ] {
            engine.execute(sql).expect("statement");
        }
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let mut live = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        if live.epoch <= post.epoch {
            live.epoch = post.epoch + 1;
        }
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "seal/vacuum tombstone supersession must fence",
        );
    }

    /// #197: COMPRESS, then ALTER (DROP/ADD rebuilds the generation
    /// raw while root `.layout` still names the compress post-state),
    /// then COMPRESS again publishes a new epoch with the new
    /// schema's codec_crc. A lagged-checkpoint restart replays the
    /// first CompressPartition against that final state: the sealed
    /// body positions (`body_rows`/`parted_crc`) are unchanged and
    /// the live codec_crc genuinely describes the live containers,
    /// so the replay must accept it as superseded — and likewise
    /// against the raw generation a further ALTER leaves behind.
    #[test]
    fn compress_replay_accepts_alter_recompress_supersession() {
        let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap DROP COLUMN px")
            .expect("drop");
        crate::bg_seal::wait_all_settled(&_root);
        crate::bg_vacuum::wait_all_settled(&_root);
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("recompress after DROP");
        crate::bg_seal::wait_all_settled(&_root);
        crate::bg_vacuum::wait_all_settled(&_root);
        replay_first_compress(&engine, date, post)
            .expect("alter+recompress supersession must replay");
        // Raw live generation after a further ALTER (root `.layout`
        // still names the second compress post-state).
        engine
            .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
            .expect("add after recompress");
        crate::bg_seal::wait_all_settled(&_root);
        crate::bg_vacuum::wait_all_settled(&_root);
        replay_first_compress(&engine, date, post)
            .expect("alter-after-recompress raw supersession must replay");
    }

    /// #197 variant: a SEAL between the ALTER and the second COMPRESS
    /// recomputes `body_crc` over the new schema, so the final
    /// descriptor differs from the first compress post-state in
    /// body_crc as well as codec_crc/epoch; rows/parted_crc still
    /// pin the same sealed body and the codec is genuine.
    #[test]
    fn compress_replay_accepts_alter_seal_recompress_supersession() {
        let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap DROP COLUMN px")
            .expect("drop");
        engine
            .execute("SEAL TABLE cap FOR DATE '2026-01-05'")
            .expect("seal after drop");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("recompress after seal");
        crate::bg_seal::wait_all_settled(&_root);
        crate::bg_vacuum::wait_all_settled(&_root);
        replay_first_compress(&engine, date, post)
            .expect("alter+seal+recompress supersession must replay");
    }

    /// Negative control for the ALTER-rebuild supersession pin: an
    /// epoch-ahead descriptor whose codec_crc alone was flipped
    /// (rows/parted/body unchanged) does not describe the live
    /// containers and must still fence.
    #[test]
    fn compress_replay_fences_epoch_ahead_flipped_codec_only() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        let mut live = post;
        live.epoch += 1;
        live.codec_crc ^= 0x1234_5678;
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "flipped codec at epoch ahead must fence",
        );
    }

    /// #204 hole (a): on a compressed live generation the round-1
    /// predicate ignored `body_crc` entirely (only the computed
    /// codec was pinned), so flipping `body_crc` at epoch+1 over an
    /// ALTER+recompress tree replayed cleanly. No later WAL record
    /// explains the flipped descriptor: it must fence with the
    /// original live-layout message.
    #[test]
    fn compress_replay_fences_flipped_body_crc_after_alter_recompress() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap DROP COLUMN px")
            .expect("drop");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("recompress after DROP");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let mut live = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        live.epoch += 1;
        live.body_crc ^= 0x0100_0000;
        compress_replay_write(&root, live);
        let err = replay_first_compress(&engine, date, post)
            .expect_err("flipped body_crc over recompress must fence");
        assert!(
            err.to_string().contains("live layout"),
            "expected the original live-layout fence, got: {err}"
        );
    }

    /// #204 hole (c): a bogus codec that open-time heal rewrites to
    /// the genuine computed codec (bumping the epoch again) must not
    /// become an accepted replay merely because the healed codec is
    /// genuine. The healed descriptor (epoch past every later
    /// CompressPartition record) is explained by no record: fence.
    #[test]
    fn compress_replay_fences_healed_bogus_codec_after_alter_recompress() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap DROP COLUMN px")
            .expect("drop");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("recompress after DROP");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let genuine = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        // Simulate the reviewer's tree + open heal: bogus codec at
        // epoch+1 is healed to (epoch+2, genuine codec, genuine body).
        let mut live = genuine;
        live.epoch += 2;
        compress_replay_write(&root, live);
        let err =
            replay_first_compress(&engine, date, post).expect_err("healed bogus codec must fence");
        assert!(
            err.to_string().contains("live layout"),
            "expected the original live-layout fence, got: {err}"
        );
    }

    /// #204 hole (b): on a raw live generation the round-1 predicate
    /// accepted ANY `body_crc` at `epoch >= expected+2`. A v1-style
    /// descriptor with an arbitrary body at epoch+3 over the raw
    /// rebuild a further ALTER flipped in must fence.
    #[test]
    fn compress_replay_fences_arbitrary_body_raw_epoch_ahead() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap DROP COLUMN px")
            .expect("drop");
        engine
            .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
            .expect("recompress after DROP");
        engine
            .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
            .expect("add after recompress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let mut live = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        live.epoch = post.epoch + 3;
        live.body_crc = 0xfeed_face;
        live.codec_crc = 0;
        compress_replay_write(&root, live);
        let err = replay_first_compress(&engine, date, post)
            .expect_err("arbitrary raw body at epoch+3 must fence");
        assert!(
            err.to_string().contains("source layout"),
            "expected the original source-layout fence, got: {err}"
        );
    }

    /// #204 hole (a), isolated: epoch+1 with the genuine codec but a
    /// flipped `body_crc` over the record's own compressed generation
    /// (no later record exists). The legacy heal pin requires the
    /// flipped body to be the run-based derivation; an arbitrary flip
    /// is neither the expected content CRC nor the derivation: fence.
    #[test]
    fn compress_replay_fences_epoch_ahead_flipped_body_only() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        let mut live = post;
        live.epoch += 1;
        live.body_crc ^= 0x0100_0000;
        compress_replay_write(&root, live);
        let err = replay_first_compress(&engine, date, post)
            .expect_err("flipped body_crc at epoch ahead must fence");
        assert!(
            err.to_string().contains("CompressPartition"),
            "unexpected error: {err}"
        );
    }

    /// Regression: a crash after a delete/update commit's
    /// tombstone files land but before its checkpoint persists `applied_seq`
    /// leaves the persisted floor behind the COMPRESS-time
    /// `ClosePartition`. Restart replay re-applies that close
    /// against a tree already carrying the commit's tombstones: the
    /// close's inline seal vacuum-filtered them into a new
    /// generation, and the following `CompressPartition` replay
    /// fail-stopped on the survivor shape. The close replay must
    /// reproduce its first apply (no overlay was live then): flush
    /// and mark closed only, leaving the compressed body for the
    /// compress record's idempotent skip and the commit's positional
    /// re-apply. Fails on the pre-fix tree at the compress record.
    #[test]
    fn close_replay_skips_seal_over_future_tombstones() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        // Plain DELETE/UPDATE commits stand in for the explicit-tx
        // TxDmlCommit of the field sequence: both are overlay commits
        // whose checkpoint is the only thing certifying the COMPRESS
        // seq, and both sides of the replay see the same records.
        engine
            .execute("DELETE FROM cap WHERE px = 2.0")
            .expect("delete");
        engine
            .execute("UPDATE cap SET px = px + 10.0 WHERE px = 1.0")
            .expect("update");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);

        let state = engine.replication().expect("repl state");
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        fn find_close(kind: &RecordKind, date: Date) -> bool {
            match kind {
                RecordKind::ClosePartition { table, date: d } => table == "cap" && *d == date,
                RecordKind::Batch { entries } => entries.iter().any(|e| find_close(e, date)),
                _ => false,
            }
        }
        let mut close_seq = None;
        for seq in 1..=last {
            let rec = wal.read_at(seq).expect("read").expect("record");
            if find_close(&rec.kind, date) {
                close_seq = Some(seq);
                break;
            }
        }
        let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");

        // Crash floor: the TxDmlCommit checkpoint never persisted.
        state
            .force_set_applied_persisted(close_seq - 1)
            .expect("crash floor");
        for seq in close_seq..=last {
            let rec = wal.read_at(seq).expect("read").expect("record");
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("replay of seq {seq} must succeed: {e}"));
        }
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);

        let handle = engine.lookup_table("cap").expect("handle");
        assert_eq!(
            handle.current_layout_desc_for_date(date).expect("layout"),
            post,
            "replay must not publish a survivor generation"
        );
        assert!(
            handle.is_closed(date),
            "close replay must still mark closed"
        );
        match engine
            .execute("SELECT px FROM cap ORDER BY ts")
            .expect("query")
        {
            crate::QueryResult::Rows(rs) => {
                let got: Vec<Option<String>> = rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect();
                assert_eq!(
                    got,
                    vec![Some("11".to_string()), Some("3".to_string())],
                    "tombstone consumed once, update applied exactly once"
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }

    /// A second compress with different parameters (different codec
    /// and parted table at epoch+1) does not justify replaying the
    /// first compress record: it must fence.
    #[test]
    fn compress_replay_fences_epoch_ahead_other_params() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        let mut live = post;
        live.epoch += 1;
        live.codec_crc = post.codec_crc.wrapping_add(7);
        live.body_crc ^= 0x0f0f_0f0f;
        live.parted_crc ^= 0x0000_00ff;
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "other-params epoch-ahead layout must fence",
        );
    }

    /// An ALTER between propose and replay rebuilds a raw generation
    /// with a different body: replaying the compress record against
    /// that layout must fence.
    #[test]
    fn compress_replay_fences_alter_superseded_layout() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        engine
            .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
            .expect("alter");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let mut live = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        if live.epoch <= post.epoch {
            live.epoch = post.epoch + 1;
        }
        live.body_crc ^= 0x5a5a_5a5a;
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "ALTER-superseded layout must fence",
        );
    }

    /// Two-table fixture for the #207 foreign-generation tests:
    /// both tables run SEAL(by COMPRESS close) -> COMPRESS -> ALTER
    /// DROP px -> COMPRESS on 2026-01-05. Table `u`'s symbols (or,
    /// with `same_syms`, its `i` values) differ from `t`'s. Returns
    /// the tempdir guard, root, engine, date, and `t`'s first
    /// compress post-state descriptor.
    fn compress_replay_setup_two_tables(
        same_syms: bool,
    ) -> (
        tempfile::TempDir,
        std::path::PathBuf,
        Arc<Engine>,
        Date,
        crate::partition::LayoutDesc,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "compress-replay-207-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let date = Date::new(2026, 1, 5).expect("date");
        let mut t_post = crate::partition::LayoutDesc::default();
        for (tbl, sym_a, sym_b, ival) in [
            ("t", "AAA", "BBB", 10),
            (
                "u",
                if same_syms { "AAA" } else { "CCC" },
                if same_syms { "BBB" } else { "DDD" },
                if same_syms { 99 } else { 10 },
            ),
        ] {
            engine
                .execute(&format!(
                    "CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, i INT) CLUSTER BY (sym)"
                ))
                .expect("create");
            engine
                .execute(&format!(
                    "INSERT INTO {tbl} VALUES \
                     ('2026-01-05 09:00:00', '{sym_a}', 1.0, {ival}), \
                     ('2026-01-05 10:00:00', '{sym_b}', 2.0, {}), \
                     ('2026-01-06 09:00:00', '{sym_a}', 3.0, {ival})",
                    ival + 10
                ))
                .expect("insert");
            crate::bg_seal::wait_all_settled(&root);
            crate::bg_vacuum::wait_all_settled(&root);
            engine
                .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
                .expect("compress");
            crate::bg_seal::wait_all_settled(&root);
            crate::bg_vacuum::wait_all_settled(&root);
            if tbl == "t" {
                t_post = engine
                    .lookup_table("t")
                    .expect("handle t")
                    .current_layout_desc_for_date(date)
                    .expect("t post layout");
            }
            engine
                .execute(&format!("ALTER TABLE {tbl} DROP COLUMN px"))
                .expect("drop px");
            engine
                .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
                .expect("recompress");
            crate::bg_seal::wait_all_settled(&root);
            crate::bg_vacuum::wait_all_settled(&root);
        }
        (dir, root, engine, date, t_post)
    }

    /// Replay table `t`'s first CompressPartition record (expected
    /// descriptor `expected`) at its original WAL seq.
    fn replay_first_compress_t(
        engine: &Engine,
        date: Date,
        expected: crate::partition::LayoutDesc,
    ) -> Result<()> {
        let state = engine.replication().expect("repl state");
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        let mut found = None;
        for seq in 1..=last {
            let rec = wal.read_at(seq).expect("read").expect("record");
            let m = matches!(
                &rec.kind,
                RecordKind::CompressPartition { table, date: d, expected_desc, .. }
                if table == "t" && *d == date && expected_desc == &expected
            );
            if m {
                found = Some(rec);
                break;
            }
        }
        let rec = found.expect("t first compress record must be in the WAL");
        state
            .force_set_applied_persisted(rec.seq - 1)
            .expect("crash floor");
        engine.apply_log_record(&rec)
    }

    /// Copy every file of `u`'s live generation over `t`'s live
    /// generation in the two-table fixture (the #207 partial-restore
    /// shape: column files + genuine `.checksums` + manifest, no
    /// forgery, `t`'s root `.layout` untouched).
    fn swap_u_generation_into_t(root: &std::path::Path) {
        for tbl in ["t", "u"] {
            let _ = tbl;
        }
        let pt = root.join("2026.01.05").join("t");
        let pu = root.join("2026.01.05").join("u");
        let gt = pt.join(
            std::fs::read_to_string(pt.join("CURRENT"))
                .expect("t CURRENT")
                .trim(),
        );
        let gu = pu.join(
            std::fs::read_to_string(pu.join("CURRENT"))
                .expect("u CURRENT")
                .trim(),
        );
        for entry in std::fs::read_dir(&gu).expect("u gen") {
            let entry = entry.expect("u entry");
            if entry.file_type().expect("file type").is_file() {
                std::fs::copy(entry.path(), gt.join(entry.file_name())).expect("copy file");
            }
        }
    }

    /// #207 (deterministic): the genuine two-table tree replays
    /// (positive control), but after `u`'s whole live generation is
    /// copied over `t`'s — same schemas, different symbols, no
    /// forged checksum — replaying `t`'s first CompressPartition
    /// must fence with the original live-layout message instead of
    /// serving `u`'s rows under `t`.
    #[test]
    fn compress_replay_fences_foreign_generation_swap_207() {
        let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
        replay_first_compress_t(&engine, date, t_post)
            .expect("genuine supersession must replay (positive control)");
        swap_u_generation_into_t(&root);
        let err = replay_first_compress_t(&engine, date, t_post)
            .expect_err("foreign generation swap must fence");
        assert!(
            err.to_string().contains("live layout"),
            "expected the original live-layout fence, got: {err}"
        );
    }

    /// #207 stronger variant: `u` shares `t`'s symbols and row
    /// structure (identical `.parted` offsets and manifest) and
    /// differs only in `i` values, so the parted pin alone cannot
    /// refuse it — the seal-body content pin must.
    #[test]
    fn compress_replay_fences_foreign_same_parted_swap_207() {
        let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(true);
        replay_first_compress_t(&engine, date, t_post)
            .expect("genuine supersession must replay (positive control)");
        swap_u_generation_into_t(&root);
        let err = replay_first_compress_t(&engine, date, t_post)
            .expect_err("same-parted foreign generation must fence");
        assert!(
            err.to_string().contains("live layout"),
            "expected the original live-layout fence, got: {err}"
        );
    }

    /// Residual (b) decision (#207): deleting the all-Raw
    /// `.compression` manifest from the recompress generation is
    /// accepted only when the content pin proves the remaining
    /// bytes are exactly the sealed body the log describes; flip
    /// one surviving column byte and the same shape fences.
    #[test]
    fn compress_replay_missing_manifest_accepted_only_when_content_proven_207b() {
        let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
        let pt = root.join("2026.01.05").join("t");
        let gt = pt.join(
            std::fs::read_to_string(pt.join("CURRENT"))
                .expect("CURRENT")
                .trim(),
        );
        std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
        replay_first_compress_t(&engine, date, t_post)
            .expect("content-proven missing-manifest shape must replay");
        // Flip one byte of a surviving column: bytes no longer
        // proven, same shape must now fence.
        let i_path = gt.join("i");
        let mut bytes = std::fs::read(&i_path).expect("read i");
        bytes[0] ^= 0xff;
        std::fs::write(&i_path, &bytes).expect("flip i");
        let err = replay_first_compress_t(&engine, date, t_post)
            .expect_err("byte-flipped missing-manifest shape must fence");
        assert!(
            err.to_string().contains("CompressPartition"),
            "expected a CompressPartition fence, got: {err}"
        );
    }

    /// #413/#397 Step 1b: a checkpoint between generation publish
    /// and WAL proof must not turn the compress fence into a
    /// checksum mismatch. With the `.compression` manifest deleted
    /// and one surviving column byte flipped (bytes no longer
    /// proven), a checkpoint runs first; the compress replay must
    /// still fence as `CompressPartition` (never accepted, never a
    /// sidecar/manifest-blessed pass). N=1 case examined.
    #[test]
    fn checkpoint_between_compress_publish_and_proof_still_fences_413() {
        let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
        let pt = root.join("2026.01.05").join("t");
        let gt = pt.join(
            std::fs::read_to_string(pt.join("CURRENT"))
                .expect("CURRENT")
                .trim(),
        );
        std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
        let i_path = gt.join("i");
        let mut bytes = std::fs::read(&i_path).expect("read i");
        bytes[0] ^= 0xff;
        std::fs::write(&i_path, &bytes).expect("flip i");
        // The checkpoint under test: whatever it decides about the
        // flipped bytes (refuse on prefix verify, or skip the
        // generation-change partition), it must not bless them past
        // the fence below.
        let ckpt = engine.checkpoint_applied();
        eprintln!("413: checkpoint between publish and proof outcome: {ckpt:?}");
        let err = replay_first_compress_t(&engine, date, t_post)
            .expect_err("byte-flipped missing-manifest shape must fence after checkpoint");
        assert!(
            err.to_string().contains("CompressPartition"),
            "expected a CompressPartition fence, got: {err}"
        );
        eprintln!("413: checkpoint-does-not-bless case examined: N=1");
    }

    /// Positive control: the genuine seal-heal supersession — the
    /// descriptor a seal over the compressed generation derives from
    /// the live generation (epoch+1, same codec/parted/rows, body_crc
    /// replaced by the run-based derivation) — still replays.
    #[test]
    fn compress_replay_accepts_seal_heal_superseded_layout() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        let part_root = root.join("2026.01.05").join("cap");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let parted = crate::attributes::PartedIndex::load(&storage, "sym")
            .expect("parted load")
            .expect("parted present");
        let run_body_crc = crate::partition::body_crc(
            parted.offsets(),
            &crate::partition::dictionary_strings(&part_root),
        );
        let mut healed = post;
        healed.epoch += 1;
        healed.body_crc = run_body_crc;
        compress_replay_write(&root, healed);
        engine
            .log_and_apply_locked(compress_replay_record(date, source, post))
            .expect("seal-heal superseded replay must be idempotent");
        // A second seal heals the same generation again at epoch+2
        // with the same derived body: still the heal's output.
        let mut healed2 = healed;
        healed2.epoch += 1;
        compress_replay_write(&root, healed2);
        engine
            .log_and_apply_locked(compress_replay_record(date, source, post))
            .expect("twice-healed superseded replay must be idempotent");
        // Later compress cycles over the same body re-publish the
        // identical codec/parted/content body at a much higher
        // epoch: still the same layout identity, still replayable.
        let mut republished = post;
        republished.epoch += 5;
        compress_replay_write(&root, republished);
        engine
            .log_and_apply_locked(compress_replay_record(date, source, post))
            .expect("multi-epoch republished-body replay must be idempotent");
    }

    /// Later raw publishes (seals over a raw generation) advance the
    /// epoch while preserving the recorded source body identity —
    /// same rows, parted/body CRCs and codec(0), only the epoch
    /// moved. Replaying the compress record against that layout is
    /// justified supersession, not a different body: accept.
    #[test]
    fn compress_replay_accepts_raw_supersession_preserving_source_body() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "compress-replay-raw-test".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
            )
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let date = Date::new(2026, 1, 5).expect("date");
        engine
            .close_partition("cap", date)
            .expect("close partition");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let source = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("source layout");
        let mut post = source;
        post.epoch += 1;
        post.codec_crc = 0x0bad_5eed;
        // The persisted descriptor is the recorded source body at a
        // later epoch (raw seal publishes advanced only the epoch
        // counter), over the still-raw live generation.
        let mut live = source;
        live.epoch = post.epoch + 2;
        compress_replay_write(&root, live);
        engine
            .log_and_apply_locked(compress_replay_record(date, source, post))
            .expect("raw supersession preserving the source body must replay");
    }

    /// Differential test for the batched overlay scan: the chunked
    /// `overlay_commit_after_seq` must decide exactly as the old
    /// per-record `read_at` loop on every random WAL shape, including
    /// empty ranges, boundary `record_seq` values, nested batches,
    /// torn tails (garbage appended past the last indexed frame,
    /// ignored by both) and a CRC-damaged early frame (both skip it
    /// and still find a later match; the batched read refuses the
    /// chunk and the scan falls back per-record there).
    #[test]
    fn overlay_scan_matches_per_record_loop_on_random_wals() {
        use crate::repl::log::{Wal, WalConfig, WalSync};
        use std::io::{Seek, SeekFrom, Write};

        fn old_overlay(wal: &Wal, table: &str, txids: &[u64], record_seq: u64) -> bool {
            (record_seq + 1..=wal.last_seq()).any(|seq| {
                wal.read_at(seq)
                    .ok()
                    .flatten()
                    .is_some_and(|r| overlay_commits_txid(&r.kind, table, txids))
            })
        }
        // xorshift64*: deterministic shapes, no external crates.
        let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = move || {
            rng ^= rng >> 12;
            rng ^= rng << 25;
            rng ^= rng >> 27;
            rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
        };
        let tables = ["cap", "other"];
        let kind_for = |r: u64, txids: &[u64]| {
            let txid = txids[(r >> 8) as usize % txids.len()];
            let table = tables[(r >> 16) as usize % tables.len()].to_string();
            let other = txids[(r >> 24) as usize % txids.len()];
            match r % 8 {
                0 => RecordKind::Noop,
                1 => RecordKind::TxAbort { txid },
                2 => RecordKind::SeqAlloc {
                    seq_id: 1,
                    high_water: r as i64,
                },
                3 => RecordKind::TxCommit {
                    txid,
                    table,
                    schema_version: 1,
                    partitions: Vec::new(),
                },
                4 => RecordKind::DeleteCommit {
                    txid,
                    table: table.clone(),
                    schema_version: 1,
                    now_ns: 0,
                    partitions: vec![DeletePartitionCommit {
                        date: Date::new(2026, 1, 5).expect("date"),
                        layout: crate::partition::LayoutDesc {
                            epoch: 1,
                            body_rows: 8,
                            parted_crc: 0,
                            body_crc: 0,
                            codec_crc: 0,
                        },
                        snapshot_end: 8,
                        deleted_count: 1,
                        bitmap: vec![0b0000_0010],
                    }],
                },
                5 => RecordKind::Batch {
                    entries: vec![
                        RecordKind::Noop,
                        RecordKind::DeleteCommitMarker {
                            txid: other,
                            table: table.clone(),
                            schema_version: 1,
                            now_ns: 0,
                            partitions: vec![crate::repl::record::DeletePartitionMeta {
                                date: Date::new(2026, 1, 5).expect("date"),
                                layout: crate::partition::LayoutDesc {
                                    epoch: 1,
                                    body_rows: 8,
                                    parted_crc: 0,
                                    body_crc: 0,
                                    codec_crc: 0,
                                },
                                snapshot_end: 8,
                                deleted_count: 1,
                                bitmap_len: 1,
                            }],
                        },
                    ],
                },
                6 => RecordKind::UpdateCommit {
                    txid,
                    table,
                    schema_version: 1,
                    now_ns: 0,
                    partitions: vec![UpdatePartitionCommit {
                        date: Date::new(2026, 1, 5).expect("date"),
                        layout: crate::partition::LayoutDesc {
                            epoch: 1,
                            body_rows: 8,
                            parted_crc: 0,
                            body_crc: 0,
                            codec_crc: 0,
                        },
                        snapshot_end: 8,
                        patches: vec![crate::repl::record::UpdateColumnPatch {
                            column: "px".to_string(),
                            positions: vec![0],
                            values: ColumnData::Long(vec![1]),
                        }],
                    }],
                },
                _ => RecordKind::TxCommit {
                    txid: other,
                    table: tables[(r >> 32) as usize % tables.len()].to_string(),
                    schema_version: 1,
                    partitions: Vec::new(),
                },
            }
        };
        let pool = [11_u64, 22, 33];
        let mut cases = 0_usize;
        for _case in 0..2000 {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Wal::open(
                dir.path(),
                WalConfig {
                    segment_bytes: 2048,
                    sync: WalSync::None,
                },
            )
            .expect("open wal");
            let len = (next() % 24) as usize;
            for _ in 0..len {
                wal.append(kind_for(next(), &pool), 1).expect("append");
            }
            let table = tables[(next() % 2) as usize];
            let txids: Vec<u64> = pool.iter().copied().filter(|_| next() % 2 == 0).collect();
            let record_seq = next() % (len as u64 + 3);
            let want = old_overlay(&wal, table, &txids, record_seq);
            let got = overlay_commit_after_seq(&wal, table, &txids, record_seq);
            assert_eq!(
                got, want,
                "case {cases}: len={len} table={table} txids={txids:?} record_seq={record_seq}"
            );
            cases += 1;
            wal.close().expect("close");
        }
        // Torn tail: garbage past the last indexed frame is ignored
        // by both scans; a match before it is still found.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Wal::open(
                dir.path(),
                WalConfig {
                    segment_bytes: 1 << 20,
                    sync: WalSync::None,
                },
            )
            .expect("open wal");
            for i in 0..5 {
                let kind = if i == 4 {
                    RecordKind::TxCommit {
                        txid: 77,
                        table: "cap".to_string(),
                        schema_version: 1,
                        partitions: Vec::new(),
                    }
                } else {
                    RecordKind::Noop
                };
                wal.append(kind, 1).expect("append");
            }
            let seg = std::fs::read_dir(dir.path())
                .expect("list")
                .flatten()
                .map(|e| e.path())
                .find(|p| p.extension().is_some_and(|x| x == "seg"))
                .expect("segment");
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&seg)
                .expect("open seg");
            f.write_all(b"\xff\x00garbage-torn-tail-not-a-frame")
                .expect("write garbage");
            drop(f);
            for record_seq in [0_u64, 3, 4, 5, 99] {
                let want = old_overlay(&wal, "cap", &[77], record_seq);
                let got = overlay_commit_after_seq(&wal, "cap", &[77], record_seq);
                assert_eq!(got, want, "torn tail record_seq={record_seq}");
                cases += 1;
            }
            wal.close().expect("close");
        }
        // CRC-damaged early frame: both scans skip the damaged
        // record and still find the later match.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Wal::open(
                dir.path(),
                WalConfig {
                    segment_bytes: 1 << 20,
                    sync: WalSync::None,
                },
            )
            .expect("open wal");
            wal.append(RecordKind::Noop, 1).expect("append");
            wal.append(
                RecordKind::TxCommit {
                    txid: 88,
                    table: "cap".to_string(),
                    schema_version: 1,
                    partitions: Vec::new(),
                },
                1,
            )
            .expect("append");
            wal.append(RecordKind::Noop, 1).expect("append");
            let seg = std::fs::read_dir(dir.path())
                .expect("list")
                .flatten()
                .map(|e| e.path())
                .find(|p| p.extension().is_some_and(|x| x == "seg"))
                .expect("segment");
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&seg)
                .expect("open seg");
            f.seek(SeekFrom::Start(10)).expect("seek");
            let mut byte = [0_u8; 1];
            std::io::Read::read_exact(&mut f, &mut byte).expect("read byte");
            byte[0] ^= 0xff;
            f.seek(SeekFrom::Start(10)).expect("seek back");
            f.write_all(&byte).expect("flip byte");
            drop(f);
            let want = old_overlay(&wal, "cap", &[88], 0);
            let got = overlay_commit_after_seq(&wal, "cap", &[88], 0);
            assert_eq!(got, want, "crc-damaged early frame");
            assert!(got, "later match must be found past the damage");
            cases += 1;
            wal.close().expect("close");
        }
        assert!(cases >= 2000, "differential cases examined: {cases}");
        eprintln!("overlay differential cases examined: {cases}");
    }

    /// Regression for the rewound-watermark DELETE+DDL shape: after
    /// COMPRESS, a DELETE tombstone and an ALTER land on disk; a
    /// restart replay rewound behind the COMPRESS-time close then
    /// re-applies `ClosePartition` (no-seal: future overlay) and
    /// `CompressPartition` against a tree whose local compress
    /// preflight now refuses (live tombstone / schema past the
    /// manifest). The live descriptor is still exactly the record's
    /// post-state, so the compress replay must accept it idempotently
    /// instead of fail-stopping the node.
    #[test]
    fn close_replay_with_future_delete_and_alter_replays_compress() {
        let (_dir, root, engine, date, _source, post) = compress_replay_setup();
        engine
            .execute("DELETE FROM cap WHERE px = 2.0")
            .expect("delete");
        engine
            .execute("ALTER TABLE cap ADD COLUMN extra LONG")
            .expect("alter");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let handle = engine.lookup_table("cap").expect("handle");
        // The ALTER flip can still be landing when the settle waits
        // return under suite load: wait until the live descriptor is
        // stable at the compressed post-state (three equal reads)
        // before fixing the replay fixture, so the replay below
        // starts from a quiesced tree.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let mut stable_reads = 0_u32;
        let live_before = loop {
            let desc = handle
                .current_layout_desc_for_date(date)
                .expect("live layout before replay");
            if desc == post {
                stable_reads += 1;
                if stable_reads >= 3 {
                    break desc;
                }
            } else {
                stable_reads = 0;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "live layout never settled at the compressed post-state: {desc:?} vs {post:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(
            live_before, post,
            "fixture: ALTER must leave the compressed descriptor intact"
        );

        let state = engine.replication().expect("repl state");
        let wal = state.wal().expect("wal");
        let last = wal.last_seq();
        fn find_kind(kind: &RecordKind, date: Date, want_compress: bool) -> bool {
            match kind {
                RecordKind::ClosePartition { table, date: d } => {
                    !want_compress && table == "cap" && *d == date
                }
                RecordKind::CompressPartition { table, date: d, .. } => {
                    want_compress && table == "cap" && *d == date
                }
                RecordKind::Batch { entries } => {
                    entries.iter().any(|e| find_kind(e, date, want_compress))
                }
                _ => false,
            }
        }
        let (mut close_seq, mut compress_seq) = (None, None);
        for seq in 1..=last {
            let rec = wal.read_at(seq).expect("read").expect("record");
            if close_seq.is_none() && find_kind(&rec.kind, date, false) {
                close_seq = Some(seq);
            }
            if compress_seq.is_none() && find_kind(&rec.kind, date, true) {
                compress_seq = Some(seq);
            }
        }
        let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");
        let compress_seq = compress_seq.expect("COMPRESS must log CompressPartition");

        state
            .force_set_applied_persisted(close_seq - 1)
            .expect("rewound floor");
        for seq in close_seq..=compress_seq {
            let rec = wal.read_at(seq).expect("read").expect("record");
            engine.apply_log_record(&rec).unwrap_or_else(|e| {
                panic!(
                    "replay of seq {seq} must succeed: {e}; live layout then: {:?}",
                    engine
                        .lookup_table("cap")
                        .expect("handle")
                        .current_layout_desc_for_date(date)
                )
            });
        }
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);

        let handle = engine.lookup_table("cap").expect("handle");
        assert_eq!(
            handle.current_layout_desc_for_date(date).expect("layout"),
            post,
            "replay must leave the compressed post-state untouched"
        );
        match engine
            .execute("SELECT px FROM cap ORDER BY ts")
            .expect("query")
        {
            crate::QueryResult::Rows(rs) => {
                let got: Vec<Option<String>> = rs
                    .to_text_rows()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect();
                assert_eq!(
                    got,
                    vec![Some("1".to_string()), Some("3".to_string())],
                    "tombstone consumed once by the positional replay"
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }

    /// Negative companion: the same future DELETE+ALTER shape but
    /// with a live descriptor that is NOT the compress record's
    /// post-state must still fence, not silently accept.
    #[test]
    fn compress_replay_fences_future_alter_with_mismatched_layout() {
        let (_dir, root, engine, date, source, post) = compress_replay_setup();
        engine
            .execute("DELETE FROM cap WHERE px = 2.0")
            .expect("delete");
        engine
            .execute("ALTER TABLE cap ADD COLUMN extra LONG")
            .expect("alter");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        let mut live = engine
            .lookup_table("cap")
            .expect("handle")
            .current_layout_desc_for_date(date)
            .expect("live layout");
        live.body_crc ^= 0x0bad_f00d;
        compress_replay_write(&root, live);
        assert_compress_fences(
            &engine,
            date,
            source,
            post,
            "mismatched layout over future DELETE+ALTER must fence",
        );
    }

    /// #366 mechanism (apply): applying a `SealPartition` record whose
    /// pre-apply settle snapshot contains seal A must complete while
    /// seal B — scheduled directly after the snapshot was gathered and
    /// held at publish — is still parked. Apply is serial, so B
    /// belongs to a later log position than the record being applied;
    /// waiting for the snapshot set in full preserves log-order
    /// determinism without letting B's stream freeze the apply thread.
    /// On the pre-fix code the else branch re-gathers B in
    /// `wait_all_settled` and the apply wedges behind the held B.
    /// N=1 record examined; exact row/seal state asserted after the
    /// stream is released.
    #[test]
    fn apply_else_branch_snapshot_ignores_later_held_seal_366() {
        use std::sync::mpsc;
        use std::time::Duration;
        let _serial = crate::bg_seal::serial366_lock();

        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(
            root.clone(),
            ReplConfig {
                node_id: "a366".into(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("open"),
        );
        engine
            .execute(
                "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
            )
            .expect("create");
        // Descending seeding: day11 first, then day10 (no rollover seals).
        engine
            .execute(
                "INSERT INTO t VALUES (201,'2026-12-11T10:00:00','MSFT',2.0),\
                 (202,'2026-12-11T10:00:01','MSFT',3.0)",
            )
            .expect("day11");
        engine
            .execute(
                "INSERT INTO t VALUES (101,'2026-12-10T10:00:00','AAPL',1.0),\
                 (102,'2026-12-10T10:00:01','AAPL',1.5)",
            )
            .expect("day10");
        let handle = engine.lookup_table("t").expect("handle");
        let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
        let d11 = crate::types::Date::new(2026, 12, 11).expect("d11");
        let part10 = root.join("2026.12.10").join("t");
        let part11 = root.join("2026.12.11").join("t");
        let wal = state.wal().expect("wal");
        let record = wal
            .append_no_wait(
                RecordKind::SealPartition {
                    table: "t".to_string(),
                    date: d11,
                    target_rows: None,
                    expected_epoch: None,
                },
                1,
            )
            .expect("append seal record");

        // Park seal A (day10) before build.
        crate::bg_seal::set_pause_for_root(1, Some(&part10));
        crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d10).expect("schedule seal A");
        assert!(
            crate::bg_seal::wait_pause(1, Duration::from_secs(15)),
            "seal A never parked"
        );
        // Arm the gather park, then start the apply: its snapshot
        // gather contains {A} and parks inside the checkpoint.
        crate::bg_seal::set_gather_park_for_root(Some(&root));
        let (tx, rx) = mpsc::channel::<String>();
        let eng = Arc::clone(&engine);
        let rec = record.clone();
        let applier = std::thread::spawn(move || {
            let out = match eng.apply_log_record(&rec) {
                Ok(()) => "ok".to_string(),
                Err(e) => format!("err:{e}"),
            };
            let _ = tx.send(out);
        });
        let gathered = crate::bg_seal::wait_gather_park(Duration::from_secs(20));
        // Schedule seal B (day11) after the snapshot; B queues behind
        // the parked A on the single bg-seal worker and parks held at
        // publish once A is released. (The record being applied is
        // B's own SealPartition: its scheduling dedups against the
        // held job when apply resumes.) Collect flags first and
        // release everything before asserting.
        crate::bg_seal::set_hold_stream_for_root(true, Some(&part11));
        crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d11).expect("schedule seal B");
        // Release gather (snapshot = {A}) and A: A publishes, then B
        // builds and parks held at publish.
        crate::bg_seal::release_gather_park();
        crate::bg_seal::release_pause();
        let b_parked = crate::bg_seal::wait_pause(3, Duration::from_secs(20));
        // Apply must complete while B is still held.
        let first = rx.recv_timeout(Duration::from_secs(6)).ok();
        crate::bg_seal::set_hold_stream_for_root(false, Some(&part11));
        crate::bg_seal::release_pause();
        assert!(
            gathered,
            "apply settle snapshot gather never reached (N=1 record)"
        );
        assert!(b_parked, "seal B never parked at publish");
        assert!(applier.join().is_ok(), "apply thread panicked");
        assert!(
            first.is_some(),
            "apply blocked behind held seal B scheduled after its \
             snapshot (#366 unbounded re-gather; N=1 record)"
        );
        assert_eq!(first.expect("checked above"), "ok");
        assert!(
            crate::bg_seal::wait_for_seal(&part11, d11, Duration::from_secs(20)),
            "seal B never settled after release"
        );
        assert!(
            crate::bg_seal::wait_for_seal(&part10, d10, Duration::from_secs(20)),
            "seal A never settled"
        );
        let total = match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
            crate::QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                Some(crate::Value::Long(n)) => *n,
                other => panic!("count shape: {other:?}"),
            },
            other => panic!("count result: {other:?}"),
        };
        println!("REPL366_APPLY total={total} N=1");
        assert_eq!(total, 4, "all rows intact after snapshot apply");
    }
}
