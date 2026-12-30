use super::*;

/// A deferred publish target: `(table handle, partition date,
/// visible rows)` collected during apply and published once the
/// whole record succeeded (see `apply_log_record_inner`).
pub(super) type PublishTarget = (Arc<TableHandle>, Date, usize);

/// Publish targets grouped by table handle for one batched publish.
pub(super) type PublishGroup = (Arc<TableHandle>, Vec<(Date, usize)>);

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

pub(super) struct ReplayVerifyEntry {
    /// Physical row count when the snapshot was taken (`None` until
    /// a count probe ran for this partition).
    pub(super) count: Option<u64>,
    /// `sealed_parted_index` probe result (`None` wraps the probe:
    /// `Some(None)` = probed, partition not sealed-clustered).
    pub(super) pi: Option<Option<(usize, Arc<PartedIndex>)>>,
    /// Physical snapshot for stored-row reads.
    pub(super) snap: Option<crate::sql::catalog::DiskSnapshot>,
}

/// RAII switch for [`REPLAY_VERIFY_CACHE`]: enables a fresh cache
/// for the replay loop and drops it (with the cached snapshots)
/// on every exit path, errors included.
pub(super) struct ReplayVerifyGuard;

impl ReplayVerifyGuard {
    pub(super) fn new() -> Self {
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
pub(super) fn replay_verify_enabled() -> bool {
    REPLAY_VERIFY_CACHE.with(|c| c.borrow().is_some())
}

pub(super) fn replay_cache_key(handle: &Arc<TableHandle>, date: Date) -> (usize, Date) {
    (Arc::as_ptr(handle) as usize, date)
}

/// Physical row count, served from the replay cache when enabled.
pub(super) fn replay_physical_count(handle: &Arc<TableHandle>, date: Date) -> Result<u64> {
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
pub(super) fn replay_verify_invalidate(handle: &Arc<TableHandle>, date: Date) {
    REPLAY_VERIFY_CACHE.with(|c| {
        if let Some(map) = c.borrow_mut().as_mut() {
            map.remove(&(Arc::as_ptr(handle) as usize, date));
        }
    });
}

/// Clear the whole replay verify cache (a non-append-only record
/// is about to rewrite live files).
pub(super) fn replay_verify_clear_all() {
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
pub(super) fn overlap_verify_pause_after_probe() {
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
pub(super) fn overlap_verify_pause_after_probe() {}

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
pub(super) fn fold_proven_rows(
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
pub(super) fn fold_proven_rows_inner(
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
pub(super) fn replay_append_only(kind: &RecordKind) -> bool {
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
pub(super) fn collect_insert_targets(kind: &RecordKind, out: &mut Vec<(String, Date)>) -> bool {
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

/// Collect the `(table, date)` partitions an apply-barrier record
/// names, for the partition-scoped settle barrier (#404 F3):
/// returns `true` (with the named partitions in `out`, possibly
/// empty) when the record's positions/layouts are fenced against
/// exactly those partitions, and `false` when the caller must fall
/// back to the coarse root-wide settle (DDL and anything else).
///
/// Per kind:
/// * `Append`, `SeqAlloc`, `Noop`: as today (in practice the
///   cheaper insert-target branch runs first; an `Append` reaching
///   this collector — a mixed `Batch` — names its partition).
/// * `DeleteBegin`/`DeleteChunk`/`DeleteAbort`: no wait. They only
///   feed / drop in-memory chunked-delete staging (keyed by txid);
///   no partition layout is read and no position moves.
/// * `DeleteCommit`, `DeleteCommitMarker`, `UpdateCommit`,
///   `TxCommit`, `TxDmlCommit`: the partitions they name. Their
///   positions were fenced against the settled layout of exactly
///   those partitions at build time (leaders settle before logging),
///   so settling only them preserves the log-order guarantee.
/// * `SealPartition`, `VacuumPartition`, `CompressPartition`,
///   `ClosePartition`: their own partition — a prior in-flight job
///   for the same partition must publish first, or the record's
///   epoch/layout fence could be overtaken by that publish.
/// * `Batch`: the union of its entries; any entry that falls back
///   to root-wide makes the whole batch root-wide.
///
/// Apply is serial and layout jobs are scheduled only by applying
/// earlier log records, so the targeted settle still waits out
/// every job scheduled at an earlier log position for a named
/// partition; jobs for other partitions belong to records this one
/// does not fence against and settle before their own records.
pub(crate) fn collect_apply_barrier_targets(
    kind: &RecordKind,
    out: &mut Vec<(String, Date)>,
) -> bool {
    match kind {
        RecordKind::Append { table, date, .. } => {
            out.push((table.clone(), *date));
            true
        }
        RecordKind::SeqAlloc { .. } | RecordKind::Noop => true,
        RecordKind::DeleteBegin { .. }
        | RecordKind::DeleteChunk { .. }
        | RecordKind::DeleteAbort { .. } => true,
        RecordKind::DeleteCommit {
            table, partitions, ..
        } => {
            for p in partitions {
                out.push((table.clone(), p.date));
            }
            true
        }
        RecordKind::DeleteCommitMarker {
            table, partitions, ..
        } => {
            for p in partitions {
                out.push((table.clone(), p.date));
            }
            true
        }
        RecordKind::UpdateCommit {
            table, partitions, ..
        } => {
            for p in partitions {
                out.push((table.clone(), p.date));
            }
            true
        }
        RecordKind::TxCommit {
            table, partitions, ..
        } => {
            for p in partitions {
                out.push((table.clone(), p.date));
            }
            true
        }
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
        RecordKind::SealPartition { table, date, .. }
        | RecordKind::VacuumPartition { table, date, .. }
        | RecordKind::CompressPartition { table, date, .. }
        | RecordKind::ClosePartition { table, date } => {
            out.push((table.clone(), *date));
            true
        }
        RecordKind::Batch { entries } => {
            let mut inner: Vec<(String, Date)> = Vec::new();
            if entries
                .iter()
                .all(|e| collect_apply_barrier_targets(e, &mut inner))
            {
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

/// Arm the one-shot checkpoint-sync delay on the calling thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_checkpoint_sync_delay_ms(ms: u64) {
    if ms > 0 {
        CHECKPOINT_SYNC_DELAY_REACHED.store(false, Ordering::SeqCst);
    }
    CHECKPOINT_SYNC_DELAY_MS.with(|c| c.set(ms));
}

/// Whether the checkpoint-sync delay hook has been entered since it
/// was last armed (#564 event evidence, replacing a fixed sleep).
#[cfg(any(test, feature = "fault-inject"))]
pub fn checkpoint_sync_delay_reached() -> bool {
    CHECKPOINT_SYNC_DELAY_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn checkpoint_sync_delay_hook() {
    let ms = CHECKPOINT_SYNC_DELAY_MS.with(|c| c.take());
    if ms > 0 {
        CHECKPOINT_SYNC_DELAY_REACHED.store(true, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

pub(super) fn epoch_marker_fault_armed() -> bool {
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
pub(super) fn run_checkpoint_pause_hook(root: &std::path::Path) {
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
    // #483/#484: an unreadable snapshot is UNKNOWN risk, not no
    // risk — the barrier must fire (it certifies pre-publish
    // records); returning false here let a transient IO error
    // skip the certification a later flip relied on.
    let Some(Ok(snap)) = snaps.first() else {
        return true;
    };
    snap.deleted.as_ref().is_some_and(|d| d.deleted_count > 0)
        || snap.updated.as_ref().is_some_and(|u| !u.patches.is_empty())
}

/// Whether a SEAL/CLOSE publish for `(handle, date)` would rewrite
/// the body at all (#484): live overlays to materialize, or a body
/// that is not already sealed-clean (no parted index), in which
/// case the seal permutes physical rows into cluster order. A
/// permuted flip that becomes durable while the persisted floors
/// still sit below the appends bricks restart replay (the appends
/// re-land positionally into the permuted body). Unknown snapshot
/// state is risk. A re-seal of an already sealed-clean,
/// overlay-free partition rewrites the same row order, so replay
/// appends stay positional and no barrier is owed.
pub(crate) fn seal_rewrite_risk(handle: &TableHandle, date: Date) -> bool {
    if handle.is_in_memory() {
        return false;
    }
    let snaps = handle.disk_snapshots_grouped(&[date]);
    let Some(Ok(snap)) = snaps.first() else {
        return true;
    };
    let overlays = snap.deleted.as_ref().is_some_and(|d| d.deleted_count > 0)
        || snap.updated.as_ref().is_some_and(|u| !u.patches.is_empty());
    overlays || !matches!(snap.partition.cluster_parted_index(), Ok(Some(_)))
}

/// Whether the record contains a `ClosePartition` (#483/#484):
/// close applies SYNCHRONOUSLY (its seal flips inline inside the
/// apply, taking `seal_publish_guard` itself), so the caller must
/// certify BEFORE the apply instead of holding the guard across
/// it — holding the guard here would deadlock the inline seal.
pub(super) fn record_has_sync_publish(kind: &RecordKind) -> bool {
    match kind {
        RecordKind::ClosePartition { .. } => true,
        RecordKind::Batch { entries } => entries.iter().any(record_has_sync_publish),
        _ => false,
    }
}

/// Whether the record contains a background-scheduled publish
/// (seal / vacuum / compress) (#483/#484): those applies only
/// schedule the bg job, whose flip takes `seal_publish_guard`, so
/// holding the guard across apply+barrier-checkpoint orders the
/// certification persist strictly before any flip it covers.
pub(super) fn record_has_bg_publish(kind: &RecordKind) -> bool {
    match kind {
        RecordKind::SealPartition { .. }
        | RecordKind::VacuumPartition { .. }
        | RecordKind::CompressPartition { .. } => true,
        RecordKind::Batch { entries } => entries.iter().any(record_has_bg_publish),
        _ => false,
    }
}

/// Every table name a record touches (including Batch entries).
pub(crate) fn record_table_names<'a>(kind: &'a RecordKind, out: &mut Vec<&'a str>) {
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
pub(super) fn schema_epoch_updates<'a>(kind: &'a RecordKind, out: &mut Vec<(&'a str, u64)>) {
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
pub(super) struct PipelineTicketGuard {
    pub(super) state: Arc<crate::repl::state::ReplState>,
    pub(super) done: bool,
}

impl Drop for PipelineTicketGuard {
    fn drop(&mut self) {
        if !self.done {
            self.state.pipeline_complete();
        }
    }
}

/// Records scanned per batched WAL read in [`overlay_commit_after_seq`].
pub(super) const OVERLAY_SCAN_CHUNK: u64 = 512;

/// True when `kind` is a commit (Batch-unwrapped) of one of `txids`
/// on `table`.
pub(super) fn overlay_commits_txid(kind: &RecordKind, table: &str, txids: &[u64]) -> bool {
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
pub(super) fn overlay_commit_after_seq(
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
pub(super) fn wal_layout_explains(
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
/// a VacuumPartition fenced on a live update overlay over exactly
/// the expected layout (its post-state rows/parted match `live`,
/// or carry the 0/0 no-parted wildcard), a SealPartition fencing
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
                // `updated_txid` names only the LAST update the
                // vacuum fenced; several disjoint UPDATE batches
                // may precede one vacuum, so the identity pin is
                // "some live update was fenced" and the content
                // proof at the call site ties THIS txid's values.
                let _ = txid;
                t == table
                    && *d == date
                    && updated_txid.is_some()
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

/// Final publish kind of a proven vacuum-supersession chain (#501).
pub(super) enum VacuumChainFinal {
    Seal,
    Vacuum,
    /// Carries the explaining `CompressPartition` record seq (the
    /// seal-body content pin's scan bound).
    Compress(u64),
}

/// Tombstoned rows below `end` in a successor bitmap (round 2,
/// #501 probe E): whole mode (empty bitmap) counts
/// `min(end, snapshot_end)`; bitmap mode popcounts the prefix
/// bits. `None` when the bitmap is shorter than the prefix —
/// fail closed, never a guessed count.
fn bitmap_deleted_below(bitmap: &[u8], snapshot_end: u64, end: u64) -> Option<u64> {
    let upto = end.min(snapshot_end);
    if bitmap.is_empty() {
        return Some(upto);
    }
    let full_bytes = (upto / 8) as usize;
    let need = upto.div_ceil(8) as usize;
    if bitmap.len() < need {
        return None;
    }
    let mut count: u64 = bitmap[..full_bytes]
        .iter()
        .map(|b| b.count_ones() as u64)
        .sum();
    let rem = (upto % 8) as u32;
    if rem != 0 {
        count += (bitmap[full_bytes] & ((1u8 << rem) - 1)).count_ones() as u64;
    }
    Some(count)
}

/// Whether a successor bitmap's popcount agrees with its recorded
/// `deleted_count` (whole mode: every row below `snapshot_end`).
fn delete_successor_ok(bitmap: &[u8], snapshot_end: u64, deleted_count: u64) -> bool {
    if bitmap.is_empty() {
        deleted_count == snapshot_end
    } else {
        bitmap_deleted_below(bitmap, snapshot_end, snapshot_end) == Some(deleted_count)
    }
}

/// Live tombstone state inside one chain window (between two
/// publishes): the latest successor bitmap for the partition.
/// A seal fence's published `body_rows` is
/// `target_rows - deleted_below(target_rows)` over exactly this
/// state (round 2, #501 probe E) — `target_rows` alone is the
/// fence, not the published row count.
struct PendingDelete {
    snapshot_end: u64,
    bitmap: Vec<u8>,
}

/// Staged chunked-delete bitmap assembly inside one window
/// (pre-sized to the Begin meta's `bitmap_len`; the marker's
/// meta carries the authoritative counts and is re-verified).
struct ChunkedDelete {
    bytes: Vec<u8>,
}

/// Epoch-chain state for [`wal_vacuum_chain_explains`] (#501).
struct VacuumChainState {
    known_epoch: Option<u64>,
    prev_full: Option<crate::partition::LayoutDesc>,
    prev_rows: Option<u64>,
    prev_parted: Option<u32>,
    steps: usize,
    final_ok: bool,
    final_kind: Option<VacuumChainFinal>,
    bad: bool,
    pending_delete: Option<PendingDelete>,
    chunked: HashMap<u64, ChunkedDelete>,
}

impl VacuumChainState {
    fn wildcard(&mut self) {
        // A logged publish whose record carries no absolute epoch
        // (close, alter, repair): the next epoch pin must re-anchor
        // the chain absolutely before anything can be accepted.
        self.known_epoch = None;
        self.prev_full = None;
        self.prev_rows = None;
        self.prev_parted = None;
        self.steps += 1;
        self.final_ok = false;
        self.final_kind = None;
        self.pending_delete = None;
        self.chunked.clear();
    }

    /// A publish landed: tombstones it baked are gone from the
    /// live generation, so the pending-delete window restarts.
    fn note_published(&mut self) {
        self.pending_delete = None;
        self.chunked.clear();
    }

    /// Pin a delete/update overlay record's layout against the
    /// chain state (round 2): when the epoch is anchored, the
    /// overlay must fence exactly the anchored generation, and
    /// its descriptor must agree with the previous publish's pins.
    fn pin_overlay_layout(&mut self, layout: &crate::partition::LayoutDesc) {
        if let Some(k) = self.known_epoch {
            if layout.epoch != k {
                self.bad = true;
                return;
            }
        }
        self.pin_against_prev(layout);
    }

    fn note_delete_successor(
        &mut self,
        layout: &crate::partition::LayoutDesc,
        snapshot_end: u64,
        deleted_count: u64,
        bitmap: Vec<u8>,
    ) {
        self.pin_overlay_layout(layout);
        if self.bad {
            return;
        }
        if !delete_successor_ok(&bitmap, snapshot_end, deleted_count) {
            self.bad = true;
            return;
        }
        self.pending_delete = Some(PendingDelete {
            snapshot_end,
            bitmap,
        });
    }

    fn pin_against_prev(&mut self, source: &crate::partition::LayoutDesc) {
        if self.prev_full.as_ref().is_some_and(|p| p != source) {
            self.bad = true;
            return;
        }
        if self.prev_rows.is_some_and(|r| r != source.body_rows) {
            self.bad = true;
            return;
        }
        if self.prev_parted.is_some_and(|p| p != source.parted_crc) {
            self.bad = true;
        }
    }

    fn step(
        &mut self,
        kind: &RecordKind,
        seq: u64,
        table: &str,
        date: Date,
        live: &crate::partition::LayoutDesc,
    ) {
        if self.bad {
            return;
        }
        match kind {
            RecordKind::SealPartition {
                table: t,
                date: d,
                target_rows,
                expected_epoch,
            } if t == table && *d == date => {
                let Some(e) = expected_epoch else {
                    self.wildcard();
                    return;
                };
                if let Some(k) = self.known_epoch {
                    if *e != k.saturating_add(1) {
                        self.bad = true;
                        return;
                    }
                }
                // Round 2 (probe E): `target_rows` is the seal
                // build's fence, not the published row count. The
                // build vacuums tombstones at/below the fence, so
                // the published body is
                // `target - deleted_below(target)` over the live
                // successor bitmap in this window. Derive it from
                // the WAL delete records (their layout pins were
                // verified when they landed in `pending_delete`);
                // never a bare `target >= body` guess.
                let derived_body = match target_rows {
                    Some(target) => {
                        let below = match &self.pending_delete {
                            None => Some(0),
                            Some(pd) => bitmap_deleted_below(&pd.bitmap, pd.snapshot_end, *target),
                        };
                        match below {
                            Some(b) => target.checked_sub(b),
                            None => {
                                self.bad = true;
                                return;
                            }
                        }
                    }
                    None => None,
                };
                self.known_epoch = Some(*e);
                self.steps += 1;
                self.prev_full = None;
                self.prev_rows = derived_body;
                self.prev_parted = None;
                self.final_ok = derived_body == Some(live.body_rows);
                self.final_kind = Some(VacuumChainFinal::Seal);
                self.note_published();
            }
            RecordKind::CompressPartition {
                table: t,
                date: d,
                source_desc,
                expected_desc,
                plan_id,
                ..
            } if t == table && *d == date => {
                if expected_desc.epoch != source_desc.epoch.saturating_add(1) {
                    self.bad = true;
                    return;
                }
                if let Some(k) = self.known_epoch {
                    if source_desc.epoch != k {
                        self.bad = true;
                        return;
                    }
                }
                self.pin_against_prev(source_desc);
                if self.bad {
                    return;
                }
                self.known_epoch = Some(expected_desc.epoch);
                self.steps += 1;
                self.prev_full = Some(*expected_desc);
                self.prev_rows = Some(expected_desc.body_rows);
                self.prev_parted = Some(expected_desc.parted_crc);
                self.final_ok = expected_desc == live && *plan_id == expected_desc.codec_crc;
                self.final_kind = Some(VacuumChainFinal::Compress(seq));
                self.note_published();
            }
            RecordKind::VacuumPartition {
                table: t,
                date: d,
                source_desc,
                post_body_rows,
                post_parted_crc,
                ..
            } if t == table && *d == date => {
                if let Some(k) = self.known_epoch {
                    if source_desc.epoch != k {
                        self.bad = true;
                        return;
                    }
                }
                self.pin_against_prev(source_desc);
                if self.bad {
                    return;
                }
                self.known_epoch = Some(source_desc.epoch.saturating_add(1));
                self.steps += 1;
                self.prev_full = None;
                if *post_body_rows == 0 && *post_parted_crc == 0 {
                    self.prev_rows = None;
                    self.prev_parted = None;
                    self.final_ok = true;
                } else {
                    self.prev_rows = Some(*post_body_rows);
                    self.prev_parted = Some(*post_parted_crc);
                    self.final_ok =
                        *post_body_rows == live.body_rows && *post_parted_crc == live.parted_crc;
                }
                self.final_kind = Some(VacuumChainFinal::Vacuum);
                self.note_published();
            }
            RecordKind::ClosePartition { table: t, date: d } if t == table && *d == date => {
                self.wildcard();
            }
            RecordKind::AlterTable { table: t, .. } if t == table => {
                self.wildcard();
            }
            RecordKind::RepairPartitions { table: t, .. } if t == table => {
                self.wildcard();
            }
            // Round 2: overlay records inside a window. Deletes
            // update the pending successor bitmap the next seal's
            // derived body_rows is computed from; every delete /
            // update layout is pinned against the anchored epoch
            // and the previous publish (fail closed on mismatch).
            RecordKind::DeleteCommit {
                table: t,
                partitions,
                ..
            } if t == table => {
                for part in partitions {
                    if part.date == date {
                        let (layout, snapshot_end, deleted_count, bitmap) = (
                            part.layout,
                            part.snapshot_end,
                            part.deleted_count,
                            part.bitmap.clone(),
                        );
                        self.note_delete_successor(&layout, snapshot_end, deleted_count, bitmap);
                        if self.bad {
                            return;
                        }
                    }
                }
            }
            RecordKind::TxDmlCommit(commit) => {
                for tc in &commit.tables {
                    if tc.table != table {
                        continue;
                    }
                    for del in &tc.deletes {
                        if del.date == date {
                            self.note_delete_successor(
                                &del.layout,
                                del.snapshot_end,
                                del.deleted_count,
                                del.bitmap.clone(),
                            );
                            if self.bad {
                                return;
                            }
                        }
                    }
                    for upd in &tc.updates {
                        if upd.date == date {
                            self.pin_overlay_layout(&upd.layout);
                            if self.bad {
                                return;
                            }
                        }
                    }
                }
            }
            RecordKind::UpdateCommit {
                table: t,
                partitions,
                ..
            } if t == table => {
                for part in partitions {
                    if part.date == date {
                        self.pin_overlay_layout(&part.layout);
                        if self.bad {
                            return;
                        }
                    }
                }
            }
            RecordKind::DeleteBegin {
                txid,
                table: t,
                partitions,
                ..
            } if t == table => {
                for meta in partitions {
                    if meta.date == date {
                        self.pin_overlay_layout(&meta.layout);
                        if self.bad {
                            return;
                        }
                        self.chunked.insert(
                            *txid,
                            ChunkedDelete {
                                bytes: vec![0u8; meta.bitmap_len as usize],
                            },
                        );
                    }
                }
            }
            RecordKind::DeleteChunk {
                txid,
                date: d,
                offset,
                bytes,
            } if *d == date => {
                if let Some(staged) = self.chunked.get_mut(txid) {
                    let start = *offset as usize;
                    let end = start.saturating_add(bytes.len());
                    if end > staged.bytes.len() {
                        self.bad = true;
                        return;
                    }
                    staged.bytes[start..end].copy_from_slice(bytes);
                }
            }
            RecordKind::DeleteCommitMarker {
                txid,
                table: t,
                partitions,
                ..
            } if t == table => {
                for meta in partitions {
                    if meta.date == date {
                        if meta.bitmap_len == 0 {
                            self.note_delete_successor(
                                &meta.layout,
                                meta.snapshot_end,
                                meta.deleted_count,
                                Vec::new(),
                            );
                        } else {
                            let layout = meta.layout;
                            let staged = self.chunked.remove(txid);
                            match staged {
                                Some(staged) if staged.bytes.len() as u64 == meta.bitmap_len => {
                                    self.note_delete_successor(
                                        &layout,
                                        meta.snapshot_end,
                                        meta.deleted_count,
                                        staged.bytes,
                                    );
                                }
                                _ => {
                                    self.bad = true;
                                    return;
                                }
                            }
                        }
                        if self.bad {
                            return;
                        }
                    }
                }
            }
            RecordKind::DeleteAbort { txid } => {
                self.chunked.remove(txid);
            }
            RecordKind::Batch { entries } => {
                for entry in entries {
                    self.step(entry, seq, table, date, live);
                    if self.bad {
                        return;
                    }
                }
            }
            _ => {}
        }
    }
}

/// Whether the retained WAL after `record_seq` explains `live` as
/// the descendant publish chain of the VacuumPartition at
/// `record_seq` (#501): starting from that vacuum's own publish
/// (`source_desc.epoch + 1`, post rows/parted where carried), every
/// later layout publish for (`table`, `date`) must step the epoch
/// by exactly one and agree with the descriptor pins the previous
/// step left (full descriptor after a compress, rows/parted after
/// a seal/vacuum where known). A logged close/alter/repair carries
/// no absolute epoch, so it resets the chain to unanchored: a
/// later record's absolute epoch pin must re-anchor it. Acceptance
/// (`Some`) additionally requires the final step to pin `live`
/// itself (compress expected descriptor, vacuum post-state, or —
/// round 2 — a seal's derived published body rows:
/// `target_rows - deleted_below(target_rows)` over the latest
/// layout-pinned successor bitmap in the window, never the raw
/// fence). Delete/update overlay layouts in a window are pinned
/// against the anchored epoch and previous publish; any mismatch
/// poisons the chain. Any gap, unexplained step, or missing final
/// pin is `None` — the caller keeps the refusal (fail closed).
/// Purged/missing records explain nothing. Scan semantics mirror
/// [`wal_layout_explains`].
///
/// `#[inline(never)]` (round 2, speed): this runs only on the
/// superseded-vacuum replay arm; inlining it into the apply path
/// bloats that function and shifts hot boot-path code layout
/// (measured +12.3% restart on a bench host for the round-1 binary).
#[inline(never)]
pub(super) fn wal_vacuum_chain_explains(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    source_desc: &crate::partition::LayoutDesc,
    post_body_rows: u64,
    post_parted_crc: u32,
    live: &crate::partition::LayoutDesc,
    record_seq: u64,
) -> Option<VacuumChainFinal> {
    let (init_rows, init_parted) = if post_body_rows == 0 && post_parted_crc == 0 {
        (None, None)
    } else {
        (Some(post_body_rows), Some(post_parted_crc))
    };
    let mut st = VacuumChainState {
        known_epoch: Some(source_desc.epoch.saturating_add(1)),
        prev_full: None,
        prev_rows: init_rows,
        prev_parted: init_parted,
        steps: 0,
        final_ok: false,
        final_kind: None,
        bad: false,
        pending_delete: None,
        chunked: HashMap::new(),
    };
    let last = wal.last_seq();
    if last <= record_seq {
        return None;
    }
    let mut lo = (record_seq + 1).max(wal.first_seq());
    while lo <= last {
        let hi = (lo + OVERLAY_SCAN_CHUNK - 1).min(last);
        match wal.read_range_raw(lo, hi) {
            Ok(frames) => {
                let covered = lo + frames.len() as u64;
                for (idx, frame) in frames.iter().enumerate() {
                    if let Ok(Some(rec)) = crate::repl::log::decode_frame_bytes(frame) {
                        st.step(&rec.kind, lo + idx as u64, table, date, live);
                        if st.bad {
                            return None;
                        }
                    }
                }
                if covered <= hi {
                    for seq in covered..=hi {
                        if let Ok(Some(rec)) = wal.read_at(seq) {
                            st.step(&rec.kind, seq, table, date, live);
                            if st.bad {
                                return None;
                            }
                        }
                    }
                }
            }
            Err(_) => {
                for seq in lo..=hi {
                    if let Ok(Some(rec)) = wal.read_at(seq) {
                        st.step(&rec.kind, seq, table, date, live);
                        if st.bad {
                            return None;
                        }
                    }
                }
            }
        }
        lo = hi + 1;
    }
    if st.steps >= 1 && st.known_epoch == Some(live.epoch) && st.final_ok {
        st.final_kind
    } else {
        None
    }
}

/// Content check for a vacuum-supersession skip (#501): the live
/// generation itself must prove `live` — partition checksums
/// verify, the derived descriptor matches `live` on rows/parted in
/// every shape, and (raw final publish) on body/codec CRCs, or
/// (compress final) the computed codec CRC matches and the
/// recorded seal body CRC recomputes from live bytes + WAL
/// ([`wal_seal_body_pin`], the same pin the compress supersession
/// arm uses). Fail closed on any unreadable shape.
#[inline(never)]
pub(super) fn vacuum_chain_content_ok(
    handle: &TableHandle,
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    live: &crate::partition::LayoutDesc,
    chain: &VacuumChainFinal,
) -> bool {
    let Some((part_root, schema)) = handle.vacuum_root_schema(date) else {
        return false;
    };
    let storage = crate::partition::resolve_storage_dir(&part_root);
    if crate::partition::verify_partition_checksums(&storage, &schema).is_err() {
        return false;
    }
    let Ok(derived) = crate::partition::derive_layout_desc(&part_root) else {
        return false;
    };
    if derived.body_rows != live.body_rows || derived.parted_crc != live.parted_crc {
        return false;
    }
    match chain {
        VacuumChainFinal::Seal | VacuumChainFinal::Vacuum => {
            derived.body_crc == live.body_crc && derived.codec_crc == live.codec_crc
        }
        VacuumChainFinal::Compress(seq) => {
            let Ok(Some(plan)) = crate::partition::CompressionPlan::load(&storage, &schema) else {
                return false;
            };
            if !matches!(
                plan.computed_codec_crc(&storage, &schema),
                Ok(c) if c == live.codec_crc
            ) {
                return false;
            }
            wal_seal_body_pin(
                wal,
                table,
                date,
                &part_root,
                &storage,
                &schema,
                live,
                *seq,
                true,
                handle.engine_root().as_deref(),
            ) == Some(true)
        }
    }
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
    // Tier-aware dictionary (#501 round 3): on a warm/cold
    // partition, `part_root`'s grandparent is the tier root, not
    // the engine root holding `sym`.
    let dict =
        crate::partition::dictionary_strings_tiered(part_root, handle.engine_root().as_deref());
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
/// patched value is provably already in the live body. On a
/// degenerate 0/0 layout there is one more condition (#485): no
/// later WAL vacuum for this partition removed a tombstone at
/// or below a patched position (`deleted_min_pos` vs the
/// patches' maximum position), because that shifts physical
/// positions and the 0/0 descriptor cannot bind a recorded
/// position to the same row — the content check would then
/// accept value coincidence at a different survivor. A vacuum
/// whose lowest tombstone sits strictly above every patched
/// position moves none of them and does not fence.
pub(super) fn update_commit_superseded_by_publish(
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
    // #485: on a degenerate 0/0 layout the rows/parted equality
    // above is vacuous (0 == 0), so a later tombstone-removing
    // vacuum could have shifted recorded positions; the fused
    // scan proves explainer and position binding in one tail
    // pass. Non-degenerate layouts keep the explainer-only scan.
    if part.layout.body_rows == 0 && part.layout.parted_crc == 0 {
        let max_patch_pos = part
            .patches
            .iter()
            .flat_map(|p| p.positions.iter().map(|&pos| u64::from(pos)))
            .max();
        if !super::update_proof::wal_update_superseded_unshifted(
            wal.as_ref(),
            table,
            part.date,
            &part.layout,
            live,
            max_patch_pos,
            record_seq,
        ) {
            return false;
        }
    } else if !wal_update_superseded(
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
    pub(super) schema: Vec<crate::types::ColumnDef>,
    cols: Vec<Vec<u8>>,
}

/// State for the whole-WAL scan behind [`wal_seal_body_pin`].
struct SealBodyScan {
    pub(super) table: String,
    pub(super) date: Date,
    cur_schema: Vec<crate::types::ColumnDef>,
    history: Vec<(u64, Vec<crate::types::ColumnDef>)>,
    seals: Vec<(u64, u64)>,
    tx_tables: HashMap<u64, String>,
    dict: Vec<String>,
    dict_index: HashMap<String, u32>,
    ts_id: u32,
    sym_id: u32,
    pub(super) keys: HashSet<BodyRowKey>,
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
    pub(super) fn rows(&mut self, columns: &[ColumnData], schema_at: &[crate::types::ColumnDef]) {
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

    pub(super) fn process(&mut self, kind: &RecordKind, seq: u64) {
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
pub(super) fn wal_seal_body_pin(
    wal: &crate::repl::log::Wal,
    table: &str,
    date: Date,
    part_root: &std::path::Path,
    storage: &std::path::Path,
    schema: &[crate::types::ColumnDef],
    live: &crate::partition::LayoutDesc,
    explaining_seq: u64,
    compressed: bool,
    engine_root: Option<&std::path::Path>,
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
    // Tier-aware dictionary (#501 round 3): the dictionary lives
    // at the engine (hot) root; a warm/cold partition root would
    // resolve to a nonexistent `<tier>/sym` and every non-null
    // symbol id would miss.
    let dict = crate::partition::dictionary_strings_tiered(part_root, engine_root);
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
        let bytes = std::fs::read(decoded.join(crate::types::column_file_name(name))).ok()?;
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
                        std::fs::copy(
                            decoded.join(crate::types::column_file_name(&fin.name)),
                            hybrid.join(crate::types::column_file_name(&def.name)),
                        )
                        .ok()?;
                        let blob = crate::types::var_blob_file_name(
                            &crate::types::column_file_name(&fin.name),
                        );
                        let blob_dst = crate::types::var_blob_file_name(
                            &crate::types::column_file_name(&def.name),
                        );
                        let src_blob = decoded.join(&blob);
                        if src_blob.exists() {
                            std::fs::copy(&src_blob, hybrid.join(&blob_dst)).ok()?;
                        }
                    } else {
                        std::fs::copy(
                            decoded.join(crate::types::column_file_name(&fin.name)),
                            hybrid.join(crate::types::column_file_name(&def.name)),
                        )
                        .ok()?;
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
                    std::fs::write(hybrid.join(crate::types::column_file_name(&def.name)), buf)
                        .ok()?;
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

/// Every chunked-DELETE commit marker txid in `kind` (including Batch
/// entries). Their staging anchors are finalized only after the record's
/// checkpoint has persisted the post-marker synced/seal floors.
pub(super) fn collect_delete_marker_txids(kind: &RecordKind, out: &mut Vec<u64>) {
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

pub(super) fn removes_a_table_name(kind: &RecordKind) -> bool {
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
pub(super) struct CheckpointInFlightGuard(pub(super) Arc<crate::repl::ReplState>);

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
        // #495: parallel file syncs (see
        // `crate::partition::sync_files_parallel`); the directory
        // loop below stays deepest-first sequential so a persisted
        // dentry never precedes the synced file it names.
        let synced = crate::partition::sync_files_parallel(&files)?;
        crate::note_checkpoint_fsync_at(synced, 1);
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
pub(super) fn append_columns_same_shape(a: &[ColumnData], b: &[ColumnData]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| std::mem::discriminant(x) == std::mem::discriminant(y))
}

/// Concatenate same-shape `Append` column sets (see
/// [`append_columns_same_shape`]) column-by-column into one column
/// set, rows in entry order. `None` if any shape differs (the
/// caller then falls back to per-entry apply).
pub(super) fn concat_append_columns(runs: &[&[ColumnData]]) -> Option<Vec<ColumnData>> {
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
pub(super) enum CellKey {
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
pub(super) fn ts_lower_bound(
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
pub(super) fn record_row_keys(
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

pub(super) fn mem_cell_key(col: &MemColumn, row: usize) -> Result<CellKey> {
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

pub(super) fn slice_cell_key(slice: &ColumnSlice<'_>, row: usize) -> Result<CellKey> {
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
mod apply_barrier_target_tests {
    use super::*;
    use crate::partition::LayoutDesc;
    use crate::repl::record::{
        DeletePartitionMeta, TxDmlCommit, TxDmlInsertPartition, TxDmlTableCommit,
        TxPartitionCommit, TxPlacement,
    };

    fn day() -> Date {
        Date::parse("2026.12.11").expect("date")
    }

    fn collect(kind: &RecordKind) -> (bool, Vec<(String, Date)>) {
        let mut out = Vec::new();
        let ok = collect_apply_barrier_targets(kind, &mut out);
        (ok, out)
    }

    /// #404 F3: chunked-delete staging records move no positions and
    /// read no layout, so the barrier waits for nothing.
    #[test]
    fn delete_staging_records_wait_for_nothing() {
        for kind in [
            RecordKind::DeleteBegin {
                txid: 7,
                table: "t".into(),
                schema_version: 1,
                now_ns: 0,
                partitions: vec![],
            },
            RecordKind::DeleteChunk {
                txid: 7,
                date: day(),
                offset: 0,
                bytes: vec![1, 2, 3],
            },
            RecordKind::DeleteAbort { txid: 7 },
        ] {
            let (ok, out) = collect(&kind);
            assert!(ok, "{kind:?} must stay targeted");
            assert!(out.is_empty(), "{kind:?} must name no partition");
        }
    }

    /// #404 F3: positional commits and layout records name exactly
    /// the partitions whose settled layout they fence against.
    #[test]
    fn named_records_collect_their_partitions() {
        let d = day();
        let meta = DeletePartitionMeta {
            date: d,
            layout: LayoutDesc::default(),
            snapshot_end: 0,
            deleted_count: 0,
            bitmap_len: 0,
        };
        for (kind, want) in [
            (
                RecordKind::DeleteCommitMarker {
                    txid: 1,
                    table: "t".into(),
                    schema_version: 1,
                    now_ns: 0,
                    partitions: vec![meta],
                },
                vec![("t".to_string(), d)],
            ),
            (
                RecordKind::SealPartition {
                    table: "t".into(),
                    date: d,
                    target_rows: None,
                    expected_epoch: None,
                },
                vec![("t".to_string(), d)],
            ),
            (
                RecordKind::VacuumPartition {
                    table: "t".into(),
                    date: d,
                    source_desc: LayoutDesc::default(),
                    deleted_txid: None,
                    deleted_count: 0,
                    updated_txid: None,
                    deleted_crc32c: 0,
                    updated_crc32c: 0,
                    post_body_rows: 0,
                    post_parted_crc: 0,
                    deleted_min_pos: None,
                },
                vec![("t".to_string(), d)],
            ),
            (
                RecordKind::TxCommit {
                    txid: 1,
                    table: "t".into(),
                    schema_version: 1,
                    partitions: vec![TxPartitionCommit {
                        date: d,
                        placement: TxPlacement::InPlace,
                        start_row: 0,
                        row_count: 0,
                    }],
                },
                vec![("t".to_string(), d)],
            ),
            (
                RecordKind::TxDmlCommit(TxDmlCommit {
                    txid: 1,
                    now_ns: 0,
                    tables: vec![TxDmlTableCommit {
                        table: "t".into(),
                        schema_version: 1,
                        deletes: vec![],
                        updates: vec![],
                        inserts: vec![TxDmlInsertPartition {
                            date: d,
                            start_row: 0,
                            columns: vec![],
                        }],
                    }],
                }),
                vec![("t".to_string(), d)],
            ),
        ] {
            let (ok, out) = collect(&kind);
            assert!(ok, "{kind:?} must stay targeted");
            assert_eq!(out, want, "{kind:?}");
        }
    }

    /// #404 F3: DDL (and anything not enumerated) falls back to the
    /// root-wide settle; a Batch unions its entries' targets and one
    /// root-wide entry makes the whole batch root-wide.
    #[test]
    fn unlisted_kinds_and_batches_fall_back_to_all() {
        let d = day();
        let ddl = RecordKind::CreateTable {
            name: "x".into(),
            schema: vec![],
            cluster_by: None,
            primary_key: vec![],
        };
        let (ok, out) = collect(&ddl);
        assert!(!ok && out.is_empty(), "DDL must wait root-wide");

        let seal_b = RecordKind::SealPartition {
            table: "b".into(),
            date: d,
            target_rows: None,
            expected_epoch: None,
        };
        let staging = RecordKind::DeleteChunk {
            txid: 9,
            date: d,
            offset: 0,
            bytes: vec![0],
        };
        let (ok, out) = collect(&RecordKind::Batch {
            entries: vec![staging, seal_b.clone()],
        });
        assert!(ok, "staging + seal batch must stay targeted");
        assert_eq!(out, vec![("b".to_string(), d)]);

        let (ok, _) = collect(&RecordKind::Batch {
            entries: vec![seal_b, ddl],
        });
        assert!(!ok, "one root-wide entry must make the batch root-wide");
    }
}

#[cfg(test)]
mod wal_pin_dotted_tests_571 {
    use super::*;
    use crate::repl::log::{Wal, WalConfig};
    use crate::types::{ColumnDef, ColumnType};

    /// #571: the WAL seal body pin must read the *encoded* live files.
    /// With a seal record in the WAL and a deliberately wrong recorded
    /// body CRC, a working pin computes the body CRC and returns
    /// `Some(false)`; reading raw logical names fails the first copy
    /// and returns `None` (fail-closed) for dotted columns only.
    fn pin_case(ts: &str, sym: &str) -> Option<bool> {
        let wal_dir = tempfile::tempdir().unwrap().path().join("wal");
        let wal = Wal::open(&wal_dir, WalConfig::default()).unwrap();
        let schema = vec![
            ColumnDef::with_id(ts, ColumnType::Timestamp, 1).unwrap(),
            ColumnDef::with_id(sym, ColumnType::Symbol, 2).unwrap(),
        ];
        let date = Date::new(2026, 12, 11).unwrap();
        wal.append(
            RecordKind::CreateTable {
                name: "t".to_string(),
                schema: schema.clone(),
                cluster_by: Some(sym.to_string()),
                primary_key: Vec::new(),
            },
            1,
        )
        .unwrap();
        wal.append(
            RecordKind::SealPartition {
                table: "t".to_string(),
                date,
                target_rows: Some(1),
                expected_epoch: Some(0),
            },
            1,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = dir.path().join("gen-000001");
        std::fs::create_dir_all(&storage).unwrap();
        std::fs::write(
            storage.join(crate::types::column_file_name(ts).as_str()),
            1_700_000_000_000_000_000i64.to_le_bytes(),
        )
        .unwrap();
        std::fs::write(
            storage.join(crate::types::column_file_name(sym).as_str()),
            0u32.to_le_bytes(),
        )
        .unwrap();
        let live = crate::partition::LayoutDesc {
            body_rows: 1,
            epoch: 1,
            body_crc: 0xDEAD_BEEF,
            ..Default::default()
        };
        let mut dict_index: HashMap<String, u32> = HashMap::new();
        dict_index.insert("S0".to_string(), 0);
        wal_seal_body_pin_inner(
            &wal,
            "t",
            date,
            &storage,
            &schema,
            &live,
            100,
            &storage,
            ts,
            sym,
            1,
            2,
            vec!["S0".to_string()],
            dict_index,
        )
    }

    #[test]
    fn wal_seal_body_pin_dotted_columns_571() {
        assert_eq!(
            pin_case("ts", "sym"),
            Some(false),
            "control: pin computes the CRC and mismatches the recorded one"
        );
        assert_eq!(
            pin_case("ts.a", "sym.b"),
            Some(false),
            "dotted: pin must read encoded live files, not fail closed on raw names"
        );
    }
}
