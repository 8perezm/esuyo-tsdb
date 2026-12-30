//! Background seal builder (day-rollover fix).
//!
//! The expensive part of sealing a day — the streaming `(sym, ts)`
//! permutation, the column rewrite and the fsyncs — runs here on a single
//! background worker with **no lock that INSERT / COPY / SELECT need**.
//! The rollover statement only captures a cheap fence (generation name,
//! row count, layout descriptor, tombstone state, schema version) and
//! enqueues a job; it returns immediately. The worker builds a fresh
//! generation under `.seal-tmp-*`, then flips `CURRENT` under a short
//! commit guard (the *publish*).
//!
//! Correctness rules:
//! * Late rows for the sealed day are detected at publish time from the
//!   fenced row count. Extra plain appends are merged as a post-seal
//!   tail (`body_rows` still bounds the clustered body) — including
//!   when the fence carries tombstones: the body already filters
//!   them, tail rows carry no tombstone bits, and rebuilding over
//!   fence+tail instead would make the bytes timing-dependent. Any
//!   other change (new tombstones, another seal, ALTER, truncate)
//!   invalidates the fence and the generation is rebuilt from
//!   scratch. Rows are never dropped.
//! * `start_row`s are canonical WAL coordinates (post-seal physical
//!   counts at their log position). A publish that VACUUMS tombstones
//!   shrinks the count, so same-partition appends wait it out on both
//!   sides: leaders before reserving, every applier before applying.
//!   A non-vacuum publish only permutes the body (count unchanged),
//!   so appends never wait for the build — the rollover goal.
//! * A failed build (e.g. ENOSPC) leaves the day unsealed and is retried
//!   with backoff; the temp directory is discarded so recovery can clean
//!   up after a crash at any point.
//! * Replication never seals by local decision: a `SealPartition` record
//!   from the log schedules the same deterministic build on every node.
//!   Applying the record is short; followers do not stall in apply.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::partition::{DeletedState, LayoutDesc, UpdatedState};
use crate::table::Table;
use crate::types::{ColumnDef, Date};

/// Identity of the storage state a build was computed against. Equality of
/// every field except `rows` means the built body is still valid; a larger
/// `rows` with everything else equal means late plain appends (merged as
/// tail); anything else means "rebuild".
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fence {
    generation: String,
    rows: usize,
    layout: LayoutDesc,
    deleted: Option<Arc<DeletedState>>,
    updated: Option<Arc<UpdatedState>>,
    schema_version: u64,
    /// Log-fenced body size from the `SealPartition` record (replicated
    /// jobs only): the build targets exactly this many physical rows
    /// even when the live files already hold later tail rows (restart
    /// replay past an uncheckpointed publish). `rows` is clamped to
    /// it at schedule/refresh time. `None` on standalone/legacy jobs.
    target_rows: Option<usize>,
    /// Layout epoch this record's publish must produce (replicated
    /// jobs only). A publish already at/after it is a no-op, never a
    /// second publish past it.
    expected_epoch: Option<u64>,
}

/// Where the publish should take its short guard and refresh catalog
/// bookkeeping. `Handle` is the replicated SQL path; `Table` is the
/// standalone storage path (and direct `Table::append` callers).
enum Target {
    Table(Table),
    Handle(Arc<crate::sql::catalog::TableHandle>, Table),
}

struct Job {
    target: Target,
    root: PathBuf,
    date: Date,
    schema: Vec<ColumnDef>,
    cluster_col: String,
    fence: Fence,
    attempts: u32,
    /// Per-date layout guard held for the whole job (detached from the
    /// scheduling thread): keeps a MOVE of `date` from taking its copy
    /// snapshot / switching the tier while the seal builds/publishes.
    _layout: Option<crate::tiering::TierLayoutGuard>,
    /// Explicit SEAL propagates build/publish errors to the caller and
    /// does not retry (the caller may inspect/retry itself); auto-seal
    /// always retries because it is best-effort.
    fail_fast: bool,
    /// Per-job completion signal. `mark_done` must signal THIS job, not
    /// the slot's latest signal: with several jobs queued for one key a
    /// waiter on the newest signal may otherwise be released by an
    /// earlier job, run a layout-sensitive op, and leave a stale job to
    /// fail against the changed state.
    done: DoneSignal,
    /// Log seq of the `SealPartition` record that scheduled this job
    /// (0 = standalone/explicit). While the job is unsettled the seq
    /// stays registered as pending in the engine's replication
    /// state, clamping the seal watermark below it.
    record_seq: u64,
    /// #492: this job already released its share of the record's
    /// seal-watermark clamp at the pre-checkpoint site in
    /// `process_job`; the worker settle must not release again
    /// (the clamp is counted per job, one release per job).
    clamp_released: bool,
    /// First build/publish failure of this job (#490 ceiling): the
    /// permanent-fault deadline is measured from here across
    /// requeues. `None` until the first failure.
    first_failure: Option<Instant>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BgSealStats {
    pub builds: u64,
    pub publishes: u64,
    pub rebuilds: u64,
    pub retries: u64,
    pub last_build_ms: u64,
    pub last_publish_ms: u64,
    pub max_publish_ms: u64,
}

struct SealDone {
    done: bool,
    error: Option<(std::io::ErrorKind, String)>,
}

fn err_tuple(e: &Error) -> (std::io::ErrorKind, String) {
    match e {
        Error::Io(io) => (io.kind(), io.to_string()),
        other => (std::io::ErrorKind::Other, format!("{other}")),
    }
}

type DoneSignal = Arc<(Mutex<SealDone>, Condvar)>;

struct Slot {
    generation: u64,
    /// Engine data root this partition belongs to (hot root). Used by
    /// `wait_all`/`wait_all_settled` to find partitions that were moved
    /// to another tier after scheduling (M11).
    engine_root: PathBuf,
    done: DoneSignal,
    /// Tombstones this partition's pending seal will vacuum out
    /// (physical rows it will remove). Reserve/apply paths wait out
    /// a pending seal only when this is non-zero: with no tombstones
    /// the publish leaves the physical row count unchanged, so
    /// positional appends are valid before and after it.
    vacuum: u64,
    /// A job for this slot is still queued in the channel (not yet
    /// picked up by the worker). Duplicate auto-seal triggers
    /// coalesce into it instead of queueing redundant builds.
    queued: bool,
    /// Highest log seq of a `SealPartition` record already
    /// scheduled for this slot. Re-applying a record at or below
    /// this seq (restart replay with a lagging persisted
    /// `applied_seq`, Raft re-delivery) must not schedule a second
    /// publish: generation numbers and layout epochs are
    /// publish-count-derived, so a duplicate publish would fence
    /// every later DeleteCommit on this node. 0 = none scheduled
    /// via a record (standalone/explicit schedules pass seq 0 and
    /// never dedup here).
    last_record_seq: u64,
}

#[derive(Default)]
struct State {
    slots: HashMap<(PathBuf, Date), Slot>,
    stats: BgSealStats,
    /// Engine roots → replication state, for the post-vacuum-publish
    /// checkpoint (see `checkpoint_after_vacuum`). Weak: engines own
    /// the strong reference; a dropped engine's entry is pruned on
    /// the next lookup.
    repl_states: HashMap<PathBuf, std::sync::Weak<crate::repl::state::ReplState>>,
    /// `<engine root>/<table>` → catalog handle, registered at
    /// handle creation. Standalone Table-target jobs carry no
    /// handle, so their publish resolves the handle here for the
    /// commit guard and the vacuum watermark adjustment (a leaked
    /// stale watermark reads as `visible > physical` corruption).
    handles: HashMap<PathBuf, std::sync::Weak<crate::sql::catalog::TableHandle>>,
}

struct Coordinator {
    tx: Mutex<Option<Sender<Job>>>,
    state: Mutex<State>,
}

static COORD: std::sync::OnceLock<Coordinator> = std::sync::OnceLock::new();

/// Register a catalog handle under `<engine root>/<table>` so a
/// standalone (Table-target) vacuum publish can resolve it for the
/// commit guard + visible-watermark adjustment. No-op for
/// in-memory handles. Called at handle creation; an ALTER/RENAME
/// swap registers the new handle over the retired one's entry
/// (keys differ by table name after a rename).
pub fn register_handle(handle: &Arc<crate::sql::catalog::TableHandle>) {
    let Some(table) = handle.disk_table_clone() else {
        return;
    };
    let key = table.bg_root().join(handle.name());
    coord()
        .state
        .lock()
        .expect("bg-seal state")
        .handles
        .insert(key, Arc::downgrade(handle));
}

/// Resolve the registered handle for a job's partition root
/// (`<tier_root>/<date>/<table>`), if one is live. M11: a tiered
/// partition's parent root is the warm/cold root, not the engine data
/// root the handle was registered under, so fall back to matching the
/// handle's own tier-aware partition path for that date.
pub(crate) fn lookup_handle(part_root: &Path) -> Option<Arc<crate::sql::catalog::TableHandle>> {
    let table_name = part_root.file_name()?;
    let date = part_root
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .and_then(|s| crate::types::Date::parse(s).ok());
    let mut state = coord().state.lock().expect("bg-seal state");
    state.handles.retain(|_, w| w.upgrade().is_some());
    if let Some(engine_root) = part_root.parent().and_then(|p| p.parent()) {
        let key = engine_root.join(table_name);
        if let Some(h) = state.handles.get(&key).and_then(|w| w.upgrade()) {
            return Some(h);
        }
    }
    let date = date?;
    let table_name = table_name.to_str()?;
    for w in state.handles.values() {
        let Some(h) = w.upgrade() else { continue };
        if h.name() != table_name {
            continue;
        }
        if let Some(table) = h.disk_table_clone() {
            if matches!(table.partition_path_bg(date), Ok(p) if p == part_root) {
                return Some(h);
            }
        }
    }
    None
}

/// Register an engine's replication state under its data root so
/// the worker can checkpoint `applied_seq` after a vacuum publish
/// (see `checkpoint_after_vacuum`). Called at engine open, before
/// WAL replay can schedule seal jobs.
pub fn register_repl_state(root: PathBuf, state: &Arc<crate::repl::state::ReplState>) {
    // A new engine instance replays the records itself.
    crate::bg_latch::forget(&root);
    coord()
        .state
        .lock()
        .expect("bg-seal state")
        .repl_states
        .insert(root, Arc::downgrade(state));
}

/// Persist `applied_seq` after a publish that vacuumed tombstones.
///
/// The integration apply path checkpoints at `SealPartition` apply
/// time (its synchronous seal had already flipped by then), which
/// is what stops a restart from replaying pre-seal appends into
/// the compacted tree. A background publish lands later, so the
/// checkpoint moves here: after the flip is durable, fsync the
/// filesystem and mark the currently applied seq synced, BEFORE
/// the job's done-signal wakes any barrier waiter (so no later
/// record can apply past a vacuum publish whose checkpoint is
/// not yet durable). Standalone engines have no registered
/// state and skip this.
pub(crate) fn checkpoint_after_vacuum(part_root: &Path) {
    if let Some((_engine_root, repl)) = repl_state_for_part_root(part_root) {
        // Sample the applied sequence BEFORE the sync: this runs on the
        // background worker without the repl write lock, so appends to
        // other partitions keep applying while the sync runs and are not
        // certified by it. And certify nothing if the sync failed.
        let upto = repl.applied_seq_now();
        // #392 S5 + #439/#449: verify-before-certify, scoped to
        // what this checkpoint (re)certifies. The publish already
        // (re)certified its focus partition (new generation +
        // sidecar); before the synced floor advances over it, the
        // focus partition's recorded prefixes are CRC-verified —
        // in its hot or tier root alike, with no stamp trust (the
        // pre-#449 bug stamped the focus as verified without
        // verifying it, re-opening #439 for exactly this
        // partition). Every other partition is not reread and
        // keeps its previous certification: this call publishes no
        // new per-partition record for them, and the floor advance
        // adds none. A mismatched focus prefix (or a failed sync)
        // certifies nothing this round.
        if !repl.verify_and_mark_synced_to_focus(upto, part_root) {
            crate::log_line!(
                "esuyo: post-vacuum checkpoint verification/sync failed (#439); watermark not advanced"
            )
        }
    }
}

/// Resolve the replication state registered for the engine owning
/// `part_root` (longest matching root wins). A tiered partition's
/// root lives under its TIER root (e.g. the warm tree, a sibling of
/// the engine data root), never under the hot root itself, so the
/// engine root alone does not prefix it: the state's registered
/// sync roots and tier-registry roots count as owning prefixes
/// too (#498 — resolving by the hot root alone silently dropped
/// the seal-watermark clamp for tiered partitions, letting a
/// checkpoint certify `seal_synced_seq` past an unpublished seal
/// publish and losing that publish across a restart).
fn repl_state_for_part_root(
    part_root: &Path,
) -> Option<(PathBuf, Arc<crate::repl::state::ReplState>)> {
    let candidates: Vec<(PathBuf, Arc<crate::repl::state::ReplState>)> = {
        let mut state = coord().state.lock().expect("bg-seal state");
        state.repl_states.retain(|_, w| w.upgrade().is_some());
        state
            .repl_states
            .iter()
            .filter_map(|(root, weak)| weak.upgrade().map(|s| (root.clone(), s)))
            .collect()
    };
    candidates
        .into_iter()
        .filter_map(|(root, s)| {
            let mut best: Option<usize> = if part_root.starts_with(&root) {
                Some(root.as_os_str().len())
            } else {
                None
            };
            let mut consider = |prefix: &Path| {
                if part_root.starts_with(prefix) {
                    let len = prefix.as_os_str().len();
                    if best.is_none_or(|b| len > b) {
                        best = Some(len);
                    }
                }
            };
            for sync_root in s.sync_roots_list() {
                consider(&sync_root);
            }
            if let Some(reg) = s.tier_registry() {
                for (_, tier_root) in reg.tiers() {
                    consider(&tier_root);
                }
            }
            best.map(|len| (len, root, s))
        })
        .max_by_key(|(len, _, _)| *len)
        .map(|(_, root, s)| (root, s))
}

/// Run `f` under the owning engine's snapshot gate (read side),
/// polling so a shutdown `stop` flag can abandon the wait (#248
/// round 2: the drop-trash reaper's sweep must not race a snapshot
/// — snapshots hold `snapshot_gate_write` for their whole walk —
/// and must still stop promptly when its Database drops). Returns
/// `None` when `stop` fired before the gate was acquired. Engines
/// without replication state run `f` directly.
pub(crate) fn with_snapshot_gate_read_cancellable<R>(
    root: &Path,
    stop: &AtomicBool,
    f: impl FnOnce() -> R,
) -> Option<R> {
    let Some((_, repl)) = repl_state_for_part_root(root) else {
        return Some(f());
    };
    loop {
        if stop.load(Ordering::SeqCst) {
            return None;
        }
        if let Some(_gate) = repl.try_snapshot_gate_read() {
            return Some(f());
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Clamp the owning engine's seal watermark below `seq` until the
/// publish that `seq` scheduled settles (see
/// `ReplState::note_seal_pending`). No-op for seq 0 and engines
/// without replication state.
pub(crate) fn note_seal_pending_for(part_root: &Path, seq: u64) {
    if seq == 0 {
        return;
    }
    if let Some((_, repl)) = repl_state_for_part_root(part_root) {
        repl.note_seal_pending(seq);
    }
}

/// Ensure the seal-watermark clamp for `seq` is held without
/// adding a count (#492 latch path: the failed job already
/// registered its share, which must simply never be released).
pub(crate) fn ensure_seal_pending_for(part_root: &Path, seq: u64) {
    if seq == 0 {
        return;
    }
    if let Some((_, repl)) = repl_state_for_part_root(part_root) {
        repl.ensure_seal_pending(seq);
    }
}

/// Release ONE job's share of the seal-watermark clamp for `seq`
/// (#492: the publish landed or settled as a deterministic no-op;
/// the seq frees only when every sibling job of the record has
/// released).
pub(crate) fn note_seal_published_for(part_root: &Path, seq: u64) {
    if seq == 0 || crate::bg_latch::holds_seq(part_root, seq) {
        return;
    }
    if let Some((_, repl)) = repl_state_for_part_root(part_root) {
        repl.note_seal_published(seq);
    }
}

/// Certification ceiling for a publish on `state`: the durable
/// applied seq capped below the lowest pending seal publish — the
/// same candidate every checkpoint round uses.
pub(crate) fn cert_floor(state: &crate::repl::state::ReplState) -> u64 {
    state
        .durable_applied_seq()
        .min(state.pending_seal_cap().unwrap_or(u64::MAX))
}

/// #483/#484 round 4 (advisor design, supersedes round-3 holds):
/// certify once, in the publish worker, just before the flip.
/// The apply thread does no barrier checkpoint for background
/// publishes anymore: the floor this call persists (whole-tree
/// sync + `mark_synced_to(cert_floor)`, the same verify-then-mark
/// entry point the detached throttled checkpoint trusts) is
/// durable BEFORE `CURRENT` can move, on the same thread that
/// flips — no held registry, no certifier thread, no apply error.
/// A failure returns an `(kind, msg)` tuple the caller routes
/// through the ordinary publish-failure accounting (inline retry,
/// requeue, #404 ceiling, latch until restart): a permanent fault
/// latches the partition visibly instead of holding it invisibly.
/// No-op for standalone jobs (`seq == 0`) and engines without
/// replication state. Restart with a stale manifest is safe by
/// the existing floor discipline (manifest proof requires
/// `lsn >= applied_floor`; below it the fold path governs and
/// seal records replay from the seal floor — see `load_replay_scope`).
pub(crate) fn certify_before_publish(
    part_root: &Path,
    seq: u64,
) -> std::result::Result<(), (std::io::ErrorKind, String)> {
    if seq == 0 {
        return Ok(());
    }
    let Some((_, state)) = repl_state_for_part_root(part_root) else {
        return Ok(());
    };
    let cand = cert_floor(&state);
    // Fast path (round-4 speed follow-up): the persisted floors
    // ARE the durability proof — if a prior certification (e.g.
    // the throttled checkpoint) already persisted both floors at
    // or past `cand`, every record at or below `cand` was applied
    // and synced before that persist (`mark_synced_to` caps at
    // the then-applied seq), so re-verifying and re-syncing the
    // whole tree would only re-prove a durable fact. Cross-day
    // insert measured +8.6% when every rollover paid the full
    // verify+sync; the floors-as-proof shortcut keeps the
    // barrier guarantee (floors durable before the flip) at zero
    // marginal cost whenever certification already happened.
    if state.persisted_synced_seq() >= cand && state.persisted_seal_synced_seq() >= cand {
        return Ok(());
    }
    if state.verify_and_mark_synced_to(cand) {
        Ok(())
    } else {
        Err((
            std::io::ErrorKind::Other,
            format!(
                "barrier certification failed before publish for {} (record seq {seq}, \
                 seal-synced floor {}): verify/sync failed",
                part_root.display(),
                state.persisted_seal_synced_seq(),
            ),
        ))
    }
}

fn coord() -> &'static Coordinator {
    COORD.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<Job>();
        let worker_tx = tx.clone();
        let c = Coordinator {
            tx: Mutex::new(Some(tx)),
            state: Mutex::new(State::default()),
        };
        std::thread::Builder::new()
            .name("bg-seal".into())
            .spawn(move || worker(rx, worker_tx))
            .expect("spawn bg-seal worker");
        c
    })
}

// Fault hooks (test/fault-inject only). Points: 1 = before build,
// 2 = after build (inject late rows here), 3 = before publish.
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_POINT: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_REACHED: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static FAIL_BUILDS: AtomicU32 = AtomicU32::new(0);
// Scope the hook to a partition root (mirrors bg_vacuum). The pause
// state is process-global, so without a scope, an unrelated seal job
// from another test in the same test binary can park at the hook and
// satisfy `wait_pause`, letting a test proceed while its own seal is
// not yet parked — or consume the one-shot pause so its own seal
// publishes before the "still unpublished" assertion. Only jobs under
// `PAUSE_ROOT` park; `None` keeps the original global behaviour.
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);
// #488: `#skip` matching jobs pass the checkpoint before the next one
// parks, so a test can deterministically park the LAST of several
// same-partition publishes by arming up front, instead of polling for
// an intermediate on-disk state and racing the next job's build to
// arm in time (the FULL-suite-only miss in
// `pitr_restore_waits_for_replay_seal_publish_before_reporting`).
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_SKIP: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_SEEN: AtomicU32 = AtomicU32::new(0);

/// Arm a one-shot pause at a build checkpoint (1 = before build,
/// 2 = after build, 3 = before publish).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause(point: u32) {
    set_pause_for_root(point, None);
}

/// Arm a pause hook that only affects seal jobs under `root`.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause_for_root(point: u32, root: Option<&std::path::Path>) {
    set_pause_for_root_skipping(point, root, 0);
}

/// Arm a pause hook that lets the first `skip` matching jobs pass the
/// checkpoint and parks the next matching job (#488). Arm this BEFORE
/// the work is scheduled: the park then depends only on job order for
/// the scoped root, never on a poller winning a race against the next
/// job's build.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause_for_root_skipping(point: u32, root: Option<&std::path::Path>, skip: u32) {
    *PAUSE_ROOT.lock().unwrap_or_else(|e| e.into_inner()) = root.map(std::path::Path::to_path_buf);
    PAUSE_RELEASE.store(false, Ordering::SeqCst);
    PAUSE_REACHED.store(0, Ordering::SeqCst);
    PAUSE_SKIP.store(skip, Ordering::SeqCst);
    PAUSE_SEEN.store(0, Ordering::SeqCst);
    PAUSE_POINT.store(point, Ordering::SeqCst);
}

/// Wait until the worker reaches `point` (30 s safety deadline).
#[cfg(any(test, feature = "fault-inject"))]
pub fn wait_pause(point: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if PAUSE_REACHED.load(Ordering::SeqCst) == point {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// Release a paused worker.
#[cfg(any(test, feature = "fault-inject"))]
pub fn release_pause() {
    PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

// #366 test hooks: a "hold stream" that parks every seal job under a
// partition root at publish (point 3) for as long as it is armed, and
// a one-shot park inside `wait_inflight_settled` right after its
// snapshot gather. Together they let a test schedule a held seal
// *after* a wait's snapshot was gathered but *before* the wait
// returns, which is the exact window in which `wait_all_settled`'s
// re-gather loop starves (#348/#366) while the snapshot wait cannot.
#[cfg(any(test, feature = "fault-inject"))]
static HOLD_STREAM: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static HOLD_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);
/// Serializes the #366 tests, which arm the process-global pause /
/// hold / gather hooks above (two hook tests arming different roots
/// would clobber each other's scope). Every test that arms one of
/// those hooks — or waits on this single worker while one could be
/// armed — must hold this lock (#453): a park holds the one worker
/// thread for up to 30 s, so an unserialized park starves unrelated
/// tests past their (shorter) waits.
#[cfg(any(test, feature = "fault-inject"))]
static SERIAL366: std::sync::Mutex<()> = std::sync::Mutex::new(());
#[cfg(any(test, feature = "fault-inject"))]
pub fn serial366_lock() -> std::sync::MutexGuard<'static, ()> {
    SERIAL366.lock().unwrap_or_else(|e| e.into_inner())
}
#[cfg(any(test, feature = "fault-inject"))]
static GATHER_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);
#[cfg(any(test, feature = "fault-inject"))]
static GATHER_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static GATHER_COUNT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static GATHER_RELEASES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Arm (#366 test) the publish hold for seal jobs under `root`.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_hold_stream_for_root(on: bool, root: Option<&std::path::Path>) {
    *HOLD_ROOT.lock().unwrap_or_else(|e| e.into_inner()) = root.map(std::path::Path::to_path_buf);
    HOLD_STREAM.store(on, Ordering::SeqCst);
}

/// Arm (#366 test) the one-shot gather park in `wait_inflight_settled`
/// for waits on `root`.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_gather_park_for_root(root: Option<&std::path::Path>) {
    *GATHER_ROOT.lock().unwrap_or_else(|e| e.into_inner()) = root.map(std::path::Path::to_path_buf);
    GATHER_REACHED.store(false, Ordering::SeqCst);
    GATHER_COUNT.store(0, Ordering::SeqCst);
    GATHER_RELEASES.store(0, Ordering::SeqCst);
}

/// Wait (#366 test) until at least `n` gather parks were reached.
#[cfg(any(test, feature = "fault-inject"))]
pub fn wait_gather_count(n: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if GATHER_COUNT.load(Ordering::SeqCst) >= n {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// Wait (#366 test) until a gather park was reached.
#[cfg(any(test, feature = "fault-inject"))]
pub fn wait_gather_park(timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if GATHER_REACHED.load(Ordering::SeqCst) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// Release (#366 test) the oldest parked gather.
#[cfg(any(test, feature = "fault-inject"))]
pub fn release_gather_park() {
    GATHER_RELEASES.fetch_add(1, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn gather_checkpoint(root: &std::path::Path) {
    let scoped = GATHER_ROOT.lock().unwrap_or_else(|e| e.into_inner());
    let applies = scoped
        .as_ref()
        .is_some_and(|t| t == root || root.starts_with(t) || t.starts_with(root));
    drop(scoped);
    if !applies {
        return;
    }
    let ticket = GATHER_COUNT.fetch_add(1, Ordering::SeqCst);
    GATHER_REACHED.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(30);
    while GATHER_RELEASES.load(Ordering::SeqCst) <= ticket && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn gather_checkpoint(_root: &std::path::Path) {}

/// Inject one ENOSPC-style failure into the next build (retry follows).
#[cfg(any(test, feature = "fault-inject"))]
pub fn fail_next_build() {
    fail_next_builds(1);
}

/// Inject ENOSPC-style failures into the next `n` builds (#404 F4
/// tests: more failures than the inline retry budget, so a
/// record job must requeue instead of parking as failed).
/// `fail_next_builds(0)` clears any armed failures.
#[cfg(any(test, feature = "fault-inject"))]
pub fn fail_next_builds(n: u32) {
    FAIL_BUILDS.store(n, Ordering::SeqCst);
}

/// Consume one armed injected build failure, if any.
#[cfg(any(test, feature = "fault-inject"))]
fn consume_fail_build() -> bool {
    let mut n = FAIL_BUILDS.load(Ordering::SeqCst);
    loop {
        if n == 0 {
            return false;
        }
        match FAIL_BUILDS.compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(actual) => n = actual,
        }
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn consume_fail_build() -> bool {
    false
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause_applies(
    point: u32,
    armed: u32,
    root: &std::path::Path,
    scoped: &Option<std::path::PathBuf>,
) -> bool {
    armed == point && scoped.as_ref().is_none_or(|t| root.starts_with(t))
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause(point: u32, root: &std::path::Path) {
    // #366 hold stream: park at publish while armed for this root.
    if point == 3 && HOLD_STREAM.load(Ordering::SeqCst) {
        let scoped = HOLD_ROOT.lock().unwrap_or_else(|e| e.into_inner());
        let applies = scoped.as_ref().is_none_or(|t| root.starts_with(t));
        drop(scoped);
        if applies {
            PAUSE_REACHED.store(3, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(30);
            while HOLD_STREAM.load(Ordering::SeqCst) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            return;
        }
    }
    // Drop the scope guard before parking: holding it would serialize
    // every other seal job in the process behind this one.
    let applies = {
        let scoped = PAUSE_ROOT.lock().unwrap_or_else(|e| e.into_inner());
        pause_applies(point, PAUSE_POINT.load(Ordering::SeqCst), root, &scoped)
    };
    if !applies {
        return;
    }
    // #488: skipped matching jobs pass through; only the job after
    // the skip count parks. Counting happens here (at the checkpoint
    // itself), so scheduling delays cannot lose the park.
    if PAUSE_SEEN.fetch_add(1, Ordering::SeqCst) < PAUSE_SKIP.load(Ordering::SeqCst) {
        return;
    }
    PAUSE_REACHED.store(point, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !PAUSE_RELEASE.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    // Clear only our own arm (#348 test): a later job's park may
    // already be armed at a different point/scope (the #348
    // snapshot-wait test parks seal B at point 3 while seal A is
    // parked at point 1); clobbering it would lose B's park.
    if PAUSE_POINT.load(Ordering::SeqCst) == point {
        PAUSE_POINT.store(0, Ordering::SeqCst);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn pause(_point: u32, _root: &std::path::Path) {}

/// Compute the fence for a partition from its files (no locks held).
fn fence_of(root: &Path, table: &Table, schema_version: u64) -> Result<Fence> {
    let col = table
        .cluster_by()
        .map(str::to_string)
        .or_else(|| crate::attributes::read_cluster(root))
        .ok_or_else(|| Error::Unsupported("no CLUSTER BY".into()))?;
    let idx = table
        .schema()
        .iter()
        .position(|c| c.name == col)
        .ok_or_else(|| Error::UnknownColumn(col.to_string()))?;
    let width = table.schema()[idx].width();
    let storage = crate::partition::resolve_storage_dir(root);
    // A compressed live generation has no raw cluster file to size:
    // its row count is the manifest count (R1), exactly as
    // `live_partition_rows` reports it. Sizing it 0 would fence the
    // build on an empty body.
    let rows = match crate::partition::CompressionPlan::load(&storage, table.schema())? {
        Some(plan) => plan.rows_usize(),
        None => match std::fs::metadata(storage.join(crate::types::column_file_name(&col))) {
            Ok(m) => (m.len() / width as u64) as usize,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(Error::Io(e)),
        },
    };
    let generation = std::fs::read_to_string(root.join(crate::partition::CURRENT_FILE))
        .unwrap_or_default()
        .trim()
        .to_string();
    let layout = crate::partition::current_layout_desc(root)?;
    let deleted = crate::partition::load_deleted_state(root, rows as u64)?;
    let updated = crate::partition::load_updated_state(root, rows as u64, table.schema())?;
    Ok(Fence {
        generation,
        rows,
        layout,
        deleted,
        updated,
        schema_version,
        target_rows: None,
        expected_epoch: None,
    })
}

/// Clamp a fence's build row count to the record's fenced target
/// (see `Fence::target_rows`): rows past the target that happen to
/// be on disk already (late appends replayed before this seal in a
/// restart, or appended after the seal logged) must stay post-seal
/// tail, exactly as on the leader that fenced the count.
fn apply_target(fence: &mut Fence) {
    if let Some(target) = fence.target_rows {
        fence.rows = fence.rows.min(target);
    }
}

/// Tombstones in `fence` at or below the fenced row count: the number
/// of physical rows a publish of this fence will vacuum away.
fn fence_vacuum(fence: &Fence) -> u64 {
    fence
        .deleted
        .as_ref()
        .map_or(0, |d| d.deleted_below(fence.rows) as u64)
}

fn schedule(
    target: Target,
    engine_root: PathBuf,
    root: PathBuf,
    date: Date,
    schema: Vec<ColumnDef>,
    cluster_col: String,
    fence: Fence,
    fail_fast: bool,
    record_seq: u64,
    layout: Option<crate::tiering::TierLayoutGuard>,
) {
    let c = coord();
    let key = (root.clone(), date);
    let vacuum = fence_vacuum(&fence);
    let mut state = c.state.lock().expect("bg-seal state");
    let slot = state.slots.entry(key).or_insert_with(|| Slot {
        generation: 0,
        engine_root: engine_root.clone(),
        done: Arc::new((
            Mutex::new(SealDone {
                done: false,
                error: None,
            }),
            Condvar::new(),
        )),
        vacuum: 0,
        queued: false,
        last_record_seq: 0,
    });
    slot.generation += 1;
    // Duplicate record delivery/replay: this seq already scheduled
    // its publish (possibly on a previous engine instance in this
    // process — the coordinator is global). Scheduling again would
    // publish twice for one log record and bump the generation /
    // layout epoch past every peer. The slot's existing done
    // signal remains the one waiters observe.
    if !fail_fast && record_seq > 0 && record_seq <= slot.last_record_seq {
        // Duplicate delivery of a record whose job already ran in
        // this process: normally a no-op (its publish is on disk and
        // the epoch fence in `process_job` guards replays). The one
        // exception is a TORN publish — CURRENT flipped but the
        // `.layout` write failed/was interrupted — where no new job
        // will ever run to complete it (and a restart is the only
        // other healer, via a fresh coordinator). Complete the
        // interrupted layout write here instead of publishing a
        // second generation past every peer on some later record.
        let expected = fence.expected_epoch;
        drop(state);
        // #492: a duplicate delivery registers NOTHING and releases
        // NOTHING — the clamp is counted per job, and this delivery
        // scheduled no job. (Releasing here would steal a still-
        // pending sibling's share of the same record seq.) A
        // deferred-then-drained duplicate holds a defer
        // registration, which the drain transfer in
        // `sql::tx::deferred` releases; the original job's share
        // is released by its own worker on settle. All that
        // remains is completing a torn publish, if that is the
        // state on disk.
        if let Some(expected) = expected {
            let _ = heal_torn_publish_at(&root, &cluster_col, &schema, &fence, expected);
        }
        return;
    }
    if record_seq > slot.last_record_seq {
        slot.last_record_seq = record_seq;
    }
    // Coalesce duplicate STANDALONE (`Target::Table`) auto-seal
    // triggers into the still-queued job for this partition: its
    // (older) fence still publishes canonically — late appends merge
    // as tail and tombstone state cannot change under a queued job
    // (DELETE/ALTER wait for the publish) — so a second queued build
    // would only burn minutes of worker time and a full temp
    // generation re-doing the same seal. Waiters keep the queued
    // job's signal (`slot.done` unchanged).
    //
    // Record-driven (`Target::Handle`) jobs NEVER coalesce, and
    // explicit (`fail_fast`) seals never coalesce: generation
    // numbers and layout epochs are publish-count-derived, so the
    // number of publishes per partition must be a deterministic
    // function of the LOG (one publish per `SealPartition` record,
    // on leader and every follower alike). Coalescing queued
    // records would make counts timing-dependent — a follower
    // replaying faster than the leader published would land a
    // different epoch/generation and fence every later DeleteCommit
    // (see `backup_snapshot::snapshot_before_delete_commit_replays_…`).
    if !fail_fast && slot.queued && matches!(target, Target::Table(_)) {
        slot.vacuum = slot.vacuum.max(vacuum);
        return;
    }
    let done = Arc::new((
        Mutex::new(SealDone {
            done: false,
            error: None,
        }),
        Condvar::new(),
    ));
    slot.done = Arc::clone(&done);
    slot.vacuum = vacuum;
    slot.queued = true;
    drop(state);
    let part_root = root.clone();
    let job = Job {
        target,
        root,
        date,
        schema,
        cluster_col,
        fence,
        attempts: 0,
        _layout: layout.map(crate::tiering::TierLayoutGuard::into_detached),
        fail_fast,
        done: Arc::clone(&done),
        record_seq,
        clamp_released: false,
        first_failure: None,
    };
    // Clamp the seal watermark below this record until the worker
    // settles the job: a checkpoint in between (an unrelated
    // vacuum publish, a DELETE commit) must not certify the
    // queued publish as durable.
    note_seal_pending_for(&part_root, record_seq);
    // Bounded resources: a single worker builds at most one generation
    // at a time (one temp dir on disk). Standalone queued jobs
    // coalesce to at most one per `(root, date)` partition; queued
    // record-driven jobs are bounded by the `SealPartition` records
    // a leader can log while one build runs (one per rollover per
    // partition, applied in WAL order). No blocking send.
    let tx = c.tx.lock().expect("bg-seal tx");
    if let Some(tx) = tx.as_ref() {
        if tx.send(job).is_err() {
            let err = (
                std::io::ErrorKind::Other,
                "bg-seal worker unavailable".to_string(),
            );
            crate::bg_latch::latch(
                crate::bg_latch::Worker::Seal,
                engine_root,
                &part_root,
                date,
                record_seq,
                &err,
            );
            mark_done(&done, Some(err));
        }
    }
}

/// Schedule a standalone auto-seal for the older day `date`. The caller
/// has already established that `date` is a valid target (unsealed,
/// unheld). Cheap: fence + enqueue only.
pub(crate) fn schedule_table(table: &Table, date: Date) {
    let Some(cluster_col) = table.cluster_by().map(str::to_string) else {
        return;
    };
    // Best-effort auto-seal: never block an INSERT that is already
    // holding a TierWriteGuard/commit guard on an in-flight MOVE.
    let layout = match table.tier_registry() {
        Some(reg) => match reg.try_begin_layout(date) {
            Some(g) => Some(g),
            None => return,
        },
        None => None,
    };
    let Ok(root) = table.partition_path_bg(date) else {
        return;
    };
    let fence = match fence_of(&root, table, table.schema_version()) {
        Ok(f) => f,
        Err(_) => return, // best-effort auto-seal
    };
    schedule(
        Target::Table(table.clone()),
        table.bg_root(),
        root,
        date,
        table.schema().to_vec(),
        cluster_col,
        fence,
        false,
        0,
        layout,
    );
}

/// Schedule a replicated (log-driven) seal on a `TableHandle`. Called
/// from `SealPartition` apply on leader and followers alike.
pub(crate) fn schedule_handle(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
) -> Result<()> {
    schedule_handle_at(handle, date, explicit, 0, None, None)
}

/// Best-effort background auto-seal scheduled from SQL INSERT/COPY
/// (`auto_seal_older_bg`): skips instead of blocking when a MOVE is in
/// flight for `date` (the caller may hold a commit/write guard for a
/// different date and layout guard waits must never nest under them).
pub(crate) fn schedule_handle_auto(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
) -> Result<()> {
    schedule_handle_inner(handle, date, false, 0, None, None, true)
}

/// [`schedule_handle`] with the applying record's log seq, for
/// duplicate-delivery dedup (see `Slot::last_record_seq`).
pub(crate) fn schedule_handle_at(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
    record_seq: u64,
    target_rows: Option<u64>,
    expected_epoch: Option<u64>,
) -> Result<()> {
    schedule_handle_inner(
        handle,
        date,
        explicit,
        record_seq,
        target_rows,
        expected_epoch,
        false,
    )
}

fn schedule_handle_inner(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
    record_seq: u64,
    target_rows: Option<u64>,
    expected_epoch: Option<u64>,
    best_effort: bool,
) -> Result<()> {
    if handle.is_in_memory() {
        // In-memory seals are pure in-place work (no generation files);
        // keep them synchronous — they are cheap and log determinism is
        // unaffected.
        handle.seal_partition_date(date)?;
        return Ok(());
    }
    let Some(table) = handle.disk_table_clone() else {
        return Ok(());
    };
    // Effective seal column (table CLUSTER BY, else the disk
    // partition's own persisted cluster line) — the same source
    // `validate_sealable` uses. Table-level only here used to
    // silently no-op partition-line seals: the record applied
    // everywhere, no node ever published, and a deferred drain
    // additionally leaked the record's seal-watermark clamp.
    let Some(cluster_col) = handle.seal_column_for_date(date) else {
        return Ok(());
    };
    // Acquire the layout guard BEFORE resolving the partition root and
    // reading its fence: MOVE must wait while this job builds/publishes
    // so `root` cannot switch tiers underneath it (M11). Explicit and
    // replicated paths block until any in-flight MOVE settles; the
    // auto-seal path skips (best-effort) rather than blocking.
    let layout = match table.tier_registry() {
        Some(reg) => {
            let guard = if best_effort {
                match reg.try_begin_layout(date) {
                    Some(g) => g,
                    None => return Ok(()),
                }
            } else {
                reg.begin_layout(date)
            };
            Some(guard)
        }
        None => None,
    };
    let root = table.partition_path_bg(date)?;
    let mut fence = fence_of(&root, &table, handle.schema_version())?;
    fence.target_rows = target_rows.map(|n| n as usize);
    fence.expected_epoch = expected_epoch;
    apply_target(&mut fence);
    schedule(
        Target::Handle(Arc::clone(&handle), table.clone()),
        table.bg_root(),
        root,
        date,
        handle.schema().to_vec(),
        cluster_col,
        fence,
        explicit,
        record_seq,
        layout,
    );
    Ok(())
}

/// Wait until the newest scheduled seal for `(root, date)` has published
/// (or failed). Used by explicit SEAL and by tests that assert sealed
/// state; never used by INSERT/COPY/SELECT.
fn signal_for(root: &Path, date: Date) -> Option<DoneSignal> {
    // Clone the signal and DROP the coordinator state lock before waiting
    // on the condvar: `mark_done` also needs that lock.
    let state = coord().state.lock().expect("bg-seal state");
    state
        .slots
        .get(&(root.to_path_buf(), date))
        .map(|s| Arc::clone(&s.done))
}

pub fn wait_for_seal(root: &Path, date: Date, timeout: Duration) -> bool {
    let Some(signal) = signal_for(root, date) else {
        return false;
    };
    let (lock, cv) = &*signal;
    let mut done = lock.lock().expect("bg-seal done");
    let deadline = Instant::now() + timeout;
    while !done.done {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let (guard, _) = cv.wait_timeout(done, deadline - now).expect("bg-seal cv");
        done = guard;
    }
    true
}

/// Wait for every in-flight background seal under `root` (an engine data
/// root) to settle. Snapshots the done signals and drops the coordinator
/// lock before waiting, so `mark_done` can proceed. Used as a layout
/// barrier by DELETE (which must compute tombstone positions against the
/// settled, post-seal layout) and by tests that assert sealed state.
pub fn wait_all(root: &Path, timeout: Duration) -> bool {
    let signals: Vec<DoneSignal> = {
        let state = coord().state.lock().expect("bg-seal state");
        state
            .slots
            .iter()
            .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
            .map(|(_, s)| Arc::clone(&s.done))
            .collect()
    };
    let deadline = Instant::now() + timeout;
    for signal in signals {
        let (lock, cv) = &*signal;
        let mut done = lock.lock().expect("bg-seal done");
        while !done.done {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = cv.wait_timeout(done, deadline - now).expect("bg-seal cv");
            done = guard;
        }
    }
    true
}

/// Wait only for in-flight seals on the specific `(table, date)`
/// partitions a record touches. `root` is the engine data root and the
/// partition key is `root/<date>/<table>`. This is the INSERT-path
/// barrier: an Append to day 11 must not block on a background seal of
/// day 10 — only a seal of the SAME partition can permute the rows this
/// record addresses. Returns `false` on timeout; a completed (even
/// failed) job's signal is settled and never blocks.
pub fn wait_partitions(root: &Path, targets: &[(String, Date)], timeout: Duration) -> bool {
    let signals: Vec<DoneSignal> = {
        let state = coord().state.lock().expect("bg-seal state");
        targets
            .iter()
            .filter_map(|(table, date)| {
                let Ok(date_dir) = crate::tiering::date_root_on_disk(root, *date) else {
                    return None;
                };
                let part = date_dir.join(table);
                state.slots.get(&(part, *date)).map(|s| Arc::clone(&s.done))
            })
            .collect()
    };
    let deadline = Instant::now() + timeout;
    for signal in signals {
        let (lock, cv) = &*signal;
        let mut done = lock.lock().expect("bg-seal done");
        while !done.done {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = cv.wait_timeout(done, deadline - now).expect("bg-seal cv");
            done = guard;
        }
    }
    true
}

/// Wait until every in-flight seal on the specific `(table, date)`
/// partitions in `targets` has settled (published or failed),
/// including jobs scheduled while waiting. The leader's seal-capture
/// barrier: `target_rows`/`expected_epoch` are computed from the
/// settled layout, so no publish may land between the capture and
/// the log write. `root` is the engine data root; partition keys are
/// `root/<date>/<table>` (same as [`wait_partitions`]).
pub(crate) fn wait_partitions_settled(root: &Path, targets: &[(String, Date)]) {
    let _ = wait_partitions_settled_cancellable(root, targets, &|| Ok(()));
}

/// [`wait_partitions_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#382 round 8): a statement
/// whose token fires while a publish is in flight fails promptly
/// instead of waiting the publish out. On cancellation the caller
/// must abandon its statement before logging anything (the settle
/// is a pre-commit barrier at every statement call site).
pub(crate) fn wait_partitions_settled_cancellable(
    root: &Path,
    targets: &[(String, Date)],
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    loop {
        check()?;
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-seal state");
            targets
                .iter()
                .filter_map(|(table, date)| {
                    let Ok(date_dir) = crate::tiering::date_root_on_disk(root, *date) else {
                        return None;
                    };
                    let part = date_dir.join(table);
                    state.slots.get(&(part, *date)).map(|s| Arc::clone(&s.done))
                })
                .filter(|sig| !signal_done(sig))
                .collect()
        };
        if signals.is_empty() {
            return Ok(());
        }
        for signal in &signals {
            let _ = settle_signal(signal, Duration::from_millis(50), check)?;
        }
    }
}

/// Non-blocking snapshot (#404 F2): whether any seal job for
/// `targets` is in flight right now. The explicit-SEAL leader path
/// uses this under the write gate as its recheck guard (any
/// in-flight job means "drop the gate, settle gate-free, recapture")
/// instead of waiting for a build while holding the gate.
pub(crate) fn any_inflight(root: &Path, targets: &[(String, Date)]) -> bool {
    let state = coord().state.lock().expect("bg-seal state");
    targets.iter().any(|(table, date)| {
        let Ok(date_dir) = crate::tiering::date_root_on_disk(root, *date) else {
            return false;
        };
        let part = date_dir.join(table);
        state
            .slots
            .get(&(part, *date))
            .is_some_and(|s| !signal_done(&s.done))
    })
}

fn signal_done(signal: &DoneSignal) -> bool {
    signal.0.lock().expect("bg-seal done").done
}

/// Whether `signal` settled successfully: done with no recorded
/// error. Only a successful settle may release the record's
/// seal-watermark clamp (see the worker).
fn settled_ok(signal: &DoneSignal) -> bool {
    let done = signal.0.lock().expect("bg-seal done");
    done.done && done.error.is_none()
}

/// Recorded error of the newest settled-failed seal under `root`,
/// if any (#332 round 5: PITR restore waits for settles, then
/// refuses to certify a tree whose replay-scheduled seal failed).
pub fn settled_error(root: &Path) -> Option<String> {
    if let Some(e) = crate::bg_latch::error(root, Some(crate::bg_latch::Worker::Seal)) {
        return Some(e);
    }
    let state = coord().state.lock().expect("bg-seal state");
    for ((_, _), s) in state
        .slots
        .iter()
        .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
    {
        let done = s.done.0.lock().expect("bg-seal done");
        if done.done {
            if let Some((kind, msg)) = &done.error {
                return Some(format!("{kind:?}: {msg}"));
            }
        }
    }
    None
}

/// Wait until `signal` settles (the worker always marks it — including
/// on failure and on a caught panic), in bounded slices so a `check`
/// closure (cancellation) is honoured between wakes. Returns the
/// job's recorded error, if any. There is deliberately no timeout
/// escape: callers use this as a correctness barrier and proceeding
/// against an unsettled layout is exactly the failure it prevents.
fn settle_signal(
    signal: &DoneSignal,
    slice: Duration,
    check: &dyn Fn() -> Result<()>,
) -> Result<Option<(std::io::ErrorKind, String)>> {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-seal done");
    loop {
        if done.done {
            return Ok(done.error.clone());
        }
        let (guard, _) = cv.wait_timeout(done, slice).expect("bg-seal cv");
        done = guard;
        check()?;
    }
}

/// Bounded form of [`wait_all_settled`]: returns `true` when every
/// in-flight seal under `root` settled within `bound`, `false` when
/// the bound elapsed first. Snapshot building uses this so a stalled
/// seal worker cannot wedge the caller forever (issue #101: the Raft
/// core awaits the snapshot build, so an unbounded wait there froze
/// the leader — no dial, no campaign — for 900 s). On `false` the
/// caller must abort/retry its own work, never proceed unsettled.
pub fn wait_all_settled_bounded(root: &Path, bound: Duration) -> bool {
    let deadline = Instant::now() + bound;
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-seal state");
            state
                .slots
                .iter()
                .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
                .map(|(_, s)| Arc::clone(&s.done))
                .filter(|sig| !signal_done(sig))
                .collect()
        };
        if signals.is_empty() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        for signal in &signals {
            // Wait on this signal in short slices, rechecking the
            // deadline between slices. (settle_signal cannot be used
            // here: it loops until done regardless of slice length.)
            let (lock, cv) = &**signal;
            let mut done = lock.lock().expect("bg-seal done");
            loop {
                if done.done {
                    break;
                }
                let remain = deadline.saturating_duration_since(Instant::now());
                if remain.is_zero() {
                    return false;
                }
                let (guard, _) = cv
                    .wait_timeout(done, remain.min(Duration::from_millis(100)))
                    .expect("bg-seal cv");
                done = guard;
            }
        }
    }
}

/// Wait until every in-flight seal under `root` has settled (published
/// or failed), including jobs scheduled while waiting. The layout
/// barrier for non-INSERT records and standalone DELETE.
pub fn wait_all_settled(root: &Path) {
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-seal state");
            state
                .slots
                .iter()
                .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
                .map(|(_, s)| Arc::clone(&s.done))
                .filter(|sig| !signal_done(sig))
                .collect()
        };
        if signals.is_empty() {
            return;
        }
        for signal in &signals {
            let _ = settle_signal(signal, Duration::from_secs(30), &|| Ok(()));
        }
    }
}

/// Wait only for the seals in flight at call time (#348).
///
/// Unlike [`wait_all_settled`], jobs scheduled *while waiting* do
/// not extend the wait: the signal set is gathered once, up front.
/// `wait_all_settled`'s re-gather loop can starve indefinitely
/// under a continuous insert stream that keeps scheduling seals
/// (each rollover schedules another), and mutation statements
/// took that wait while holding the per-table delete guard, so
/// every queued UPDATE/DELETE behind them stalled with them
/// (exec.rs `execute_update` spinning on `delete_guard`).
/// Callers that fence on generation/layout at commit (DELETE /
/// UPDATE) take this snapshot form instead: a seal scheduled
/// after the snapshot may still publish mid-statement, and the
/// existing commit recheck rejects the raced statement with a
/// retryable `SchemaChanged` rather than blocking writers behind
/// an unbounded settle.
pub fn wait_inflight_settled(root: &Path) {
    let _ = wait_inflight_settled_cancellable(root, &|| Ok(()));
}

/// [`wait_inflight_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#382 round 8).
pub fn wait_inflight_settled_cancellable(
    root: &Path,
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    check()?;
    let signals: Vec<DoneSignal> = {
        let state = coord().state.lock().expect("bg-seal state");
        state
            .slots
            .iter()
            .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
            .map(|(_, s)| Arc::clone(&s.done))
            .filter(|sig| !signal_done(sig))
            .collect()
    };
    gather_checkpoint(root);
    for signal in &signals {
        let _ = settle_signal(signal, Duration::from_millis(50), check)?;
    }
    Ok(())
}

/// Wait until no pending seal of any `(table, date)` in `targets`
/// will vacuum tombstones. This is the group-commit barrier: a
/// vacuuming publish shrinks the physical row count, so it must never
/// fall between a leader's `start_row` reservation and its apply
/// (nor between a follower's seal record and a same-partition
/// Append). Non-vacuum seals leave the count unchanged and never
/// block here — rollover INSERTs into a new day keep flowing while
/// the old day builds. `root` is the engine data root; partition
/// keys are `root/<date>/<table>` (same as [`wait_partitions`]).
pub fn wait_pending_vacuum(root: &Path, targets: &[(String, Date)]) {
    let _ = wait_pending_vacuum_cancellable(root, targets, &|| Ok(()));
}

/// [`wait_pending_vacuum`] with a cancellation check between waits
/// (leader reserve sites, before any reservation is taken).
pub fn wait_pending_vacuum_cancellable(
    root: &Path,
    targets: &[(String, Date)],
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    loop {
        check()?;
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-seal state");
            targets
                .iter()
                .filter_map(|(table, date)| {
                    let Ok(date_dir) = crate::tiering::date_root_on_disk(root, *date) else {
                        return None;
                    };
                    let part = date_dir.join(table);
                    let slot = state.slots.get(&(part, *date))?;
                    (slot.vacuum > 0).then(|| Arc::clone(&slot.done))
                })
                .filter(|sig| !signal_done(sig))
                .collect()
        };
        if signals.is_empty() {
            return Ok(());
        }
        for signal in &signals {
            settle_signal(signal, Duration::from_millis(50), check)?;
        }
    }
}

/// [`wait_seal_result`] without the timeout escape: explicit `SEAL`
/// waits for its build however long the partition takes, then reports
/// the build's own error (if any).
pub fn wait_seal_result_settled(root: &Path, date: Date) -> Result<()> {
    wait_seal_result_settled_cancellable(root, date, &|| Ok(()))
}

/// [`wait_seal_result_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#496): a `SEAL TABLE`
/// statement cancelled (or timed out) while its build is in flight
/// abandons the wait promptly instead of waiting the build out.
/// The background job itself is unaffected and still publishes.
pub fn wait_seal_result_settled_cancellable(
    root: &Path,
    date: Date,
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    let Some(signal) = signal_for(root, date) else {
        return Ok(());
    };
    match settle_signal(&signal, Duration::from_millis(50), check)? {
        Some((kind, msg)) => Err(Error::Io(std::io::Error::new(kind, msg))),
        None => Ok(()),
    }
}

/// Current statistics (diagnostics / benchmark assertions).
pub fn stats() -> BgSealStats {
    coord().state.lock().expect("bg-seal state").stats
}

fn mark_done(signal: &DoneSignal, error: Option<(std::io::ErrorKind, String)>) {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-seal done");
    done.done = true;
    done.error = error;
    cv.notify_all();
}

/// Settle `job` successfully: release its seal-watermark clamp share
/// BEFORE signalling done (#525). The done signal is the settle
/// contract every barrier waits on (`wait_all_settled`,
/// `wait_for_seal`): a waiter woken by it must be able to run a
/// checkpoint whose `mark_synced_to` advances `seal_synced_seq` past
/// this record. Releasing only after `process_job` returned (the
/// worker-loop fallback) left a window — widened under full-lib
/// parallel load, when this single worker thread can be descheduled
/// for a whole checkpoint — in which the publish had landed and the
/// signal had fired but the clamp still held, so the checkpoint
/// stayed clamped below the seal record (seal_synced=3, seal_seq=4
/// in #525). Exactly one release per job: the flag keeps the worker
/// fallback from releasing a second time (#492).
fn mark_done_success(job: &mut Job) {
    if job.record_seq > 0 && !job.clamp_released {
        note_seal_published_for(&job.root, job.record_seq);
        job.clamp_released = true;
    }
    mark_done(&job.done, None);
}

/// Like [`wait_for_seal`], but reports a failed explicit build/publish.
pub fn wait_seal_result(root: &Path, date: Date, timeout: Duration) -> Result<()> {
    let Some(signal) = signal_for(root, date) else {
        return Ok(());
    };
    let (lock, cv) = &*signal;
    let mut done = lock.lock().expect("bg-seal done");
    let deadline = Instant::now() + timeout;
    while !done.done {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Io(std::io::Error::other(
                "background seal timed out",
            )));
        }
        let (guard, _) = cv.wait_timeout(done, deadline - now).expect("bg-seal cv");
        done = guard;
    }
    match &done.error {
        Some((kind, msg)) => Err(Error::Io(std::io::Error::new(*kind, msg.clone()))),
        None => Ok(()),
    }
}

/// Capped requeue backoff for a record job that exhausted its
/// inline retry budget (#404 F4): the delay before the job is
/// re-sent to the worker, growing from 50 ms and capped at 1 s.
/// The sleep runs on a short-lived spawn, never on the single
/// worker thread.
pub(crate) fn requeue_backoff_ms(attempts: u32) -> u64 {
    let over = attempts.saturating_sub(5).min(5);
    (50u64 << over).min(1000)
}

/// Bounded ceiling for a record job's repeated failures (#490):
/// once a record job has been failing for this long (measured from
/// its first build/publish failure, across requeues), it settles
/// FAILED for good and is latched (see `bg_latch`) until restart.
pub(crate) const RECORD_JOB_CEILING: Duration = Duration::from_secs(5);

/// Stamp a job's first failure (idempotent): the #490 ceiling
/// deadline is measured from the first failure across inline
/// retries and requeues.
pub(crate) fn note_first_failure(first: &mut Option<Instant>) {
    if first.is_none() {
        *first = Some(Instant::now());
    }
}

/// Whether the #490 ceiling has elapsed since `first` (the
/// job's first failure, `None` = no failure yet).
pub(crate) fn ceiling_hit(first: Option<Instant>, now: Instant) -> bool {
    first.is_some_and(|t| now.duration_since(t) >= RECORD_JOB_CEILING)
}

/// Whether a seal job that exhausted its inline budget requeues
/// instead of parking as failed (#404 F4): record-driven jobs
/// (`record_seq > 0`, not fail-fast) are the log's redo — they must
/// publish eventually without a restart, with the watermark clamp
/// held meanwhile. Explicit/fail-fast and standalone jobs keep
/// today's propagate-and-settle-failed contract.
fn record_job_requeues(job: &Job) -> bool {
    job.record_seq > 0 && !job.fail_fast
}

/// The engine root owning this job's slot (tiered partitions do not
/// live under it).
fn engine_root_of(root: &Path, date: Date) -> PathBuf {
    let state = coord().state.lock().expect("bg-seal state");
    match state.slots.get(&(root.to_path_buf(), date)) {
        Some(slot) => slot.engine_root.clone(),
        None => root.to_path_buf(),
    }
}

/// Drop a partition's slot so a replayed record schedules again.
pub(crate) fn forget_slot(part_root: &Path, date: Date) {
    let mut state = coord().state.lock().expect("bg-seal state");
    state.slots.remove(&(part_root.to_path_buf(), date));
}

/// Settle `job` FAILED, latching it first when a log record scheduled
/// it.
fn fail_job(job: &Job, err: (std::io::ErrorKind, String)) {
    crate::bg_latch::latch(
        crate::bg_latch::Worker::Seal,
        engine_root_of(&job.root, job.date),
        &job.root,
        job.date,
        job.record_seq,
        &err,
    );
    mark_done(&job.done, Some(err));
}

fn clone_target(target: &Target) -> Target {
    match target {
        Target::Table(table) => Target::Table(table.clone()),
        Target::Handle(handle, table) => Target::Handle(Arc::clone(handle), table.clone()),
    }
}

/// Re-send a copy of `job` after a capped backoff (#404 F4),
/// mirroring the vacuum/compress auto-seal-hold requeue: the done
/// signal stays pending (waiters keep waiting and the record's
/// clamp stays held) and the worker thread stays free for other
/// partitions' jobs meanwhile.
fn requeue_job(job: &mut Job, tx: &Sender<Job>) {
    let backoff_ms = requeue_backoff_ms(job.attempts);
    stats_add(|s| s.retries += 1);
    crate::log_line!(
        "[repl] bg seal job for {} at {} requeued after attempt {} (backoff {backoff_ms} ms, #404 F4)",
        job.root.display(),
        job.date,
        job.attempts
    );
    let again = Job {
        target: clone_target(&job.target),
        root: job.root.clone(),
        date: job.date,
        schema: job.schema.clone(),
        cluster_col: job.cluster_col.clone(),
        fence: job.fence.clone(),
        attempts: job.attempts,
        _layout: job._layout.take(),
        fail_fast: job.fail_fast,
        done: Arc::clone(&job.done),
        record_seq: job.record_seq,
        // Requeue copies are only built on paths that never
        // released the clamp (a release is followed by success).
        clamp_released: false,
        first_failure: job.first_failure,
    };
    let txc = tx.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(backoff_ms));
        if let Err(unsent) = txc.send(again) {
            fail_job(
                &unsent.0,
                (
                    std::io::ErrorKind::Other,
                    "bg-seal worker unavailable on requeue".into(),
                ),
            );
        }
    });
}

fn worker(rx: Receiver<Job>, tx: Sender<Job>) {
    for mut job in rx {
        // A panic in one job must never kill the only worker: every
        // later barrier would wait forever on a signal that can no
        // longer be marked. Settle the job with an error and move on.
        // (A panicked job settles failed even when record-driven:
        // a panic is a bug, not a transient fault to retry through;
        // the clamp stays held so restart replay redoes the record.)
        let panicked =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| process_job(&mut job, &tx)))
                .is_err();
        if panicked {
            stats_add(|s| s.retries += 1);
            fail_job(
                &job,
                (
                    std::io::ErrorKind::Other,
                    "background seal worker panicked; see stderr".into(),
                ),
            );
        }
        // Release the seal-watermark clamp only when the job
        // settled SUCCESSFULLY (publish on disk or deterministic
        // no-op). A failed job — retries exhausted, publish IO
        // error, worker panic — must keep the clamp: releasing it
        // would let the next checkpoint advance `seal_synced_seq`
        // past the record and retention purge it, losing the
        // publish's redo forever and diverging this node's layout
        // from its peers silently. Keeping the clamp replays the
        // record after a restart (the dual-watermark design); the
        // seq stays pending in memory until then.
        // #492/#525: exactly one release per job — a job that already
        // released at its pre-signal settle (`mark_done_success`, or
        // the pre-checkpoint vacuum site) must not release again
        // here (the clamp is counted per job; a second release would
        // steal a sibling's share). This fallback only covers a
        // successful settle that somehow bypassed those sites; the
        // normal success paths release BEFORE the done signal so a
        // woken waiter can certify past the record at once (#525).
        if job.record_seq > 0 && !job.clamp_released && settled_ok(&job.done) {
            note_seal_published_for(&job.root, job.record_seq);
        }
    }
}

/// Complete a torn publish for a record-fenced seal, if that is what
/// the live state shows. A publish flips `CURRENT` to the new
/// generation before writing `.layout`; a kill landing between the
/// two leaves the new generation live under the previous epoch's
/// descriptor. The epoch fence alone cannot tell that from "not yet
/// published" (both sit at `expected - 1`), and republishing would
/// bump the generation past every peer (gen-000003 vs gen-000002,
/// identical epoch/body — the silent physical divergence the strict
/// byte comparison exists to catch). The torn state is recognised
/// by the live generation itself: its number is already past the
/// live epoch, or its parted/body CRCs no longer match the persisted
/// descriptor (which still describes the previous generation), while
/// its body row count is exactly this seal's survivor count. Healing
/// only completes the interrupted `.layout` write (epoch =
/// `expected`, descriptor derived from the live generation); no new
/// generation is published. Returns true when healed.
fn heal_torn_publish_at(
    root: &Path,
    cluster_col: &str,
    schema: &[ColumnDef],
    fence: &Fence,
    expected: u64,
) -> bool {
    let Ok(live) = crate::partition::current_layout_desc(root) else {
        return false;
    };
    if live.epoch + 1 != expected {
        return false;
    }
    let storage = crate::partition::resolve_storage_dir(root);
    let Some(gen_number) = storage
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_prefix("gen-"))
        .and_then(|d| d.parse::<u64>().ok())
    else {
        return false;
    };
    let Ok(Some(parted)) = crate::attributes::PartedIndex::load(&storage, cluster_col) else {
        return false;
    };
    let deleted_below = fence
        .deleted
        .as_ref()
        .map(|d| d.deleted_below(fence.rows))
        .unwrap_or(0);
    // #359: completing a torn publish is only sound when the live
    // generation already IS the published seal output (its overlays
    // were baked/filtered by that publish). A live tombstone or
    // UPDATE overlay at fence time means the generation still
    // carries rows/patches the overlay masks — persisting a fresh
    // descriptor here would make the pointer inert and GC it,
    // resurrecting the masked rows (the deleted COPY tail row past
    // a stale sealed body). Refuse and let the job build for real,
    // which filters/bakes the overlay into the new body.
    if deleted_below > 0 || fence.updated.is_some() {
        return false;
    }
    if parted.body_rows() != fence.rows - deleted_below {
        return false;
    }
    // Derive the descriptor from the LIVE generation directly —
    // never via `derive_layout_desc`, which re-reads the cluster
    // column from `.attrs`: the torn publish invalidated `.attrs`
    // (no cluster line) before flipping CURRENT, so derivation
    // there returns a zero descriptor and persisting it at
    // `expected` diverges from every peer's real descriptor
    // (epoch-only `.layout`, the manual-chaos gen-000001-vs-
    // gen-000002 divergence). The parted index loaded above and
    // the job's schema carry everything the seal writers used.
    let plan = match crate::partition::CompressionPlan::load(&storage, schema) {
        Ok(p) => p,
        Err(_) => return false,
    };
    let body_crc = match &plan {
        None => {
            match crate::partition::body_content_crc(&storage, schema, parted.body_rows() as u64) {
                Ok(c) => c,
                Err(_) => return false,
            }
        }
        Some(_) => crate::partition::body_crc(
            parted.offsets(),
            &crate::partition::dictionary_strings(root),
        ),
    };
    let codec_crc = match &plan {
        Some(p) => match p.computed_codec_crc(&storage, schema) {
            Ok(c) => c,
            Err(_) => return false,
        },
        None => 0,
    };
    let mut offset_bytes = Vec::with_capacity(parted.offsets().len() * 8);
    for &offset in parted.offsets() {
        offset_bytes.extend_from_slice(&offset.to_le_bytes());
    }
    let derived = LayoutDesc {
        epoch: expected,
        body_rows: parted.body_rows() as u64,
        parted_crc: crate::partition::crc32c_fast(&offset_bytes),
        body_crc,
        codec_crc,
    };
    // Torn detection must not fire on the PREVIOUS complete
    // generation (the manual-chaos gen-000001-vs-gen-000002
    // divergence): its body_rows often equals this seal's fence
    // target (nothing appended between seals), and when a COPY
    // created the partition its generation number is already
    // `epoch + 1`, so the bare generation heuristic healed the
    // old generation in place and suppressed this seal's publish.
    // Sound evidence of a torn NEW generation, any of:
    // * the generation's own fsynced descriptor marker names
    //   `expected` while the root still describes the previous
    //   generation (the publish's intended descriptor, exact);
    // * the live generation's derived descriptor differs from
    //   the root descriptor (root still describes the previous
    //   body while CURRENT names the new one) — only when CURRENT
    //   advanced past the fenced generation to a non-ALTER build
    //   (see `advanced_past_fence` below; #359);
    // * generation advanced past the fenced source generation
    //   with the `epoch + 1` numbering a fresh publish produces
    //   (covers a byte-identical new body, where no descriptor
    //   differs — the fence generation is the pre-publish live
    //   generation, so a still-unpublished previous generation
    //   never satisfies this).
    let live_gen_name = storage
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    let marker = LayoutDesc::read_from(&storage).ok().flatten();
    let marker_torn = marker.is_some_and(|m| m.epoch == expected && m != live);
    // A compressed live generation is never torn-publish evidence by
    // itself: the compress writer carries the CONTENT `body_crc` of
    // the raw source into `.layout`, while the descriptor derived
    // here over a compressed generation can only recompute the
    // RUN-BASED CRC (its raw bytes are encoded). The two never
    // agree, so a body-CRC mismatch on a compressed generation says
    // nothing about a torn seal; only row-count / parted / codec
    // mismatches (and an exact generation marker) do. The
    // generation-number heuristic is likewise seal-publish
    // numbering (`gen == epoch + 1` for a fresh seal generation);
    // a compressed generation's number is compress-publish
    // numbering and must not count. With those excluded, a healthy
    // compressed generation heals nothing and the job builds for
    // real over the decoded mirror (see `build_sealed_generation`).
    let compressed = plan.is_some();
    let mismatch = derived.body_rows != live.body_rows
        || (!compressed && derived.body_crc != live.body_crc)
        || derived.parted_crc != live.parted_crc
        || derived.codec_crc != live.codec_crc;
    // The mismatch / generation-number evidence is only sound when
    // CURRENT advanced past the generation the fence was taken
    // against (#359): an ALTER publish flips CURRENT to a rebuilt
    // generation WITHOUT rewriting the root `.layout`, so the
    // persisted descriptor's body CRC (computed over the pre-ALTER
    // schema) legitimately disagrees with a derivation over the
    // widened schema on the very generation the fence names — that
    // stale pair is a known shape (see `layout_issues`), not a torn
    // publish. The marker evidence stands alone: flip writers fsync
    // it inside the new generation before flipping CURRENT, so a
    // torn publish always carries it, including on restart replay
    // where the fence already names the new generation.
    let advanced_past_fence =
        live_gen_name != fence.generation && !storage.join(".alter-complete").exists();
    let torn = marker_torn
        || (advanced_past_fence && (mismatch || (!compressed && gen_number == live.epoch + 1)));
    if !torn {
        return false;
    }
    // Persist the generation marker's exact descriptor when the
    // marker is the torn evidence (it names the intended
    // descriptor fsynced before the flip); the derived descriptor
    // otherwise. Over a compressed generation the derived body CRC
    // is run-based, so preferring the marker preserves the content
    // CRC the writer intended.
    let persist = if marker_torn {
        marker.unwrap_or(derived)
    } else {
        derived
    };
    let _guard = crate::cluster::seal_publish_guard();
    // Revalidate under the guard: a concurrent publish may have
    // completed (and written the root descriptor itself) while we
    // waited. Its `.attrs`/`.layout` writes are already correct;
    // rewriting `.attrs` now could clobber the sorted flag
    // appends maintained since (the offsets-only rule ignores
    // any post-seal tail).
    if let Ok(now) = crate::partition::current_layout_desc(root) {
        if now.epoch >= expected {
            return true;
        }
    }
    // #359, belt and braces: re-check the overlays live, under the
    // guard, before persisting anything. The fence was taken at
    // schedule time; a tombstone/UPDATE overlay published against
    // the live generation since then must never be GC'd by this
    // heal. A genuine torn publish carries none: its pointer is
    // bound to the superseded generation and loads inert here.
    if crate::partition::load_deleted_state(root, fence.rows as u64)
        .is_ok_and(|d| d.is_some_and(|d| d.deleted_below(fence.rows) > 0))
    {
        return false;
    }
    if crate::partition::load_updated_state(root, fence.rows as u64, schema)
        .is_ok_and(|u| u.is_some())
    {
        return false;
    }
    // Complete the interrupted publish in the publish's own order:
    // the generation marker first (recovery can then finish the
    // heal from it after a crash mid-heal), then `.attrs` (cluster
    // line + sorted flag, slice-triviality rule over the live
    // parted offsets), then the root `.layout` write.
    if let Err(e) = persist.write_atomic(&storage) {
        crate::log_line!(
            "[repl] torn seal publish heal failed at {}: {e}",
            root.display()
        );
        return false;
    }
    let _ = crate::partition::sync_dir(&storage);
    let mut flags = crate::attributes::read_attrs(root).unwrap_or_default();
    if let Some(def) = schema.iter().find(|c| c.is_timestamp_column()) {
        // Slice-triviality proves only the sealed body; appends may
        // have landed as a tail past `body_rows` between the publish
        // and this heal, so the claim must cover body + live tail
        // (issue #361, same rule as `publish_built_generation`).
        let non_empty_slices = parted.offsets().windows(2).filter(|w| w[1] > w[0]).count();
        let sorted = non_empty_slices <= 1
            && crate::cluster::ts_tail_continues_sorted(
                &storage.join(crate::types::column_file_name(&def.name)),
                parted.body_rows(),
            );
        flags.insert(def.name.clone(), sorted);
    }
    if let Err(e) = crate::attributes::write_attrs_atomic_cluster(root, &flags, Some(cluster_col)) {
        crate::log_line!(
            "[repl] torn seal publish heal failed at {}: {e}",
            root.display()
        );
        return false;
    }
    match persist.write_atomic(root) {
        Ok(()) => {
            // Completing the layout write also makes any overlay
            // pointer bound to the pre-heal generation/layout stale;
            // GC it here (no staging-temp cleanup). #435: the sweep
            // takes the partition writer guard itself, so this
            // unguarded caller is serialized against concurrent
            // DELETE/UPDATE publishes exactly like the seal/vacuum
            // callers that already hold it.
            crate::partition::gc_inert_overlay_artifacts(root, false);
            crate::log_line!(
                "[repl] healed torn seal publish at {}: completed .layout \
                 epoch {expected} for generation {gen_number}",
                root.display()
            );
            true
        }
        Err(e) => {
            crate::log_line!(
                "[repl] torn seal publish heal failed at {}: {e}",
                root.display()
            );
            false
        }
    }
}

fn process_job(job: &mut Job, tx: &Sender<Job>) {
    // This job is no longer queued (duplicate-trigger coalescing).
    {
        let mut state = coord().state.lock().expect("bg-seal state");
        if let Some(slot) = state.slots.get_mut(&(job.root.clone(), job.date)) {
            if Arc::ptr_eq(&slot.done, &job.done) {
                slot.queued = false;
            }
        }
    }
    loop {
        if target_retired(job) {
            mark_done_success(job);
            return;
        }
        // Record-fenced job whose publish already landed (restart
        // replay past an uncheckpointed publish, or a duplicate
        // trigger after the flip): the live epoch reaching
        // `expected_epoch` means this log record's one publish is
        // already on disk. Publishing again would bump the
        // generation/epoch past every peer and sort late tail rows
        // into the body on this node only.
        if let Some(expected) = job.fence.expected_epoch {
            if let Ok(desc) = crate::partition::current_layout_desc(&job.root) {
                if desc.epoch >= expected {
                    mark_done_success(job);
                    return;
                }
            }
            // Torn publish (CURRENT flipped, `.layout` not yet
            // written when the node was killed): complete the layout
            // write instead of publishing a second generation past
            // every peer. See `heal_torn_publish_at`.
            if heal_torn_publish_at(
                &job.root,
                &job.cluster_col,
                &job.schema,
                &job.fence,
                expected,
            ) {
                mark_done_success(job);
                return;
            }
        }
        // #483/#484 round 4: certify in the worker, once, just
        // before the flip sequence — only when this publish would
        // rewrite/permutate the body (`seal_rewrite_risk`, the same
        // predicate the apply-time barrier used). The epoch/heal
        // checks above already passed, so nothing of this record
        // is durably published yet. A certification failure takes
        // the ordinary publish-failure path below (inline retry,
        // requeue, #404 ceiling, latch) — never an apply error.
        if job.record_seq > 0
            && lookup_handle(&job.root)
                .is_none_or(|h| crate::repl::apply::seal_rewrite_risk(&h, job.date))
        {
            if let Err(err) = certify_before_publish(&job.root, job.record_seq) {
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                note_first_failure(&mut job.first_failure);
                let hit = ceiling_hit(job.first_failure, Instant::now());
                if !job.fail_fast && job.attempts < 5 && !hit {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail_job(job, err);
                return;
            }
        }
        pause(1, &job.root);
        if consume_fail_build() {
            stats_add(|s| s.retries += 1);
            job.attempts += 1;
            note_first_failure(&mut job.first_failure);
            let hit = ceiling_hit(job.first_failure, Instant::now());
            let err = (
                std::io::ErrorKind::Other,
                "injected background seal build failure".to_string(),
            );
            if !job.fail_fast && job.attempts < 5 && !hit {
                std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                continue;
            }
            if record_job_requeues(job) && !hit {
                requeue_job(job, tx);
                return;
            }
            fail_job(job, err);
            return;
        }
        // Cheap de-dup before spending a full build (and a full
        // temp generation on disk): if the live generation already
        // holds a complete clustered body over the fenced rows
        // with no tombstones, this STANDALONE auto-seal trigger
        // is redundant. Record-driven (`Handle`) jobs and
        // explicit seals always rewrite (see `publish`): publish
        // counts must stay a deterministic function of the log.
        if !job.fail_fast && matches!(job.target, Target::Table(_)) && already_sealed(job) {
            mark_done_success(job);
            return;
        }
        // Compressed already-sealed-clean partitions settle
        // explicitly (see `compressed_already_sealed`): no build,
        // no publish, no epoch bump — for record jobs too, whose
        // replay then re-settles identically.
        if compressed_already_sealed(&job.root, &job.schema, &job.cluster_col, &job.fence) {
            mark_done_success(job);
            return;
        }
        // #307: a zero-row fence (no partition, or a partition with
        // no physical rows at the fenced log position) settles as a
        // no-op that creates nothing. Building it would materialise
        // a skeleton generation + `CURRENT` flip without `.schema`
        // (the build creates the partition root), which then
        // poisoned the next ALTER and refused boot. The fence is
        // deterministic per record (`target_rows` clamp), so every
        // node settles identically; the worker releases the seal
        // watermark clamp on this successful settle.
        if job.fence.rows == 0 {
            mark_done_success(job);
            return;
        }
        let t0 = Instant::now();
        let built = crate::cluster::build_sealed_generation(
            &job.root,
            &job.schema,
            &job.cluster_col,
            job.fence.rows,
            job.fail_fast,
        );
        stats_add(|s| s.last_build_ms = t0.elapsed().as_millis() as u64);
        let built = match built {
            Ok(b) => b,
            Err(e) => {
                // Disk full / transient IO: leave the day unsealed and
                // retry. A stale temp dir is dropped by the next build.
                stats_add(|s| s.retries += 1);
                let msg = err_tuple(&e);
                job.attempts += 1;
                note_first_failure(&mut job.first_failure);
                let hit = ceiling_hit(job.first_failure, Instant::now());
                if !job.fail_fast && job.attempts < 5 && !hit {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail_job(job, msg);
                return;
            }
        };
        stats_add(|s| s.builds += 1);
        pause(2, &job.root);
        // `publish` either renames this temp generation into place or
        // (on `already_sealed`) removes it. Keep the path so every
        // non-publishing outcome can discard it too — a stray
        // `.seal-tmp-*` dir would diverge replicas' file sets.
        let tmp_dir = built.tmp_dir.clone();
        let outcome = publish(job, built);
        match outcome {
            Ok(o) => {
                if !o.already_sealed && fence_vacuum(&job.fence) > 0 {
                    // This publish is durable: release THIS job's
                    // clamp share before checkpointing so the seal
                    // watermark can advance past this record once
                    // every sibling also released (#492: sibling
                    // shares still clamp it). The flag keeps the
                    // worker settle from releasing a second time.
                    note_seal_published_for(&job.root, job.record_seq);
                    job.clamp_released = true;
                    checkpoint_after_vacuum(&job.root);
                }
                stats_add(|s| {
                    s.publishes += 1;
                    s.last_publish_ms = o.elapsed_ms;
                    s.max_publish_ms = s.max_publish_ms.max(o.elapsed_ms);
                });
                mark_done_success(job);
                return;
            }
            Err(PublishError::Fence) => {
                let _ = std::fs::remove_dir_all(&tmp_dir);
                // Late DELETE / ALTER / another seal / truncation:
                // rebuild from the live state (redo, never drop rows).
                // Bounded (#382): a fence that keeps changing (a
                // sustained tombstone/layout stream landing between
                // every build and its publish) must not keep this
                // job spinning on the worker thread. After the same
                // attempt budget the IO arm uses, a record job
                // requeues with backoff (#404 F4, below) while an
                // explicit/standalone job settles with an error
                // instead: the publish simply does not land, the
                // seal watermark clamp stays either way (restart
                // replay redoes a settled-failed record), and
                // waiters fence on the layout recheck as they
                // already do for a raced publish.
                stats_add(|s| s.rebuilds += 1);
                job.attempts += 1;
                note_first_failure(&mut job.first_failure);
                let hit = ceiling_hit(job.first_failure, Instant::now());
                let err = (
                    std::io::ErrorKind::Other,
                    "background seal: layout fence kept changing \
                     (rebuild attempts exhausted)"
                        .to_string(),
                );
                if job.attempts < 5 && !hit && refresh_fence(job) {
                    continue;
                }
                // #404 F4 (incl. #382 rebuild exhaustion): a record
                // job whose fence kept changing requeues against a
                // refreshed fence instead of parking as failed; the
                // clamp stays held, so no checkpoint certifies past
                // the unpublished record meanwhile. #490: a fence
                // that keeps changing past the ceiling fails the job.
                if record_job_requeues(job) && !hit && refresh_fence(job) {
                    requeue_job(job, tx);
                    return;
                }
                fail_job(job, err);
                return;
            }
            Err(PublishError::Io(kind, msg)) => {
                let _ = std::fs::remove_dir_all(&tmp_dir);
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                note_first_failure(&mut job.first_failure);
                let hit = ceiling_hit(job.first_failure, Instant::now());
                if !job.fail_fast && job.attempts < 5 && !hit && refresh_fence(job) {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail_job(job, (kind, msg));
                return;
            }
        }
    }
}

enum PublishError {
    Fence,
    Io(std::io::ErrorKind, String),
}

/// True when the job's handle was retired by an ALTER/RENAME/DROP
/// swap: publishing against it would rewrite the new generation
/// with the old schema, so the job settles as a no-op instead
/// (the swap's own rewrite produces sealed generations).
fn target_retired(job: &Job) -> bool {
    matches!(&job.target, Target::Handle(h, _) if h.is_retired())
}

/// Recompute the fence after an invalidation so the redo build targets
/// the live state. Returns false when the table is gone/retired.
fn refresh_fence(job: &mut Job) -> bool {
    if target_retired(job) {
        return false;
    }
    let table = match &job.target {
        Target::Table(t) => t,
        Target::Handle(_, t) => t,
    };
    let schema_version = match &job.target {
        Target::Table(t) => t.schema_version(),
        Target::Handle(h, _) => h.schema_version(),
    };
    // An ALTER / RENAME swapped the handle: do not rebuild with a stale
    // schema — cancel instead (the new handle will trigger its own seal).
    if schema_version != job.fence.schema_version {
        return false;
    }
    match fence_of(&job.root, table, schema_version) {
        Ok(mut f) => {
            // Preserve the record fence across rebuilds: the redo
            // still targets the log's row count/epoch, never the
            // (possibly larger) live tail — otherwise a rebuild
            // loop chasing late appends would sort fresh tail rows
            // into the body on this node only.
            f.target_rows = job.fence.target_rows;
            f.expected_epoch = job.fence.expected_epoch;
            apply_target(&mut f);
            // Keep the slot's vacuum count describing the fence the
            // rebuild will publish against.
            let vacuum = fence_vacuum(&f);
            job.fence = f;
            let mut state = coord().state.lock().expect("bg-seal state");
            if let Some(slot) = state.slots.get_mut(&(job.root.clone(), job.date)) {
                if Arc::ptr_eq(&slot.done, &job.done) {
                    slot.vacuum = vacuum;
                }
            }
            true
        }
        Err(_) => false,
    }
}

/// True when the live generation is a COMPRESSED, already-sealed
/// body over exactly the fenced rows, with no live tombstone or
/// UPDATE overlay and no intervening publish (same generation and
/// layout epoch as the fence). This is the inline seal's
/// already-sealed fast path (`seal_partition_dir`): sealing again
/// has nothing to permute, filter or bake, so the job settles as a
/// deterministic no-op — no epoch bump, no `.layout` rewrite, the
/// compressed generation stays live. Every node reaches the same
/// decision from the same log-applied state (a DELETE/ALTER cannot
/// apply past the pending seal on this partition, and appends do
/// not change the manifest row count or layout), so replay of the
/// `SealPartition` record after a restart settles identically and
/// the preceding `CompressPartition` record still fences exactly.
/// Any other compressed source (unsealed body, tombstones, an
/// overlay, a tail past the body) falls through to the decoded-
/// mirror build, which publishes a new raw generation at
/// `epoch + 1` exactly like the inline seal.
fn compressed_already_sealed(
    root: &Path,
    schema: &[ColumnDef],
    cluster_col: &str,
    fence: &Fence,
) -> bool {
    let storage = crate::partition::resolve_storage_dir(root);
    if !matches!(
        crate::partition::CompressionPlan::load(&storage, schema),
        Ok(Some(_))
    ) {
        return false;
    }
    let Ok(Some(parted)) = crate::attributes::PartedIndex::load(&storage, cluster_col) else {
        return false;
    };
    if parted.body_rows() != fence.rows {
        return false;
    }
    // No intervening publish: same live generation and layout epoch
    // the fence was taken against.
    let live_gen =
        std::fs::read_to_string(root.join(crate::partition::CURRENT_FILE)).unwrap_or_default();
    if live_gen.trim() != fence.generation {
        return false;
    }
    match crate::partition::current_layout_desc(root) {
        Ok(desc) if desc.epoch == fence.layout.epoch => {}
        _ => return false,
    }
    // Nothing to filter (tombstones) or bake (UPDATE overlay): the
    // live states, not the schedule-time fence, decide.
    crate::partition::load_deleted_state(root, fence.rows as u64).is_ok_and(|d| d.is_none())
        && crate::partition::load_updated_state(root, fence.rows as u64, schema)
            .is_ok_and(|u| u.is_none())
}

/// True when the live generation already holds a complete clustered body
/// over all rows (duplicate trigger / redo after someone else sealed).
fn already_sealed(job: &Job) -> bool {
    let storage = crate::partition::resolve_storage_dir(&job.root);
    match crate::attributes::PartedIndex::load(&storage, &job.cluster_col) {
        Ok(Some(pi)) => {
            pi.body_rows() >= job.fence.rows
                && crate::partition::load_deleted_state(&job.root, job.fence.rows as u64)
                    .is_ok_and(|d| d.is_none())
        }
        _ => false,
    }
}

fn publish(
    job: &Job,
    built: crate::cluster::BuiltGeneration,
) -> std::result::Result<crate::cluster::SealOutcome, PublishError> {
    pause(3, &job.root);
    if target_retired(job) {
        return Err(PublishError::Fence);
    }
    let started = Instant::now();
    let table = match &job.target {
        Target::Table(t) => t,
        Target::Handle(_, t) => t,
    };
    // Short guard: flush + drop the cached writer so no append can land
    // in the generation being superseded, and serialize the CURRENT flip
    // against in-flight appends. Held only for this short publish.
    // An explicit `SEAL TABLE` must always rewrite (it is the
    // synchronization point that invalidates pinned DELETE/SELECT
    // snapshots), and so must every record-driven seal: generation
    // numbers and layout epochs derive from the publish count, so
    // skipping a publish whose local body already looks complete
    // would diverge from a peer that decided to publish (the local
    // decision depends on when earlier publishes landed). Only
    // standalone (`Target::Table`) best-effort auto-seals — which
    // have no log record to stay deterministic against — may take
    // the de-dup shortcut when another trigger already produced a
    // full body.
    if !job.fail_fast && matches!(job.target, Target::Table(_)) && already_sealed(job) {
        // A duplicate trigger, or a seal already published by another
        // path: discard the built temp generation. Leaving it behind
        // would make this node's on-disk file set differ from peers that
        // never built the redundant generation.
        let _ = std::fs::remove_dir_all(&built.tmp_dir);
        return Ok(crate::cluster::SealOutcome {
            date: Some(job.date),
            rows: job.fence.rows,
            symbols: 0,
            generation: job.fence.generation.clone(),
            already_sealed: true,
            elapsed_ms: started.elapsed().as_millis() as u64,
        });
    }
    // Bulk late-tail merge OUTSIDE every guard: rows already appended
    // past the fence are copied into the temp generation now (the
    // fence check below re-validates generation/layout/tombstones
    // under the guard and falls back to a rebuild on any mismatch, and
    // the worker discards the temp dir on every non-publishing
    // outcome). Only the rows appended during this copy are merged
    // under the writers guard, keeping the publish itself short even
    // when the late tail is large.
    let mut merged_to = job.fence.rows;
    if let Ok(current) = fence_of(&job.root, table, job.fence.schema_version) {
        if same_state(&job.fence, &current) && current.rows > job.fence.rows {
            crate::cluster::merge_tail(&built, &job.schema, job.fence.rows, current.rows)
                .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
            merged_to = current.rows;
        }
    }
    // Whole-statement writers (standalone appends) publish watermarks
    // computed against the pre-vacuum count; hold the handle commit
    // guard across the short publish + watermark adjustment, exactly
    // like the inline seal path, so no statement watermark can be
    // published across the flip. Lock order: commit → seal_publish →
    // writers (append paths take commit → writers; snapshots take
    // seal_publish → writers; no path reverses). Standalone
    // Table-target jobs resolve their catalog handle from the
    // registry so they take the same guard; with no handle
    // registered (raw `Table` API use) there is no catalog
    // watermark to protect and the flip proceeds unguarded by
    // commit (writers + seal_publish still serialize it).
    // Prefer the currently-registered handle over the one carried by
    // the job: a job queued by a since-dropped engine still publishes
    // after a reopen on the same root, and taking the carried (old)
    // handle's commit guard / cache invalidation would leave the live
    // handle's snapshot cache pointing at the pre-flip generation
    // (stale template reuse -> layout-change errors or, if the flip
    // lands mid-mutation, tombstone bits in wrong coordinates).
    let guard_handle: Option<Arc<crate::sql::catalog::TableHandle>> = lookup_handle(&job.root)
        .or_else(|| match &job.target {
            Target::Handle(handle, _) => Some(Arc::clone(handle)),
            Target::Table(_) => None,
        });
    let _commit = guard_handle.as_ref().map(|h| h.commit_guard());
    // Serialize the generation flip against snapshot file walks. Take
    // this BEFORE the writers guard: `create_snapshot` also takes
    // seal_publish before its flush (writers), so the lock order is
    // consistent and cannot deadlock.
    let _seal_pub = crate::cluster::seal_publish_guard();
    // Hold the handle publish gate (write) across flip + invalidate
    // + watermark adjustment: snapshot acquisition takes it read-
    // shared, so a reader either pins the whole pre-flip state
    // (old generation + live tombstone pointer + pre-vacuum
    // watermark) or starts only after the adjustment (new
    // generation + post-vacuum watermark) — never a straddle
    // (old generation with the pointer already removed leaks
    // tombstones; new generation with the stale watermark reads
    // as visible > physical corruption). Lock order:
    // commit → seal_publish → publish_gate → writers, matching
    // ALTER publish and snapshot creation.
    let _pub_gate = guard_handle.as_ref().map(|h| h.publish_write_guard());
    let outcome = table.with_writers_for_seal(job.date, || {
        // Re-check under the commit guard: an ALTER swap takes the
        // same lock, so retiring between the bulk merge and here
        // must still cancel the flip.
        if target_retired(job) || guard_handle.as_ref().is_some_and(|h| h.is_retired()) {
            return Err(PublishError::Fence);
        }
        let current = fence_of(&job.root, table, job.fence.schema_version)
            .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
        if !same_state(&job.fence, &current) {
            return Err(PublishError::Fence);
        }
        if current.rows < job.fence.rows {
            return Err(PublishError::Fence);
        }
        // Late plain appends merge as tail — tombstoned fences too:
        // the built body already filtered the fence's tombstones
        // (their bits address only rows below the fence; no DELETE
        // can apply before this publish), and tail rows carry no
        // tombstone bits. Rebuilding over fence+tail would sort the
        // tail into the body here while a peer publishing first keeps
        // it as tail: timing-dependent bytes. A shrink below the
        // pre-merged range (truncate/rollback) invalidates the build.
        if current.rows < merged_to {
            return Err(PublishError::Fence);
        }
        let tail = if current.rows > merged_to {
            Some((merged_to, current.rows))
        } else {
            None
        };
        // #307 (decision 2): the publish flip below must never point
        // `CURRENT` at a generation in a partition with no
        // `.schema`. The zero-row fence no longer reaches here, but
        // a partition whose schema file is missing/empty while rows
        // exist (torn creation) gets its schema written — with the
        // job's fenced table id/version, exactly like
        // `Table::seal_partition` — before `CURRENT` is published.
        let schema_file = job.root.join(".schema");
        if !schema_file.exists() || crate::types::schema_file_is_empty(&schema_file) {
            crate::types::write_schema_file_with_header(
                &schema_file,
                &job.schema,
                table.table_id(),
                job.fence.schema_version,
            )
            .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
        }
        crate::cluster::publish_built_generation(
            &job.root,
            &job.schema,
            &job.cluster_col,
            built,
            tail,
            job.fail_fast,
        )
        .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))
    });
    let mut outcome = outcome?;
    outcome.date = Some(job.date);
    outcome.elapsed_ms = started.elapsed().as_millis() as u64;
    if let Some(handle) = &guard_handle {
        handle.invalidate_date_bg(job.date);
        if let Some(deleted) = &job.fence.deleted {
            // Count tombstones over the PRE-seal physical row set
            // (`fence.rows`), exactly like the inline catalog path: a
            // tombstone at the last position is not "below" the
            // survivor count but must still drop the watermark. Drop
            // it from the CURRENT published count, not the
            // schedule-time one: late appends published during the
            // build are already in the current count and are live
            // tail rows that must stay visible. (Replicated
            // same-partition appends cannot publish across this
            // adjustment: they wait out the vacuum publish. Standalone
            // statements are excluded by the commit guard above.)
            let below = deleted.deleted_below(job.fence.rows);
            if below > 0 {
                if let Ok(current_visible) = handle.row_count_for_date_gated(job.date) {
                    // The publish gate is already held (see above);
                    // the gated setter must not re-take it.
                    handle.set_visible_count_gated(job.date, current_visible.saturating_sub(below));
                }
            }
        }
    }
    Ok(outcome)
}

/// All fence fields except `rows` must be identical; `rows` is handled by
/// the tail-merge / rebuild decision in `publish`.
fn same_state(a: &Fence, b: &Fence) -> bool {
    a.generation == b.generation
        && a.layout == b.layout
        && a.deleted == b.deleted
        && a.updated == b.updated
        && a.schema_version == b.schema_version
}

fn stats_add(f: impl FnOnce(&mut BgSealStats)) {
    let mut state = coord().state.lock().expect("bg-seal state");
    f(&mut state.stats);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal(done: bool, error: Option<(std::io::ErrorKind, String)>) -> DoneSignal {
        Arc::new((Mutex::new(SealDone { done, error }), Condvar::new()))
    }

    /// The seal-watermark clamp may only be released on a
    /// successful settle. Releasing on failure (the previous
    /// behavior) let a checkpoint advance `seal_synced_seq` past
    /// a seal record whose publish never landed, and retention
    /// could then purge the record — the publish's redo — while
    /// peers sealed normally: silent layout divergence.
    #[test]
    fn settled_ok_requires_done_without_error() {
        assert!(!settled_ok(&signal(false, None)), "in flight");
        assert!(
            settled_ok(&signal(true, None)),
            "published / deterministic no-op settles ok"
        );
        assert!(
            !settled_ok(&signal(
                true,
                Some((std::io::ErrorKind::Other, "boom".into()))
            )),
            "failed settle must keep the clamp for restart replay"
        );
        assert!(
            !settled_ok(&signal(
                false,
                Some((std::io::ErrorKind::Other, "boom".into()))
            )),
            "error recorded but not done is not settled"
        );
    }

    /// #101: the bounded settle must return `false` promptly when a
    /// job never settles (the unbounded form would hang the Raft
    /// snapshot build — and with it the core — forever), and `true`
    /// once the job settles.
    #[test]
    fn wait_all_settled_bounded_times_out_and_then_settles() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().to_path_buf();
        let date = crate::types::Date::parse("2026.12.11").expect("date");
        let part = root.join("2026.12.11").join("t");
        let done = signal(false, None);
        {
            let mut state = coord().state.lock().expect("bg-seal state");
            state.slots.insert(
                (part.clone(), date),
                Slot {
                    generation: 0,
                    engine_root: root.clone(),
                    done: Arc::clone(&done),
                    vacuum: 0,
                    queued: true,
                    last_record_seq: 0,
                },
            );
        }
        // Cleanup even if an assert below panics.
        struct Cleanup(PathBuf, crate::types::Date);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = coord()
                    .state
                    .lock()
                    .map(|mut s| s.slots.remove(&(self.0.clone(), self.1)));
            }
        }
        let _cleanup = Cleanup(part.clone(), date);
        let t0 = Instant::now();
        assert!(
            !wait_all_settled_bounded(&root, Duration::from_millis(200)),
            "unsettled job must exhaust the bound and report false"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "bounded wait took {:?}; bound not honoured",
            t0.elapsed()
        );
        {
            let (lock, cv) = &*done;
            lock.lock().expect("done").done = true;
            cv.notify_all();
        }
        assert!(
            wait_all_settled_bounded(&root, Duration::from_secs(5)),
            "settled job must report true"
        );
        assert!(
            wait_all_settled_bounded(&root.join("absent"), Duration::from_millis(50)),
            "no jobs under root settles immediately"
        );
    }

    /// #404 F4: requeue backoff grows from the inline-budget exit
    /// (50 ms at attempt 5) and caps at 1 s, so a persistently
    /// failing record job retries forever without spinning the
    /// worker or flooding the log.
    #[test]
    fn requeue_backoff_grows_and_caps() {
        assert_eq!(requeue_backoff_ms(5), 50);
        assert_eq!(requeue_backoff_ms(6), 100);
        assert_eq!(requeue_backoff_ms(7), 200);
        assert_eq!(requeue_backoff_ms(8), 400);
        assert_eq!(requeue_backoff_ms(9), 800);
        assert_eq!(requeue_backoff_ms(10), 1000);
        assert_eq!(requeue_backoff_ms(1_000), 1000);
    }

    /// #490: the record-job ceiling is measured from the FIRST
    /// failure (stamping is idempotent across retries/requeues)
    /// and hits exactly at `RECORD_JOB_CEILING`, never before.
    #[test]
    fn ceiling_measures_from_first_failure() {
        let mut first: Option<Instant> = None;
        assert!(!ceiling_hit(first, Instant::now()), "no failure, no hit");
        note_first_failure(&mut first);
        let t0 = first.expect("first failure stamped");
        note_first_failure(&mut first);
        assert_eq!(first, Some(t0), "second failure must not restamp");
        assert!(!ceiling_hit(first, t0));
        assert!(!ceiling_hit(
            first,
            t0 + RECORD_JOB_CEILING - Duration::from_millis(1)
        ));
        assert!(ceiling_hit(first, t0 + RECORD_JOB_CEILING));
        assert!(ceiling_hit(
            first,
            t0 + RECORD_JOB_CEILING + Duration::from_secs(60)
        ));
    }

    fn seal_heal_schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef::new("ts", crate::types::ColumnType::Timestamp).expect("ts def"),
            ColumnDef::new("sym", crate::types::ColumnType::Symbol).expect("sym def"),
            ColumnDef::new("px", crate::types::ColumnType::Float).expect("px def"),
        ]
    }

    fn write_heal_col(dir: &Path, name: &str, bytes: &[u8]) {
        std::fs::create_dir_all(dir).expect("mkdir");
        std::fs::write(dir.join(name), bytes).expect("write col");
    }

    /// Raw partition sealed (epoch 1), then compressed (epoch 2):
    /// the live `.layout` carries the CONTENT `body_crc` of the raw
    /// sealed body plus the compress `codec_crc`. With
    /// `seal_first == false` the raw body stays unsealed when
    /// compressed (no `.parted` index), for the build-path tests.
    fn sealed_then_compressed(
        root: &Path,
        rows: usize,
        seal_first: bool,
    ) -> (Vec<ColumnDef>, LayoutDesc, String) {
        let schema = seal_heal_schema();
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut px = Vec::new();
        for i in 0..rows {
            ts.extend_from_slice(
                &(1_700_000_000_000_000_000i64 + i as i64 * 1_000_000).to_le_bytes(),
            );
            sym.extend_from_slice(&(((i * 37) % 100) as u32).to_le_bytes());
            px.extend_from_slice(&(100.0 + (i % 100) as f64 * 0.01).to_le_bytes());
        }
        write_heal_col(root, "ts", &ts);
        write_heal_col(root, "sym", &sym);
        write_heal_col(root, "px", &px);
        if seal_first {
            crate::cluster::seal_partition_dir(root, &schema, "sym").expect("seal raw body");
        }
        std::fs::write(root.join(".closed"), b"").expect("closed marker");
        crate::compression::compress_partition_dir(
            root,
            &schema,
            &crate::compression::CompressOptions {
                suite: crate::compress::SuiteConfig {
                    min_bytes: 1024,
                    ..crate::compress::DEFAULT_SUITE
                },
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress sealed body");
        let live = crate::partition::current_layout_desc(root).expect("live desc");
        let gen = std::fs::read_to_string(root.join(crate::partition::CURRENT_FILE))
            .expect("CURRENT")
            .trim()
            .to_string();
        (schema, live, gen)
    }

    fn heal_fence(gen: &str, rows: usize, layout: LayoutDesc, expected: u64) -> Fence {
        Fence {
            generation: gen.to_string(),
            rows,
            layout,
            deleted: None,
            updated: None,
            schema_version: 0,
            target_rows: Some(rows),
            expected_epoch: Some(expected),
        }
    }

    /// The core false positive: a healthy COMPRESSED generation at
    /// `expected - 1` must not be read as a torn seal publish. The
    /// derived run-based `body_crc` never equals the persisted
    /// content CRC, so the heal must leave `.layout`/`CURRENT`
    /// untouched and let the job build for real.
    #[test]
    fn heal_torn_publish_at_ignores_compressed_generation() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        let rows = 5_000usize;
        let (schema, live, gen) = sealed_then_compressed(&root, rows, true);
        assert_ne!(live.codec_crc, 0, "fixture generation must be compressed");
        // Precondition that makes the old heal fire: run-based and
        // content CRCs genuinely differ on this fixture.
        let storage = crate::partition::resolve_storage_dir(&root);
        let parted = crate::attributes::PartedIndex::load(&storage, "sym")
            .expect("parted load")
            .expect("parted present");
        let run_based = crate::partition::body_crc(
            parted.offsets(),
            &crate::partition::dictionary_strings(&root),
        );
        assert_ne!(run_based, live.body_crc, "fixture CRCs must differ");

        let expected = live.epoch + 1;
        let fence = heal_fence(&gen, rows, live, expected);
        assert!(
            !heal_torn_publish_at(&root, "sym", &schema, &fence, expected),
            "healthy compressed generation must not heal"
        );
        assert_eq!(
            crate::partition::current_layout_desc(&root).expect("desc after heal"),
            live,
            ".layout must be unchanged (no descriptor-only epoch bump)"
        );
        assert_eq!(
            std::fs::read_to_string(root.join(crate::partition::CURRENT_FILE))
                .expect("CURRENT")
                .trim(),
            gen,
            "no generation may be published by the heal"
        );
    }

    /// The settle predicate: only the already-sealed-clean
    /// compressed shape settles as a no-op (inline fast-path parity);
    /// a compressed-but-unsealed body must build for real.
    #[test]
    fn compressed_already_sealed_only_when_sealed_clean() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let rows = 5_000usize;

        let sealed_root = dir.path().join("2026.01.01").join("t");
        let (schema, live, gen) = sealed_then_compressed(&sealed_root, rows, true);
        let fence = heal_fence(&gen, rows, live, live.epoch + 1);
        assert!(
            compressed_already_sealed(&sealed_root, &schema, "sym", &fence),
            "sealed-clean compressed generation must settle"
        );

        let unsealed_root = dir.path().join("2026.01.02").join("t");
        let (schema2, live2, gen2) = sealed_then_compressed(&unsealed_root, rows, false);
        let fence2 = heal_fence(&gen2, rows, live2, live2.epoch + 1);
        assert!(
            !compressed_already_sealed(&unsealed_root, &schema2, "sym", &fence2),
            "compressed-but-unsealed generation must not settle"
        );
    }

    /// The bg build over a compressed source materialises a decoded
    /// mirror and publishes exactly what an inline seal publishes:
    /// a new RAW generation at `epoch + 1` whose descriptor carries
    /// the body-content CRC and `codec_crc == 0`. Exercised on a
    /// compressed-but-unsealed body (the clean case settles before
    /// ever building, see the predicate test above).
    #[test]
    fn bg_build_over_compressed_publishes_raw_sealed_generation() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        let rows = 5_000usize;
        let (schema, live, gen) = sealed_then_compressed(&root, rows, false);
        assert_ne!(live.codec_crc, 0, "fixture generation must be compressed");
        let expected_epoch = live.epoch + 1;

        let built = crate::cluster::build_sealed_generation(&root, &schema, "sym", rows, false)
            .expect("build over compressed source");
        assert!(
            built.decoded_dir.is_some(),
            "compressed source must build from a decoded mirror"
        );
        // Edge: a tail past the mirror snapshot must refuse loudly,
        // never silently drop rows the mirror does not hold.
        let tail_err = crate::cluster::merge_tail(&built, &schema, rows, rows + 1)
            .expect_err("tail past decoded mirror must refuse");
        assert!(
            tail_err.to_string().contains("decoded mirror"),
            "unexpected tail error: {tail_err}"
        );

        let out =
            crate::cluster::publish_built_generation(&root, &schema, "sym", built, None, false)
                .expect("publish over compressed source");
        assert_eq!(out.rows, rows);
        let storage = crate::partition::resolve_storage_dir(&root);
        assert!(
            !crate::compression::generation_is_compressed(&storage),
            "sealed output generation must be raw"
        );
        let desc = crate::partition::current_layout_desc(&root).expect("published desc");
        assert_eq!(desc.epoch, expected_epoch, "publish at prev_epoch + 1");
        assert_eq!(desc.codec_crc, 0, "raw generation keeps v1 descriptor");
        assert_eq!(desc.body_rows, rows as u64);
        assert_eq!(
            desc.body_crc,
            crate::partition::body_content_crc(&storage, &schema, rows as u64)
                .expect("content crc"),
            "published body_crc must be the full-body content CRC"
        );
        let sym_bytes = std::fs::read(storage.join("sym")).expect("sealed sym");
        let syms: Vec<u32> = sym_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect();
        assert_eq!(syms.len(), rows);
        assert!(
            syms.windows(2).all(|w| w[0] <= w[1]),
            "sealed body must be clustered by symbol"
        );
        assert!(
            !root.join(&gen).exists(),
            "superseded compressed generation must be removed"
        );
        let leftovers: Vec<String> = std::fs::read_dir(&root)
            .expect("root entries")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".seal-decoded"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "decoded mirror leftovers: {leftovers:?}"
        );
    }

    /// Negative control for the compressed recognition: a genuinely
    /// torn RAW seal publish (CURRENT flipped, root `.layout` not
    /// yet written, generation marker fsynced) still heals, writes
    /// the marker's exact descriptor, and publishes no new generation.
    #[test]
    fn heal_torn_publish_at_completes_raw_torn_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        let schema = seal_heal_schema();
        let syms: Vec<u32> = (0..64u32).map(|i| (i * 37) % 7).collect();
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut px = Vec::new();
        for (i, s) in syms.iter().enumerate() {
            ts.extend_from_slice(&(5000i64 - i as i64 * 10).to_le_bytes());
            sym.extend_from_slice(&s.to_le_bytes());
            px.extend_from_slice(&(i as f64).to_le_bytes());
        }
        write_heal_col(&root, "ts", &ts);
        write_heal_col(&root, "sym", &sym);
        write_heal_col(&root, "px", &px);
        let pre = LayoutDesc {
            epoch: 1,
            body_rows: 0,
            parted_crc: 0,
            body_crc: 0,
            codec_crc: 0,
        };
        pre.write_atomic(&root).expect("pre-seal layout");

        let built =
            crate::cluster::build_sealed_generation(&root, &schema, "sym", syms.len(), false)
                .expect("build");
        let marker = crate::cluster::layout_desc_for_body(
            &root,
            2,
            &built.offsets,
            built.body_rows,
            built.body_crc,
        );
        let gen_name = built.gen_name.clone();
        let gen_dir = root.join(&gen_name);
        std::fs::rename(&built.tmp_dir, &gen_dir).expect("flip generation into place");
        std::fs::write(
            root.join(crate::partition::CURRENT_FILE),
            format!("{gen_name}\n"),
        )
        .expect("flip CURRENT");
        marker.write_atomic(&gen_dir).expect("generation marker");
        drop(built);

        let fence = heal_fence("", syms.len(), pre, 2);
        assert!(
            heal_torn_publish_at(&root, "sym", &schema, &fence, 2),
            "torn raw publish must heal"
        );
        assert_eq!(
            crate::partition::current_layout_desc(&root).expect("healed desc"),
            marker,
            "heal must persist the marker descriptor exactly"
        );
        let gens: Vec<String> = std::fs::read_dir(&root)
            .expect("root entries")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("gen-"))
            .collect();
        assert_eq!(gens, vec![gen_name], "heal must not publish a generation");
    }

    /// Issue #361 (remaining producer): a torn seal publish over a
    /// single-symbol body heals `.attrs` from the parted offsets
    /// (slice-triviality => `sorted ts 1`), but appends that landed
    /// as a tail past `body_rows` between the flip and the heal can
    /// break global ts order. The heal must certify body + live tail,
    /// so an out-of-order tail row clears the claim. (The publish-site
    /// certification in `publish_built_generation` uses the same rule.)
    #[test]
    fn heal_torn_publish_at_tail_append_clears_sorted_claim() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        let schema = seal_heal_schema();
        // One symbol only; descending ts input (seal sorts the slice).
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut px = Vec::new();
        for i in 0..8i64 {
            ts.extend_from_slice(&(8000i64 - i * 100).to_le_bytes());
            sym.extend_from_slice(&0u32.to_le_bytes());
            px.extend_from_slice(&(i as f64).to_le_bytes());
        }
        write_heal_col(&root, "ts", &ts);
        write_heal_col(&root, "sym", &sym);
        write_heal_col(&root, "px", &px);
        let pre = LayoutDesc {
            epoch: 1,
            body_rows: 0,
            parted_crc: 0,
            body_crc: 0,
            codec_crc: 0,
        };
        pre.write_atomic(&root).expect("pre-seal layout");

        let built = crate::cluster::build_sealed_generation(&root, &schema, "sym", 8, false)
            .expect("build");
        let marker = crate::cluster::layout_desc_for_body(
            &root,
            2,
            &built.offsets,
            built.body_rows,
            built.body_crc,
        );
        let gen_name = built.gen_name.clone();
        let gen_dir = root.join(&gen_name);
        std::fs::rename(&built.tmp_dir, &gen_dir).expect("flip generation into place");
        std::fs::write(
            root.join(crate::partition::CURRENT_FILE),
            format!("{gen_name}\n"),
        )
        .expect("flip CURRENT");
        marker.write_atomic(&gen_dir).expect("generation marker");
        drop(built);

        // Tail row appended to the live (torn) generation before the
        // heal runs: ts=0 is below the sealed body's last ts (8000).
        {
            use std::io::Write as _;
            let mut opts = std::fs::OpenOptions::new();
            opts.append(true).write(true);
            for (name, bytes) in [
                ("ts", 0i64.to_le_bytes().to_vec()),
                ("sym", 0u32.to_le_bytes().to_vec()),
                ("px", 9.0f64.to_le_bytes().to_vec()),
            ] {
                let mut f = opts.open(gen_dir.join(name)).expect("open tail");
                f.write_all(&bytes).expect("append tail");
            }
        }

        let fence = heal_fence("", 8, pre, 2);
        assert!(
            heal_torn_publish_at(&root, "sym", &schema, &fence, 2),
            "torn raw publish must heal"
        );
        let flags = crate::attributes::read_attrs(&root).expect(".attrs after heal");
        assert_eq!(
            flags.get("ts"),
            Some(&false),
            "heal must not claim sorted over an out-of-order tail (flags={flags:?})"
        );
        assert_eq!(
            crate::attributes::read_cluster(&root).as_deref(),
            Some("sym"),
            "heal keeps the cluster line"
        );
    }

    /// #359: a heal must never fire over a generation that still
    /// carries a live tombstone (or UPDATE overlay) at fence time.
    /// Completing the descriptor would make the pointer inert and
    /// GC it, resurrecting the masked rows — exactly the deleted
    /// COPY tail row past a stale sealed body. The job must fall
    /// through to a real build, which filters the rows.
    #[test]
    fn heal_torn_publish_at_refuses_live_tombstone_fence() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        let schema = seal_heal_schema();
        let syms: Vec<u32> = (0..8u32).map(|i| i % 2).collect();
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut px = Vec::new();
        for (i, s) in syms.iter().enumerate() {
            ts.extend_from_slice(&(5000i64 - i as i64 * 10).to_le_bytes());
            sym.extend_from_slice(&s.to_le_bytes());
            px.extend_from_slice(&(i as f64).to_le_bytes());
        }
        write_heal_col(&root, "ts", &ts);
        write_heal_col(&root, "sym", &sym);
        write_heal_col(&root, "px", &px);
        // Sealed body of 1 row (epoch 1) with a tail row past it,
        // the #359 shape: descriptor mismatch alone must not heal.
        let live = LayoutDesc {
            epoch: 1,
            body_rows: 1,
            parted_crc: 0x1111_1111,
            body_crc: 0x2222_2222,
            codec_crc: 0,
        };
        live.write_atomic(&root).expect("live layout");
        let storage = crate::partition::resolve_storage_dir(&root);
        let gen_dir = root.join("gen-000002");
        std::fs::create_dir_all(&gen_dir).expect("gen dir");
        std::fs::write(root.join(crate::partition::CURRENT_FILE), "gen-000002\n").expect("CURRENT");
        for name in ["ts", "sym", "px"] {
            std::fs::copy(root.join(name), gen_dir.join(name)).expect("copy col");
        }
        let parted =
            crate::attributes::PartedIndex::new(vec![0, 1, 1, 1], 1, 2).expect("valid parted");
        parted.save(&storage, "sym").expect("save parted");

        // Fence over 2 physical rows with row 1 tombstoned: the
        // survivor count (1) equals the stale sealed body, which
        // is precisely the false-positive precondition.
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b10;
        let mut fence = heal_fence("gen-000002", 2, live, 2);
        fence.deleted = Some(Arc::new(DeletedState {
            txid: 7,
            gen_name: "gen-000002".into(),
            layout: live,
            snapshot_end: 2,
            deleted_count: 1,
            bitmap: Arc::from(bitmap.into_boxed_slice()),
        }));
        assert!(
            !heal_torn_publish_at(&root, "sym", &schema, &fence, 2),
            "live tombstone at fence time must refuse the heal (#359)"
        );
        assert_eq!(
            crate::partition::current_layout_desc(&root).expect("desc after heal"),
            live,
            ".layout must be unchanged when the heal refuses"
        );
    }

    /// #498: a seal job for a TIERED (warm) partition must register
    /// its seal-watermark clamp on the owning engine's replication
    /// state. The partition root lives under the warm tier root, a
    /// SIBLING of the engine data root — never under it — so
    /// resolving the state by `part_root.starts_with(engine_root)`
    /// alone registers nothing: the next checkpoint's
    /// `mark_synced_to` then advances `seal_synced_seq` past the
    /// seal record while its publish is still queued, a restart
    /// replays the record as already-published (`is_on_disk` vs the
    /// seal floor), the publish is lost for good, and the first
    /// post-seal Append diverges against the pre-seal layout
    /// (rehearsal2-316 kill9-follower104: `trades` 2026.11.10
    /// start_row=1465, follower failed-stop). Resolution must
    /// follow the registered tier (sync) roots, like the
    /// checkpoint fsync set does.
    #[test]
    fn tiered_partition_registers_seal_clamp_498() {
        use crate::repl::state::{ReplConfig, ReplMode, ReplState};
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("data");
        let warm = dir.path().join("warm");
        std::fs::create_dir_all(&hot).expect("hot root");
        std::fs::create_dir_all(&warm).expect("warm root");
        let state = Arc::new(
            ReplState::new(
                hot.clone(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "div498-tier-clamp".to_string(),
                    ..Default::default()
                },
            )
            .expect("repl state"),
        );
        register_repl_state(hot.clone(), &state);
        state.set_sync_roots(vec![warm.clone()]);

        // Tiered partition: warm/<date>/<table>, NOT under `hot`.
        let warm_part = warm.join("2026.11.10").join("trades");
        note_seal_pending_for(&warm_part, 50);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(50),
            "tiered seal job must register its pending clamp (#498)"
        );
        // Certification must clamp seal_synced below the pending
        // record even as the data watermark advances past it
        // (the data watermark legitimately covers the record;
        // the Raft re-delivery bound clamps by the seal
        // watermark instead — #498 round 2, `applied_state`).
        state.set_applied(60).expect("set applied");
        state.mark_synced_to(60).expect("mark synced");
        assert_eq!(state.persisted_synced_seq(), 60);
        assert_eq!(
            state.persisted_seal_synced_seq(),
            49,
            "seal watermark must stay below the unpublished seal record (#498)"
        );
        // Settle releases exactly this job's clamp share.
        note_seal_published_for(&warm_part, 50);
        assert_eq!(state.lowest_pending_seal_seq(), None);
        state.mark_synced_to(60).expect("mark synced after settle");
        assert_eq!(
            state.persisted_seal_synced_seq(),
            60,
            "published seal record certifies on the next checkpoint"
        );
        assert_eq!(state.persisted_synced_seq(), 60);

        // Hot-tier partitions keep resolving by the engine root.
        let hot_part = hot.join("2026.11.10").join("trades");
        note_seal_pending_for(&hot_part, 70);
        assert_eq!(state.lowest_pending_seal_seq(), Some(70));
        note_seal_published_for(&hot_part, 70);
        assert_eq!(state.lowest_pending_seal_seq(), None);
    }
}
