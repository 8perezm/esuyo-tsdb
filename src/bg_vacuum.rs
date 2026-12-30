//! Background vacuum worker (DELETE design §9.5), mirroring
//! [`crate::bg_seal`]: the expensive survivor rewrite runs lock-free
//! on a single worker; only the short publish takes commit →
//! seal_publish → publish gate → writers guards. INSERTs keep
//! flowing during the build; same-partition appends wait out a
//! pending *vacuuming* publish via [`wait_pending_vacuum`] (the
//! publish shrinks the physical row count coordinates address).
//!
//! Replication: a logged `VacuumPartition` record schedules the same
//! deterministic build on every node (slot dedup by record seq).
//! The apply-time fence is the record's source layout + overlay
//! identities (#404 F1); there is no predicted post-state.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::table::Table;
use crate::types::{ColumnDef, Date};
use crate::vacuum::{VacuumFence, VacuumOutcome};

struct Job {
    handle: Arc<crate::sql::catalog::TableHandle>,
    table: Table,
    root: PathBuf,
    date: Date,
    schema: Vec<ColumnDef>,
    fence: VacuumFence,
    attempts: u32,
    explicit: bool,
    /// Per-date layout guard held for the whole job (detached from
    /// the scheduling thread): excludes a MOVE of `date` while the
    /// vacuum builds/publishes against `root`.
    layout: Option<crate::tiering::TierLayoutGuard>,
    done: DoneSignal,
    /// Log seq of the `VacuumPartition` record that scheduled this
    /// job (0 = standalone/explicit): clamped in the engine's seal
    /// watermark while unsettled, released by the worker (or just
    /// before the post-publish checkpoint).
    record_seq: u64,
    /// #492: this job already released its share of the record's
    /// seal-watermark clamp at the pre-checkpoint site in
    /// `process_job`; the worker settle must not release again
    /// (the clamp is counted per job, one release per job).
    clamp_released: bool,
    /// First build/publish failure of this job (#490 ceiling):
    /// the permanent-fault deadline is measured from here across
    /// requeues. `None` until the first failure.
    first_failure: Option<Instant>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BgVacuumStats {
    pub builds: u64,
    pub publishes: u64,
    pub rebuilds: u64,
    pub retries: u64,
    pub last_build_ms: u64,
    pub last_publish_ms: u64,
}

struct VacDone {
    done: bool,
    error: Option<(std::io::ErrorKind, String)>,
    outcome: Option<VacuumOutcome>,
}

fn err_tuple(e: &Error) -> (std::io::ErrorKind, String) {
    match e {
        Error::Io(io) => (io.kind(), io.to_string()),
        other => (std::io::ErrorKind::Other, format!("{other}")),
    }
}

type DoneSignal = Arc<(Mutex<VacDone>, Condvar)>;

struct Slot {
    /// Engine data root (hot root) this partition belongs to; lets
    /// `wait_all_settled` find slots after their partition moved tier.
    engine_root: PathBuf,
    done: DoneSignal,
    /// Tombstone rows the pending publish will remove (0 = no barrier).
    vacuum: u64,
    queued: bool,
    last_record_seq: u64,
}

#[derive(Default)]
struct State {
    slots: HashMap<(PathBuf, Date), Slot>,
    stats: BgVacuumStats,
    engines: Vec<std::sync::Weak<crate::Engine>>,
}

struct Coordinator {
    tx: Mutex<Option<Sender<Job>>>,
    state: Mutex<State>,
}

static COORD: std::sync::OnceLock<Coordinator> = std::sync::OnceLock::new();

fn sweep_interval() -> Duration {
    let secs: u64 = std::env::var("ESUYO_VACUUM_SWEEP_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    Duration::from_secs(secs.max(1))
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
            .name("bg-vacuum".into())
            .spawn(move || worker(rx, worker_tx))
            .expect("spawn bg-vacuum worker");
        // Periodic auto-vacuum sweep over registered engines.
        std::thread::Builder::new()
            .name("bg-vacuum-sweep".into())
            .spawn(|| loop {
                std::thread::sleep(sweep_interval());
                let engines: Vec<Arc<crate::Engine>> = {
                    let mut st = coord().state.lock().expect("bg-vacuum state");
                    st.engines.retain(|w| w.upgrade().is_some());
                    st.engines.iter().filter_map(|w| w.upgrade()).collect()
                };
                for e in engines {
                    crate::sql::exec::run_auto_vacuum_sweep(&e);
                }
            })
            .expect("spawn bg-vacuum sweep");
        c
    })
}

/// Register an engine for the periodic auto-vacuum sweep.
pub fn register_engine(engine: &Arc<crate::Engine>) {
    let mut st = coord().state.lock().expect("bg-vacuum state");
    st.engines.push(Arc::downgrade(engine));
}

/// #433: drop every registration whose engine root is `root`, so the
/// periodic sweep thread can no longer schedule vacuum work for a
/// shutting-down incarnation after its settle check. Dead weak refs
/// are pruned at the same time. Called by `RaftRuntime::shutdown`
/// before the bounded vacuum settle; re-registering is the next
/// incarnation's engine-open path.
pub fn unregister_engine_for_root(root: &Path) {
    let mut st = coord().state.lock().expect("bg-vacuum state");
    st.engines.retain(|w| {
        w.upgrade()
            .and_then(|e| e.root().map(|r| r != root))
            .unwrap_or(false)
    });
}

// Fault hooks (mirror bg_seal): 1 = before build, 2 = after build, 3 = before publish.
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_POINT: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_REACHED: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static FAIL_BUILDS: AtomicU32 = AtomicU32::new(0);
// Scope the hook to a partition root. The pause state is process-global,
// so without a scope, unrelated vacuums from other tests in the same test
// binary park at the hook and satisfy `wait_pause`, letting a test proceed
// while its own vacuum is not yet parked. Only jobs under `PAUSE_ROOT`
// park; `None` keeps the original global behaviour.
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause(point: u32) {
    set_pause_for_root(point, None);
}

/// Arm a pause hook that only affects vacuums under `root`.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause_for_root(point: u32, root: Option<&std::path::Path>) {
    *PAUSE_ROOT.lock().unwrap_or_else(|e| e.into_inner()) = root.map(std::path::Path::to_path_buf);
    PAUSE_RELEASE.store(false, Ordering::SeqCst);
    PAUSE_REACHED.store(0, Ordering::SeqCst);
    PAUSE_POINT.store(point, Ordering::SeqCst);
}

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

#[cfg(any(test, feature = "fault-inject"))]
pub fn release_pause() {
    PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub fn fail_next_build() {
    fail_next_builds(1);
}

/// Inject failures into the next `n` builds (#404 F4 tests: more
/// than the inline retry budget, so a record job must requeue
/// instead of parking as failed). `fail_next_builds(0)` clears.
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
    // Drop the scope guard before parking: holding it would serialize
    // every other vacuum worker in the process behind this one.
    let applies = {
        let scoped = PAUSE_ROOT.lock().unwrap_or_else(|e| e.into_inner());
        pause_applies(point, PAUSE_POINT.load(Ordering::SeqCst), root, &scoped)
    };
    if !applies {
        return;
    }
    PAUSE_REACHED.store(point, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !PAUSE_RELEASE.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    PAUSE_POINT.store(0, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn pause(_point: u32, _root: &std::path::Path) {}

fn fence_vacuum(fence: &VacuumFence) -> u64 {
    fence
        .deleted
        .as_ref()
        .map_or(0, |d| d.deleted_below(fence.rows) as u64)
}

fn new_done() -> DoneSignal {
    Arc::new((
        Mutex::new(VacDone {
            done: false,
            error: None,
            outcome: None,
        }),
        Condvar::new(),
    ))
}

fn schedule(
    handle: Arc<crate::sql::catalog::TableHandle>,
    table: Table,
    engine_root: PathBuf,
    root: PathBuf,
    date: Date,
    schema: Vec<ColumnDef>,
    fence: VacuumFence,
    explicit: bool,
    record_seq: u64,
    layout: Option<crate::tiering::TierLayoutGuard>,
) {
    let c = coord();
    let key = (root.clone(), date);
    let vacuum = fence_vacuum(&fence);
    let mut state = c.state.lock().expect("bg-vacuum state");
    let slot = state.slots.entry(key).or_insert_with(|| Slot {
        engine_root: engine_root.clone(),
        done: new_done(),
        vacuum: 0,
        queued: false,
        last_record_seq: 0,
    });
    // Duplicate record delivery/replay: already scheduled for this seq.
    if record_seq > 0 && record_seq <= slot.last_record_seq {
        // #492: a duplicate delivery registers NOTHING and releases
        // NOTHING — the clamp is counted per job, and this delivery
        // scheduled no job (releasing here would steal a still-
        // pending sibling's share of the same record seq). A
        // deferred-then-drained duplicate's defer registration is
        // released by the drain transfer in `sql::tx::deferred`;
        // the original job's share is released by its own worker.
        drop(state);
        return;
    }
    if record_seq > slot.last_record_seq {
        slot.last_record_seq = record_seq;
    }
    let done = new_done();
    slot.done = Arc::clone(&done);
    slot.vacuum = vacuum;
    slot.queued = true;
    drop(state);
    let part_root = root.clone();
    let job = Job {
        handle,
        table,
        root,
        date,
        schema,
        fence,
        attempts: 0,
        explicit,
        layout: layout.map(crate::tiering::TierLayoutGuard::into_detached),
        done: Arc::clone(&done),
        record_seq,
        clamp_released: false,
        first_failure: None,
    };
    // Clamp the seal watermark below this record until the worker
    // settles the job (shared registry in bg_seal).
    crate::bg_seal::note_seal_pending_for(&part_root, record_seq);
    let tx = c.tx.lock().expect("bg-vacuum tx");
    if let Some(tx) = tx.as_ref() {
        if tx.send(job).is_err() {
            let err = (
                std::io::ErrorKind::Other,
                "bg-vacuum worker unavailable".to_string(),
            );
            crate::bg_latch::latch(
                crate::bg_latch::Worker::Vacuum,
                engine_root,
                &part_root,
                date,
                record_seq,
                &err,
            );
            mark_done(&done, Some(err), None);
        }
    }
}

/// Schedule a handle vacuum (replicated jobs carry their record
/// seq for watermark clamping and slot dedup).
pub(crate) fn schedule_handle_at(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
    record_seq: u64,
) -> Result<()> {
    schedule_handle_inner(handle, date, explicit, record_seq, false)
}

/// Best-effort background auto-vacuum: skips instead of blocking when a
/// MOVE of `date` is in flight (never block under a commit/write guard).
pub(crate) fn schedule_handle_auto(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
) -> Result<()> {
    schedule_handle_inner(handle, date, false, 0, true)
}

fn schedule_handle_inner(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
    record_seq: u64,
    best_effort: bool,
) -> Result<()> {
    if handle.is_in_memory() {
        return Ok(()); // mem DELETE already reclaims at publish
    }
    let Some(table) = handle.disk_table_clone() else {
        return Ok(());
    };
    // Take the layout guard BEFORE resolving the partition root so a
    // concurrent MOVE cannot switch the tier under this job (M11).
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
    let fence = crate::vacuum::vacuum_fence_of(&root, handle.schema(), handle.schema_version())?;
    schedule(
        Arc::clone(&handle),
        table.clone(),
        table.bg_root(),
        root,
        date,
        handle.schema().to_vec(),
        fence,
        explicit,
        record_seq,
        layout,
    );
    Ok(())
}

pub(crate) fn schedule_handle(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
) -> Result<()> {
    schedule_handle_at(handle, date, explicit, 0)
}

fn signal_for(root: &Path, date: Date) -> Option<DoneSignal> {
    let state = coord().state.lock().expect("bg-vacuum state");
    state
        .slots
        .get(&(root.to_path_buf(), date))
        .map(|s| Arc::clone(&s.done))
}

fn signal_done(signal: &DoneSignal) -> bool {
    signal.0.lock().expect("bg-vacuum done").done
}

/// Non-blocking snapshot (#404 F2): whether any vacuum job for
/// `targets` is in flight right now. The explicit-VACUUM leader
/// path uses this under the write gate as its recheck guard (any
/// in-flight job means "drop the gate, settle gate-free,
/// recapture") instead of waiting for a build while holding the
/// gate.
pub(crate) fn any_inflight(root: &Path, targets: &[(String, Date)]) -> bool {
    let state = coord().state.lock().expect("bg-vacuum state");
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

fn settle_signal(
    signal: &DoneSignal,
    slice: Duration,
    check: &dyn Fn() -> Result<()>,
) -> Result<Option<(std::io::ErrorKind, String)>> {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-vacuum done");
    loop {
        if done.done {
            return Ok(done.error.clone());
        }
        let (guard, _) = cv.wait_timeout(done, slice).expect("bg-vacuum cv");
        done = guard;
        check()?;
    }
}

/// Bounded form of [`wait_all_settled`]: returns `true` when every
/// in-flight vacuum under `root` settled within `bound`, `false` when
/// the bound elapsed first (see `bg_seal::wait_all_settled_bounded`).
pub fn wait_all_settled_bounded(root: &Path, bound: Duration) -> bool {
    let deadline = std::time::Instant::now() + bound;
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-vacuum state");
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
        if std::time::Instant::now() >= deadline {
            return false;
        }
        for signal in &signals {
            // Wait on this signal in short slices, rechecking the
            // deadline between slices (settle_signal loops until
            // done regardless of slice length, so it cannot bound).
            let (lock, cv) = &**signal;
            let mut done = lock.lock().expect("bg-vacuum done");
            loop {
                if done.done {
                    break;
                }
                let remain = deadline.saturating_duration_since(std::time::Instant::now());
                if remain.is_zero() {
                    return false;
                }
                let (guard, _) = cv
                    .wait_timeout(done, remain.min(Duration::from_millis(100)))
                    .expect("bg-vacuum cv");
                done = guard;
            }
        }
    }
}

/// Wait until every in-flight vacuum under `root` settles.
pub fn wait_all_settled(root: &Path) {
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-vacuum state");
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

/// Wait only for the vacuums in flight at call time (#348): the
/// signal set is gathered once, so jobs scheduled while waiting
/// cannot extend the wait indefinitely (see
/// `bg_seal::wait_inflight_settled` for the starvation shape).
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
        let state = coord().state.lock().expect("bg-vacuum state");
        state
            .slots
            .iter()
            .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
            .map(|(_, s)| Arc::clone(&s.done))
            .filter(|sig| !signal_done(sig))
            .collect()
    };
    for signal in &signals {
        let _ = settle_signal(signal, Duration::from_millis(50), check)?;
    }
    Ok(())
}

/// Wait until every in-flight vacuum on the specific `(table, date)`
/// partitions in `targets` has settled (published or failed),
/// including jobs scheduled while waiting. Mirrors
/// `bg_seal::wait_partitions_settled`; `root` is the engine data
/// root and partition keys are `root/<date>/<table>`.
pub(crate) fn wait_partitions_settled(root: &Path, targets: &[(String, Date)]) {
    let _ = wait_partitions_settled_cancellable(root, targets, &|| Ok(()));
}

/// [`wait_partitions_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#382 round 8).
pub(crate) fn wait_partitions_settled_cancellable(
    root: &Path,
    targets: &[(String, Date)],
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    loop {
        check()?;
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-vacuum state");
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

/// Wait out pending vacuums on `targets` that will shrink row counts.
pub fn wait_pending_vacuum(root: &Path, targets: &[(String, Date)]) {
    let _ = wait_pending_vacuum_cancellable(root, targets, &|| Ok(()));
}

pub fn wait_pending_vacuum_cancellable(
    root: &Path,
    targets: &[(String, Date)],
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    loop {
        check()?;
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-vacuum state");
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

/// Wait for the newest vacuum of `(root, date)` and report its error.
pub fn wait_vacuum_result_settled(root: &Path, date: Date) -> Result<()> {
    wait_vacuum_result_settled_cancellable(root, date, &|| Ok(()))
}

/// [`wait_vacuum_result_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#496, statement paths).
pub fn wait_vacuum_result_settled_cancellable(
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

/// Wait and also fetch the published outcome (None = no-op/settled without publish).
pub fn wait_vacuum_outcome_settled(root: &Path, date: Date) -> Result<Option<VacuumOutcome>> {
    let Some(signal) = signal_for(root, date) else {
        return Ok(None);
    };
    match settle_signal(&signal, Duration::from_secs(30), &|| Ok(()))? {
        Some((kind, msg)) => Err(Error::Io(std::io::Error::new(kind, msg))),
        None => Ok(signal.0.lock().expect("bg-vacuum done").outcome.clone()),
    }
}

pub fn stats() -> BgVacuumStats {
    coord().state.lock().expect("bg-vacuum state").stats
}

fn mark_done(
    signal: &DoneSignal,
    error: Option<(std::io::ErrorKind, String)>,
    outcome: Option<VacuumOutcome>,
) {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-vacuum done");
    done.done = true;
    done.error = error;
    done.outcome = outcome;
    cv.notify_all();
}

/// Release this job's seal-watermark clamp share, exactly once
/// (#492: the clamp is counted per job; the flag keeps every other
/// settle site from releasing a second time and stealing a
/// sibling's share).
fn release_clamp(job: &mut Job) {
    if job.record_seq > 0 && !job.clamp_released {
        crate::bg_seal::note_seal_published_for(&job.root, job.record_seq);
        job.clamp_released = true;
    }
}

/// Settle `job` successfully: release its seal-watermark clamp share
/// BEFORE signalling done (#667, the same ordering as bg_seal #525).
/// The done signal is the settle contract every barrier waits on
/// (`wait_all_settled`, `wait_vacuum_result_settled`): a waiter woken
/// by it must be able to checkpoint past this record at once.
/// Releasing only afterwards in the worker-loop fallback left a
/// window in which the publish (or deterministic no-op) had settled
/// and the signal had fired but the clamp still held. Failure
/// settles (`fail`, including the worker panic path) do NOT release:
/// they latch first, and the clamp stays held for restart replay
/// (#492/#404) — that decision is likewise taken before signalling.
fn mark_done_success(job: &mut Job, outcome: Option<VacuumOutcome>) {
    release_clamp(job);
    mark_done(&job.done, None, outcome);
}

/// Whether `signal` settled successfully: done with no recorded
/// error. Only a successful settle may release the record's
/// seal-watermark clamp (see the worker).
fn settled_ok(signal: &DoneSignal) -> bool {
    let done = signal.0.lock().expect("bg-vacuum done");
    done.done && done.error.is_none()
}

/// Recorded error of the newest settled-failed vacuum under
/// `root`, if any (#332 round 5, PITR restore; see
/// `bg_seal::settled_error`).
pub fn settled_error(root: &Path) -> Option<String> {
    if let Some(e) = crate::bg_latch::error(root, Some(crate::bg_latch::Worker::Vacuum)) {
        return Some(e);
    }
    let state = coord().state.lock().expect("bg-vacuum state");
    for ((_, _), s) in state
        .slots
        .iter()
        .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
    {
        let done = s.done.0.lock().expect("bg-vacuum done");
        if done.done {
            if let Some((kind, msg)) = &done.error {
                return Some(format!("{kind:?}: {msg}"));
            }
        }
    }
    None
}

fn worker(rx: Receiver<Job>, tx: Sender<Job>) {
    for mut job in rx {
        let tx_ref = &tx;
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            process_job(&mut job, tx_ref)
        }))
        .is_err();
        if panicked {
            stats_add(|s| s.retries += 1);
            fail(
                &job,
                (
                    std::io::ErrorKind::Other,
                    "background vacuum worker panicked; see stderr".into(),
                ),
            );
        }
        // Release the seal-watermark clamp only on a successful
        // settle (publish durable or deterministic no-op). The
        // auto-seal-hold requeue path returns WITHOUT marking
        // done: the requeued job is still in flight and must stay
        // clamped (its own worker pass releases it). A failed
        // settle must also stay clamped — releasing it let a
        // checkpoint advance the seal watermark past the vacuum
        // record and retention purge its redo, diverging this
        // node's layout from the leader's silently.
        // #492/#667: exactly one release per job — a job that already
        // released at its pre-signal settle (`mark_done_success`, or
        // the pre-checkpoint publish site) must not release again
        // here (the clamp is counted per job; a second release would
        // steal a sibling's share). This fallback only covers a
        // successful settle that somehow bypassed those sites; the
        // normal success paths release BEFORE the done signal so a
        // woken waiter can certify past the record at once (#667).
        if job.record_seq > 0 && !job.clamp_released && settled_ok(&job.done) {
            crate::bg_seal::note_seal_published_for(&job.root, job.record_seq);
        }
    }
}

fn target_retired(job: &Job) -> bool {
    job.handle.is_retired()
}

fn refresh_fence(job: &mut Job) -> bool {
    if target_retired(job) {
        return false;
    }
    let schema_version = job.handle.schema_version();
    if schema_version != job.fence.schema_version {
        return false;
    }
    match crate::vacuum::vacuum_fence_of(&job.root, &job.schema, schema_version) {
        Ok(f) => {
            let vacuum = fence_vacuum(&f);
            job.fence = f;
            let mut state = coord().state.lock().expect("bg-vacuum state");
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

/// Whether a vacuum job that exhausted its inline budget
/// requeues instead of parking as failed (#404 F4): record-driven
/// jobs (`record_seq > 0`, not explicit) are the log's redo.
/// Explicit statements keep today's propagate-and-settle-failed
/// contract (their caller waits on the outcome).
fn record_job_requeues(job: &Job) -> bool {
    job.record_seq > 0 && !job.explicit
}

/// The engine root owning this job's slot (tiered partitions do not
/// live under it).
fn engine_root_of(root: &Path, date: Date) -> std::path::PathBuf {
    let state = coord().state.lock().expect("bg-vacuum state");
    match state.slots.get(&(root.to_path_buf(), date)) {
        Some(slot) => slot.engine_root.clone(),
        None => root.to_path_buf(),
    }
}

/// Drop a partition's slot so a replayed record schedules again.
pub(crate) fn forget_slot(part_root: &Path, date: Date) {
    let mut state = coord().state.lock().expect("bg-vacuum state");
    state.slots.remove(&(part_root.to_path_buf(), date));
}

/// Settle `job` FAILED, latching it first when a log record
/// scheduled it. The latch-before-signal order is the failure
/// half of the settle contract (#667): a woken waiter reads the
/// latched error with the clamp still held for restart replay
/// (never released on failure, #492/#404) — the release decision
/// is taken before the signal on every path, success included.
fn fail(job: &Job, err: (std::io::ErrorKind, String)) {
    crate::bg_latch::latch(
        crate::bg_latch::Worker::Vacuum,
        engine_root_of(&job.root, job.date),
        &job.root,
        job.date,
        job.record_seq,
        &err,
    );
    mark_done(&job.done, Some(err), None);
}

/// Re-send a copy of `job` after a capped backoff (#404 F4),
/// mirroring the auto-seal-hold requeue below: the done signal
/// stays pending (waiters keep waiting, clamp held) and the
/// worker thread stays free meanwhile.
fn requeue_job(job: &mut Job, tx: &Sender<Job>) {
    let backoff_ms = crate::bg_seal::requeue_backoff_ms(job.attempts);
    stats_add(|s| s.retries += 1);
    crate::log_line!(
        "[repl] bg vacuum job for {} at {} requeued after attempt {} (backoff {backoff_ms} ms, #404 F4)",
        job.root.display(),
        job.date,
        job.attempts
    );
    let again = Job {
        handle: Arc::clone(&job.handle),
        table: job.table.clone(),
        root: job.root.clone(),
        date: job.date,
        schema: job.schema.clone(),
        fence: job.fence.clone(),
        attempts: job.attempts,
        explicit: job.explicit,
        layout: job.layout.take(),
        done: Arc::clone(&job.done),
        record_seq: job.record_seq,
        // Requeue/hold copies are only built before any release
        // (a release is followed by success) — #492.
        clamp_released: false,
        first_failure: job.first_failure,
    };
    let txc = tx.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(backoff_ms));
        if let Err(unsent) = txc.send(again) {
            fail(
                &unsent.0,
                (
                    std::io::ErrorKind::Other,
                    "bg-vacuum worker unavailable on requeue".into(),
                ),
            );
        }
    });
}

fn process_job(job: &mut Job, tx: &Sender<Job>) {
    {
        let mut state = coord().state.lock().expect("bg-vacuum state");
        if let Some(slot) = state.slots.get_mut(&(job.root.clone(), job.date)) {
            if Arc::ptr_eq(&slot.done, &job.done) {
                slot.queued = false;
            }
        }
    }
    loop {
        if target_retired(job) {
            mark_done_success(job, None);
            return;
        }
        // #483/#484 round 4: certify in the worker, once, just
        // before the build/flip sequence — only when this publish
        // would bake live overlays (the fenced tombstones/updates
        // or a live overlay snapshot: `overlay_publish_risk`, the
        // same predicates the apply-time barrier used). A failure
        // takes the ordinary build-failure path below (inline
        // retry, requeue, #404 ceiling, latch) — never an apply
        // error, never a held publish.
        if job.record_seq > 0
            && (fence_vacuum(&job.fence) > 0
                || job.fence.updated.is_some()
                || crate::repl::apply::overlay_publish_risk(&job.handle, job.date))
        {
            if let Err(err) = crate::bg_seal::certify_before_publish(&job.root, job.record_seq) {
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                crate::bg_seal::note_first_failure(&mut job.first_failure);
                let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
                if !job.explicit && job.attempts < 5 && !hit {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail(job, err);
                return;
            }
        }
        // In-place COPY deferral, race-closing half: the schedule
        // sites check the tx registry, but a chunk can land after
        // scheduling (and after the fence). The chunk-land hold is
        // set before any tail byte lands, so observing it here (and
        // again under the publish guards) means the invisible
        // tail's recorded coordinates are still positional — a
        // vacuum flip would scramble them (commit would publish
        // against shifted rows; abort truncation would cut wrong
        // rows). Defer by requeueing behind other jobs; the done
        // signal stays pending, so explicit statements keep waiting
        // for the eventual publish exactly as they wait for a build.
        if job.handle.auto_seal_hold(job.date) {
            let again = Job {
                handle: Arc::clone(&job.handle),
                table: job.table.clone(),
                root: job.root.clone(),
                date: job.date,
                schema: job.schema.clone(),
                fence: job.fence.clone(),
                attempts: job.attempts,
                explicit: job.explicit,
                layout: job.layout.take(),
                done: Arc::clone(&job.done),
                record_seq: job.record_seq,
                clamp_released: false,
                first_failure: job.first_failure,
            };
            let txc = tx.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                let _ = txc.send(again);
            });
            return;
        }
        pause(1, &job.root);
        if consume_fail_build() {
            stats_add(|s| s.retries += 1);
            job.attempts += 1;
            crate::bg_seal::note_first_failure(&mut job.first_failure);
            let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
            let err = (
                std::io::ErrorKind::Other,
                "injected background vacuum build failure".to_string(),
            );
            if !job.explicit && job.attempts < 5 && !hit {
                std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                continue;
            }
            if record_job_requeues(job) && !hit {
                requeue_job(job, tx);
                return;
            }
            fail(job, err);
            return;
        }
        // Nothing to reclaim (standalone sweep races / idempotent replay).
        // A live UPDATE overlay is work even with zero tombstones: the
        // rewrite bakes it (UPDATE design §4.5).
        if fence_vacuum(&job.fence) == 0 && job.fence.updated.is_none() {
            mark_done_success(job, None);
            return;
        }
        let t0 = Instant::now();
        let built = crate::vacuum::build_vacuum_generation(
            &job.root,
            &job.schema,
            job.fence.clone(),
            job.explicit,
        );
        stats_add(|s| s.last_build_ms = t0.elapsed().as_millis() as u64);
        let built = match built {
            Ok(b) => b,
            Err(e) => {
                stats_add(|s| s.retries += 1);
                let msg = err_tuple(&e);
                job.attempts += 1;
                crate::bg_seal::note_first_failure(&mut job.first_failure);
                let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
                if !job.explicit && job.attempts < 5 && !hit {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail(job, msg);
                return;
            }
        };
        stats_add(|s| s.builds += 1);
        pause(2, &job.root);
        let tmp_dir = built.tmp_dir.clone();
        let decoded_dir = built.decoded_dir.clone();
        match publish(job, built) {
            Ok(outcome) => {
                if outcome.deleted_removed > 0 || job.fence.updated.is_some() {
                    // This publish is durable: release THIS job's
                    // clamp share before checkpointing so the seal
                    // watermark advances past this record once
                    // every sibling also released (#492). The flag
                    // keeps the worker settle from releasing a
                    // second time.
                    crate::bg_seal::note_seal_published_for(&job.root, job.record_seq);
                    job.clamp_released = true;
                    crate::bg_seal::checkpoint_after_vacuum(&job.root);
                }
                stats_add(|s| {
                    s.publishes += 1;
                    s.last_publish_ms = outcome.elapsed_ms;
                });
                // #667: release-before-signal for the publish-ok
                // subcase that took no deletions and baked no
                // overlay (the branch above releases only when
                // work landed); already-released jobs are a no-op.
                mark_done_success(job, Some(outcome));
                return;
            }
            Err(PublishError::Fence) => {
                let _ = std::fs::remove_dir_all(&tmp_dir);
                if let Some(d) = &decoded_dir {
                    let _ = std::fs::remove_dir_all(d);
                }
                stats_add(|s| s.rebuilds += 1);
                job.attempts += 1;
                crate::bg_seal::note_first_failure(&mut job.first_failure);
                let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
                // #404 F1: there is no predicted descriptor to diverge
                // from; a fence mismatch is a transient state change
                // (a concurrent overlay publish), so refresh and
                // rebuild against the current fence. Divergence of
                // the published bytes themselves is fenced by the
                // next positional record's full-descriptor check.
                // #490: this loop was unbounded even for record
                // jobs — a fence that keeps changing past the
                // ceiling now fails the job instead of spinning the
                // worker
                // (explicit jobs keep the immediate rebuild loop).
                if refresh_fence(job)
                    && (fence_vacuum(&job.fence) > 0 || job.fence.updated.is_some())
                {
                    if record_job_requeues(job) && hit {
                        fail(
                            job,
                            (
                                std::io::ErrorKind::Other,
                                "background vacuum: layout fence kept changing \
                                 (rebuild ceiling exceeded)"
                                    .to_string(),
                            ),
                        );
                        return;
                    }
                    continue;
                }
                mark_done_success(job, None);
                return;
            }
            Err(PublishError::Io(kind, msg)) => {
                let _ = std::fs::remove_dir_all(&tmp_dir);
                if let Some(d) = &decoded_dir {
                    let _ = std::fs::remove_dir_all(d);
                }
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                crate::bg_seal::note_first_failure(&mut job.first_failure);
                let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
                if !job.explicit && job.attempts < 5 && !hit && refresh_fence(job) {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                if record_job_requeues(job) && !hit {
                    requeue_job(job, tx);
                    return;
                }
                fail(job, (kind, msg));
                return;
            }
        }
    }
}

enum PublishError {
    Fence,
    Io(std::io::ErrorKind, String),
}

fn publish(
    job: &Job,
    mut built: crate::vacuum::BuiltVacuum,
) -> std::result::Result<VacuumOutcome, PublishError> {
    pause(3, &job.root);
    if target_retired(job) {
        return Err(PublishError::Fence);
    }
    let table = &job.table;
    // Bulk late-tail merge outside every guard (raw/open only).
    if !built.compressed {
        if let Ok(current) =
            crate::vacuum::vacuum_fence_of(&job.root, &job.schema, job.fence.schema_version)
        {
            if crate::vacuum::same_state(&job.fence, &current) && current.rows > job.fence.rows {
                crate::cluster::merge_tail_into(
                    &built.read_dir,
                    &built.tmp_dir,
                    &job.schema,
                    job.fence.rows,
                    current.rows,
                )
                .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
                built.tail_merged_to = current.rows;
            }
        }
    }
    // Prefer the currently-registered handle over the carried one
    // (same cross-engine hazard as `bg_seal::publish`): a vacuum
    // queued by a since-dropped engine must take the live handle's
    // guards and invalidate ITS snapshot cache, not the dead one's.
    let guard_handle =
        crate::bg_seal::lookup_handle(&job.root).unwrap_or_else(|| Arc::clone(&job.handle));
    let mut outcome = {
        let _commit = guard_handle.commit_guard();
        let _seal_pub = crate::cluster::seal_publish_guard();
        let _pub_gate = guard_handle.publish_write_guard();
        let outcome = table.with_writers_for_seal(job.date, || {
            if target_retired(job) {
                return Err(PublishError::Fence);
            }
            // Publish-time COPY hold recheck (see the pre-build
            // defer in process_job): a chunk that landed during
            // the build holds the partition; aborting here drops
            // the built generation and the fence-refresh loop
            // rebuilds once the tx resolves — never flip under an
            // open in-place tail.
            if guard_handle.auto_seal_hold(job.date) {
                return Err(PublishError::Fence);
            }
            let current =
                crate::vacuum::vacuum_fence_of(&job.root, &job.schema, job.fence.schema_version)
                    .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
            if !crate::vacuum::same_state(&job.fence, &current) {
                return Err(PublishError::Fence);
            }
            if current.rows < built.tail_merged_to {
                return Err(PublishError::Fence);
            }
            crate::vacuum::publish_built_vacuum(&job.root, &job.schema, built, job.explicit)
                .map_err(|e| match e {
                    Error::SchemaChanged(_) => PublishError::Fence,
                    other => PublishError::Io(err_tuple(&other).0, format!("{other}")),
                })
        });
        let outcome = outcome?;
        {
            let handle = &guard_handle;
            handle.invalidate_date_bg(job.date);
            if let Some(deleted) = &job.fence.deleted {
                let below = deleted.deleted_below(job.fence.rows);
                if below > 0 {
                    if let Ok(current_visible) = handle.row_count_for_date_gated(job.date) {
                        handle.set_visible_count_gated(
                            job.date,
                            current_visible.saturating_sub(below),
                        );
                    }
                }
            }
        }
        outcome
    };
    // Publish guards released above: the deferred superseded
    // unlink sweep (old generation + decoded mirror) runs here,
    // never under the writers guard INSERTs queue behind.
    crate::vacuum::run_superseded_cleanup(&job.root, &outcome.superseded_cleanup);
    outcome.superseded_cleanup.clear();
    Ok(outcome)
}

fn stats_add(f: impl FnOnce(&mut BgVacuumStats)) {
    let mut state = coord().state.lock().expect("bg-vacuum state");
    f(&mut state.stats);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A root-scoped pause must only park vacuums under that root.
    /// Otherwise foreign vacuums in the same test binary park at the
    /// global hook and satisfy `wait_pause` before the test's own
    /// vacuum is parked, racing the settle-barrier assertion.
    #[test]
    fn pause_hook_is_scoped_to_its_root() {
        use std::path::{Path, PathBuf};
        let scoped = Some(PathBuf::from("/engine/a"));
        assert!(pause_applies(
            2,
            2,
            Path::new("/engine/a/2026-12-11/t"),
            &scoped
        ));
        assert!(!pause_applies(
            2,
            2,
            Path::new("/engine/b/2026-12-11/t"),
            &scoped
        ));
        assert!(!pause_applies(
            2,
            0,
            Path::new("/engine/a/2026-12-11/t"),
            &scoped
        ));
        // Unscoped (`set_pause`) keeps the original global behaviour.
        assert!(pause_applies(
            2,
            2,
            Path::new("/engine/b/2026-12-11/t"),
            &None
        ));
    }

    fn signal(done: bool, error: Option<(std::io::ErrorKind, String)>) -> DoneSignal {
        Arc::new((
            Mutex::new(VacDone {
                done,
                error,
                outcome: None,
            }),
            Condvar::new(),
        ))
    }

    /// The seal-watermark clamp may only be released on a
    /// successful settle. Releasing on failure (the previous
    /// behavior) let a checkpoint advance `seal_synced_seq` past
    /// a vacuum record whose publish never landed, and retention
    /// could then purge the record — the publish's redo — while
    /// peers vacuumed normally: silent layout divergence.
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
    }

    /// #667: a successful settle must release the job's
    /// seal-watermark clamp BEFORE signalling done (the bg_seal
    /// #525 ordering). A waiter thread woken by the done signal
    /// samples the clamp at wake time and must already find it
    /// released; on the old order (signal first, release only in
    /// the worker-loop fallback afterwards) the sample could race
    /// the fallback — with a delayed fallback release it
    /// deterministically still saw the seq pending (negative
    /// control, N=1 waiter sample). Also pins exactly-once (#492):
    /// a second settle must not steal a sibling share.
    #[test]
    fn success_settle_releases_clamp_before_signal_667() {
        use crate::repl::state::{ReplConfig, ReplMode, ReplState};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = Arc::new(
            ReplState::new(
                root.clone(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "bgorder667-vacuum".to_string(),
                    ..Default::default()
                },
            )
            .expect("repl state"),
        );
        crate::bg_seal::register_repl_state(root.clone(), &state);
        let engine = Arc::new(
            crate::Engine::open_with_options(
                &root,
                crate::EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
            .expect("insert");
        let handle = engine.lookup_table("t").expect("handle");
        let table = handle.disk_table_clone().expect("disk table");
        let date = Date::new(2026, 12, 11).expect("date");
        let part_root = table.partition_path_bg(date).expect("partition root");
        let fence =
            crate::vacuum::vacuum_fence_of(&part_root, handle.schema(), handle.schema_version())
                .expect("fence");
        let mut job = Job {
            handle: Arc::clone(&handle),
            table,
            root: part_root.clone(),
            date,
            schema: handle.schema().to_vec(),
            fence,
            attempts: 0,
            explicit: false,
            layout: None,
            done: new_done(),
            record_seq: 600_667_001,
            clamp_released: false,
            first_failure: None,
        };
        // Unique large seqs: a parallel test's latched small WAL
        // seq would make `note_seal_published_for` a no-op via
        // `bg_latch::holds_seq` and mask the ordering under test.
        crate::bg_seal::note_seal_pending_for(&part_root, 600_667_001);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(600_667_001),
            "fixture: clamp registered for the job's record"
        );
        assert!(
            !crate::bg_latch::holds_seq(&part_root, 600_667_001),
            "fixture: no parallel latch may hold this seq"
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let sig = Arc::clone(&job.done);
        let st = Arc::clone(&state);
        let waiter = std::thread::spawn(move || {
            let _ = settle_signal(&sig, Duration::from_millis(50), &|| Ok(()));
            let _ = tx.send(st.lowest_pending_seal_seq());
        });
        mark_done_success(&mut job, None);
        let observed = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("waiter must wake on the done signal");
        waiter.join().expect("waiter thread");
        assert_eq!(
            observed, None,
            "waiter woken by the done signal must find the clamp already released (#667)"
        );
        assert!(job.clamp_released, "settle must flag its one release");
        // Exactly once (#492): a second settle attempt by this job
        // must not release a fresh sibling share of another seq.
        crate::bg_seal::note_seal_pending_for(&part_root, 600_667_002);
        mark_done_success(&mut job, None);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(600_667_002),
            "second settle must not release another job's clamp share (#492)"
        );
        crate::bg_seal::note_seal_published_for(&part_root, 600_667_002);
        assert_eq!(state.lowest_pending_seal_seq(), None);
        eprintln!("bgorder667 vacuum: N=1 waiter sample at signal wake observed={observed:?}");
    }
}
