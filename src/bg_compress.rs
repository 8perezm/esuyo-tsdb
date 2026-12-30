//! Background compress worker (#447), mirroring [`crate::bg_vacuum`]:
//! a logged `CompressPartition` record schedules the deterministic
//! encode+publish on a single worker instead of running it inside
//! `apply()`, so the apply loop (and, on the leader, every write
//! queued behind the gate) no longer stalls for the whole encode.
//!
//! Fence: the record's `expected_desc`/`plan_id` codec_crc is
//! verified inside `compress_partition_dir` on the in-memory encode,
//! BEFORE anything is staged or published — a node whose source
//! bytes diverge from the leader's never publishes a generation.
//! The job's settled error is recorded and the seal-watermark clamp
//! for the record seq is released only on a successful publish, so
//! a failed job keeps the record replayable (restart re-schedules
//! it) and checkpointing/snapshots never certify past it (the same
//! contract as bg_vacuum). Same-partition appends wait the job out
//! at the apply barrier (`wait_pending_compress`); other
//! partitions' records apply freely.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::partition::LayoutDesc;
use crate::table::Table;
use crate::types::{ColumnDef, Date};

struct Job {
    handle: Arc<crate::sql::catalog::TableHandle>,
    table: Table,
    root: PathBuf,
    date: Date,
    #[allow(dead_code)]
    schema: Vec<ColumnDef>,
    source_desc: LayoutDesc,
    expected_desc: LayoutDesc,
    suite: crate::compress::SuiteConfig,
    plan_id: u32,
    attempts: u32,
    /// Per-date layout guard held for the whole job (detached from
    /// the scheduling thread): excludes a MOVE of `date` while the
    /// compress builds/publishes against `root` (same guard the
    /// synchronous apply path relied on via `compress_partition_date`).
    layout: Option<crate::tiering::TierLayoutGuard>,
    done: DoneSignal,
    /// Log seq of the `CompressPartition` record that scheduled this
    /// job (0 = standalone-style): clamped in the engine's seal
    /// watermark while unsettled, released by the worker on success.
    record_seq: u64,
    /// #492: this job already released its share of the record's
    /// seal-watermark clamp in `succeed`; the worker settle must
    /// not release again (the clamp is counted per job, one
    /// release per job).
    clamp_released: bool,
    /// First build failure of this job (#490 ceiling): the
    /// permanent-fault deadline is measured from here across
    /// requeues. `None` until the first failure.
    first_failure: Option<Instant>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BgCompressStats {
    pub builds: u64,
    pub publishes: u64,
    pub retries: u64,
    pub last_build_ms: u64,
}

struct CompDone {
    done: bool,
    error: Option<(std::io::ErrorKind, String)>,
    outcome: Option<crate::compression::CompressOutcome>,
}

fn err_tuple(e: &Error) -> (std::io::ErrorKind, String) {
    match e {
        Error::Io(io) => (io.kind(), io.to_string()),
        other => (std::io::ErrorKind::Other, format!("{other}")),
    }
}

type DoneSignal = Arc<(Mutex<CompDone>, Condvar)>;

struct Slot {
    /// Engine data root (hot root) this partition belongs to; lets
    /// the wait helpers find slots after their partition moved tier.
    engine_root: PathBuf,
    done: DoneSignal,
    last_record_seq: u64,
}

#[derive(Default)]
struct State {
    slots: HashMap<(PathBuf, Date), Slot>,
    stats: BgCompressStats,
}

struct Coordinator {
    tx: Mutex<Option<std::sync::mpsc::Sender<Job>>>,
    state: Mutex<State>,
}

static COORD: std::sync::OnceLock<Coordinator> = std::sync::OnceLock::new();

// Fault hook (mirrors bg_vacuum): 1 = before build. Scoped to a
// partition root so parallel tests cannot consume each other's hook.
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_POINT: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_REACHED: AtomicU32 = AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static PAUSE_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);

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
fn pause(point: u32, root: &std::path::Path) {
    let applies = {
        let scoped = PAUSE_ROOT.lock().unwrap_or_else(|e| e.into_inner());
        PAUSE_POINT.load(Ordering::SeqCst) == point
            && scoped.as_ref().is_none_or(|t| root.starts_with(t))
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

fn coord() -> &'static Coordinator {
    COORD.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<Job>();
        let worker_tx = tx.clone();
        let c = Coordinator {
            tx: Mutex::new(Some(tx)),
            state: Mutex::new(State::default()),
        };
        std::thread::Builder::new()
            .name("bg-compress".into())
            .spawn(move || worker(rx, worker_tx))
            .expect("spawn bg-compress worker");
        c
    })
}

fn new_done() -> DoneSignal {
    Arc::new((
        Mutex::new(CompDone {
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
    source_desc: LayoutDesc,
    expected_desc: LayoutDesc,
    suite: crate::compress::SuiteConfig,
    plan_id: u32,
    record_seq: u64,
    layout: Option<crate::tiering::TierLayoutGuard>,
) {
    let c = coord();
    let key = (root.clone(), date);
    let mut state = c.state.lock().expect("bg-compress state");
    let slot = state.slots.entry(key).or_insert_with(|| Slot {
        engine_root: engine_root.clone(),
        done: new_done(),
        last_record_seq: 0,
    });
    // Duplicate record delivery/replay: already scheduled for this seq.
    if record_seq > 0 && record_seq <= slot.last_record_seq {
        // #492: a duplicate delivery registers NOTHING and releases
        // NOTHING — the clamp is counted per job, and this delivery
        // scheduled no job (releasing here would steal a still-
        // pending sibling's share of the same record seq; compress
        // has no deferred-drain path to transfer). The original
        // job's share is released by its own worker on settle.
        drop(state);
        return;
    }
    if record_seq > slot.last_record_seq {
        slot.last_record_seq = record_seq;
    }
    let done = new_done();
    slot.done = Arc::clone(&done);
    drop(state);
    let part_root = root.clone();
    let job = Job {
        handle,
        table,
        root,
        date,
        schema,
        source_desc,
        expected_desc,
        suite,
        plan_id,
        attempts: 0,
        layout: layout.map(crate::tiering::TierLayoutGuard::into_detached),
        done: Arc::clone(&done),
        record_seq,
        clamp_released: false,
        first_failure: None,
    };
    // Clamp the seal watermark below this record until the worker
    // settles the job successfully (shared registry in bg_seal).
    crate::bg_seal::note_seal_pending_for(&part_root, record_seq);
    let tx = c.tx.lock().expect("bg-compress tx");
    if let Some(tx) = tx.as_ref() {
        if tx.send(job).is_err() {
            let err = (
                std::io::ErrorKind::Other,
                "bg-compress worker unavailable".to_string(),
            );
            crate::bg_latch::latch(
                crate::bg_latch::Worker::Compress,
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

/// Schedule a replicated compress for `date`, fenced on the record's
/// source/expected descriptors and codec plan id (#447).
pub(crate) fn schedule_handle_at(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    source_desc: LayoutDesc,
    expected_desc: LayoutDesc,
    suite: u32,
    plan_id: u32,
    record_seq: u64,
) -> Result<()> {
    if handle.is_in_memory() {
        return Ok(());
    }
    let Some(table) = handle.disk_table_clone() else {
        return Ok(());
    };
    // Take the layout guard BEFORE resolving the partition root so a
    // concurrent MOVE cannot switch the tier under this job.
    let layout = table.tier_registry().map(|reg| reg.begin_layout(date));
    let root = table.partition_path_bg(date)?;
    schedule(
        Arc::clone(&handle),
        table.clone(),
        table.bg_root(),
        root,
        date,
        handle.schema().to_vec(),
        source_desc,
        expected_desc,
        crate::compress::SuiteConfig {
            suite,
            ..crate::compress::DEFAULT_SUITE
        },
        plan_id,
        record_seq,
        layout,
    );
    Ok(())
}

fn signal_for(root: &Path, date: Date) -> Option<DoneSignal> {
    let state = coord().state.lock().expect("bg-compress state");
    state
        .slots
        .get(&(root.to_path_buf(), date))
        .map(|s| Arc::clone(&s.done))
}

fn signal_done(signal: &DoneSignal) -> bool {
    signal.0.lock().expect("bg-compress done").done
}

fn settle_signal(signal: &DoneSignal, slice: Duration) {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-compress done");
    loop {
        if done.done {
            return;
        }
        let (guard, _) = cv.wait_timeout(done, slice).expect("bg-compress cv");
        done = guard;
    }
}

/// [`settle_signal`] honouring a cancellation `check` between
/// short (50 ms) wait slices (#496): statement paths settling bg
/// compress publishes abandon promptly on cancel/timeout. The
/// background job itself is unaffected.
fn settle_signal_cancellable(signal: &DoneSignal, check: &dyn Fn() -> Result<()>) -> Result<()> {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-compress done");
    loop {
        if done.done {
            return Ok(());
        }
        let (guard, _) = cv
            .wait_timeout(done, Duration::from_millis(50))
            .expect("bg-compress cv");
        done = guard;
        check()?;
    }
}

fn signals_for(engine_root: &Path, targets: &[(String, Date)]) -> Vec<DoneSignal> {
    let state = coord().state.lock().expect("bg-compress state");
    targets
        .iter()
        .filter_map(|(table, date)| {
            let Ok(date_dir) = crate::tiering::date_root_on_disk(engine_root, *date) else {
                return None;
            };
            let part = date_dir.join(table);
            state.slots.get(&(part, *date)).map(|s| Arc::clone(&s.done))
        })
        .filter(|sig| !signal_done(sig))
        .collect()
}

/// Wait until every in-flight compress on the specific `(table,
/// date)` partitions has settled (published or failed), including
/// jobs scheduled while waiting. Mirrors
/// `bg_vacuum::wait_partitions_settled`.
/// Non-blocking snapshot (#404 F2): whether any compress job for
/// `targets` is in flight right now. The explicit-SEAL/VACUUM
/// leader paths use this under the write gate as part of their
/// recheck guard (any in-flight layout job means "drop the gate,
/// settle gate-free, recapture") instead of waiting for a build
/// while holding the gate.
pub(crate) fn any_inflight(root: &Path, targets: &[(String, Date)]) -> bool {
    !signals_for(root, targets).is_empty()
}

pub(crate) fn wait_partitions_settled(root: &Path, targets: &[(String, Date)]) {
    let _ = wait_partitions_settled_cancellable(root, targets, &|| Ok(()));
}

/// [`wait_partitions_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#496, statement paths).
pub(crate) fn wait_partitions_settled_cancellable(
    root: &Path,
    targets: &[(String, Date)],
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    loop {
        check()?;
        let signals = signals_for(root, targets);
        if signals.is_empty() {
            return Ok(());
        }
        for signal in &signals {
            settle_signal_cancellable(signal, check)?;
        }
    }
}

/// Wait out pending compress jobs on `targets` (#447 apply barrier):
/// same-partition appends must land either fully before the publish
/// fence is taken or after it, never inside the encode (the build's
/// revalidation would discard it and the recorded codec fence names
/// the pre-append source). Other partitions never wait here.
pub fn wait_pending_compress(root: &Path, targets: &[(String, Date)]) {
    wait_partitions_settled(root, targets);
}

/// Wait for the in-flight compress set at call time (one-shot form,
/// like `bg_vacuum::wait_inflight_settled`).
pub fn wait_inflight_settled(root: &Path) {
    let signals: Vec<DoneSignal> = {
        let state = coord().state.lock().expect("bg-compress state");
        state
            .slots
            .iter()
            .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
            .map(|(_, s)| Arc::clone(&s.done))
            .filter(|sig| !signal_done(sig))
            .collect()
    };
    for signal in &signals {
        settle_signal(signal, Duration::from_secs(30));
    }
}

/// Bounded form of [`wait_all_settled`]: `true` when every
/// in-flight compress under `root` settled within `bound`.
pub fn wait_all_settled_bounded(root: &Path, bound: Duration) -> bool {
    let deadline = std::time::Instant::now() + bound;
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-compress state");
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
            let (lock, cv) = &**signal;
            let mut done = lock.lock().expect("bg-compress done");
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
                    .expect("bg-compress cv");
                done = guard;
            }
        }
    }
}

/// Wait until every in-flight compress under `root` settles
/// (snapshot/PITR paths, like `bg_vacuum::wait_all_settled`).
pub fn wait_all_settled(root: &Path) {
    loop {
        let signals: Vec<DoneSignal> = {
            let state = coord().state.lock().expect("bg-compress state");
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
            settle_signal(signal, Duration::from_secs(30));
        }
    }
}

/// Wait for the newest compress job of `(root, date)` and report its
/// recorded error (leader statement completion, tests).
pub fn wait_result_settled(root: &Path, date: Date) -> Result<()> {
    wait_result_settled_cancellable(root, date, &|| Ok(()))
}

/// [`wait_result_settled`] honouring a cancellation `check`
/// between short (50 ms) wait slices (#496, statement paths).
pub fn wait_result_settled_cancellable(
    root: &Path,
    date: Date,
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    let Some(signal) = signal_for(root, date) else {
        return Ok(());
    };
    settle_signal_cancellable(&signal, check)?;
    let done = signal.0.lock().expect("bg-compress done");
    match &done.error {
        Some((kind, msg)) => Err(Error::Io(std::io::Error::new(*kind, msg.clone()))),
        None => Ok(()),
    }
}

/// Recorded error of the newest settled-failed compress under
/// `root`, if any (PITR restore certification, like
/// `bg_vacuum::settled_error`).
pub fn settled_error(root: &Path) -> Option<String> {
    if let Some(e) = crate::bg_latch::error(root, Some(crate::bg_latch::Worker::Compress)) {
        return Some(e);
    }
    let state = coord().state.lock().expect("bg-compress state");
    for ((_, _), s) in state
        .slots
        .iter()
        .filter(|((r, _), s)| r.starts_with(root) || s.engine_root == root)
    {
        let done = s.done.0.lock().expect("bg-compress done");
        if done.done {
            if let Some((kind, msg)) = &done.error {
                return Some(format!("{kind:?}: {msg}"));
            }
        }
    }
    None
}

pub fn stats() -> BgCompressStats {
    coord().state.lock().expect("bg-compress state").stats
}

fn mark_done(
    signal: &DoneSignal,
    error: Option<(std::io::ErrorKind, String)>,
    outcome: Option<crate::compression::CompressOutcome>,
) {
    let (lock, cv) = &**signal;
    let mut done = lock.lock().expect("bg-compress done");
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
/// (`wait_all_settled`, `wait_result_settled`): a waiter woken by it
/// must be able to checkpoint past this record at once. Releasing
/// only afterwards in the worker-loop fallback left a window in
/// which the settle had landed and the signal had fired but the
/// clamp still held. Failure settles (`fail`, including the worker
/// panic path) do NOT release: they latch first, and the clamp stays
/// held for restart replay (#492/#404) — that decision is likewise
/// taken before signalling.
fn mark_done_success(job: &mut Job, outcome: Option<crate::compression::CompressOutcome>) {
    release_clamp(job);
    mark_done(&job.done, None, outcome);
}

/// Whether `signal` settled successfully. Only a successful settle
/// may release the record's seal-watermark clamp.
fn settled_ok(signal: &DoneSignal) -> bool {
    let done = signal.0.lock().expect("bg-compress done");
    done.done && done.error.is_none()
}

fn stats_add(f: impl FnOnce(&mut BgCompressStats)) {
    let mut state = coord().state.lock().expect("bg-compress state");
    f(&mut state.stats);
}

fn worker(rx: std::sync::mpsc::Receiver<Job>, tx: std::sync::mpsc::Sender<Job>) {
    for mut job in rx {
        let panicked =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| process_job(&mut job, &tx)))
                .is_err();
        if panicked {
            stats_add(|s| s.retries += 1);
            fail(
                &job,
                (
                    std::io::ErrorKind::Other,
                    "background compress worker panicked; see stderr".into(),
                ),
            );
        }
        // Release the clamp only on a successful settle (see
        // bg_vacuum::worker): a failed settle keeps the record
        // replayable instead of certifying past an unpublished
        // compress. #492/#667: exactly one release per job —
        // `succeed` (and `mark_done_success` on the retired path)
        // already released (and flagged) before signalling; this
        // fallback only covers a successful settle that somehow
        // bypassed those sites.
        if job.record_seq > 0 && !job.clamp_released && settled_ok(&job.done) {
            crate::bg_seal::note_seal_published_for(&job.root, job.record_seq);
        }
        let _ = &job.table;
    }
}

fn target_retired(job: &Job) -> bool {
    job.handle.is_retired()
}

fn succeed(job: &mut Job, outcome: crate::compression::CompressOutcome) {
    if job.record_seq > 0 {
        // Release THIS job's clamp share before checkpointing so
        // the watermark advances past this record once every
        // sibling released (#492; bg_vacuum order). The flag keeps
        // `mark_done_success` and the worker settle from releasing
        // a second time.
        release_clamp(job);
        crate::bg_seal::checkpoint_after_vacuum(&job.root);
    }
    stats_add(|s| s.publishes += 1);
    mark_done_success(job, Some(outcome));
}

/// Settle `job` FAILED, latching it first when a log record
/// scheduled it. The latch-before-signal order is the failure
/// half of the settle contract (#667): a woken waiter reads the
/// latched error with the clamp still held for restart replay
/// (never released on failure, #492/#404) — the release decision
/// is taken before the signal on every path, success included.
fn fail(job: &Job, msg: (std::io::ErrorKind, String)) {
    crate::bg_latch::latch(
        crate::bg_latch::Worker::Compress,
        engine_root_of(&job.root, job.date),
        &job.root,
        job.date,
        job.record_seq,
        &msg,
    );
    mark_done(&job.done, Some(msg), None);
}

/// Whether a compress job that exhausted its inline budget (or
/// hit a transient build IO error) requeues instead of parking
/// as failed (#404 F4): record-driven jobs (`record_seq > 0`) are
/// the log's redo. Codec-fence mismatches are NOT requeued — they
/// are a permanent divergence signal, settled loud with the clamp
/// held (see the `fail` sites below).
fn record_job_requeues(job: &Job) -> bool {
    job.record_seq > 0
}

/// The engine root owning this job's slot (tiered partitions do not
/// live under it).
fn engine_root_of(root: &Path, date: Date) -> std::path::PathBuf {
    let state = coord().state.lock().expect("bg-compress state");
    match state.slots.get(&(root.to_path_buf(), date)) {
        Some(slot) => slot.engine_root.clone(),
        None => root.to_path_buf(),
    }
}

/// Drop a partition's slot so a replayed record schedules again.
pub(crate) fn forget_slot(part_root: &Path, date: Date) {
    let mut state = coord().state.lock().expect("bg-compress state");
    state.slots.remove(&(part_root.to_path_buf(), date));
}

/// Re-send a copy of `job` after a capped backoff (#404 F4),
/// mirroring the auto-seal-hold requeue below: the done signal
/// stays pending (waiters keep waiting, clamp held) and the
/// worker thread stays free meanwhile.
fn requeue_job(
    job: &mut Job,
    tx: &std::sync::mpsc::Sender<Job>,
    err: &(std::io::ErrorKind, String),
) {
    let backoff_ms = crate::bg_seal::requeue_backoff_ms(job.attempts);
    stats_add(|s| s.retries += 1);
    // #483/#484 round 5: carry the failure text — a requeue with no
    // cause on a healthy node (review B1) was undiagnosable from logs.
    crate::log_line!(
        "[repl] bg compress job for {} at {} requeued after attempt {} (backoff {backoff_ms} ms, #404 F4): {:?}: {}",
        job.root.display(),
        job.date,
        job.attempts,
        err.0,
        err.1
    );
    let again = Job {
        handle: Arc::clone(&job.handle),
        table: job.table.clone(),
        root: job.root.clone(),
        date: job.date,
        schema: job.schema.clone(),
        source_desc: job.source_desc,
        expected_desc: job.expected_desc,
        suite: job.suite,
        plan_id: job.plan_id,
        attempts: job.attempts,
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
                    "bg-compress worker unavailable on requeue".into(),
                ),
            );
        }
    });
}

fn process_job(job: &mut Job, tx: &std::sync::mpsc::Sender<Job>) {
    loop {
        if target_retired(job) {
            mark_done_success(job, None);
            return;
        }
        // #483/#484 round 4: certify in the worker, once, just
        // before the encode/flip sequence — only when this publish
        // genuinely rewrites the body encoding (source != expected,
        // the apply-time barrier predicate) or live overlays would
        // be baked. A failure takes the ordinary transient-IO path
        // below (requeue with backoff, #404 ceiling, latch) — never
        // an apply error, never a held publish.
        if job.record_seq > 0
            && (job.source_desc != job.expected_desc
                || crate::repl::apply::overlay_publish_risk(&job.handle, job.date))
        {
            if let Err(err) = crate::bg_seal::certify_before_publish(&job.root, job.record_seq) {
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                crate::bg_seal::note_first_failure(&mut job.first_failure);
                if crate::bg_seal::ceiling_hit(job.first_failure, Instant::now()) {
                    fail(job, err);
                    return;
                }
                if record_job_requeues(job) {
                    requeue_job(job, tx, &err);
                    return;
                }
                fail(job, err);
                return;
            }
        }
        // In-place COPY deferral (mirrors bg_vacuum): a chunk landing
        // after scheduling holds the partition; building now would
        // encode under the invisible tail and the publish flip would
        // scramble its coordinates. Requeue behind other jobs; the
        // done signal stays pending so waiters keep waiting.
        if job.handle.auto_seal_hold(job.date) {
            let again = Job {
                handle: Arc::clone(&job.handle),
                table: job.table.clone(),
                root: job.root.clone(),
                date: job.date,
                schema: job.schema.clone(),
                source_desc: job.source_desc,
                expected_desc: job.expected_desc,
                suite: job.suite,
                plan_id: job.plan_id,
                attempts: job.attempts,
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
        let opts = crate::compression::CompressOptions {
            suite: job.suite,
            require_closed: true,
            publish_lock: Some(job.handle.commit_lock_arc()),
            expected_codec_crc: Some(job.plan_id),
        };
        let t0 = Instant::now();
        let built = job.handle.compress_partition_date(job.date, &opts);
        stats_add(|s| s.last_build_ms = t0.elapsed().as_millis() as u64);
        match built {
            Ok(outcome) => {
                stats_add(|s| s.builds += 1);
                // Post-build fence: the published (or pre-existing)
                // generation must be exactly the record's expected
                // post-state. The in-build expected-codec check
                // already refused to publish a divergent encode;
                // this covers the already-compressed race, where the
                // outcome describes a generation this job did not
                // build.
                let cur = job.handle.current_layout_desc_for_date(job.date);
                let desc_ok = match &cur {
                    Ok(cur) => {
                        *cur == job.expected_desc
                            || (outcome.already_compressed
                                && cur.codec_crc == outcome.codec_crc
                                && cur.epoch >= job.expected_desc.epoch)
                    }
                    Err(_) => false,
                };
                if outcome.codec_crc == job.plan_id && desc_ok {
                    succeed(job, outcome);
                } else {
                    fail(
                        job,
                        (
                            std::io::ErrorKind::Other,
                            format!(
                                "CompressPartition for {} at {}: published codec_crc {:08x} / layout {:?} != expected codec {:08x} / {:?}",
                                job.root.display(),
                                job.date,
                                outcome.codec_crc,
                                cur.ok(),
                                job.plan_id,
                                job.expected_desc
                            ),
                        ),
                    );
                }
                return;
            }
            Err(ref e) if matches!(e, Error::SchemaChanged(_)) => {
                // A concurrent publish changed the source while the
                // lock-free encode ran. If the expected post-state
                // already landed, this job is done; if the source is
                // still the recorded one, rebuild; anything else is
                // a genuine state change the log must fence at the
                // next positional record — fail loud (clamp kept).
                if let Ok(cur) = job.handle.current_layout_desc_for_date(job.date) {
                    if cur == job.expected_desc {
                        succeed(
                            job,
                            crate::compression::CompressOutcome {
                                rows: cur.body_rows,
                                generation: String::new(),
                                codec_crc: cur.codec_crc,
                                already_compressed: true,
                                elapsed_ms: 0,
                            },
                        );
                        return;
                    }
                    if cur == job.source_desc {
                        stats_add(|s| s.retries += 1);
                        job.attempts += 1;
                        crate::bg_seal::note_first_failure(&mut job.first_failure);
                        let hit = crate::bg_seal::ceiling_hit(job.first_failure, Instant::now());
                        if job.attempts < 5 && !hit {
                            std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                            continue;
                        }
                        if record_job_requeues(job) && !hit {
                            requeue_job(job, tx, &err_tuple(e));
                            return;
                        }
                    }
                }
                fail(job, err_tuple(e));
                return;
            }
            Err(e) => {
                // Transient IO build errors on a record job requeue
                // with backoff (#404 F4): the record is the redo and
                // must publish without a restart once the fault
                // clears (clamp held meanwhile). Codec fence
                // mismatches (CorruptColumnFile naming the expected
                // crc) and every other build error are never
                // retried here — the publish never happened, the
                // clamp stays, and the settled error is the fence
                // record for this node.
                if record_job_requeues(job) && matches!(e, Error::Io(_)) {
                    job.attempts += 1;
                    crate::bg_seal::note_first_failure(&mut job.first_failure);
                    if crate::bg_seal::ceiling_hit(job.first_failure, Instant::now()) {
                        fail(job, err_tuple(&e));
                        return;
                    }
                    requeue_job(job, tx, &err_tuple(&e));
                    return;
                }
                fail(job, err_tuple(&e));
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #667: a successful settle must release the job's
    /// seal-watermark clamp BEFORE signalling done (the bg_seal
    /// #525 ordering). A waiter thread woken by the done signal
    /// samples the clamp at wake time and must already find it
    /// released; on the old order (the retired-path settle
    /// signalled first, release only in the worker-loop fallback
    /// afterwards) the sample could race the fallback — with a
    /// delayed fallback release it deterministically still saw
    /// the seq pending (negative control, N=1 waiter sample).
    /// Also pins exactly-once (#492): a second settle must not
    /// steal a sibling share.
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
                    node_id: "bgorder667-compress".to_string(),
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
        crate::bg_seal::wait_all_settled(&root);
        let handle = engine.lookup_table("t").expect("handle");
        let table = handle.disk_table_clone().expect("disk table");
        let date = Date::new(2026, 12, 11).expect("date");
        let part_root = table.partition_path_bg(date).expect("partition root");
        let desc = handle
            .current_layout_desc_for_date(date)
            .expect("layout desc");
        let mut job = Job {
            handle: Arc::clone(&handle),
            table,
            root: part_root.clone(),
            date,
            schema: handle.schema().to_vec(),
            source_desc: desc,
            expected_desc: desc,
            suite: crate::compress::DEFAULT_SUITE,
            plan_id: 0,
            attempts: 0,
            layout: None,
            done: new_done(),
            record_seq: 600_667_101,
            clamp_released: false,
            first_failure: None,
        };
        // Unique large seqs: a parallel test's latched small WAL
        // seq would make `note_seal_published_for` a no-op via
        // `bg_latch::holds_seq` and mask the ordering under test.
        crate::bg_seal::note_seal_pending_for(&part_root, 600_667_101);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(600_667_101),
            "fixture: clamp registered for the job's record"
        );
        assert!(
            !crate::bg_latch::holds_seq(&part_root, 600_667_101),
            "fixture: no parallel latch may hold this seq"
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let sig = Arc::clone(&job.done);
        let st = Arc::clone(&state);
        let waiter = std::thread::spawn(move || {
            settle_signal(&sig, Duration::from_millis(50));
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
        crate::bg_seal::note_seal_pending_for(&part_root, 600_667_102);
        mark_done_success(&mut job, None);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(600_667_102),
            "second settle must not release another job's clamp share (#492)"
        );
        crate::bg_seal::note_seal_published_for(&part_root, 600_667_102);
        assert_eq!(state.lowest_pending_seal_seq(), None);
        eprintln!("bgorder667 compress: N=1 waiter sample at signal wake observed={observed:?}");
    }
}
