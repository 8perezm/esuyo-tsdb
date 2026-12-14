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
//!   fenced row count. Extra plain appends are merged as a post-seal tail
//!   (`body_rows` still bounds the clustered body); any other change
//!   (DELETE tombstone, another seal, ALTER, truncate, lock/hold taken)
//!   invalidates the fence and the generation is rebuilt from scratch.
//!   Rows are never dropped.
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
use crate::partition::{DeletedState, LayoutDesc};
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
    schema_version: u64,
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
    /// Visible watermark captured at schedule time (catalog path only).
    /// Used to drop it by exactly the number of vacuumed tombstones.
    visible_before: usize,
    attempts: u32,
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
    done: DoneSignal,
}

#[derive(Default)]
struct State {
    slots: HashMap<(PathBuf, Date), Slot>,
    stats: BgSealStats,
}

struct Coordinator {
    tx: Mutex<Option<Sender<Job>>>,
    state: Mutex<State>,
}

static COORD: std::sync::OnceLock<Coordinator> = std::sync::OnceLock::new();

fn coord() -> &'static Coordinator {
    COORD.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<Job>();
        let c = Coordinator {
            tx: Mutex::new(Some(tx)),
            state: Mutex::new(State::default()),
        };
        std::thread::Builder::new()
            .name("bg-seal".into())
            .spawn(move || worker(rx))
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
static FAIL_BUILD: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot pause at a build checkpoint (1 = before build,
/// 2 = after build, 3 = before publish).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_pause(point: u32) {
    PAUSE_RELEASE.store(false, Ordering::SeqCst);
    PAUSE_REACHED.store(0, Ordering::SeqCst);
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

/// Inject one ENOSPC-style failure into the next build (retry follows).
#[cfg(any(test, feature = "fault-inject"))]
pub fn fail_next_build() {
    FAIL_BUILD.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause(point: u32) {
    if PAUSE_POINT.load(Ordering::SeqCst) == point {
        PAUSE_REACHED.store(point, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !PAUSE_RELEASE.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        PAUSE_POINT.store(0, Ordering::SeqCst);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn pause(_point: u32) {}

/// Compute the fence for a partition from its files (no locks held).
fn fence_of(root: &Path, table: &Table, schema_version: u64) -> Result<Fence> {
    let col = table
        .cluster_by()
        .ok_or_else(|| Error::Unsupported("no CLUSTER BY".into()))?;
    let idx = table
        .schema()
        .iter()
        .position(|c| c.name == col)
        .ok_or_else(|| Error::UnknownColumn(col.to_string()))?;
    let width = table.schema()[idx].width();
    let storage = crate::partition::resolve_storage_dir(root);
    let rows = match std::fs::metadata(storage.join(col)) {
        Ok(m) => (m.len() / width as u64) as usize,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(Error::Io(e)),
    };
    let generation = std::fs::read_to_string(root.join(crate::partition::CURRENT_FILE))
        .unwrap_or_default()
        .trim()
        .to_string();
    let layout = crate::partition::current_layout_desc(root)?;
    let deleted = crate::partition::load_deleted_state(root, rows as u64)?;
    Ok(Fence {
        generation,
        rows,
        layout,
        deleted,
        schema_version,
    })
}

#[allow(clippy::too_many_arguments)]
fn schedule(
    target: Target,
    root: PathBuf,
    date: Date,
    schema: Vec<ColumnDef>,
    cluster_col: String,
    fence: Fence,
    visible_before: usize,
    fail_fast: bool,
) {
    let c = coord();
    let key = (root.clone(), date);
    let mut state = c.state.lock().expect("bg-seal state");
    let slot = state.slots.entry(key).or_insert_with(|| Slot {
        generation: 0,
        done: Arc::new((
            Mutex::new(SealDone {
                done: false,
                error: None,
            }),
            Condvar::new(),
        )),
    });
    slot.generation += 1;
    let done = Arc::new((
        Mutex::new(SealDone {
            done: false,
            error: None,
        }),
        Condvar::new(),
    ));
    slot.done = Arc::clone(&done);
    drop(state);
    let job = Job {
        target,
        root,
        date,
        schema,
        cluster_col,
        fence,
        visible_before,
        attempts: 0,
        fail_fast,
        done: Arc::clone(&done),
    };
    // Bounded resources: a single worker builds at most one generation
    // at a time, and duplicate triggers for the same (root, date) are
    // de-duplicated by `already_sealed` at publish. No blocking send.
    let tx = c.tx.lock().expect("bg-seal tx");
    if let Some(tx) = tx.as_ref() {
        let _ = tx.send(job);
    }
}

/// Schedule a standalone auto-seal for the older day `date`. The caller
/// has already established that `date` is a valid target (unsealed,
/// unheld). Cheap: fence + enqueue only.
pub(crate) fn schedule_table(table: &Table, date: Date) {
    let Some(cluster_col) = table.cluster_by().map(str::to_string) else {
        return;
    };
    let root = table.partition_path_bg(date);
    let fence = match fence_of(&root, table, table.schema_version()) {
        Ok(f) => f,
        Err(_) => return, // best-effort auto-seal
    };
    schedule(
        Target::Table(table.clone()),
        root,
        date,
        table.schema().to_vec(),
        cluster_col,
        fence,
        0,
        false,
    );
}

/// Schedule a replicated (log-driven) seal on a `TableHandle`. Called
/// from `SealPartition` apply on leader and followers alike.
pub(crate) fn schedule_handle(
    handle: Arc<crate::sql::catalog::TableHandle>,
    date: Date,
    explicit: bool,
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
    let Some(cluster_col) = handle.cluster_by().map(str::to_string) else {
        return Ok(());
    };
    let root = table.partition_path_bg(date);
    let fence = fence_of(&root, &table, handle.schema_version())?;
    schedule(
        Target::Handle(Arc::clone(&handle), table),
        root,
        date,
        handle.schema().to_vec(),
        cluster_col,
        fence,
        handle.row_count_for_date(date).unwrap_or(0),
        explicit,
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
            .filter(|((r, _), _)| r.starts_with(root))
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
                let part = root.join(date.to_string()).join(table);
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

fn worker(rx: Receiver<Job>) {
    for mut job in rx {
        loop {
            pause(1);
            #[cfg(any(test, feature = "fault-inject"))]
            if FAIL_BUILD.swap(false, Ordering::SeqCst) {
                stats_add(|s| s.retries += 1);
                job.attempts += 1;
                if !job.fail_fast && job.attempts < 5 {
                    std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                    continue;
                }
                mark_done(
                    &job.done,
                    Some((
                        std::io::ErrorKind::Other,
                        "injected background seal build failure".into(),
                    )),
                );
                break;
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
                    if !job.fail_fast && job.attempts < 5 {
                        std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                        continue;
                    }
                    mark_done(&job.done, Some(msg));
                    break;
                }
            };
            stats_add(|s| s.builds += 1);
            pause(2);
            // `publish` either renames this temp generation into place or
            // (on `already_sealed`) removes it. Keep the path so every
            // non-publishing outcome can discard it too — a stray
            // `.seal-tmp-*` dir would diverge replicas' file sets.
            let tmp_dir = built.tmp_dir.clone();
            let outcome = publish(&job, built);
            match outcome {
                Ok(o) => {
                    stats_add(|s| {
                        s.publishes += 1;
                        s.last_publish_ms = o.elapsed_ms;
                        s.max_publish_ms = s.max_publish_ms.max(o.elapsed_ms);
                    });
                    mark_done(&job.done, None);
                    break;
                }
                Err(PublishError::Fence) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    // Late DELETE / ALTER / another seal / truncation:
                    // rebuild from the live state (redo, never drop rows).
                    stats_add(|s| s.rebuilds += 1);
                    if refresh_fence(&mut job) {
                        continue;
                    }
                    mark_done(&job.done, None);
                    break;
                }
                Err(PublishError::Io(kind, msg)) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    stats_add(|s| s.retries += 1);
                    job.attempts += 1;
                    if !job.fail_fast && job.attempts < 5 && refresh_fence(&mut job) {
                        std::thread::sleep(Duration::from_millis(50 * job.attempts as u64));
                        continue;
                    }
                    mark_done(&job.done, Some((kind, msg)));
                    break;
                }
            }
        }
    }
}

enum PublishError {
    Fence,
    Io(std::io::ErrorKind, String),
}

/// Recompute the fence after an invalidation so the redo build targets
/// the live state. Returns false when the table is gone/retired.
fn refresh_fence(job: &mut Job) -> bool {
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
        Ok(f) => {
            if let Target::Handle(handle, _) = &job.target {
                job.visible_before = handle.row_count_for_date(job.date).unwrap_or(0);
            }
            job.fence = f;
            true
        }
        Err(_) => false,
    }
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
    pause(3);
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
    // snapshots). Only best-effort auto-seals may take the de-dup
    // shortcut when another trigger already produced a full body.
    if !job.fail_fast && already_sealed(job) {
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
    // Serialize the generation flip against snapshot file walks. Take
    // this BEFORE the writers guard: `create_snapshot` also takes
    // seal_publish before its flush (writers), so the lock order is
    // consistent and cannot deadlock.
    let _seal_pub = crate::cluster::seal_publish_guard();
    let outcome = table.with_writers_for_seal(job.date, || {
        let current = fence_of(&job.root, table, job.fence.schema_version)
            .map_err(|e| PublishError::Io(err_tuple(&e).0, format!("{e}")))?;
        if !same_state(&job.fence, &current) {
            return Err(PublishError::Fence);
        }
        if current.rows < job.fence.rows {
            return Err(PublishError::Fence);
        }
        // Late plain appends: merge as tail. Tombstoned partitions must
        // be rebuilt (the bitmap names pre-seal positions).
        let tail = if current.rows > job.fence.rows && job.fence.deleted.is_none() {
            Some((job.fence.rows, current.rows))
        } else if current.rows > job.fence.rows {
            return Err(PublishError::Fence);
        } else {
            None
        };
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
    if let Target::Handle(handle, _) = &job.target {
        handle.invalidate_date_bg(job.date);
        if let Some(deleted) = &job.fence.deleted {
            // Count tombstones over the PRE-seal physical row set
            // (`fence.rows`), exactly like the inline catalog path: a
            // tombstone at the last position is not "below" the
            // survivor count but must still drop the watermark.
            let below = deleted.deleted_below(job.fence.rows);
            if below > 0 && job.visible_before >= below {
                handle.set_visible_count(job.date, job.visible_before - below);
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
        && a.schema_version == b.schema_version
}

fn stats_add(f: impl FnOnce(&mut BgSealStats)) {
    let mut state = coord().state.lock().expect("bg-seal state");
    f(&mut state.stats);
}
