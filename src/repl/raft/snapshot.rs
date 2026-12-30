use super::*;

// ---------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------

/// Snapshot data on disk (snap1): the package file streamed by
/// `package_snapshot_file`. Cloning is an `Arc` clone; the file is
/// unlinked when the last handle drops (snapshot cache replaced,
/// replication task finished, install finished). This replaces the
/// whole-database `Vec<u8>` snapshot data: memory is bounded by the
/// chunk size, never by the data set (see
/// the RAFT-SNAPSHOT-STREAMING design notes).
#[derive(Debug, Clone)]
pub struct FileSnapshotData {
    pub(super) inner: Arc<FileSnapshotFile>,
}

#[derive(Debug)]
pub(super) struct FileSnapshotFile {
    pub(super) path: PathBuf,
    pub(super) len: u64,
    /// RAII cleanup (#281): transient packages (leader-built in this
    /// process, follower-received) are unlinked when the last handle
    /// drops. A persisted package loaded from disk after a restart
    /// must survive handle drops (it is the on-disk snapshot the
    /// startup sweep deliberately kept), so its handle opts out;
    /// superseded persisted packages are removed by the runtime
    /// sweep (#541, after each build/install records the new
    /// identity) with the next startup sweep as backstop.
    delete_on_drop: bool,
}

impl Drop for FileSnapshotFile {
    fn drop(&mut self) {
        if self.delete_on_drop {
            let _ = std::fs::remove_file(&self.path);
        }
        unpin_snapshot_package(&self.path);
    }
}

/// Live snapshot-package pins (#557): exact paths of package
/// files some handle still uses — a builder's in-flight package,
/// a snapshot handed to Openraft/the sender (which opens it by
/// path at stream start, so unlinking it before that open breaks
/// the stream), or an installer reading its received package.
/// Every `FileSnapshotFile` pins its path from creation to drop
/// (clones share the one `Arc`, so one pin per file, released
/// only when the last handle drops), and the sweeps below skip
/// pinned files. Openraft spawns builds detached while the SM
/// worker installs concurrently (#557), so the install-side
/// sweep's empty keeper list alone cannot be trusted: a build's
/// freshly renamed + recorded + cached package is pinned by its
/// handles until the last user drops them. A path whose last
/// user is gone is unpinned, so the next sweep reclaims it in
/// normal operation; a crash loses the in-process registry with
/// the process, and the startup sweep reclaims whatever the
/// runtime sweeps left pinned. The registry is a leaf lock
/// (never held across file IO or other locks).
static SNAPSHOT_PACKAGE_PINS: std::sync::LazyLock<Mutex<HashMap<PathBuf, u64>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

fn pin_snapshot_package(path: &Path) {
    let mut pins = crate::lock(&*SNAPSHOT_PACKAGE_PINS);
    *pins.entry(path.to_path_buf()).or_insert(0) += 1;
}

fn unpin_snapshot_package(path: &Path) {
    let mut pins = crate::lock(&*SNAPSHOT_PACKAGE_PINS);
    if let Some(count) = pins.get_mut(path) {
        *count -= 1;
        if *count == 0 {
            pins.remove(path);
        }
    }
}

fn snapshot_package_pinned(path: &Path) -> bool {
    crate::lock(&*SNAPSHOT_PACKAGE_PINS).contains_key(path)
}

/// RAII pin for the windows where a package file is about to be
/// used but its `FileSnapshotFile` handle does not exist yet:
/// the builder between renaming the package onto its persisted
/// name and creating the persisted handle, and the persisted
/// fast path between choosing a file and creating its handle.
/// Dropping the guard releases the pin; span must overlap the
/// handle's own pin so there is never an unpinned instant.
pub(super) struct SnapshotPackagePin {
    path: PathBuf,
}

impl SnapshotPackagePin {
    pub(super) fn new(path: &Path) -> Self {
        pin_snapshot_package(path);
        SnapshotPackagePin {
            path: path.to_path_buf(),
        }
    }
}

impl Drop for SnapshotPackagePin {
    fn drop(&mut self) {
        unpin_snapshot_package(&self.path);
    }
}

impl FileSnapshotData {
    /// Take ownership of an existing package file (leader-built).
    fn from_file(path: PathBuf, len: u64) -> Self {
        pin_snapshot_package(&path);
        FileSnapshotData {
            inner: Arc::new(FileSnapshotFile {
                path,
                len,
                delete_on_drop: true,
            }),
        }
    }

    /// Handle for a persisted on-disk package (#281): dropping it
    /// never unlinks the file (see `delete_on_drop`).
    fn from_persisted_file(path: PathBuf, len: u64) -> Self {
        pin_snapshot_package(&path);
        FileSnapshotData {
            inner: Arc::new(FileSnapshotFile {
                path,
                len,
                delete_on_drop: false,
            }),
        }
    }

    /// Create a fresh empty receive file for an incoming snapshot
    /// (follower side, `begin_receiving_snapshot`).
    pub(super) fn new_recv(root: Option<&Path>) -> Result<Self> {
        let nonce = net::random_nonce().map_err(|e| {
            Error::Io(std::io::Error::other(format!(
                "snapshot receive nonce: {e}"
            )))
        })?;
        let dir = match root {
            Some(r) => r.join(".snapshots"),
            None => std::env::temp_dir(),
        };
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!(
            "recv-{}-{}.pkg",
            std::process::id(),
            hex_suffix(&nonce)
        ));
        std::fs::File::create(&path)?;
        Ok(FileSnapshotData::from_file(path, 0))
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    pub fn len(&self) -> u64 {
        self.inner.len
    }

    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }

    pub(super) fn set_len(&mut self, len: u64) {
        // At receive time this handle is unique (no clone has been
        // handed out yet), so mutate in place. If that ever stops
        // being true, leak the old handle rather than letting its
        // Drop unlink the live package file.
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.len = len;
        } else {
            let path = self.inner.path.clone();
            // The replacement handle pins the path anew; the
            // forgotten handle's pin is never released (the
            // pre-existing leak of forgetting it), which only
            // ever keeps this receive path pinned longer.
            pin_snapshot_package(&path);
            let delete_on_drop = self.inner.delete_on_drop;
            let old = std::mem::replace(
                &mut self.inner,
                Arc::new(FileSnapshotFile {
                    path,
                    len,
                    delete_on_drop,
                }),
            );
            std::mem::forget(old);
        }
    }
}

/// Snapshot transfer chunk size in bytes: Openraft's
/// `snapshot_max_chunk_size` (fed from `ESUYO_SNAPSHOT_CHUNK_BYTES` at
/// node start) wins when the replication layer supplies one; otherwise
/// the env var / default applies. Clamped to [64 KiB, 32 MiB] so one
/// chunk is always a small, bounded allocation and always fits a
/// secure frame with room to spare.
///
/// Default 512 KiB (#266): a 4 MiB chunk needs ≥2 s on a 2 MB/s link
/// (≥20 s at 200 KB/s), during which no control traffic can pass on
/// that session and the follower's election timer expires. 512 KiB
/// bounds one chunk to ~0.25 s at 2 MB/s while heartbeats run on
/// their own connection (see `send_snapshot_stream`); the chunk RPC
/// deadline stays the 120 s install TTL, progress-based per slice.
pub(super) fn snapshot_chunk_bytes() -> usize {
    let raw = std::env::var("ESUYO_SNAPSHOT_CHUNK_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(512 * 1024);
    raw.clamp(64 * 1024, 32 * 1024 * 1024)
}

/// `install_snapshot_timeout` in ms (snap1): covers one chunk RPC and,
/// for the final chunk, package validation + the follower's root-swap
/// install. Default 120 s (`ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS`,
/// clamped 1 s..600 s). The previous Openraft default of 200 ms was
/// shorter than most real installs and caused drop/resend loops.
pub(super) fn install_snapshot_timeout_ms() -> u64 {
    let raw = std::env::var("ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    raw.clamp(1_000, 600_000)
}

pub(super) type SnapshotCache = Arc<RwLock<Option<Snapshot<TypeConfig>>>>;

/// Single-flight snapshot build (#281): one in-flight build cell
/// shared by every caller (policy/admin builds through
/// `SnapshotBuilderImpl::build_snapshot` and on-demand builds from
/// `get_current_snapshot`). The leader caller spawns the build as a
/// detached task that fills the cell; every waiter (including later
/// followers demanding a snapshot) awaits the same cell and gets the
/// same `Snapshot`. The slot is cleared when the build finishes, so
/// the next demand after a failure starts a fresh build instead of
/// re-reading a stale failure.
pub(super) type SnapshotBuildResult = std::result::Result<Snapshot<TypeConfig>, String>;

/// Shared single-flight result cell (#281): the detached leader
/// task fills it exactly once; every waiter awaits the same value.
pub(super) struct SnapshotBuildCell {
    result: Mutex<Option<SnapshotBuildResult>>,
    ready: tokio::sync::Notify,
}

impl SnapshotBuildCell {
    pub(super) fn new() -> Self {
        SnapshotBuildCell {
            result: Mutex::new(None),
            ready: tokio::sync::Notify::new(),
        }
    }

    pub(super) fn set(&self, value: SnapshotBuildResult) {
        let mut slot = match self.result.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if slot.is_none() {
            *slot = Some(value);
        }
        drop(slot);
        self.ready.notify_waiters();
    }

    pub(super) async fn wait(&self) -> SnapshotBuildResult {
        loop {
            {
                let slot = match self.result.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if let Some(value) = slot.as_ref() {
                    return value.clone();
                }
            }
            let notified = self.ready.notified();
            tokio::pin!(notified);
            if notified.as_mut().enable() {
                continue;
            }
            {
                let slot = match self.result.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if let Some(value) = slot.as_ref() {
                    return value.clone();
                }
            }
            notified.await;
        }
    }
}

pub(super) type SnapshotBuildFlightCell = Arc<SnapshotBuildCell>;
pub(super) type SnapshotBuildFlight = Arc<Mutex<Option<SnapshotBuildFlightCell>>>;

pub(super) fn new_snapshot_build_flight() -> SnapshotBuildFlight {
    Arc::new(Mutex::new(None))
}

/// Backoff after a failed on-demand snapshot build (#281): 1 s
/// doubling per consecutive failure, capped at 30 s. `attempt` is
/// the 1-based count of failures so far in this demand episode.
pub(super) fn snapshot_build_retry_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    Duration::from_secs(1u64 << shift).min(Duration::from_secs(30))
}

pub struct SnapshotBuilderImpl {
    pub(super) engine: Arc<crate::Engine>,
    pub(super) state: Arc<ReplState>,
    pub(super) meta: Arc<RaftMetaFile>,
    pub(super) cache: SnapshotCache,
    pub(super) snapshot_settle_cooldown: Arc<Mutex<SnapshotSettleCooldown>>,
    /// Follower-demand flag (#265), shared with the watcher: while a
    /// peer waits behind the snapshot coverage, settle retries run
    /// on the short step instead of the full exponential cooldown.
    pub(super) snapshot_demand: Arc<AtomicBool>,
    pub(super) faults: Arc<FaultControl>,
    /// Single-flight build slot (#281), shared with the SM and with
    /// every other builder instance: concurrent builds collapse to
    /// one execution and one shared result.
    pub(super) build_flight: SnapshotBuildFlight,
    /// #304 cluster identity tag stamped into the package manifest.
    pub(super) cluster_tag: Option<String>,
    /// #414 drain tracker shared with the SM/runtime: a build
    /// pins and reads the live column files, so it is counted
    /// in-flight exactly like an apply (a detached build task
    /// outliving `shutdown` was the remaining SIGBUS shape).
    pub(super) apply_tracker: Arc<ApplyTracker>,
}

impl SnapshotBuilderImpl {
    /// Sleep out a settle cooldown in ≤5 s steps, bailing early to
    /// retry the build as soon as a follower is waiting (#265). The
    /// step loop also notices demand flipping mid-sleep (a peer
    /// falling behind while a policy build backs off). Bail-out only
    /// re-attempts sooner; the locked settle inside the attempt
    /// stays authoritative, so unsettled state is never captured.
    /// No locks are held here.
    async fn sleep_settle_cooldown(&self, total: Duration) {
        if total.is_zero() {
            return;
        }
        let deadline = Instant::now() + total;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return;
            }
            if settle_cooldown_retry_now(remaining, self.snapshot_demand.load(Ordering::Relaxed)) {
                crate::log_line!(
                    "esuyo-server: raft snapshot build retrying settle after \
                     {remaining:?} of cooldown without waiting it out: a \
                     follower is waiting behind the snapshot coverage (#265)"
                );
                return;
            }
            tokio::time::sleep(remaining.min(SETTLE_COOLDOWN_RETRY_STEP)).await;
        }
    }

    /// Run the snapshot build single-flight (#281): the first
    /// caller spawns one detached build task filling a shared cell;
    /// concurrent callers (policy build racing an on-demand demand,
    /// or several followers demanding at once) await the same cell
    /// and receive the same `Snapshot`. The flight mutex is held
    /// only to claim/join the flight, never across the build, so
    /// heartbeats and client writes are unaffected. The slot is
    /// cleared after the cell is filled; a later caller then starts
    /// a fresh flight (this is what lets the on-demand retry loop
    /// re-attempt after an injected/transient failure).
    pub(super) async fn build_snapshot_single_flight(
        &self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        let (cell, leader) = {
            let mut slot = match self.build_flight.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            match slot.as_ref() {
                Some(existing) => (Arc::clone(existing), false),
                None => {
                    let cell: SnapshotBuildFlightCell = Arc::new(SnapshotBuildCell::new());
                    *slot = Some(Arc::clone(&cell));
                    (cell, true)
                }
            }
        };
        if leader {
            let task_builder = SnapshotBuilderImpl {
                engine: Arc::clone(&self.engine),
                state: Arc::clone(&self.state),
                meta: Arc::clone(&self.meta),
                cache: Arc::clone(&self.cache),
                snapshot_settle_cooldown: Arc::clone(&self.snapshot_settle_cooldown),
                snapshot_demand: Arc::clone(&self.snapshot_demand),
                faults: Arc::clone(&self.faults),
                build_flight: Arc::clone(&self.build_flight),
                cluster_tag: self.cluster_tag.clone(),
                apply_tracker: Arc::clone(&self.apply_tracker),
            };
            let flight = Arc::clone(&self.build_flight);
            let task_cell = Arc::clone(&cell);
            tokio::spawn(async move {
                let stored = match task_builder.build_snapshot_inner().await {
                    Ok(snap) => Ok(snap),
                    Err(e) => Err(e.to_string()),
                };
                task_cell.set(stored);
                let mut slot = match flight.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if slot.as_ref().is_some_and(|c| Arc::ptr_eq(c, &task_cell)) {
                    *slot = None;
                }
            });
        }
        match cell.wait().await {
            Ok(snap) => Ok(snap.clone()),
            Err(msg) => Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                msg.clone(),
            )),
        }
    }
}

/// The `last_log_id` a locally built snapshot at WAL `seq` must claim.
///
/// The entry at `seq` (raft index `seq - 1`) keeps the term that
/// created it forever; the node's CURRENT term is never a substitute.
/// When the WAL record is still retained, its `(term, leader)` from
/// the v3 frame wins. When it has
/// been purged — the snapshot-rebuild-at-startup shape after a
/// snapshot install reset the WAL — that lookup is `None` and the only
/// truthful source is the persisted whole `LogId` for this index:
/// `snapshot_installed` / `purged` first (both are written from a
/// leader-supplied snapshot), then the install crash-window
/// `snapshot`. Fabricating the id from the current term instead
/// claims e.g. `(term3, idx7)` over `committed (term2, idx7)`, which
/// openraft's state validation rejects (`snapshot_last_log_id <=
/// committed`) and the restarted node panics in a core worker.
/// Leader source order (issue #405, no invented leaders): the
/// frame at `seq`, then a persisted whole `LogId` at this index,
/// then the snapshot manifest (`manifest_term` +
/// `manifest_base_leader`, moved into 405-1), else `None` — callers
/// treat `None` as the loud error path (no snapshot claim), never
/// as a fabricated `(term, 0)`.
pub(super) fn snapshot_last_log_id_for(
    seq: u64,
    wal_term_leader: Option<(u64, u64)>,
    meta: &RaftMeta,
    manifest_term: u64,
    manifest_base_leader: Option<u64>,
) -> Option<LogId<u64>> {
    if seq == 0 {
        return None;
    }
    let index = seq - 1;
    if let Some((term, leader)) = wal_term_leader {
        return Some(make_log_id(term, leader, index));
    }
    for persisted in [meta.snapshot_installed, meta.purged, meta.snapshot]
        .into_iter()
        .flatten()
    {
        if persisted.index == index {
            return Some(persisted);
        }
    }
    manifest_base_leader.map(|leader| make_log_id(manifest_term, leader, index))
}

impl SnapshotBuilderImpl {
    /// The one real build (#281): policy/admin builds and on-demand
    /// builds both reach it through `build_snapshot_single_flight`.
    /// Settle-bound failures are waited out and retried inside
    /// (existing #101/#265 behaviour); other failures return an
    /// error, which the on-demand caller converts into a logged
    /// backoff retry instead of surfacing to Openraft.
    async fn build_snapshot_inner(
        &self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        // #414 drain: counted like an apply (see the blocking
        // closure below for the cancel-safe twin guard). Both
        // guards are taken at entry; a closed tracker refuses the
        // build untouched (a retry after shutdown is never served
        // by this incarnation again).
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot build refused".to_string(),
            ));
        };
        self.faults.note_snapshot_build_started();
        crate::log_line!("esuyo-server: raft snapshot build starting (#281)");
        let delay = self.faults.snapshot_build_delay();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if self.faults.take_snapshot_build_failure() {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "injected snapshot build failure (test fault)".to_string(),
            ));
        }
        let engine = Arc::clone(&self.engine);
        let state = Arc::clone(&self.state);
        let root = self
            .engine
            .root()
            .ok_or_else(|| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Read,
                    "snapshots require an on-disk engine".to_string(),
                )
            })?
            .to_path_buf();
        let settle_bound = raft_snapshot_settle_bound();
        // Settle-bound cooldown (#101 round 2, F3): if a previous
        // build armed a cooldown, *wait it out inside this build*
        // instead of returning an error — measured live, a returned
        // snapshot-build StorageError fail-stops the Raft core
        // ("raft fatal: when Write Snapshot"), so one permanently
        // unsettled seal would cascade leader fail-stops instead of
        // merely deferring snapshots. Waiting here blocks only the
        // snapshot-builder task: no barrier/write lock is held, so
        // client writes keep flowing, and the build still never
        // captures unsettled state (it retries until the settle
        // genuinely completes).
        {
            let remaining = {
                let g = match self.snapshot_settle_cooldown.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                g.until
                    .map(|until| until.saturating_duration_since(Instant::now()))
                    .filter(|d| !d.is_zero())
            };
            if let Some(remaining) = remaining {
                crate::log_line!(
                    "esuyo-server: raft snapshot build waiting out settle-bound \
                     cooldown ({remaining:?} remaining); writes are not blocked (#101)"
                );
                // #265: with a follower waiting behind the snapshot
                // coverage this bails after at most one 5 s step and
                // re-attempts (the attempt re-checks the settle
                // authoritatively); policy builds wait it out fully.
                self.sleep_settle_cooldown(remaining).await;
            }
        }
        // Retry transient vanish races (io NotFound) instead of
        // letting one failed snapshot build kill the Raft core:
        // publishers outside the snapshot locks (lazy index
        // sidecar tmp+rename) can unlink/rename a file between the
        // snapshot walk and its copy. A fresh attempt re-walks the
        // tree and succeeds; only a persistent NotFound (3 attempts)
        // surfaces as a storage error. The failed attempt's
        // snapshot dir is always cleaned up.
        let mut attempt = 0u32;
        let mut transient_attempts = 0u32;
        let (manifest, pkg_data, pkg_digest) = loop {
            attempt += 1;
            let nonce = net::random_nonce().map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Read,
                    format!("cannot generate snapshot nonce: {e}"),
                )
            })?;
            let snap_dir = root.join(".snapshots").join(format!(
                "raft-{}-{}",
                std::process::id(),
                hex_suffix(&nonce)
            ));
            // The package lives in a file beside the staging dir
            // (snap1): streaming it in bounded chunks keeps leader
            // RSS independent of the data-set size. The RAII handle
            // unlinks it when the last snapshot clone drops.
            let pkg_path = root.join(".snapshots").join(format!(
                "raft-{}-{}.pkg",
                std::process::id(),
                hex_suffix(&nonce)
            ));
            let dir_clone = snap_dir.clone();
            let pkg_clone = pkg_path.clone();
            let engine_retry = Arc::clone(&engine);
            let state_retry = Arc::clone(&state);
            let copy_opts = crate::repl::snapshot::SnapshotCopyOptions {
                settle_bound: Some(settle_bound),
                ..Default::default()
            };
            let cluster_tag = self.cluster_tag.clone();
            // #414: cancel-safe twin, taken fresh per settle-retry
            // iteration — if the awaiting future is dropped (core
            // shutdown aborting the SM task), this guard still
            // counts the detached blocking build until its file
            // reads finish. A closed tracker aborts the build.
            let Some(build_drain_guard) = self.apply_tracker.begin() else {
                return Err(io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    "#414: raft shutdown in progress; snapshot build refused".to_string(),
                ));
            };
            let built: Result<(
                crate::repl::snapshot::SnapshotManifest,
                FileSnapshotData,
                String,
            )> = tokio::task::spawn_blocking(move || {
                let _build_drain_guard = build_drain_guard;
                let mut manifest = crate::repl::snapshot::create_snapshot_opts(
                    &engine_retry,
                    &state_retry,
                    &dir_clone,
                    &copy_opts,
                )?;
                // #304: stamp the cluster identity tag before
                // packaging so it is covered by the manifest CRC
                // and by the whole-package digest below.
                manifest.cluster_tag = cluster_tag;
                let (len, digest) = package_snapshot_file(&dir_clone, &manifest, &pkg_clone)?;
                Ok((
                    manifest,
                    FileSnapshotData::from_file(pkg_clone, len),
                    digest,
                ))
            })
            .await
            .map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    format!("snapshot task failed: {e}"),
                )
            })?;
            match built {
                Ok(pair) => {
                    let _ = std::fs::remove_dir_all(&snap_dir);
                    // Success clears the settle-bound cooldown.
                    {
                        let mut g = match self.snapshot_settle_cooldown.lock() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        *g = SnapshotSettleCooldown::default();
                    }
                    break pair;
                }
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&snap_dir);
                    let _ = std::fs::remove_file(&pkg_path);
                    let transient =
                        matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound);
                    if transient && transient_attempts < 3 {
                        transient_attempts += 1;
                        crate::log_line!(
                            "esuyo-server: raft snapshot build hit transient NotFound (attempt {transient_attempts}/3), retrying: {e}"
                        );
                        continue;
                    }
                    // A settle-bound failure must NOT surface as a
                    // StorageError: measured live (#101 round 2), the
                    // Raft core fail-stops on a snapshot-build error
                    // ("raft fatal: when Write Snapshot"), so returning
                    // it would cascade leader fail-stops for as long
                    // as a seal stays unsettled. Instead: arm the
                    // backoff, sleep it out *inside* this build (no
                    // locks held — writes flow), and retry the build
                    // from scratch. The snapshot is deferred, never
                    // captured unsettled, and succeeds as soon as the
                    // seal/vacuum worker settles.
                    // #404 F4: a latched record failure defers the
                    // same way; only a restart lifts it.
                    let msg = e.to_string();
                    let settle_failed = msg.contains("exceeded bound")
                        || msg.contains(crate::bg_latch::SNAPSHOT_REFUSED);
                    crate::log_line!("esuyo-server: raft snapshot build failed: {e}");
                    if settle_failed {
                        let cooldown = {
                            let mut g = match self.snapshot_settle_cooldown.lock() {
                                Ok(g) => g,
                                Err(p) => p.into_inner(),
                            };
                            g.consecutive_failures = g.consecutive_failures.saturating_add(1);
                            let cooldown = snapshot_settle_cooldown_duration(
                                settle_bound,
                                g.consecutive_failures,
                            );
                            g.until = Some(Instant::now() + cooldown);
                            g.last_skip_logged = None;
                            cooldown
                        };
                        crate::log_line!(
                            "esuyo-server: raft snapshot build settle-bound \
                             cooldown {cooldown:?} (attempt {attempt}); \
                             retrying build inside the builder (#101)"
                        );
                        // #265: a waiting follower shortens this to
                        // ≤5 s steps (see `sleep_settle_cooldown`).
                        self.sleep_settle_cooldown(cooldown).await;
                        continue;
                    }
                    return Err(map_storage_err(
                        e,
                        openraft::ErrorSubject::Snapshot(None),
                        openraft::ErrorVerb::Write,
                    ));
                }
            }
        };
        let meta_snapshot = self.meta.snapshot();
        let seq = manifest.seq;
        let membership = scan_membership(&self.state, &meta_snapshot, seq);
        // manifest.seq is a WAL seq; raft index is one less. The
        // snapshot's last log id must never be fabricated from the
        // current term when the covered record has been purged
        // (see `snapshot_last_log_id_for`).
        let wal_term = self.state.wal().and_then(|w| w.term_leader_at(seq));
        let last_log_id = snapshot_last_log_id_for(
            seq,
            wal_term,
            &meta_snapshot,
            manifest.term,
            manifest.base_leader,
        );
        let term = last_log_id
            .map(|l| l.leader_id.term)
            .unwrap_or(manifest.term);
        let snapshot_nonce = net::random_nonce().map_err(|e| {
            io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Read,
                format!("cannot generate snapshot nonce: {e}"),
            )
        })?;
        let meta = SnapshotMeta {
            last_log_id,
            last_membership: membership,
            snapshot_id: format!(
                "raft-{seq}-{term}-{}-{}",
                std::process::id(),
                hex_suffix(&snapshot_nonce)
            ),
        };
        // Persist the package under its snapshot id (#281):
        // `<root>/.snapshots/<snapshot_id>.pkg` is the file the
        // startup sweep keeps and `get_current_snapshot`'s package
        // path reloads after a restart. A failed rename keeps the
        // transient name (the in-memory handle still works; the
        // next build simply rebuilds on demand).
        // #304: the rename happens BEFORE the durable meta write
        // below, so the recorded package identity (digest +
        // last_log_id + snapshot id, one write) only ever names a
        // file that is already in place under its snapshot id.
        let (pkg_data, pkg_named) = {
            let named = root
                .join(".snapshots")
                .join(format!("{}.pkg", meta.snapshot_id));
            let current = pkg_data.path().to_path_buf();
            if named == current {
                (pkg_data, true)
            } else {
                // #557: pin the persisted name BEFORE the rename
                // makes the file visible under it, so a concurrent
                // install-side sweep can never unlink the package
                // in the rename -> meta-record -> cache-publish
                // window. The persisted handle created below pins
                // the same path again, and this guard is dropped
                // only after that handle exists (overlap, never a
                // gap); on rename failure the guard drops here.
                let pre_pin = SnapshotPackagePin::new(&named);
                match std::fs::rename(&current, &named) {
                    // #304: the renamed file is THE persisted
                    // package the recorded identity names; its
                    // handle must never unlink it on drop (cache
                    // replacement would otherwise delete the
                    // recorded package). Superseded persisted
                    // packages are removed by the startup sweep.
                    Ok(()) => {
                        let handle = FileSnapshotData::from_persisted_file(named, pkg_data.len());
                        drop(pre_pin);
                        (handle, true)
                    }
                    Err(e) => {
                        drop(pre_pin);
                        crate::log_line!(
                            "esuyo-server: raft snapshot package rename to \
                             {} failed ({e}); keeping transient name (#281)",
                            named.display()
                        );
                        (pkg_data, false)
                    }
                }
            }
        };
        // #541: identity recorded before this build supersedes it.
        // The runtime sweep below reclaims its package only when
        // it still verifies against this identity (#304's
        // ignored-file contract: a tampered file at the previous
        // recorded name is evidence the rebuild must not delete).
        let prev_meta = self.meta.snapshot();
        let built_pkg_id = meta.snapshot_id.clone();
        if let Some(l) = last_log_id {
            // The snapshot's column files were flushed inside
            // `create_snapshot` at `manifest.seq`; persist that
            // applied watermark before Openraft can schedule the
            // snapshot-gated purge that destroys the covered WAL
            // entries (see `purge`). `purge` re-persists as a
            // second line of defence, and `applied_state` clamps
            // to the coverage as a third.
            //
            // #400: do NOT `forget_synced` here. This node built a
            // snapshot of its live tree — nothing was replaced, so
            // the synced watermark, name epochs and pipeline
            // counters still describe this tree. Forgetting them
            // zeroed `synced_seq` in the persist below,
            // manufacturing the applied>synced pair whose unsynced
            // tail a power loss can silently drop. The persisted
            // synced watermark simply stays at the last checkpoint
            // (<= manifest.seq, the truthful proof); `create_snapshot`
            // flushed the files to the OS, and the purge path syncs
            // the tree and certifies the target before recording
            // coverage or deleting WAL entries.
            let _ = self.state.set_applied_persisted(manifest.seq);
            // #304: record the snapshot index AND the persisted
            // package identity in the same durable write. When the
            // rename failed the package is not at its snapshot id,
            // so no identity is recorded for it (the previously
            // recorded identity, if any, still names its own file).
            let pkg_id = meta.snapshot_id.clone();
            let _ = self.meta.update(|m| {
                m.snapshot = Some(l);
                if pkg_named {
                    m.snapshot_pkg_digest = Some(pkg_digest.clone());
                    m.snapshot_pkg_last_log_id = Some(l);
                    m.snapshot_pkg_id = Some(pkg_id.clone());
                }
            });
        }
        let snap = Snapshot {
            meta,
            snapshot: Box::new(pkg_data),
        };
        match self.cache.write() {
            Ok(mut g) => *g = Some(snap.clone()),
            Err(p) => *p.into_inner() = Some(snap.clone()),
        }
        // #541: the durable meta update above recorded this build's
        // persisted identity (or kept the previous one when the
        // rename failed). Reclaim superseded persisted packages
        // now — not only at the next startup. Keepers: the recorded
        // identity, plus the previous identity only when its file
        // no longer verifies against it (#304: tampered/ignored
        // files are never deleted by the rebuild that supersedes
        // them; a genuine previous package is reclaimed here, so a
        // node holds one persisted package in normal operation).
        // See `sweep_superseded_snapshot_packages`.
        let keep_pkg_id = self.meta.snapshot().snapshot_pkg_id.clone();
        let mut keep_pkg_ids: Vec<String> = Vec::new();
        if let Some(id) = &keep_pkg_id {
            keep_pkg_ids.push(id.clone());
        }
        // The package returned in `snap` above must survive this
        // sweep even if the meta update failed to record it (its
        // handle is `delete_on_drop=false` only on the persisted
        // path; unlinking it here would strand the cache snapshot
        // a lagging follower streams from).
        if pkg_named && !keep_pkg_ids.iter().any(|id| id == &built_pkg_id) {
            keep_pkg_ids.push(built_pkg_id.clone());
        }
        if let Some(prev_id) = &prev_meta.snapshot_pkg_id {
            if keep_pkg_id.as_deref() != Some(prev_id.as_str()) {
                let prev_path = root.join(".snapshots").join(format!("{prev_id}.pkg"));
                let probe = RaftMeta {
                    snapshot_pkg_digest: prev_meta.snapshot_pkg_digest.clone(),
                    snapshot_pkg_last_log_id: prev_meta.snapshot_pkg_last_log_id,
                    snapshot_pkg_id: Some(prev_id.clone()),
                    ..Default::default()
                };
                if !snapshot_package_matches_recorded(
                    &prev_path,
                    &probe,
                    self.cluster_tag.as_deref(),
                ) {
                    keep_pkg_ids.push(prev_id.clone());
                }
            }
        }
        sweep_superseded_snapshot_packages(&root, &keep_pkg_ids);
        Ok(snap)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilderImpl {
    async fn build_snapshot(
        &mut self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        self.build_snapshot_single_flight().await
    }
}

fn hex_suffix(bytes: &[u8]) -> String {
    bytes.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

fn hex_full(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// #304: cluster identity tag stamped into every Raft snapshot
/// package manifest: `HMAC-SHA256(cluster_secret,
/// "esuyo-snapshot-cluster-tag-v1")` in hex. The secret itself
/// never appears in the package; only a holder of the same secret
/// can produce the tag, and a follower refuses any package whose
/// tag differs from its own cluster's. `None` (no cluster secret
/// configured, loopback-only mode) stamps no tag, and followers in
/// the same mode expect none.
pub(super) fn cluster_tag_for_secret(secret: Option<&[u8]>) -> Option<String> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let secret = secret?;
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(b"esuyo-snapshot-cluster-tag-v1");
    Some(hex_full(&mac.finalize().into_bytes()))
}

/// #304: SHA-256 hex digest over a whole package file, streamed in
/// bounded chunks (used on the persisted-package load path only,
/// never on the transfer path).
pub(super) fn sha256_hex_of_file(path: &Path) -> std::result::Result<String, std::io::Error> {
    use sha2::Digest as _;
    let mut f = std::fs::File::open(path)?;
    let mut hasher = sha2::Sha256::new();
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_full(&hasher.finalize()))
}

/// #304: Ok iff the package at `path` carries exactly `expected`
/// as its manifest cluster tag (both `None` in no-secret mode).
/// Free function so the follower gate is unit-testable without a
/// full `RaftRuntime`.
pub(super) fn package_cluster_tag_matches(
    path: &Path,
    expected: Option<&str>,
) -> std::result::Result<(), String> {
    let mut f =
        std::fs::File::open(path).map_err(|e| format!("open received snapshot package: {e}"))?;
    let header = read_package_header(&mut f)
        .map_err(|e| format!("read received snapshot package header: {e}"))?;
    if header.manifest.cluster_tag.as_deref() != expected {
        return Err(format!(
            "snapshot package cluster tag mismatch (#304): package tag {:?} \
             != this cluster tag {:?}; refusing install",
            header.manifest.cluster_tag, expected
        ));
    }
    Ok(())
}

/// #304: write-through hasher so the package digest is computed
/// while the package is written — no second read pass over the
/// bytes on the build path (on-wire snapshot speed unchanged apart
/// from one SHA-256 update per write).
struct HashingWriter<W: Write> {
    pub(super) inner: W,
    hasher: sha2::Sha256,
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        use sha2::Digest as _;
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

// Snapshot package v2 (snap1), streamed to/from a file:
//
//   magic "ESYOSNP2" | version u32 = 2 | total_len u64
//   | manifest_len u32 | manifest_crc u32 | manifest text
//   | file_count u32
//   | per file: path_len u32 | path bytes | len u64 | crc u32 | bytes
//
// The manifest text format matches `snapshot::write_manifest_file`
// (including the §5.4 visible/open_tx/tables sections). Per-file
// len/crc duplicate the manifest entries: the writer asserts they
// agree with the staged files, and both readers (validate + install)
// cross-check them, so a flipped byte anywhere is detected. The old
// v1 in-memory package (`[u32 text_len][text][u32 count][path][u64
// len][bytes]`, whole set in one `Vec`) is gone: v1 peers are refused
// at the replication handshake (PROTO_VERSION 6), and a v1 package
// file is refused here by magic/version. Memory is O(chunk) in every
// direction.

/// Wire version byte of one snapshot chunk RPC payload (snap1).
pub(super) const SNAPSHOT_CHUNK_VERSION: u8 = 1;

const SNAPSHOT_PACKAGE_MAGIC: &[u8; 8] = b"ESYOSNP2";
const SNAPSHOT_PACKAGE_VERSION: u32 = 2;
const SNAPSHOT_IO_BUF: usize = 256 * 1024;

pub(super) fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

pub(super) struct PackageHeader {
    pub(super) total_len: u64,
    pub(super) manifest: crate::repl::snapshot::SnapshotManifest,
}

/// Read the fixed package header + manifest text from `f` (positioned
/// at 0), validating magic, version byte, manifest length bound and
/// manifest CRC. Leaves `f` positioned at the file-count field.
pub(super) fn read_package_header<R: Read>(f: &mut R) -> Result<PackageHeader> {
    let mut head = [0u8; 8 + 4 + 8 + 4 + 4];
    f.read_exact(&mut head)
        .map_err(|e| corrupt(format!("snapshot package truncated at header: {e}")))?;
    if &head[0..8] != SNAPSHOT_PACKAGE_MAGIC {
        return Err(corrupt(format!(
            "bad raft snapshot package magic {:?} (expected ESYOSNP2); \
             refusing unknown snapshot format",
            &head[0..8]
        )));
    }
    let version = u32::from_le_bytes(head[8..12].try_into().unwrap_or([0; 4]));
    if version != SNAPSHOT_PACKAGE_VERSION {
        return Err(corrupt(format!(
            "unsupported raft snapshot package version {version} \
             (expected {SNAPSHOT_PACKAGE_VERSION}); stop-all upgrade required"
        )));
    }
    let total_len = u64::from_le_bytes(head[12..20].try_into().unwrap_or([0; 8]));
    let manifest_len = u32::from_le_bytes(head[20..24].try_into().unwrap_or([0; 4])) as usize;
    let manifest_crc = u32::from_le_bytes(head[24..28].try_into().unwrap_or([0; 4]));
    if manifest_len > 16 * 1024 * 1024 {
        return Err(corrupt("snapshot manifest length out of range"));
    }
    if total_len < 28 + manifest_len as u64 + 4 {
        return Err(corrupt("snapshot package total length out of range"));
    }
    let mut text_bytes = vec![0u8; manifest_len];
    f.read_exact(&mut text_bytes)
        .map_err(|e| corrupt(format!("snapshot package truncated at manifest: {e}")))?;
    if crate::partition::crc32c_fast(&text_bytes) != manifest_crc {
        return Err(corrupt("snapshot manifest crc mismatch"));
    }
    let text = String::from_utf8(text_bytes).map_err(|_| corrupt("snapshot manifest not utf8"))?;
    let manifest = crate::repl::snapshot::parse_manifest(&text)?;
    Ok(PackageHeader {
        total_len,
        manifest,
    })
}

fn read_package_file_header<R: Read>(f: &mut R) -> Result<(String, u64, u32)> {
    let mut len_buf = [0u8; 4];
    f.read_exact(&mut len_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file header: {e}")))?;
    let plen = u32::from_le_bytes(len_buf) as usize;
    if plen == 0 || plen > 4096 {
        return Err(corrupt("snapshot path length out of range"));
    }
    let mut path_bytes = vec![0u8; plen];
    f.read_exact(&mut path_bytes)
        .map_err(|e| corrupt(format!("snapshot package truncated at file path: {e}")))?;
    let path = String::from_utf8(path_bytes).map_err(|_| corrupt("snapshot path not utf8"))?;
    let mut rest = [0u8; 12];
    f.read_exact(&mut rest)
        .map_err(|e| corrupt(format!("snapshot package truncated at file len/crc: {e}")))?;
    let len = u64::from_le_bytes(rest[0..8].try_into().unwrap_or([0; 8]));
    let crc = u32::from_le_bytes(rest[8..12].try_into().unwrap_or([0; 4]));
    Ok((path, len, crc))
}

/// Stream the staged snapshot tree in `dir` into one package file at
/// `out_path`, returning `(package_length, sha256_hex_digest)` where
/// the digest covers every byte written (computed by a hashing
/// writer during the write, #304 — no second read pass). Bounded
/// memory: one 256 KiB buffer regardless of file sizes.
pub(super) fn package_snapshot_file(
    dir: &Path,
    manifest: &crate::repl::snapshot::SnapshotManifest,
    out_path: &Path,
) -> Result<(u64, String)> {
    use sha2::Digest as _;
    // Shared text encoding (includes the §5.4 visible/open_tx
    // sections; task A4).
    let text = crate::repl::snapshot::manifest_text(manifest);
    let mut total: u64 = 28 + text.len() as u64 + 4;
    for e in &manifest.entries {
        total += 4 + e.path.len() as u64 + 8 + 4 + e.len;
    }
    if let Some(parent) = out_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::File::create(out_path)?;
    let mut out = HashingWriter {
        inner: std::io::BufWriter::with_capacity(SNAPSHOT_IO_BUF, file),
        hasher: sha2::Sha256::new(),
    };
    out.write_all(SNAPSHOT_PACKAGE_MAGIC)?;
    out.write_all(&SNAPSHOT_PACKAGE_VERSION.to_le_bytes())?;
    out.write_all(&total.to_le_bytes())?;
    out.write_all(&(text.len() as u32).to_le_bytes())?;
    out.write_all(&crate::partition::crc32c_fast(text.as_bytes()).to_le_bytes())?;
    out.write_all(text.as_bytes())?;
    out.write_all(&(manifest.entries.len() as u32).to_le_bytes())?;
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    for e in &manifest.entries {
        out.write_all(&(e.path.len() as u32).to_le_bytes())?;
        out.write_all(e.path.as_bytes())?;
        out.write_all(&e.len.to_le_bytes())?;
        out.write_all(&e.crc.to_le_bytes())?;
        let src_path = dir.join(&e.path);
        let mut src = std::fs::File::open(&src_path).map_err(|err| {
            corrupt(format!(
                "snapshot package: staged file {} unreadable: {err}",
                e.path
            ))
        })?;
        let mut copied: u64 = 0;
        loop {
            let n = src.read(&mut buf)?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n])?;
            copied += n as u64;
        }
        if copied != e.len {
            return Err(corrupt(format!(
                "snapshot package: staged file {} length {copied} != manifest {}",
                e.path, e.len
            )));
        }
    }
    out.flush()?;
    out.inner.get_ref().sync_all()?;
    let digest = hex_full(&out.hasher.clone().finalize());
    Ok((total, digest))
}

/// Fully validate a received package file without installing it:
/// header, manifest CRC, every per-file CRC/length against both the
/// package file headers and the manifest, and exact EOF at
/// `total_len`. Runs on the follower before `install_full_snapshot`
/// so a corrupt transfer is refused with a retryable error instead of
/// a Fatal that would stop the Raft core.
pub(super) fn validate_package_file(path: &Path) -> Result<()> {
    let mut f = std::fs::File::open(path)?;
    let file_len = f.metadata()?.len();
    let header = read_package_header(&mut f)?;
    if header.total_len != file_len {
        return Err(corrupt(format!(
            "snapshot package length {} != header total {}",
            file_len, header.total_len
        )));
    }
    let manifest = &header.manifest;
    let mut count_buf = [0u8; 4];
    f.read_exact(&mut count_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file count: {e}")))?;
    let count = u32::from_le_bytes(count_buf) as usize;
    if count != manifest.entries.len() {
        return Err(corrupt(format!(
            "snapshot package file count {count} != manifest {}",
            manifest.entries.len()
        )));
    }
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    for entry in &manifest.entries {
        let (path, len, crc) = read_package_file_header(&mut f)?;
        if path != entry.path || len != entry.len || crc != entry.crc {
            return Err(corrupt(format!(
                "snapshot package file header {path:?}/{len}/{crc:08x} \
                 disagrees with manifest {}/{}/{:08x}",
                entry.path, entry.len, entry.crc
            )));
        }
        let mut hasher = crate::partition::Crc32cStream::new();
        let mut remaining = len;
        while remaining > 0 {
            let want = (remaining.min(buf.len() as u64)) as usize;
            let n = f
                .read(&mut buf[..want])
                .map_err(|e| corrupt(format!("snapshot package truncated in {path}: {e}")))?;
            if n == 0 {
                return Err(corrupt(format!(
                    "snapshot package truncated in file {path} \
                     ({remaining} bytes missing)"
                )));
            }
            hasher.update(&buf[..n]);
            remaining -= n as u64;
        }
        if hasher.finish() != crc {
            return Err(corrupt(format!(
                "snapshot file {path:?} crc mismatch in package"
            )));
        }
    }
    // Exact consumption: no trailing bytes past the last file body.
    let mut extra = [0u8; 1];
    if f.read(&mut extra)? != 0 {
        return Err(corrupt("snapshot package has trailing bytes"));
    }
    Ok(())
}

/// Manifest seq of a package file (0 when unreadable/invalid):
/// used only to rank candidate packages newest-first.
fn snapshot_package_seq(path: &Path) -> u64 {
    let Ok(mut f) = std::fs::File::open(path) else {
        return 0;
    };
    match read_package_header(&mut f) {
        Ok(h) => h.manifest.seq,
        Err(_) => 0,
    }
}

/// All `*.pkg` files under `dir`, newest first: by manifest seq,
/// then mtime, then path (deterministic tie-break).
fn ranked_snapshot_packages(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut ranked: Vec<(u64, std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|x| x == "pkg") {
            let mtime = std::fs::metadata(&path)
                .and_then(|m| m.modified())
                .unwrap_or(std::time::UNIX_EPOCH);
            ranked.push((snapshot_package_seq(&path), mtime, path));
        }
    }
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)));
    ranked.into_iter().map(|(_, _, p)| p).collect()
}

/// #304: does this package carry exactly the identity recorded in
/// the persisted meta (file name = recorded snapshot id, SHA-256
/// over every byte = recorded digest, manifest
/// `seq - 1` = recorded last-log index, cluster tag = this
/// cluster's tag)? Used by the startup sweep to choose its keeper
/// and by the fast path as its final gate.
fn snapshot_package_matches_recorded(
    path: &Path,
    meta: &RaftMeta,
    cluster_tag: Option<&str>,
) -> bool {
    let (Some(digest), Some(recorded_lid)) = (
        meta.snapshot_pkg_digest.as_ref(),
        meta.snapshot_pkg_last_log_id,
    ) else {
        return false;
    };
    if let Some(rec_id) = &meta.snapshot_pkg_id {
        let stem = path.file_stem().and_then(|s| s.to_str());
        if stem != Some(rec_id.as_str()) {
            return false;
        }
    }
    let Ok(mut f) = std::fs::File::open(path) else {
        return false;
    };
    let Ok(header) = read_package_header(&mut f) else {
        return false;
    };
    drop(f);
    if header.manifest.cluster_tag.as_deref() != cluster_tag {
        return false;
    }
    if header.manifest.seq == 0 || header.manifest.seq - 1 != recorded_lid.index {
        return false;
    }
    match sha256_hex_of_file(path) {
        Ok(actual) => actual == *digest,
        Err(_) => false,
    }
}

/// Startup package sweep (#281, identity-aware since #304): keep
/// exactly one package under `<root>/.snapshots/` and delete every
/// other `*.pkg` (superseded or corrupt/partial) plus all `*.tmp`
/// partials. When the persisted meta records a package identity,
/// the keeper is the package matching that identity exactly
/// (digest + last_log_id + snapshot id + cluster tag) — a
/// CRC-valid foreign package can therefore never evict this
/// node's own recorded package. With no recorded identity (no
/// snapshot built yet by this binary) the historical
/// newest-CRC-valid keeper rule applies; the fast path still
/// refuses to serve anything without a recorded identity.
/// Previously every package was deleted, which left a restarted
/// leader with an empty snapshot cache (the #281 fail-stop);
/// keeping the recorded package lets `get_current_snapshot`
/// serve it without a rebuild.
pub(super) fn sweep_snapshot_packages(root: &Path, meta: &RaftMeta, cluster_tag: Option<&str>) {
    let dir = root.join(".snapshots");
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        if entry.file_name().to_string_lossy().ends_with(".tmp") && !snapshot_package_pinned(&path)
        {
            let _ = std::fs::remove_file(&path);
        }
    }
    let has_recorded_identity =
        meta.snapshot_pkg_digest.is_some() && meta.snapshot_pkg_last_log_id.is_some();
    let ranked = ranked_snapshot_packages(&dir);
    // Keeper preference (#304): the recorded-identity package if
    // one exists on disk; otherwise the historical newest
    // CRC-valid package (the fast path still refuses to serve
    // anything that does not match the recorded identity, so
    // keeping a non-matching file here can never serve it — it
    // only preserves the pre-#304 sweep disk behaviour when the
    // recorded file itself is already gone).
    let recorded_keeper = if has_recorded_identity {
        ranked
            .iter()
            .find(|p| snapshot_package_matches_recorded(p, meta, cluster_tag))
            .cloned()
    } else {
        None
    };
    let mut kept: Option<PathBuf> = None;
    for path in ranked {
        let is_keeper = match &recorded_keeper {
            Some(k) => path == *k,
            None => validate_package_file(&path).is_ok(),
        };
        let keep_this = kept.is_none() && is_keeper;
        if keep_this {
            crate::log_line!(
                "esuyo-server: raft snapshot package sweep kept {} (#281)",
                path.display()
            );
            kept = Some(path);
            continue;
        }
        // #557: never unlink a package a live handle still uses
        // (in a fresh process after a crash no handles exist, so
        // stale packages are still reclaimed here).
        if snapshot_package_pinned(&path) {
            crate::log_line!(
                "esuyo-server: raft snapshot package sweep kept pinned {} (#557)",
                path.display()
            );
            continue;
        }
        let _ = std::fs::remove_file(&path);
    }
}

/// Whether `name` is a persisted snapshot package file name
/// (`raft-<seq>-<term>-<pid>-<nonce>.pkg`, the
/// `SnapshotMeta::snapshot_id` shape renamed onto disk in
/// `build_snapshot_inner`). Transient leader-built packages
/// (`raft-<pid>-<nonce>.pkg`, RAII-owned via `delete_on_drop`) and
/// received packages (`recv-<pid>-<nonce>.pkg`, cache-owned) never
/// match, so the runtime sweep below can never unlink a file some
/// in-flight handle owns.
fn is_persisted_snapshot_pkg_name(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".pkg") else {
        return false;
    };
    let parts: Vec<&str> = stem.split('-').collect();
    parts.len() == 5
        && parts[0] == "raft"
        && parts[1..4]
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

/// Runtime superseded-package sweep (#541): delete every persisted
/// snapshot package under `<root>/.snapshots/` except those whose
/// stems are in `keep_pkg_ids` (the package identities the caller
/// decided to retain: normally exactly the identity recorded in
/// the raft meta after the build, plus — per the #304 contract
/// pinned by
/// `snapshot304_tampered_persisted_packages_are_ignored_and_rebuilt`
/// — a previous package that no longer verifies against its
/// recorded identity, i.e. a tampered/ignored file the rebuild
/// must not delete; a genuine previous package verifies and is
/// reclaimed immediately, bounding a node at one persisted
/// package in normal operation). An empty keeper list (after an
/// install cleared the identity) supersedes every persisted
/// package. Until now superseded persisted packages were
/// reclaimed only by the startup sweep, so a long-running node —
/// which builds a whole-tree snapshot package every
/// `LogsSinceLast(5000)` entries — leaked one package per build
/// unboundedly at fixed live data (#541: ~1 MB/min/node at steady
/// churn, VACUUM unaffected because the growth was never in the
/// column files).
///
/// Safety (#557): a package whose handle is still alive — a
/// builder's in-flight package, a snapshot handed to a sender
/// that has not opened it by path yet, an installer's package —
/// is pinned (see `SNAPSHOT_PACKAGE_PINS`) and never unlinked
/// here; once the last handle drops, a later sweep reclaims it
/// (bounded lag: at most the still-referenced previous package
/// survives one extra sweep cycle). A stream that already holds
/// the file open by fd is likewise safe on POSIX. Callers run
/// this only AFTER the new identity is durable in the meta
/// (build) or the install has completed (install), so a crash
/// mid-sweep at worst leaves files the startup sweep reclaims
/// again. Best-effort: failures are logged, never fatal.
pub(super) fn sweep_superseded_snapshot_packages(root: &Path, keep_pkg_ids: &[String]) {
    let dir = root.join(".snapshots");
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !is_persisted_snapshot_pkg_name(&name) {
            continue;
        }
        let stem = name.strip_suffix(".pkg").unwrap_or(&name);
        if keep_pkg_ids.iter().any(|id| id == stem) {
            continue;
        }
        if snapshot_package_pinned(&entry.path()) {
            crate::log_line!(
                "esuyo-server: raft snapshot package sweep (runtime, #541) \
                 kept pinned {} (#557)",
                entry.path().display()
            );
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => crate::log_line!(
                "esuyo-server: raft snapshot package sweep (runtime, #541) \
                 removed superseded {}",
                entry.path().display()
            ),
            Err(e) => crate::log_line!(
                "esuyo-server: raft snapshot package sweep (runtime, #541) \
                 failed to remove superseded {}: {e}",
                entry.path().display()
            ),
        }
    }
}

/// Try to serve one persisted package as a `Snapshot` (#281):
/// full CRC validation, manifest seq at or below the applied
/// watermark, coverage/identity agreement with the persisted raft
/// meta, and membership-at-seq agreement when the persisted
/// membership sits exactly at the package's last log id.
///
/// #304 identity gate (final, after the checks above so their
/// diagnostics keep precedence): the package is served ONLY when
/// its file name (recorded snapshot id), its whole-file SHA-256
/// digest, its computed `last_log_id` and its manifest cluster
/// tag all equal the identity recorded in the persisted meta /
/// this cluster exactly. Anything else — a CRC-valid package from
/// another cluster with an aligned manifest seq, a renamed own
/// package, a bit-flipped copy whose CRCs were recomputed — is
/// rejected with a log line naming the file. The file is never
/// deleted here; the caller falls back to the cache or an
/// on-demand build.
fn try_load_persisted_snapshot(
    path: &Path,
    state: &ReplState,
    meta: &RaftMeta,
    cluster_tag: Option<&str>,
) -> Option<Snapshot<TypeConfig>> {
    // #557: pin for the whole load, from choosing the file until
    // the returned handle pins it itself (created at the end of
    // this function, before this guard drops), so no sweep can
    // unlink the package between validation and publication.
    let _pin = SnapshotPackagePin::new(path);
    if let Err(e) = validate_package_file(path) {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             validation failed: {e} (#281)",
            path.display()
        );
        return None;
    }
    let mut f = std::fs::File::open(path).ok()?;
    let header = read_package_header(&mut f).ok()?;
    drop(f);
    let manifest = &header.manifest;
    let seq = manifest.seq;
    if seq == 0 {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             manifest seq 0 (#281)",
            path.display()
        );
        return None;
    }
    let coverage = purged_log_id_of(state, meta).ok().flatten();
    let applied_wal = state
        .applied_seq()
        .max(coverage.map(|l| l.index.saturating_add(1)).unwrap_or(0));
    if seq > applied_wal {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             seq {seq} beyond applied {applied_wal} (#281)",
            path.display()
        );
        return None;
    }
    let wal_term = state.wal().and_then(|w| w.term_leader_at(seq));
    let last_log_id =
        snapshot_last_log_id_for(seq, wal_term, meta, manifest.term, manifest.base_leader)?;
    if let Some(cov) = coverage {
        if last_log_id.index < cov.index {
            crate::log_line!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 last_log_id {last_log_id:?} behind purge coverage {cov:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    if let Some(recorded) = meta.snapshot {
        if recorded.index != last_log_id.index {
            crate::log_line!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 recorded snapshot {recorded:?} != package {last_log_id:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    let membership = scan_membership(state, meta, seq);
    if let Some(persisted) = &meta.membership {
        if persisted.log_id().map(|l| l.index) == Some(last_log_id.index)
            && *persisted != membership
        {
            crate::log_line!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 membership mismatch at {last_log_id:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    // #304 identity gate: digest + last_log_id + snapshot id +
    // cluster tag must match the recorded meta exactly.
    let recorded = (
        meta.snapshot_pkg_digest.as_ref(),
        meta.snapshot_pkg_last_log_id,
        meta.snapshot_pkg_id.as_ref(),
    );
    let (Some(recorded_digest), Some(recorded_lid), Some(recorded_id)) = recorded else {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             no recorded snapshot package identity in meta; \
             seq/filename alone is never trusted (#304)",
            path.display()
        );
        return None;
    };
    let stem = path.file_stem().and_then(|s| s.to_str());
    if stem != Some(recorded_id.as_str()) {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             package name {:?} != recorded snapshot id {recorded_id:?} (#304)",
            path.display(),
            stem
        );
        return None;
    }
    if last_log_id != recorded_lid {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             last_log_id {last_log_id:?} != recorded {recorded_lid:?} (#304)",
            path.display()
        );
        return None;
    }
    if manifest.cluster_tag.as_deref() != cluster_tag {
        crate::log_line!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             cluster tag {:?} != this cluster's tag {:?} (#304)",
            path.display(),
            manifest.cluster_tag,
            cluster_tag
        );
        return None;
    }
    match sha256_hex_of_file(path) {
        Ok(actual) if actual == *recorded_digest => {}
        Ok(actual) => {
            crate::log_line!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 digest mismatch (recorded {recorded_digest}, actual {actual}); \
                 ignoring package, falling back to build (#304)",
                path.display()
            );
            return None;
        }
        Err(e) => {
            crate::log_line!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 cannot digest package: {e} (#304)",
                path.display()
            );
            return None;
        }
    }
    let snapshot_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| s.starts_with("raft-"))
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            format!(
                "raft-{seq}-{}-persisted-{}",
                manifest.term,
                std::process::id()
            )
        });
    let len = std::fs::metadata(path).ok()?.len();
    Some(Snapshot {
        meta: SnapshotMeta {
            last_log_id: Some(last_log_id),
            last_membership: membership,
            snapshot_id,
        },
        snapshot: Box::new(FileSnapshotData::from_persisted_file(
            path.to_path_buf(),
            len,
        )),
    })
}

/// Load the newest valid persisted snapshot package under
/// `<root>/.snapshots/` (#281), or `None` when there is none.
/// (#304: "valid" now includes the recorded-identity gate in
/// `try_load_persisted_snapshot`.)
pub(super) fn load_persisted_snapshot(
    state: &ReplState,
    meta: &RaftMeta,
    root: &Path,
    cluster_tag: Option<&str>,
) -> Option<Snapshot<TypeConfig>> {
    for path in ranked_snapshot_packages(&root.join(".snapshots")) {
        if let Some(snap) = try_load_persisted_snapshot(&path, state, meta, cluster_tag) {
            return Some(snap);
        }
    }
    None
}

/// Stream-install a validated package file: parse, feed each file
/// body through the streaming `SnapshotReceiver`, then run the
/// existing root-swap install. Runs on a blocking thread.
pub(super) fn install_from_package_file(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    data: &FileSnapshotData,
) -> Result<()> {
    let mut f = std::fs::File::open(data.path())?;
    let file_len = f.metadata()?.len();
    if file_len != data.len() {
        return Err(corrupt(format!(
            "snapshot package file length {file_len} != received {}",
            data.len()
        )));
    }
    let header = read_package_header(&mut f)?;
    if header.total_len != file_len {
        return Err(corrupt(format!(
            "snapshot package length {} != header total {}",
            file_len, header.total_len
        )));
    }
    let manifest = header.manifest;
    let mut count_buf = [0u8; 4];
    f.read_exact(&mut count_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file count: {e}")))?;
    let count = u32::from_le_bytes(count_buf) as usize;
    if count != manifest.entries.len() {
        return Err(corrupt("snapshot package file count != manifest"));
    }
    let receiver = SnapshotReceiver::new(
        Arc::clone(engine),
        Arc::clone(state),
        manifest.clone(),
        false,
    )?;
    for entry in &manifest.entries {
        let (path, len, crc) = read_package_file_header(&mut f)?;
        if path != entry.path || len != entry.len || crc != entry.crc {
            return Err(corrupt(format!(
                "snapshot package file header {path:?} disagrees with manifest"
            )));
        }
        receiver.receive_file_streaming(&path, (&f).take(len))?;
    }
    let mut extra = [0u8; 1];
    if f.read(&mut extra)? != 0 {
        receiver.abort();
        return Err(corrupt("snapshot package has trailing bytes"));
    }
    receiver.finish()
}
