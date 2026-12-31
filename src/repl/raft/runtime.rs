use super::*;

// ---------------------------------------------------------------------
// Runtime: bridge proposer, watcher, RPC handlers, admin ops.
// ---------------------------------------------------------------------

pub(super) enum BridgeMsg {
    Write {
        data: RaftData,
        reply: std::sync::mpsc::Sender<Result<u64>>,
    },
    Read {
        reply: std::sync::mpsc::Sender<Result<Option<LogId<u64>>>>,
    },
    Admin {
        op: String,
        arg: String,
        reply: tokio::sync::oneshot::Sender<std::result::Result<String, String>>,
    },
}

/// Per-(table, date) positional-append pipeline counters (Phase 7b
/// Raft write pipelining). The state machine applies appends
/// positionally (`start_row` must equal the visible row count, a
/// partial overlap slices the tail, and `start_row > count` is a
/// fatal `LogGap`), so the log order of pipelined appends for one
/// partition MUST equal their `start_row` reservation order. That is
/// guaranteed by reserving start rows AND enqueueing the write to the
/// bridge under one short submit lock; the bridge loop issues
/// `client_write_ff` sends in receive order and only the *replies*
/// (commit+apply confirmation) run concurrently.
#[derive(Debug, Default)]
pub(super) struct PipeEntry {
    next_start: u64,
    in_flight: u64,
}

#[derive(Debug, Default)]
pub(super) struct PipelineInner {
    pub(super) entries: HashMap<(String, Date), PipeEntry>,
    /// Set by any failed in-flight write; the next reserver drains
    /// the pipeline, waits for the SM to apply everything in the
    /// log, clears counters, and only then reseeds from visible
    /// counts. Cleared together with `entries` at that point.
    poisoned: bool,
    /// A DDL barrier (create/drop/seal/close) is active: reservers
    /// wait until it drops.
    barrier: bool,
}

impl PipelineInner {
    fn total_in_flight(&self) -> u64 {
        self.entries.values().map(|e| e.in_flight).sum()
    }
}

/// RAII DDL barrier guard: while held, no new append may reserve
/// pipeline slots (the guard owns the pipeline submit lock), and
/// `barrier` is set so any reserver that slips past the submit lock
/// waits on the condvar. Dropping it clears the barrier and wakes
/// reservers. Constructed only by
/// [`RaftRuntime::pipeline_barrier_begin`] after the pipeline has
/// drained and the counters were cleared.
pub struct PipelineBarrierGuard<'a> {
    rt: &'a RaftRuntime,
    _submit: MutexGuard<'a, ()>,
}

impl Drop for PipelineBarrierGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.rt.lock_pipeline_inner();
        inner.barrier = false;
        self.rt.pipeline_cond.notify_all();
    }
}

pub struct RaftRuntime {
    pub(super) raft: RaftHandle,
    pub(super) self_id: u64,
    pub(super) peers: BTreeMap<u64, String>,
    pub(super) read_mode: RaftReadMode,
    pub(super) write_timeout: Duration,
    pub(super) election_timeout_min_ms: u64,
    pub(super) election_timeout_max_ms: u64,
    pub(super) write_gate: Mutex<()>,
    pub(super) pipeline_inner: Mutex<PipelineInner>,
    pub(super) pipeline_cond: Condvar,
    pub(super) pipeline_submit_lock: Mutex<()>,
    pub(super) bridge_tx: tokio::sync::mpsc::UnboundedSender<BridgeMsg>,
    pub(super) handle: tokio::runtime::Handle,
    pub(super) faults: Arc<FaultControl>,
    pub(super) failed: Arc<AtomicBool>,
    pub(super) failed_reason: Arc<RwLock<Option<String>>>,
    pub(super) meta: Arc<RaftMetaFile>,
    /// Watcher-loop iteration counter, for the idle-CPU regression
    /// test. Bounded (~10/s idle) after the ping-pong fix; it climbed
    /// at tens of thousands per second when the watcher asked the core
    /// for the commit index on every iteration.
    pub(super) watcher_iters: Arc<AtomicU64>,
    /// In-flight chunked snapshot receive (snap1): at most one
    /// transfer at a time (only the leader sends snapshots). The
    /// receive file is a sibling package file, never the live root,
    /// so an aborted/killed transfer leaves no half-installed state.
    pub(super) snapshot_recv: Mutex<Option<SnapshotRecvState>>,
    /// Election-suppression depth (#266 snapshot receives, #332
    /// in-flight AppendEntries appends): while > 0 this node does
    /// not campaign. A follower whose core is busy appending (and
    /// fsyncing) an earlier entry must not campaign merely because
    /// its vote timer aged during the append — the leader is alive
    /// and its retries are queued behind the append; campaigning
    /// would inflate the term and depose the leader (#332). The
    /// counter (not a bool) keeps overlapping suppressions — a
    /// snapshot receive plus queued AppendEntries — from
    /// re-enabling elections early; see `election_suppress_begin`.
    pub(super) elect_suppress: AtomicU64,
    /// Whether this runtime currently holds the one snapshot-receive
    /// suppression counted in `elect_suppress` (#332 round 2): a
    /// restarted transfer (new offset-0 chunk while a previous
    /// receive is still counted) must not count twice, and an end
    /// must not decrement a suppression it does not hold — either
    /// leak leaves `elect(false)` stuck on forever, so the node can
    /// never campaign again and a leader loss becomes a permanent
    /// leaderless cluster (`no leader available` for writes).
    pub(super) snapshot_suppress_held: AtomicBool,
    /// Follower-demand flag (#265), shared with the state machine's
    /// snapshot builder: the watcher sets it while this leader has a
    /// peer behind the snapshot coverage, so builder settle retries
    /// run on the short step instead of the full cooldown.
    pub(super) snapshot_demand: Arc<AtomicBool>,
    /// #304 cluster identity tag (see `cluster_tag_for_secret`):
    /// the expected manifest tag of every incoming snapshot
    /// package. A package whose tag differs is refused in the
    /// chunk handler (retryable, never installed, no fail-stop).
    pub(super) cluster_tag: Option<String>,
    /// #414 drain tracker shared with this node's `RaftSM` (see
    /// [`ApplyTracker`]): `shutdown` waits for every in-flight
    /// apply/install to finish after the core stops, so the root
    /// is quiescent before a new incarnation reopens it.
    pub(super) apply_tracker: Arc<ApplyTracker>,
    /// #433: this incarnation's data root, captured at start so
    /// `shutdown` can settle process-global background work
    /// (bg-seal / bg-vacuum jobs) registered for THIS root after
    /// the apply drain. `None` for an in-memory engine (no root
    /// files to quiesce).
    pub(super) root: Option<std::path::PathBuf>,
    /// #433: the engine's tier registry, captured at start so
    /// `shutdown` can stop its background policy mover (bounded).
    /// Holding the registry `Arc` creates no cycle: the registry
    /// never references the engine or this runtime.
    pub(super) tier_registry: Option<Arc<crate::tiering::TierRegistry>>,
    /// #433: this node's repl state, for polling the detached
    /// throttled-checkpoint worker (`esuyo-checkpoint`) at shutdown.
    pub(super) state: Arc<ReplState>,
}

impl RaftRuntime {
    pub fn raft_handle(&self) -> RaftHandle {
        self.raft.clone()
    }

    /// Number of watcher-loop iterations since this runtime started.
    /// Exposed only for the idle-busy-loop regression test.
    pub fn watcher_iterations(&self) -> u64 {
        self.watcher_iters.load(Ordering::Relaxed)
    }

    /// Begin receiving a snapshot transfer (#266): suppress
    /// campaigning on this node while chunks are in flight.
    /// Openraft's replication core sends no AppendEntries heartbeats
    /// during a snapshot stream, so without this the follower's
    /// election timer expires mid-transfer on any link slow enough
    /// that the transfer outlasts it; the follower then campaigns,
    /// raises its term past the leader's, and every subsequent chunk
    /// is refused by vote — the transfer restarts forever. The
    /// leader additionally heartbeats on its own connection during
    /// the stream (see `send_snapshot_stream`); this suppression is
    /// the belt to that braces, independent of heartbeat arrival.
    pub(super) fn snapshot_receive_begin(&self) {
        // Idempotent (#332 round 2): a restarted transfer sends a
        // fresh offset-0 chunk while the previous receive is still
        // counted. Count the snapshot suppression once per runtime,
        // not once per attempt — a second begin here leaked one
        // depth level per restart and elect(false) never cleared.
        if !self.snapshot_suppress_held.swap(true, Ordering::SeqCst) {
            self.election_suppress_begin();
        }
    }

    /// End a snapshot receive (installed, aborted, or abandoned):
    /// re-enable campaigns unless this node is fenced (the fence
    /// lift on AppendEntries owns re-enabling until then).
    pub(super) fn snapshot_receive_end(&self) {
        // Idempotent (#332 round 2): paired with the held flag so a
        // double end (handler abort path plus watcher abandonment,
        // or an abort for a transfer that never began) cannot eat
        // an unrelated AppendEntries suppression or drive the
        // depth negative-ward.
        if self.snapshot_suppress_held.swap(false, Ordering::SeqCst) {
            self.election_suppress_end();
        }
    }

    /// Begin suppressing campaigns (#332): depth-counted so
    /// overlapping suppressions (snapshot receive + in-flight
    /// AppendEntries) cannot re-enable elections early. Only the
    /// 0 -> 1 transition touches the core's elect flag.
    fn election_suppress_begin(&self) {
        if self.elect_suppress.fetch_add(1, Ordering::SeqCst) == 0 {
            self.raft.runtime_config().elect(false);
        }
    }

    /// End one suppression: on the 1 -> 0 transition re-enable
    /// campaigns unless this node is fenced (the fence lift on
    /// AppendEntries owns re-enabling until then).
    fn election_suppress_end(&self) {
        loop {
            let cur = self.elect_suppress.load(Ordering::SeqCst);
            if cur == 0 {
                return;
            }
            if self
                .elect_suppress
                .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                if cur == 1 && !self.meta.snapshot().fenced {
                    self.raft.runtime_config().elect(true);
                }
                return;
            }
        }
    }

    /// Whether any election suppression is currently active.
    pub(super) fn election_suppressed(&self) -> bool {
        self.elect_suppress.load(Ordering::SeqCst) > 0
    }

    /// #304 follower cluster-identity gate: refuse (retryably,
    /// before any install) a received package whose manifest
    /// cluster tag differs from this cluster's tag. The leader
    /// sees a plain RPC error and keeps asking later; nothing is
    /// installed and the Raft core never fail-stops on it.
    pub(super) fn check_snapshot_cluster_tag(
        &self,
        path: &Path,
    ) -> std::result::Result<(), String> {
        let res = package_cluster_tag_matches(path, self.cluster_tag.as_deref());
        if let Err(e) = &res {
            crate::log_line!(
                "esuyo-server: refusing snapshot package {}: {e} (#304); \
                 not installing",
                path.display()
            );
        }
        res
    }

    pub fn self_id(&self) -> u64 {
        self.self_id
    }

    pub fn faults(&self) -> Arc<FaultControl> {
        Arc::clone(&self.faults)
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    pub fn failed_reason(&self) -> Option<String> {
        match self.failed_reason.read() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    /// Serialize leader proposals (plan -> propose -> ack) on the
    /// synchronous engine thread. Held by exec.rs write paths.
    /// True once the Raft core task is gone (shut down, fatal, or
    /// cancelled with its runtime). Metrics then stay frozen at their
    /// last value, possibly still saying "leader", so blocking retry
    /// loops must check this or they never end.
    pub(crate) fn core_stopped(&self) -> bool {
        let metrics = self.raft.metrics();
        let stopped = metrics.has_changed().is_err() || metrics.borrow().running_state.is_err();
        stopped
    }

    /// Why blocking waits on this node must end now, if they must:
    /// the failed-stop reason when this node fail-stopped, else the
    /// stopped core when the Raft task is gone (#539). `None` while
    /// the core is running. Blocking waits check this between
    /// slices so a dead core ends them at once instead of at the
    /// caller's timeout (#526 pattern, applied to the remaining
    /// waits in #539).
    pub(crate) fn core_stop_reason(&self) -> Option<String> {
        if self.is_failed() {
            return Some(format!(
                "raft core stopped (failed-stop: {})",
                self.failed_reason()
                    .unwrap_or_else(|| "unknown".to_string())
            ));
        }
        if self.core_stopped() {
            return Some("raft core stopped".to_string());
        }
        None
    }

    pub fn lock_write_gate(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.write_gate.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Cancellable [`Self::lock_write_gate`] for statement paths
    /// (#496): spin on `try_lock` with a 1 ms cadence, running
    /// `check` (the statement cancel token) between polls, so a
    /// statement queued behind a long gate holder abandons before
    /// logging anything instead of waiting the holder out. Poison
    /// is recovered exactly like the plain lock.
    pub fn lock_write_gate_cancellable(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<std::sync::MutexGuard<'_, ()>> {
        loop {
            match self.write_gate.try_lock() {
                Ok(g) => {
                    check()?;
                    return Ok(g);
                }
                Err(std::sync::TryLockError::Poisoned(p)) => {
                    check()?;
                    return Ok(p.into_inner());
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            check()?;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn lock_pipeline_inner(&self) -> MutexGuard<'_, PipelineInner> {
        match self.pipeline_inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Wait on the pipeline condvar for at most `dur`: wakes at least
    /// every `dur` so a cancellation check can run between slices
    /// instead of blocking until the next completion notification.
    fn wait_pipeline_inner_timed<'a>(
        &self,
        inner: MutexGuard<'a, PipelineInner>,
        dur: Duration,
    ) -> MutexGuard<'a, PipelineInner> {
        match self.pipeline_cond.wait_timeout(inner, dur) {
            Ok((g, _)) => g,
            Err(p) => p.into_inner().0,
        }
    }

    /// Take the pipeline submit lock. The holder reserves `start_row`s
    /// AND enqueues the write(s) to the bridge before releasing it,
    /// which makes Raft log order equal reservation order (see the
    /// `PipelineInner` docs). Held only for the (fast) reserve +
    /// enqueue, never across the commit/apply wait.
    pub fn lock_pipeline_submit(&self) -> MutexGuard<'_, ()> {
        match self.pipeline_submit_lock.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Cancellable [`Self::lock_pipeline_submit`] for statement
    /// paths (#496): spin on `try_lock` with a 1 ms cadence,
    /// running `check` between polls. Statement callers take it
    /// before reserving/submitting anything, so abandoning the
    /// wait leaves no reservation behind.
    pub fn lock_pipeline_submit_cancellable(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<MutexGuard<'_, ()>> {
        loop {
            match self.pipeline_submit_lock.try_lock() {
                Ok(g) => {
                    check()?;
                    return Ok(g);
                }
                Err(std::sync::TryLockError::Poisoned(p)) => {
                    check()?;
                    return Ok(p.into_inner());
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            check()?;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Leader/failed precheck shared by serial and pipelined writes.
    pub fn ensure_leader_for_write(&self) -> Result<()> {
        if self.is_failed() {
            return Err(Error::NotLeader(format!(
                "node {} is in raft failed-stop state ({}); writes refused",
                self.self_id,
                self.failed_reason()
                    .unwrap_or_else(|| "unknown".to_string())
            )));
        }
        if !matches!(
            self.raft.metrics().borrow().state,
            openraft::ServerState::Leader
        ) {
            return Err(self.not_leader_error());
        }
        Ok(())
    }

    /// Reserve positional `start_row`s for `partitions`
    /// ((table, date, rows) each) and return one start row per
    /// partition, in order. CALLER MUST HOLD
    /// [`Self::lock_pipeline_submit`].
    ///
    /// Seeding a missing (table, date) counter — first write after
    /// the pipeline went idle, after a poison drain, or for a newly
    /// seen partition — first waits until this leader's SM has
    /// applied its whole log, then reads the visible count via
    /// `visible`. Counters are cleared whenever the pipeline drains
    /// to zero in-flight (see [`Self::pipeline_complete`]), so a
    /// stale counter from a previous leadership term can never be
    /// reused without reseeding.
    pub fn pipeline_reserve(
        &self,
        state: &ReplState,
        partitions: &[(String, Date, u64)],
        visible: &dyn Fn(&str, Date) -> Result<u64>,
    ) -> Result<Vec<u64>> {
        self.pipeline_reserve_cancellable(state, partitions, visible, &|| Ok(()))
    }

    /// [`Self::pipeline_reserve`] with a cancellation check between
    /// waits (before anything is reserved, so a cancelled statement
    /// leaves no counter state behind). The check is the statement's
    /// cancel token, whose deadline is absolute: stacked waits in one
    /// statement share it instead of stacking fresh budgets.
    pub fn pipeline_reserve_cancellable(
        &self,
        state: &ReplState,
        partitions: &[(String, Date, u64)],
        visible: &dyn Fn(&str, Date) -> Result<u64>,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Vec<u64>> {
        let mut inner = self.lock_pipeline_inner();
        loop {
            check()?;
            // #539: a stopped core ends the reservation at once
            // instead of parking on the barrier/poison waits below
            // or (seeded fast path) reserving into a dead pipeline.
            if let Some(reason) = self.core_stop_reason() {
                let in_flight = inner.total_in_flight();
                return Err(Error::NotLeader(format!(
                    "{reason}; pipeline reservation aborted with {in_flight} append(s) in flight"
                )));
            }
            if inner.barrier {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                continue;
            }
            if inner.poisoned && inner.total_in_flight() > 0 {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                continue;
            }
            if inner.poisoned {
                // Drained but poisoned: resync counters against the
                // fully-applied log before anyone reserves again.
                drop(inner);
                self.wait_applied_through_log_cancellable(state, check)?;
                check()?;
                inner = self.lock_pipeline_inner();
                if inner.barrier || (inner.poisoned && inner.total_in_flight() > 0) {
                    continue;
                }
                inner.entries.clear();
                inner.poisoned = false;
                continue;
            }
            let missing = partitions
                .iter()
                .any(|(t, d, _)| !inner.entries.contains_key(&(t.clone(), *d)));
            if !missing {
                break;
            }
            // Seed missing counters from visible counts. The SM must
            // first apply everything in the log (a just-elected leader
            // may hold committed-but-unapplied entries): waiting here
            // — under the submit lock, inner lock dropped — cannot
            // deadlock because completers and the SM apply task need
            // only the inner lock / no locks.
            drop(inner);
            // #522: applied-through-WAL is not enough here. A
            // layout record (VACUUM/SEAL) committed in the Raft log
            // whose write reply already released its logger's
            // barrier may not be in the WAL yet (the WAL seq is
            // assigned at SM apply): the seed would read the
            // pre-publish physical count, propose this Append after
            // the layout record, and LogGap at apply once the
            // publish shrinks the partition. Snapshot the Raft
            // committed index alongside the WAL tail; a layout
            // record committed before this snapshot applies (and
            // schedules its bg job) before the seed closure reads
            // counts, and its publish is then waited out there. A
            // layout record committed after the snapshot cannot
            // be proposed between snapshot and submit — its
            // logger needs the pipeline barrier, which needs the
            // submit lock this reservation holds.
            self.wait_applied_through_committed_cancellable(state, check)?;
            check()?;
            inner = self.lock_pipeline_inner();
            if inner.barrier || inner.poisoned {
                continue;
            }
            // Phase 7f F: collect every visible count BEFORE
            // seeding any entry, so a count error (e.g. corrupt
            // partition) fails the reservation with no partial
            // counter state left behind.
            let mut seeds: Vec<((String, Date), u64)> = Vec::with_capacity(partitions.len());
            for (t, d, _) in partitions {
                seeds.push(((t.clone(), *d), visible(t, *d)?));
            }
            for (key, next_start) in seeds {
                inner.entries.entry(key).or_insert_with(|| PipeEntry {
                    next_start,
                    in_flight: 0,
                });
            }
            break;
        }
        let mut starts = Vec::with_capacity(partitions.len());
        for (t, d, rows) in partitions {
            let e = inner
                .entries
                .get_mut(&(t.clone(), *d))
                .expect("pipeline_reserve: key seeded or present");
            starts.push(e.next_start);
            e.next_start = e.next_start.saturating_add(*rows);
            e.in_flight += 1;
        }
        Ok(starts)
    }

    /// Seed the positional counter for one `(table, date)` key with
    /// an explicit next-`start_row` (no-op if an entry already
    /// exists). Used by the chunked mem-DELETE commit at the moment
    /// its marker is proposed (write gate + pipeline barrier held,
    /// counters just cleared by the barrier): the marker will
    /// physically shrink the mem partition when the SM applies it,
    /// but the commit+apply await runs off-gate, so an INSERT
    /// reserving in that window must seed from the post-shrink
    /// count, not the still-unshrunk physical count its `start_row`
    /// would then be rejected as a log gap at apply. The marker is
    /// ahead of such INSERTs in log order and applies first.
    pub fn pipeline_seed_entry(&self, table: &str, date: Date, value: u64) {
        let mut inner = self.lock_pipeline_inner();
        inner
            .entries
            .entry((table.to_string(), date))
            .or_insert(PipeEntry {
                next_start: value,
                in_flight: 0,
            });
    }

    /// Record completion of one reserved submission (one entry per
    /// (table, date) key, duplicates allowed). `ok=false` poisons
    /// the pipeline: the next reserver drains, resyncs via
    /// `wait_applied_through_log`, clears counters, and reseeds.
    /// When the last in-flight write completes the counters are
    /// cleared unconditionally, so the next submission always
    /// reseeds from visible counts after an applied-through-log wait.
    pub fn pipeline_complete(&self, keys: &[(String, Date)], ok: bool) {
        {
            let mut inner = self.lock_pipeline_inner();
            for key in keys {
                if let Some(e) = inner.entries.get_mut(key) {
                    e.in_flight = e.in_flight.saturating_sub(1);
                }
            }
            if !ok {
                inner.poisoned = true;
            }
            if inner.total_in_flight() == 0 {
                inner.entries.clear();
            }
        }
        self.pipeline_cond.notify_all();
    }

    /// Begin a DDL barrier: block new pipeline reservations, wait
    /// for every in-flight pipelined append to complete, wait for
    /// the SM to apply the whole log, and clear the counters. The
    /// returned guard ends the barrier on drop (RAII, so early
    /// returns in DDL planning still end it). Callers (CREATE /
    /// DROP / SEAL / CLOSE) take the write gate first, then this
    /// barrier, then propose serially via `propose_blocking` while
    /// holding the guard — pipelined appends can neither slip a
    /// stale `start_row` past the DDL nor interleave with it.
    pub fn pipeline_barrier_begin(&self, state: &ReplState) -> Result<PipelineBarrierGuard<'_>> {
        self.pipeline_barrier_begin_cancellable(state, &|| Ok(()))
    }

    /// [`Self::pipeline_barrier_begin`] with a cancellation check
    /// between waits (submit-lock queue, drain, and the apply wait),
    /// honoured only before the barrier's serial section proposes
    /// anything. On a cancel error the barrier flag is cleared (when
    /// it was already set) and the submit lock drops with the guard,
    /// leaving the pipeline exactly as it was.
    pub fn pipeline_barrier_begin_cancellable(
        &self,
        state: &ReplState,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<PipelineBarrierGuard<'_>> {
        let submit = loop {
            match self.pipeline_submit_lock.try_lock() {
                Ok(g) => break g,
                Err(std::sync::TryLockError::Poisoned(p)) => break p.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    check()?;
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        check()?;
        {
            let mut inner = self.lock_pipeline_inner();
            while inner.total_in_flight() > 0 {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                check()?;
                // #539: a stopped core will never drain the
                // in-flight appends, so end the barrier at once
                // (the guard/submit lock drop with this return; the
                // barrier flag is not set yet) instead of parking
                // until the statement cancel token fires.
                if let Some(reason) = self.core_stop_reason() {
                    let in_flight = inner.total_in_flight();
                    return Err(Error::NotLeader(format!(
                        "{reason}; DDL barrier drain aborted with {in_flight} append(s) in flight"
                    )));
                }
            }
            inner.barrier = true;
        }
        if let Err(e) = self.wait_applied_through_log_cancellable(state, check) {
            let mut inner = self.lock_pipeline_inner();
            inner.barrier = false;
            self.pipeline_cond.notify_all();
            return Err(e);
        }
        {
            let mut inner = self.lock_pipeline_inner();
            inner.entries.clear();
            inner.poisoned = false;
        }
        Ok(PipelineBarrierGuard {
            rt: self,
            _submit: submit,
        })
    }

    /// Enqueue one statement for pipelined proposal WITHOUT waiting
    /// for commit/apply; returns the reply receiver. The bridge
    /// issues `client_write_ff` sends in enqueue order, so callers
    /// that reserve start rows under the submit lock keep log order
    /// == reservation order. Await with
    /// [`Self::await_pipeline_reply`].
    pub fn pipeline_submit(
        &self,
        entries: Vec<RecordKind>,
    ) -> Result<std::sync::mpsc::Receiver<Result<u64>>> {
        self.ensure_leader_for_write()?;
        // Atomic-statement record capture (keyed upsert / CTAS
        // publish): buffer the entries instead of proposing; the
        // flush proposes them as ONE Raft entry. The receiver is
        // preloaded with a dummy index 0 — capture-aware callers
        // (the append path) complete their pipeline reservation and
        // skip commit/apply waits while capture is active.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(RecordKind::Batch { entries });
            let (tx, rx) = std::sync::mpsc::channel();
            let _ = tx.send(Ok(0));
            return Ok(rx);
        }
        let kind = if entries.len() == 1 {
            entries.into_iter().next().unwrap_or(RecordKind::Noop)
        } else {
            RecordKind::Batch { entries }
        };
        // #404 F4: never propose a record over a latched job failure.
        if let Some(root) = &self.root {
            crate::bg_latch::refuse_record(root, &kind, u64::MAX)?;
        }
        let body = encode_payload(&kind)?;
        let mut data = Vec::with_capacity(1 + body.len());
        data.push(kind_byte_of(&kind));
        data.extend_from_slice(&body);
        let (tx, rx) = std::sync::mpsc::channel();
        self.bridge_tx
            .send(BridgeMsg::Write {
                data: RaftData(data),
                reply: tx,
            })
            .map_err(|_| {
                // The send itself failed: nothing was queued or
                // proposed, so this is a refusal, not an unknown
                // outcome (#688; read path answers the same way).
                Error::NotLeader("raft bridge loop stopped; statement not proposed".to_string())
            })?;
        Ok(rx)
    }

    /// Await a [`Self::pipeline_submit`] reply with the standard
    /// write-confirmation timeout.
    pub fn await_pipeline_reply(&self, rx: std::sync::mpsc::Receiver<Result<u64>>) -> Result<u64> {
        match rx.recv_timeout(self.write_timeout + Duration::from_secs(30)) {
            Ok(res) => {
                // #499 round 3: the reply is the Raft log index;
                // the WAL seq of the published record is index + 1
                // (`applied` is a WAL seq; the raft index is one
                // less). Attribute it to the executing session.
                // The dummy capture reply (0) notes nothing —
                // capture-aware callers skip the await, and the
                // flush notes its own real seq when it publishes.
                if let Ok(index) = res {
                    if index > 0 {
                        crate::sql::sessions::note_statement_published(index + 1);
                    }
                }
                res
            }
            Err(_) => Err(Error::OutcomeUnknown(
                "raft write confirmation timed out internally; outcome unknown — re-read the linearizable count before retrying".to_string(),
            )),
        }
    }

    fn leader_name(&self, leader_id: Option<u64>) -> String {
        match leader_id {
            Some(id) => match self.peers.get(&id) {
                Some(addr) => format!("leader {id} at {addr}"),
                None => format!("leader {id}"),
            },
            None => "leader unknown".to_string(),
        }
    }

    fn not_leader_error(&self) -> Error {
        let m = self.raft.metrics().borrow().clone();
        Error::NotLeader(format!(
            "node {} is not the raft leader (state={:?}); current {}",
            self.self_id,
            m.state,
            self.leader_name(m.current_leader)
        ))
    }

    /// Block until this leader's state machine has applied every
    /// entry currently in its log. A newly elected leader may hold
    /// committed-but-unapplied entries; planning a statement against
    /// the visible catalog/row counts before they apply would compute
    /// stale positional `start_row`s (the batch then applies as a
    /// fully-overlapping skip — acked but silently lost) or stale
    /// table-existence answers. Caller holds the write gate; the SM
    /// apply task progresses independently of the gate.
    pub fn wait_applied_through_log(&self, state: &ReplState) -> Result<()> {
        self.wait_applied_through_log_cancellable(state, &|| Ok(()))
    }

    /// [`Self::wait_applied_through_log`] with a cancellation check
    /// before the first slice and after every <=200 ms slice. The
    /// check is the statement's cancel token: its deadline is
    /// absolute (armed at statement start), so the stacked waits of
    /// one statement share one deadline instead of stacking fresh
    /// `write_timeout + 30 s` budgets, and a cancel/timeout returns
    /// the token's `Cancelled` error (SQLSTATE 57014) with the
    /// statement not proposed. With no token deadline the internal
    /// bound is unchanged.
    pub fn wait_applied_through_log_cancellable(
        &self,
        state: &ReplState,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + self.write_timeout + Duration::from_secs(30);
        loop {
            check()?;
            let applied = state.applied_seq();
            let last = state.wal().map(|w| w.last_seq()).unwrap_or(0);
            if applied >= last {
                return Ok(());
            }
            if self.core_stopped() {
                return Err(Error::NotLeader(
                    "raft core stopped; statement not proposed".to_string(),
                ));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                // Not proposed yet (#688): a refusal the client may
                // retry, never an unknown outcome.
                return Err(Error::NotLeader(format!(
                    "leader state machine lagging (applied_seq={applied} < wal_last_seq={last}); \
                     statement not proposed — retry after re-reading"
                )));
            }
            // Phase 7b: condvar wait (set_applied notifies) instead of
            // a 5 ms poll; slice the wait so a growing log tail is
            // re-read promptly.
            let remain = deadline - now;
            state.wait_for_seq(last, remain.min(Duration::from_millis(200)));
        }
    }

    /// Wait until this leader's SM has applied every entry that was
    /// Raft-committed (or WAL-visible) at snapshot time (#522): the
    /// storage-side committed marker leads the WAL tail whenever the
    /// SM lags the commit point, and a seed read in that window
    /// would miss a just-committed layout record entirely. The
    /// target is a fixed snapshot (seq = Raft index + 1, matching
    /// `applied_seq`); entries committed after the snapshot are
    /// behind any Append this reservation goes on to propose.
    fn wait_applied_through_committed_cancellable(
        &self,
        state: &ReplState,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let committed = self.meta.committed_index();
        let committed_seq = if committed > 0 {
            committed.saturating_add(1)
        } else {
            0
        };
        let wal_last = state.wal().map(|w| w.last_seq()).unwrap_or(0);
        let target = committed_seq.max(wal_last);
        if target == 0 {
            return Ok(());
        }
        let deadline = std::time::Instant::now() + self.write_timeout + Duration::from_secs(30);
        loop {
            check()?;
            if state.applied_seq() >= target {
                return Ok(());
            }
            if self.core_stopped() {
                return Err(Error::NotLeader(
                    "raft core stopped; statement not proposed".to_string(),
                ));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                // Not proposed yet (#688): a refusal the client may
                // retry, never an unknown outcome.
                return Err(Error::NotLeader(format!(
                    "leader state machine lagging (applied_seq={} < committed_seq={target}); \
                     statement not proposed — retry after re-reading",
                    state.applied_seq()
                )));
            }
            let remain = deadline - now;
            state.wait_for_seq(target, remain.min(Duration::from_millis(200)));
        }
    }

    /// Wait until this leader's SM has applied the just-committed
    /// entry at Raft index `raft_index` (#522 post-propose wait,
    /// #526 core-stopped check). Callers that propose under the
    /// write gate + pipeline barrier (maintenance statements) or
    /// that must not report success before apply hold those locks
    /// across this wait, so a stopped core must end it promptly:
    /// the 200 ms slices re-check [`Self::core_stopped`] between
    /// waits, exactly like [`Self::wait_applied_through_log_cancellable`],
    /// and return a clear outcome-unknown error naming the stopped
    /// core instead of burning the full 65 s deadline. A leadership
    /// change alone needs no check here: a committed entry still
    /// applies on this node as a follower. The overall bound is
    /// unchanged (65 s).
    pub fn wait_applied_after_commit_cancellable(
        &self,
        state: &ReplState,
        raft_index: u64,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let seq = raft_index.saturating_add(1);
        let deadline = std::time::Instant::now() + Duration::from_secs(65);
        loop {
            check()?;
            if state.applied_seq() >= seq {
                return Ok(());
            }
            if self.core_stopped() {
                return Err(Error::OutcomeUnknown(format!(
                    "raft entry {raft_index} committed but not yet applied on this leader \
                     (applied_seq={}); raft core stopped; outcome unknown — retry after \
                     re-reading",
                    state.applied_seq()
                )));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(Error::OutcomeUnknown(format!(
                    "raft entry {raft_index} committed but not yet applied on this leader \
                     (applied_seq={}); outcome unknown — retry after re-reading",
                    state.applied_seq()
                )));
            }
            let remain = deadline - now;
            state.wait_for_seq(seq, remain.min(Duration::from_millis(200)));
        }
    }

    /// Propose one statement (already-built `RecordKind` entries:
    /// a single entry, or a `Batch` when several) and wait until it
    /// is committed AND applied on this leader. Caller must hold the
    /// write gate. Errors: `NotLeader` when this node is not (or is
    /// no longer) the leader; `OutcomeUnknown` when the write may
    /// have committed but confirmation timed out or the node failed.
    pub fn propose_blocking(&self, entries: Vec<RecordKind>) -> Result<u64> {
        let rx = self.pipeline_submit(entries)?;
        self.await_pipeline_reply(rx)
    }

    /// Linearizable-leader-read gate for SELECTs. No-op on followers
    /// and when read mode is `none`.
    pub fn ensure_leader_read_blocking(&self) -> Result<()> {
        if self.read_mode == RaftReadMode::None {
            return Ok(());
        }
        if self.is_failed() {
            return Err(Error::NotLeader(format!(
                "node {} is in raft failed-stop state; reads refused",
                self.self_id
            )));
        }
        let m = self.raft.metrics().borrow().clone();
        if !matches!(m.state, openraft::ServerState::Leader) {
            return Ok(());
        }
        if self.read_mode == RaftReadMode::Lease {
            if let Some(ms) = m.millis_since_quorum_ack {
                if ms < (self.election_timeout_min_ms * 3 / 4).max(1) {
                    return Ok(());
                }
            }
            // Lease stale/absent: fall back to ReadIndex confirmation.
        }
        let (tx, rx) = std::sync::mpsc::channel();
        if self.bridge_tx.send(BridgeMsg::Read { reply: tx }).is_err() {
            return Err(Error::NotLeader("raft bridge loop stopped".to_string()));
        }
        let wait = self
            .write_timeout
            .max(Duration::from_millis(
                self.election_timeout_max_ms.saturating_mul(2),
            ))
            .max(Duration::from_secs(2));
        match rx.recv_timeout(wait + Duration::from_secs(10)) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(Error::NotLeader(
                "leader read confirmation timed out; refusing potentially stale read".to_string(),
            )),
        }
    }

    /// Async admin operation via the bridge loop (`add-node`,
    /// `remove-node`, `snapshot`/`compact`). Returns the reply text.
    ///
    /// This must stay fully async: the bridge loop is an async task
    /// on the same runtime, so blocking an async worker on a sync
    /// reply channel strands the bridge task's wakeup in that
    /// worker's local run queue (idle workers do not steal it while
    /// parked) and the operation hangs forever — the pre-fix
    /// `add-node`/`remove-node`/`snapshot`/`compact` admin hang.
    /// The reply therefore travels on a tokio oneshot and this
    /// future only ever pends.
    pub async fn admin_async(&self, op: &str, arg: &str) -> std::result::Result<String, String> {
        if self.is_failed() {
            return Err(format!(
                "error: node {} is in raft failed-stop state",
                self.self_id
            ));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.bridge_tx
            .send(BridgeMsg::Admin {
                op: op.to_string(),
                arg: arg.to_string(),
                reply: tx,
            })
            .map_err(|_| "error: raft bridge loop stopped".to_string())?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err("error: raft bridge loop stopped".to_string()),
        }
    }

    /// Blocking admin operation via the bridge loop (`add-node`,
    /// `remove-node`, `snapshot`). Returns the reply text.
    ///
    /// Only for callers on a blocking thread (e.g. a
    /// `spawn_blocking` task or a plain OS thread): it drives
    /// [`Self::admin_async`] with the runtime handle captured at
    /// startup. Calling it from an async worker thread panics
    /// (tokio `block_on` in async context) instead of silently
    /// deadlocking the runtime the way the old sync-channel wait
    /// did; async callers must await [`Self::admin_async`].
    pub fn admin_blocking(&self, op: &str, arg: &str) -> std::result::Result<String, String> {
        self.handle.block_on(self.admin_async(op, arg))
    }

    pub async fn trigger_snapshot(&self) -> std::result::Result<(), String> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn shutdown(&self) {
        // #433: on settle-bound expiry the root may NOT be quiescent,
        // so returning normally would be silent success on a broken
        // drain claim. Fail loud instead: panic (fail-stop, like a
        // Fatal storage error) after an eprintln naming the pending
        // work. The process must exit at this boundary; an in-process
        // caller that catches the panic has been told explicitly not
        // to reopen the root. The bound is 120 s by default
        // (`ESUYO_RAFT_SHUTDOWN_SETTLE_MS`), so this is a stuck-
        // worker report, not a shutdown hang.
        if let Err(msg) = self
            .shutdown_with_settle_bound(raft_shutdown_settle_bound())
            .await
        {
            crate::log_line!("esuyo-server: RaftRuntime::shutdown: {msg}");
            panic!("RaftRuntime::shutdown: {msg}");
        }
    }

    /// #414 drain + #433 background settle with an explicit bound.
    /// `Err` means the bound expired with work still pending for
    /// this runtime's root (see `shutdown` for the public contract);
    /// retrying after the pending work settles returns `Ok`.
    pub(crate) async fn shutdown_with_settle_bound(
        &self,
        bound: Duration,
    ) -> std::result::Result<(), String> {
        // #414 drain, close FIRST: the core's SM worker can still
        // dispatch queued batches after `raft.shutdown()` returns,
        // so refuse new guarded work atomically before stopping
        // the core — a queued apply that starts after the drain
        // check would otherwise touch root files the next
        // incarnation is about to heal-cut.
        self.apply_tracker.close();
        let _ = self.raft.shutdown().await;
        // #414 drain: `raft.shutdown()` stops the core but does not
        // join an SM apply already dispatched to a blocking thread
        // (overlap verification pins column mmaps there) nor a
        // detached snapshot build. Wait for every in-flight
        // apply/install/build that began before the close to
        // finish before returning, so the previous incarnation is
        // fully stopped — no reader or writer of the root files
        // remains — before the next incarnation opens the root and
        // its startup heal may cut column files in place below the
        // previous physical length.
        self.apply_tracker.wait_drained().await;
        // #433: applies schedule background seal/vacuum publishes on
        // PROCESS-GLOBAL workers outside ApplyTracker (the review
        // reproduced a publish landing after shutdown returned).
        // Close-first + drain above means no new job can be
        // scheduled by this incarnation's applies; now stop the
        // tier mover, unregister the vacuum sweep for this root,
        // settle seal/vacuum jobs, and wait out the detached
        // checkpoint worker — all bounded by ONE deadline, on a
        // blocking thread so no async worker is parked behind it.
        let deadline = std::time::Instant::now() + bound;
        let root = self.root.clone();
        let tier_registry = self.tier_registry.clone();
        let state = Arc::clone(&self.state);
        match tokio::task::spawn_blocking(move || {
            settle_shutdown_bg_work(&root, &tier_registry, &state, deadline)
        })
        .await
        {
            Ok(result) => result,
            Err(e) => Err(format!(
                "shutdown settle task failed to join: {e}; root may not be quiescent"
            )),
        }
    }

    /// #414 drain observability: in-flight applies/installs right
    /// now, and how many have finished since node start. Tests use
    /// these to prove `shutdown` returns only after a parked apply
    /// has completed (finished count advances after shutdown
    /// returns only on a tree without the drain).
    pub fn apply_in_flight(&self) -> u64 {
        self.apply_tracker.active_count()
    }

    pub fn applies_finished(&self) -> u64 {
        self.apply_tracker.finished_count()
    }

    /// Server-side Raft RPC dispatch (one RPC per connection). Returns
    /// `(response_frame_type, payload)`; payload is the serde JSON of
    /// the openraft `Result<_, RaftError/Fatal>`.
    pub async fn raft_rpc(
        &self,
        ty: u8,
        body: &[u8],
    ) -> std::result::Result<(u8, Vec<u8>), String> {
        if ty == net::MSG_RAFT_APPEND_REQ {
            let prof = RaftProfileTimer::new();
            let rpc: openraft::raft::AppendEntriesRequest<TypeConfig> =
                serde_json::from_slice(body).map_err(|e| format!("bad append-entries rpc: {e}"))?;
            let leader_term = rpc.vote.leader_id().term;
            let leader_commit = rpc.leader_commit;
            // Where this log matches the leader's if the append succeeds.
            let matched = rpc.entries.last().map(|e| e.log_id).or(rpc.prev_log_id);
            // #332: do not campaign while this AppendEntries is in
            // flight. The core processing below includes the WAL
            // append + fsync wait; if that runs past the election
            // timeout the vote timer ages even though the leader is
            // alive and retrying (its retries queue behind this
            // append), and campaigning on completion would inflate
            // the term and depose the leader. Suppression ends when
            // the core answers; queued retries then touch the vote
            // timer before the next tick is processed. The
            // processing-delay hook (test-only) sits inside the
            // suppressed window to simulate the slow append.
            self.election_suppress_begin();
            let processing_delay = self.faults.append_processing_delay();
            if !processing_delay.is_zero() {
                tokio::time::sleep(processing_delay).await;
            }
            let res = self.raft.append_entries(rpc).await;
            self.election_suppress_end();
            prof.record(RAFT_PROFILE_RPC_SERVER_HANDLE);
            // Test-only (#332): late ack after the core already
            // appended — the leader must retry the tail itself.
            let response_delay = self.faults.take_append_response_delay_once();
            if !response_delay.is_zero() {
                tokio::time::sleep(response_delay).await;
            }
            if matches!(res, Ok(openraft::raft::AppendEntriesResponse::Success))
                && self.meta.snapshot().fenced
                && fence_can_lift(leader_term, leader_commit, matched)
            {
                self.meta
                    .update(|m| {
                        m.fenced = false;
                        m.fenced_committed = None;
                    })
                    .map_err(|e| format!("persist fence lift: {e}"))?;
                // Another AppendEntries may still be in flight and
                // suppressing; its suppression end re-enables
                // elections (the fence is lifted by then).
                if !self.election_suppressed() {
                    self.raft.runtime_config().elect(true);
                }
            }
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            Ok((net::MSG_RAFT_APPEND_RESP, payload))
        } else if ty == net::MSG_RAFT_VOTE_REQ {
            let rpc: openraft::raft::VoteRequest<u64> =
                serde_json::from_slice(body).map_err(|e| format!("bad vote rpc: {e}"))?;
            let meta_snap = self.meta.snapshot();
            if meta_snap.fenced
                && !fenced_may_vote(
                    meta_snap.fenced_committed,
                    meta_snap.vote,
                    rpc.last_log_id,
                    rpc.vote,
                )
            {
                // Fenced (damaged-log reset): refuse the vote unless
                // the candidate's log covers this node's remembered
                // commit point (`fenced_may_vote`). With an empty log
                // this node would otherwise grant to any candidate,
                // and in a 3-node cluster that vote can be the
                // majority-maker for a stale candidate missing
                // committed entries (the node that held a committed
                // copy is exactly the one whose disk was damaged).
                // AppendEntries/snapshot RPCs still flow so the
                // leader can heal the node; the fence lifts once its
                // log reaches the leader's commit index.
                //
                // The covering-candidate exception is what breaks
                // the 2-node circular deadlock: the survivor needs
                // this node's vote to elect itself leader, and this
                // node needs that leader's AppendEntries to unfence.
                // A candidate whose log covers the fence point
                // provably contains every entry this node committed
                // before the damage, so its election cannot lose
                // committed data (see `fenced_may_vote`).
                let vote = meta_snap.vote.unwrap_or_default();
                let res: std::result::Result<openraft::raft::VoteResponse<u64>, RaftError<u64>> =
                    Ok(openraft::raft::VoteResponse::new(vote, None, false));
                let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
                return Ok((net::MSG_RAFT_VOTE_RESP, payload));
            }
            // Unfenced, or fenced-but-covering-candidate: fall
            // through to the Raft core, which applies its own term /
            // never-vote-twice / log-comparison rules. Granting
            // here does not lift the fence (no campaigning until
            // healed via AppendEntries, above).
            let res = self.raft.vote(rpc).await;
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            Ok((net::MSG_RAFT_VOTE_RESP, payload))
        } else if ty == net::MSG_RAFT_SNAPSHOT_CHUNK_REQ {
            self.handle_snapshot_chunk(body).await
        } else {
            Err(format!("unknown raft rpc frame type {ty}"))
        }
    }
}

/// Maximum number of queued bridge writes coalesced into one
/// Raft log entry (Phase 7d item 6 leader batching). One log
/// entry costs one WAL fsync per node plus one AppendEntries RPC
/// round, and the leader's log store fsyncs serially, so under
/// concurrent clients the fsync — not the clients — caps commit
/// throughput. Coalescing up to this many writes into a single
/// `Batch` entry cuts the fsync/RPC count per statement
/// proportionally. `ESUYO_RAFT_WRITE_BATCH=0` disables.
fn raft_write_batch_max() -> usize {
    static MAX: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAX.get_or_init(|| {
        std::env::var("ESUYO_RAFT_WRITE_BATCH")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(64)
    })
}

/// Group-commit collection window for bridge write batching
/// (Phase 7d item 6): after the first write of a batch arrives,
/// the bridge waits at most this long for more writes to queue
/// before issuing. Each client thread has one outstanding write,
/// so without a window the queue is usually empty at drain time
/// and nothing batches; with a few-ms window the concurrent
/// clients' writes land together. Costs up to this much added
/// latency per write under load (nothing when idle past the
/// first arrival). `ESUYO_RAFT_WRITE_BATCH_MS=0` = drain-only.
///
/// Default 0.5 ms (small-insert retune, was 2 ms): on the
/// bench host the 2 ms cap was hit on almost every round (writers
/// trickle in >0.5 ms apart, so the quiet period below rarely
/// fired), putting ~2 ms of pure collection latency on a ~4.5 ms
/// commit round. 0.5 ms/0.1 ms-quiet measured (medians of >=3
/// alternating reps, raft3, 10-row stmts): 8 clients 15.5k ->
/// 22.1k rows/s, 16 clients 33.7k -> 39.3k rows/s, 1 client
/// unchanged (window adaptive-off), 1-row 8 clients +22%.
/// Smaller batches than the old default, but each saved millisecond
/// of collection latency outweighs the extra fsync wave per round
/// at these client counts; the knobs remain env-tunable.
pub(super) fn raft_write_batch_window() -> Duration {
    static WIN: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *WIN.get_or_init(|| {
        // Fractional ms accepted (like the quiet knob): sub-ms
        // windows are a legitimate tuning point, and silently
        // falling back to the default on "0.5" would measure the
        // wrong configuration.
        let ms = std::env::var("ESUYO_RAFT_WRITE_BATCH_MS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.5)
            .clamp(0.0, 60_000.0);
        Duration::from_secs_f64(ms / 1000.0)
    })
}

/// Quiet period for bridge write batching: after this long with no
/// new write arriving, the current batch is issued even if the
/// hard collection window (`raft_write_batch_window`) has not
/// expired. Every concurrent client has exactly one write
/// outstanding, so a round of writes arrives as a burst: once the
/// burst goes quiet the round is complete and waiting out the rest
/// of the fixed window is pure added latency on every round (the
/// old fixed 2 ms wait cost ~2 ms of every ~5 ms commit round at
/// 8 clients). Default 0.1 ms (retuned, was 0.5 ms — see
/// `raft_write_batch_window`): with the 0.5 ms hard window the
/// quiet period is the usual stop, keeping collection latency
/// near the burst-arrival spacing. A straggler arriving after the quiet gap simply
/// starts the next batch — correctness is unaffected (receive
/// order == reservation order either way), and the hard window
/// still caps total collection delay when arrivals keep coming.
/// `ESUYO_RAFT_WRITE_BATCH_QUIET_MS=0` (or >= the hard window)
/// reproduces drain-only / fixed-window collection respectively.
pub(super) fn raft_write_batch_quiet() -> Duration {
    static QUIET: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *QUIET.get_or_init(|| {
        let ms = std::env::var("ESUYO_RAFT_WRITE_BATCH_QUIET_MS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.1)
            .clamp(0.0, 60_000.0);
        Duration::from_secs_f64(ms / 1000.0)
    })
}

/// When to stop collecting a write batch: at the hard deadline
/// (first arrival + window), or `quiet` after the last write
/// arrival, whichever comes first.
pub(super) fn batch_stop_at(
    hard_deadline: tokio::time::Instant,
    last_arrival: tokio::time::Instant,
    quiet: Duration,
) -> tokio::time::Instant {
    hard_deadline.min(last_arrival + quiet)
}

/// Coalesce encoded write payloads (`[kind_byte][payload]` per
/// statement, as built by `pipeline_submit`) into one `Batch`
/// log entry's payload. Nested `Batch` kinds are flattened —
/// apply iterates entries in order either way.
///
/// This splices the already-encoded bytes instead of decoding
/// every statement's columns and re-encoding them: the `Batch`
/// payload is `[u32 count]` followed by `[kind u8][len u32]
/// [payload]` frames, which is exactly how a single write's
/// `[kind][payload]` bytes re-frame, and a nested batch's frames
/// copy verbatim. The bridge runs on an async worker, so the old
/// decode+encode of every coalesced statement (allocating every
/// column vector twice) sat directly on the commit path of each
/// batch. `None` on any malformed input (the caller then issues
/// the writes singly, exactly as before batching).
pub(super) fn combine_write_datas<'a>(
    datas: impl IntoIterator<Item = &'a RaftData>,
) -> Option<RaftData> {
    let datas: Vec<&RaftData> = datas.into_iter().collect();
    if datas.len() <= 1 {
        return None;
    }
    let mut frames: Vec<u8> = Vec::new();
    let mut count: u32 = 0;
    for data in &datas {
        let (kind_byte, payload) = data.0.split_first()?;
        if *kind_byte == KIND_BATCH {
            // Nested batch: copy its subentry frames verbatim
            // after checking the declared count matches the
            // bytes actually present.
            let mut rest = payload;
            let declared = rest.get(..4)?;
            let declared = u32::from_le_bytes(declared.try_into().ok()?) as usize;
            rest = rest.get(4..)?;
            let mut seen = 0usize;
            while !rest.is_empty() {
                let (sub_kind, frame) = rest.split_first()?;
                if *sub_kind == KIND_BATCH || *sub_kind == KIND_RAFT_MEMBERSHIP {
                    return None;
                }
                let len_bytes = frame.get(..4)?;
                let len = u32::from_le_bytes(len_bytes.try_into().ok()?) as usize;
                let frame_len = 5usize.checked_add(len)?;
                let whole = rest.get(..frame_len)?;
                frames.extend_from_slice(whole);
                rest = rest.get(frame_len..)?;
                seen += 1;
            }
            if seen != declared || seen == 0 {
                return None;
            }
            count = count.checked_add(seen as u32)?;
        } else {
            // Membership records must never ride inside a Batch
            // (the encoder rejects them there); fall back to
            // issuing this write singly.
            if *kind_byte == KIND_RAFT_MEMBERSHIP {
                return None;
            }
            frames.push(*kind_byte);
            frames.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frames.extend_from_slice(payload);
            count = count.checked_add(1)?;
        }
    }
    if count == 0 || count > 100_000 {
        return None;
    }
    let mut data = Vec::with_capacity(1 + 4 + frames.len());
    data.push(KIND_BATCH);
    data.extend_from_slice(&count.to_le_bytes());
    data.extend_from_slice(&frames);
    Some(RaftData(data))
}

/// Per-reply copy of a bridge write result. The bridge only
/// produces `Ok` / `NotLeader` / `Repl` / `OutcomeUnknown`, all
/// rebuilt here with their message preserved (`Error` itself is
/// not `Clone`).
fn clone_write_result(r: &Result<u64>) -> Result<u64> {
    match r {
        Ok(v) => Ok(*v),
        Err(Error::NotLeader(m)) => Err(Error::NotLeader(m.clone())),
        Err(Error::Repl(m)) => Err(Error::Repl(m.clone())),
        Err(Error::OutcomeUnknown(m)) => Err(Error::OutcomeUnknown(m.clone())),
        Err(e) => Err(Error::Repl(e.to_string())),
    }
}

/// Record the failed-stop exactly once: the first caller wins the
/// reason slot and prints the single loud log line every later
/// watcher tick / bridge reply would otherwise have to repeat.
/// The stored reason always carries the underlying Fatal display
/// (e.g. the StorageError naming the apply/log/snapshot operation
/// and its io cause), never just a channel error.
fn note_raft_failed_stop(
    failed: &AtomicBool,
    failed_reason: &RwLock<Option<String>>,
    self_id: u64,
    cause: &str,
) {
    if !failed.swap(true, Ordering::SeqCst) {
        let reason = format!("raft fatal: {cause}");
        match failed_reason.write() {
            Ok(mut g) => *g = Some(reason.clone()),
            Err(p) => *p.into_inner() = Some(reason.clone()),
        }
        crate::log_line!("esuyo-server: raft node {self_id} failed-stop: {reason}");
    }
}

/// Best-effort recovery of the Fatal that stopped the Raft core,
/// for the bridge paths where the raw oneshot only reports
/// "channel closed". OpenRaft records the stopping error in the
/// metrics `running_state`; poll briefly for it (the core may not
/// have published it yet when the responder was dropped), mirroring
/// OpenRaft's own bounded wait in `get_core_stopped_error_bounded`.
/// A panicked core never sets `running_state`, so on timeout fall
/// back to a generic cause — the panic message itself is printed
/// to stderr by the panic hook.
async fn core_fatal_cause(raft: &RaftHandle) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        let cause = {
            let m = raft.metrics();
            let borrowed = m.borrow();
            match &borrowed.running_state {
                Err(f) => Some(format!("{f}")),
                Ok(_) => None,
            }
        };
        if let Some(c) = cause {
            return c;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    "raft core stopped without a fatal detail in metrics (see node log for a panic)".to_string()
}

pub(super) fn bridge_loop(
    raft: RaftHandle,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<BridgeMsg>,
    write_timeout: Duration,
    self_id: u64,
    peers: BTreeMap<u64, String>,
    failed: Arc<AtomicBool>,
    failed_reason: Arc<RwLock<Option<String>>>,
) {
    let rt = tokio::runtime::Handle::current();
    let batch_max = raft_write_batch_max();
    rt.clone().spawn(async move {
        // Non-write messages pulled aside while draining a write
        // batch are processed next, before any new recv, so
        // bridge ordering is preserved.
        let mut pending: std::collections::VecDeque<BridgeMsg> = std::collections::VecDeque::new();
        // Adaptive batch window: on while batches form, off after
        // 8 consecutive single-write batches so an idle/single
        // client never pays the collection latency. A drain that
        // finds >1 queued writes turns it back on immediately.
        let mut window_on = true;
        let mut single_streak: u32 = 0;
        while let Some(msg) = match pending.pop_front() {
            Some(m) => Some(m),
            None => rx.recv().await,
        } {
            match msg {
                BridgeMsg::Write { data, reply } => {
                    // Phase 7b pipelining: issue the fire-forget send
                    // HERE, in bridge receive order (this is what
                    // makes Raft log order equal the callers'
                    // start_row reservation order), then await
                    // commit+apply concurrently per write in its own
                    // task. The previous serial `client_write` await
                    // head-of-line blocked every later write behind
                    // the slowest commit.
                    //
                    // Phase 7d item 6 batching: coalesce writes
                    // arriving within a short group-commit window
                    // into ONE `Batch` log entry, so a contended
                    // leader pays one WAL fsync + one AppendEntries
                    // round per batch instead of per statement.
                    // Receive order is preserved (entries flatten
                    // in queue order), so reservation order == log
                    // order still holds; every waiter in the batch
                    // is answered with the batch entry's result.
                    let mut batch: Vec<(RaftData, std::sync::mpsc::Sender<Result<u64>>)> =
                        vec![(data, reply)];
                    let prof_collect = RaftProfileTimer::new();
                    if batch_max > 1 {
                        let window = if window_on {
                            raft_write_batch_window()
                        } else {
                            Duration::ZERO
                        };
                        // Collection stops at the hard window OR
                        // after a quiet gap with no new write
                        // arrival (see `raft_write_batch_quiet`):
                        // a burst of concurrent writers completes
                        // long before the fixed window expires.
                        let quiet = if window.is_zero() {
                            Duration::ZERO
                        } else {
                            raft_write_batch_quiet().min(window)
                        };
                        let start = tokio::time::Instant::now();
                        let hard_deadline = start + window;
                        let mut last_arrival = start;
                        while batch.len() < batch_max {
                            match rx.try_recv() {
                                Ok(BridgeMsg::Write { data, reply }) => {
                                    batch.push((data, reply));
                                    last_arrival = tokio::time::Instant::now();
                                    continue;
                                }
                                Ok(other) => {
                                    pending.push_back(other);
                                    continue;
                                }
                                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                                    break;
                                }
                                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
                            }
                            if window.is_zero() {
                                break;
                            }
                            let stop = batch_stop_at(hard_deadline, last_arrival, quiet);
                            if tokio::time::Instant::now() >= stop {
                                break;
                            }
                            match tokio::time::timeout_at(stop, rx.recv()).await {
                                Ok(Some(BridgeMsg::Write { data, reply })) => {
                                    batch.push((data, reply));
                                    last_arrival = tokio::time::Instant::now();
                                }
                                Ok(Some(other)) => pending.push_back(other),
                                Ok(None) => break,
                                Err(_) => break,
                            }
                        }
                    }
                    prof_collect.record(RAFT_PROFILE_BRIDGE_COLLECT);
                    raft_profile_note_batch(batch.len());
                    // Adaptive window bookkeeping: a multi-write batch
                    // proves contention (window on, streak reset);
                    // 8 consecutive singles turn the window off so an
                    // idle/single client pays no collection latency.
                    // When off, the drain above still finds queued
                    // writes and re-enables the window immediately.
                    if batch.len() > 1 {
                        window_on = true;
                        single_streak = 0;
                    } else {
                        single_streak = single_streak.saturating_add(1);
                        if single_streak >= 8 {
                            window_on = false;
                        }
                    }
                    let combined = if batch.len() > 1 {
                        combine_write_datas(batch.iter().map(|(d, _)| d))
                    } else {
                        None
                    };
                    // (data to issue, replies to answer) groups: one
                    // combined entry, or one entry per write when
                    // batching is off/unavailable.
                    let issues: Vec<(RaftData, Vec<std::sync::mpsc::Sender<Result<u64>>>)> =
                        match combined {
                            Some(data) => {
                                vec![(data, batch.into_iter().map(|(_, r)| r).collect())]
                            }
                            None => batch
                                .into_iter()
                                .map(|(d, r)| (d, vec![r]))
                                .collect(),
                        };
                    for (data, replies) in issues {
                        let deadline = tokio::time::Instant::now() + write_timeout;
                        let prof_issue = RaftProfileTimer::new();
                        match tokio::time::timeout_at(deadline, raft.client_write_ff(data)).await {
                            Ok(Ok(rx)) => {
                                let peers = peers.clone();
                                let failed_c = Arc::clone(&failed);
                                let failed_reason_c = Arc::clone(&failed_reason);
                                let raft_c = raft.clone();
                                let prof_reply = RaftProfileTimer::new();
                                rt.spawn(async move {
                                    let res: Result<u64> =
                                        match tokio::time::timeout_at(deadline, rx).await {
                                            Ok(Ok(Ok(resp))) => Ok(resp.log_id.index),
                                            Ok(Ok(Err(ClientWriteError::ForwardToLeader(f)))) => {
                                                // The write was already ISSUED to
                                                // the raft core (`client_write_ff`
                                                // accepted it while this node was
                                                // leader), so its entry is in the
                                                // log and may still commit —
                                                // directly, or indirectly when a
                                                // later leader commits prior-term
                                                // entries (issue #657: a term-3
                                                // entry committed under a term-7
                                                // noop, while the client had been
                                                // told "not leader" and retried,
                                                // duplicating the rows). A
                                                // definitive NotLeader/25006 here
                                                // ("write was refused, nothing
                                                // applied") is therefore a lie
                                                // that makes every retrying
                                                // client (crashtest leader_do,
                                                // the gateway's 25006 retry)
                                                // duplicate the write. The only
                                                // honest answer post-issue is
                                                // OutcomeUnknown: the client must
                                                // re-read before retrying.
                                                // NotLeader stays correct only
                                                // for pre-proposal refusals
                                                // (`ensure_leader_for_write`).
                                                let who = match f.leader_id {
                                                    Some(id) => match peers.get(&id) {
                                                        Some(addr) => {
                                                            format!("leader {id} at {addr}")
                                                        }
                                                        None => format!("leader {id}"),
                                                    },
                                                    None => "leader unknown".to_string(),
                                                };
                                                Err(Error::OutcomeUnknown(format!(
                                                    "leadership changed during write (forwarded to {who}); outcome unknown — it may or may not have committed; re-read the linearizable count before retrying"
                                                )))
                                            }
                                            Ok(Ok(Err(
                                                ClientWriteError::ChangeMembershipError(e),
                                            ))) => Err(Error::Repl(format!(
                                                "membership write rejected: {e}"
                                            ))),
                                            Ok(Err(_closed)) => {
                                                // The raw oneshot only says
                                                // "channel closed": the core
                                                // dropped the responder because
                                                // it stopped. Recover the real
                                                // Fatal from metrics so the
                                                // client (and failed_reason)
                                                // name the cause, not the
                                                // channel.
                                                let cause = core_fatal_cause(&raft_c).await;
                                                note_raft_failed_stop(
                                                    &failed_c,
                                                    &failed_reason_c,
                                                    self_id,
                                                    &cause,
                                                );
                                                Err(Error::OutcomeUnknown(format!(
                                                    "raft fatal on write ({cause}); outcome unknown — re-read the linearizable count before retrying"
                                                )))
                                            }
                                            Err(_) => Err(Error::OutcomeUnknown(format!(
                                                "write timed out after {:?}; outcome unknown — it may or may not have committed; re-read the linearizable count before retrying",
                                                write_timeout
                                            ))),
                                        };
                                    prof_reply.record(RAFT_PROFILE_BRIDGE_REPLY_WAIT);
                                    let mut replies = replies.into_iter();
                                    if let Some(first) = replies.next() {
                                        for r in replies.by_ref() {
                                            let _ = r.send(clone_write_result(&res));
                                        }
                                        let _ = first.send(res);
                                    }
                                });
                            }
                            Ok(Err(f)) => {
                                let cause = format!("{f}");
                                note_raft_failed_stop(&failed, &failed_reason, self_id, &cause);
                                let res: Result<u64> = Err(Error::OutcomeUnknown(format!(
                                    "raft fatal on write ({cause}); outcome unknown — re-read the linearizable count before retrying"
                                )));
                                let mut replies = replies.into_iter();
                                if let Some(first) = replies.next() {
                                    for r in replies.by_ref() {
                                        let _ = r.send(clone_write_result(&res));
                                    }
                                    let _ = first.send(res);
                                }
                            }
                            Err(_) => {
                                let res: Result<u64> = Err(Error::OutcomeUnknown(format!(
                                    "write timed out after {:?}; outcome unknown — it may or may not have committed; re-read the linearizable count before retrying",
                                    write_timeout
                                )));
                                for r in replies {
                                    let _ = r.send(clone_write_result(&res));
                                }
                            }
                        }
                        prof_issue.record(RAFT_PROFILE_BRIDGE_ISSUE_FF);
                    }
                }
                BridgeMsg::Read { reply } => {
                    let res = read_once(&raft, write_timeout, self_id, &peers).await;
                    let _ = reply.send(res);
                }
                BridgeMsg::Admin { op, arg, reply } => {
                    // Spawned like write-reply waits: a membership
                    // change (learner catch-up + joint-consensus
                    // commit) or a snapshot can take seconds, and
                    // awaiting it inline here would stall every
                    // queued write/read behind it. The Raft core
                    // serialises the membership change against
                    // concurrent writes itself.
                    let raft_c = raft.clone();
                    rt.spawn(async move {
                        let res = admin_once(&raft_c, &op, &arg).await;
                        let _ = reply.send(res);
                    });
                }
            }
        }
    });
}

async fn read_once(
    raft: &RaftHandle,
    timeout: Duration,
    self_id: u64,
    peers: &BTreeMap<u64, String>,
) -> Result<Option<LogId<u64>>> {
    match tokio::time::timeout(timeout, raft.ensure_linearizable()).await {
        Ok(Ok(id)) => Ok(id),
        Ok(Err(e)) => {
            let name = match &e {
                RaftError::APIError(CheckIsLeaderError::ForwardToLeader(f)) => match f.leader_id {
                    Some(id) => match peers.get(&id) {
                        Some(addr) => format!("leader {id} at {addr}"),
                        None => format!("leader {id}"),
                    },
                    None => "leader unknown".to_string(),
                },
                _ => "leader unknown".to_string(),
            };
            let _ = self_id;
            match e {
                RaftError::APIError(CheckIsLeaderError::ForwardToLeader(_)) => {
                    Err(Error::NotLeader(format!("not leader; current {name}")))
                }
                RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(q)) => Err(
                    Error::NotLeader(format!("leader lost quorum ({q}); current {name}")),
                ),
                RaftError::Fatal(f) => Err(Error::Repl(format!("raft fatal on leader read: {f}"))),
            }
        }
        Err(_) => Err(Error::NotLeader(
            "leader read confirmation timed out; refusing potentially stale read".to_string(),
        )),
    }
}

async fn admin_once(raft: &RaftHandle, op: &str, arg: &str) -> std::result::Result<String, String> {
    let timeout = Duration::from_secs(120);
    match op {
        "add-node" => {
            // arg: "<id>=<addr>"
            let (id_s, addr) = arg
                .split_once('=')
                .ok_or_else(|| "error: add-node expects <id>=<addr>".to_string())?;
            let id: u64 = id_s
                .trim()
                .parse()
                .map_err(|_| format!("error: bad raft node id {id_s:?}"))?;
            let addr = addr.trim().to_string();
            if addr.is_empty() {
                return Err("error: add-node expects a non-empty address".to_string());
            }
            let node = BasicNode::new(addr.clone());
            tokio::time::timeout(timeout, raft.add_learner(id, node.clone(), true))
                .await
                .map_err(|_| "error: add-node (learner) timed out".to_string())?
                .map_err(|e| format!("error: add-node learner failed: {e}"))?;
            let mut voters = BTreeMap::new();
            voters.insert(id, node);
            tokio::time::timeout(
                timeout,
                raft.change_membership(openraft::ChangeMembers::AddVoters(voters), false),
            )
            .await
            .map_err(|_| "error: add-node (voter) timed out".to_string())?
            .map_err(|e| format!("error: add-node voter failed: {e}"))?;
            Ok(format!("added node {id} at {addr} as voter"))
        }
        "remove-node" => {
            // arg: "<id>" (an "=addr" suffix is tolerated and ignored)
            let id_s = arg.split('=').next().unwrap_or("").trim();
            let id: u64 = id_s
                .parse()
                .map_err(|_| format!("error: bad raft node id {id_s:?}"))?;
            let mut set = BTreeSet::new();
            set.insert(id);
            tokio::time::timeout(
                timeout,
                raft.change_membership(openraft::ChangeMembers::RemoveVoters(set), false),
            )
            .await
            .map_err(|_| "error: remove-node timed out".to_string())?
            .map_err(|e| format!("error: remove-node failed: {e}"))?;
            Ok(format!("removed node {id}"))
        }
        "snapshot" | "compact" => {
            tokio::time::timeout(timeout, async { raft.trigger().snapshot().await })
                .await
                .map_err(|_| "error: snapshot timed out".to_string())?
                .map_err(|e| format!("error: snapshot failed: {e}"))?;
            Ok("snapshot triggered".to_string())
        }
        other => Err(format!("error: unknown raft admin operation {other:?}")),
    }
}

/// Watchdog progress key: (commit_seq, last_log_seq, per-peer matched).
type ReplicationProgressKey = (u64, u64, Vec<(u64, u64)>);

/// Whether a leader that has made no replication progress for
/// `stalled_for` should be flagged (#101): it is leader, at least
/// one peer is in its replication set, and something is owed to a
/// peer — uncommitted entries exist beyond the commit index, or a
/// peer's matched index lags the commit index (all in WAL-seq space,
/// like `RaftStatusInfo`). An up-to-date leader with every peer
/// caught up is idle, not stalled.
pub(super) fn leader_replication_stalled(
    is_leader: bool,
    commit_index: u64,
    last_log_index: u64,
    peers: &[(u64, u64)],
    stalled_for: Duration,
) -> bool {
    is_leader
        && stalled_for >= Duration::from_secs(30)
        && !peers.is_empty()
        && (commit_index < last_log_index
            || peers.iter().any(|(_, matched)| *matched < commit_index))
}

/// Whether a leader may currently be considered in contact with a
/// voting majority (#602): off-leader and single-voter leaders are
/// trivially fresh; a multi-voter leader is fresh only when a
/// quorum acked its AppendEntries within `max_age_ms` (the
/// watcher passes the effective `election_timeout_max` — the
/// leader-lease bound, past which followers are free to elect a
/// new leader). `None` (never quorum-acked this term) is stale.
pub(super) fn leader_quorum_fresh(
    is_leader: bool,
    voter_count: usize,
    millis_since_quorum_ack: Option<u64>,
    max_age_ms: u64,
) -> bool {
    if !is_leader || voter_count <= 1 {
        return true;
    }
    matches!(millis_since_quorum_ack, Some(age) if age <= max_age_ms.max(1))
}

/// Per-peer watchdog (#251): peers that are owed replication
/// (`matched < last_log_index`) and whose *own* matched index has
/// not advanced for >=30 s, regardless of other peers committing.
/// `last_advance` is the watcher's per-peer last-advance instant;
/// a peer with no entry is not flagged (its timer starts on first
/// sight). An advancing snapshot transfer resets the peer's timer
/// in the watcher before this is called, so it never flags here.
/// Returns `(peer_id, matched, stalled_for)` per stalled peer.
pub(super) fn stalled_peers(
    is_leader: bool,
    last_log_index: u64,
    peers: &[(u64, u64)],
    last_advance: &BTreeMap<u64, Instant>,
    now: Instant,
) -> Vec<(u64, u64, Duration)> {
    if !is_leader {
        return Vec::new();
    }
    peers
        .iter()
        .filter_map(|(id, matched)| {
            if *matched >= last_log_index {
                return None;
            }
            let since = last_advance.get(id)?;
            let stalled_for = now.saturating_duration_since(*since);
            (stalled_for >= Duration::from_secs(30)).then_some((*id, *matched, stalled_for))
        })
        .collect()
}

pub(super) async fn watcher_loop(
    raft: RaftHandle,
    state: Arc<ReplState>,
    self_id: u64,
    peers: BTreeMap<u64, String>,
    read_mode_str: String,
    failed: Arc<AtomicBool>,
    failed_reason: Arc<RwLock<Option<String>>>,
    engine: Arc<crate::Engine>,
    runtime: Arc<RaftRuntime>,
    meta: Arc<RaftMetaFile>,
    iters: Arc<AtomicU64>,
) {
    let mut rx = raft.metrics();
    let mut elections: u64 = 0;
    let mut last_leader_term: u64 = 0;
    let mut last_role: Option<Role> = None;
    let mut last_leader_addr: Option<String> = None;
    let mut tick: u64 = 0;
    // Leader-replication watchdog (#101): progress key + when it last
    // changed, and when the watchdog last logged, so a leader that
    // stops dialling/progressing toward a live peer is named in the
    // node log with its full replication state instead of freezing
    // silently. Detection only: Openraft owns the replication
    // streams (the re-dial itself happens via bounded RPC sends and
    // snapshot-build bounds that drop/retry wedged work).
    let mut last_progress_key: Option<ReplicationProgressKey> = None;
    let mut last_progress_at = std::time::Instant::now();
    let mut last_watchdog_log: Option<std::time::Instant> = None;
    // Per-peer progress (#251): (matched, when that peer last
    // advanced — by matched change or by an accepted snapshot chunk
    // for a transfer still in flight). Keyed by peer id so one
    // stalled follower is named even while the quorum commits.
    let mut peer_progress: BTreeMap<u64, (u64, std::time::Instant)> = BTreeMap::new();
    let mut peer_snapshot_chunks: BTreeMap<u64, u64> = BTreeMap::new();
    let mut peer_watchdog_log: BTreeMap<u64, std::time::Instant> = BTreeMap::new();
    loop {
        iters.fetch_add(1, Ordering::Relaxed);
        let changed = tokio::time::timeout(Duration::from_millis(100), rx.changed()).await;
        tick += 1;
        let m = rx.borrow().clone();
        if changed.is_err() && !tick.is_multiple_of(3) {
            // Periodic refresh at ~300ms even without metric changes so
            // committed index / failure state stay current.
            continue;
        }
        // Failure (fail-stop) detection.
        let mut failed_now: Option<String> = None;
        if let Err(f) = &m.running_state {
            failed_now = Some(format!("{f}"));
        }
        let is_failed = failed.load(Ordering::SeqCst) || failed_now.is_some();
        if let Some(reason) = &failed_now {
            note_raft_failed_stop(&failed, &failed_reason, self_id, reason);
        }
        // Election counting: new term in which this node is leader.
        if matches!(m.state, openraft::ServerState::Leader)
            && m.current_leader == Some(self_id)
            && m.current_term > last_leader_term
        {
            last_leader_term = m.current_term;
            elections += 1;
            // Orphan COPY abort (gap 2): transactions left open by
            // the previous term (vanished client, dead leader) must
            // be aborted by this leader or the durable watermark
            // stays pinned and the log can never purge past them.
            let abort_engine = Arc::clone(&engine);
            let abort_rt = Arc::clone(&runtime);
            let abort_state = Arc::clone(&state);
            let _abort_handle = tokio::task::spawn_blocking(move || {
                abort_open_txs_on_leader(&abort_engine, &abort_rt, &abort_state)
            });
        }
        // Role mirror for gateway/PG.
        let role = if is_failed {
            Role::Replica
        } else {
            match m.state {
                openraft::ServerState::Leader => Role::Leader,
                _ => Role::Replica,
            }
        };
        if last_role != Some(role) {
            last_role = Some(role);
            if state.role() != role {
                let _ = state.set_role(role);
            }
        }
        if m.current_term > state.term() {
            let _ = state.set_term(m.current_term);
        }
        // Leader address mirror.
        let leader_addr = m.current_leader.and_then(|id| {
            m.membership_config
                .membership()
                .get_node(&id)
                .map(|n| n.addr.clone())
                .or_else(|| peers.get(&id).cloned())
        });
        let leader_changed = leader_addr != last_leader_addr;
        if leader_changed {
            last_leader_addr = leader_addr.clone();
            let _ = state.set_leader_addr(leader_addr.clone());
        }
        // Commit index for status reporting, in wal-seq space (raft
        // index + 1) to match applied_seq.
        //
        // Read it from the storage-side committed marker, NOT
        // `raft.with_raft_state(...)`: that call sends an external
        // request to the Raft core, whose `flush_metrics()` sends on
        // the very `watch::Receiver` this loop waits on
        // (`rx.changed()`). Every fetch therefore made the next
        // `changed()` instantly ready, so the loop re-fetched without
        // ever parking — a self-sustaining ping-pong (tens of
        // thousands of eventfd wakeups/s on every idle node). The
        // storage marker is updated on every `save_committed` (openraft
        // calls it on each `Command::Commit`), so it is as current as
        // the core's own committed index.
        let commit_index = meta.committed_index().saturating_add(1);
        let peers_status: Vec<(u64, u64)> = m
            .replication
            .as_ref()
            .map(|rep| {
                rep.iter()
                    .map(|(id, matched)| {
                        (*id, matched.map(|l| l.index.saturating_add(1)).unwrap_or(0))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let last_log_index = m.last_log_index.map(|i| i.saturating_add(1)).unwrap_or(0);
        // Follower-demand flag for the snapshot builder (#265): a
        // peer behind the snapshot/purged coverage can only be
        // healed by a snapshot install, so settle retries on this
        // leader run on the short step while it waits. Cleared when
        // every peer reaches coverage or this node stops leading.
        {
            let meta_snap = meta.snapshot();
            let coverage_seq = [meta_snap.purged, meta_snap.snapshot]
                .into_iter()
                .flatten()
                .map(|l| l.index.saturating_add(1))
                .max()
                .unwrap_or(0);
            let demand = snapshot_demand_needed(
                matches!(m.state, openraft::ServerState::Leader),
                &peers_status,
                coverage_seq,
            );
            runtime.snapshot_demand.store(demand, Ordering::Relaxed);
        }
        // Abandon a stalled snapshot receive (#266): chunks stopped
        // advancing (leader died or link paused mid-transfer) —
        // drop the partial receive and re-enable campaigns so this
        // node is not silenced forever by a dead transfer.
        {
            let stale = {
                let g = match runtime.snapshot_recv.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                g.as_ref()
                    .is_some_and(|st| st.last_chunk_at.elapsed() > Duration::from_secs(10))
            };
            if stale {
                let mut g = match runtime.snapshot_recv.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                *g = None;
                drop(g);
                crate::log_line!(
                    "esuyo-server: snapshot receive abandoned after 10 s \
                     without a chunk; elections re-enabled (#266)"
                );
                runtime.snapshot_receive_end();
            }
        }
        // Per-peer progress tracking (#251): refresh each peer's
        // last-advance instant when its matched index moves or when
        // a snapshot chunk for it was accepted (transfer advancing
        // is progress even though matched has not moved yet), then
        // flag any peer owed replication (`matched < last_log`)
        // whose own timer has expired — independent of commit
        // progress by the rest of the quorum.
        let wd_now = std::time::Instant::now();
        let current_peer_ids: BTreeSet<u64> = peers_status.iter().map(|(id, _)| *id).collect();
        peer_progress.retain(|id, _| current_peer_ids.contains(id));
        peer_snapshot_chunks.retain(|id, _| current_peer_ids.contains(id));
        peer_watchdog_log.retain(|id, _| current_peer_ids.contains(id));
        for (pid, matched) in &peers_status {
            let chunks = runtime.faults.snapshot_chunks_sent_to(*pid);
            let snapshot_advanced = peer_snapshot_chunks
                .insert(*pid, chunks)
                .is_some_and(|prev| chunks > prev);
            match peer_progress.get_mut(pid) {
                Some((m, t)) => {
                    if *matched != *m || snapshot_advanced {
                        *m = *matched;
                        *t = wd_now;
                    }
                }
                None => {
                    peer_progress.insert(*pid, (*matched, wd_now));
                }
            }
        }
        let peer_last_advance: BTreeMap<u64, std::time::Instant> =
            peer_progress.iter().map(|(id, (_, t))| (*id, *t)).collect();
        let is_leader_now = matches!(m.state, openraft::ServerState::Leader);
        let stalled = stalled_peers(
            is_leader_now,
            last_log_index,
            &peers_status,
            &peer_last_advance,
            wd_now,
        );
        for (pid, matched, stalled_for) in &stalled {
            if peer_watchdog_log
                .get(pid)
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
            {
                peer_watchdog_log.insert(*pid, wd_now);
                crate::log_line!(
                    "esuyo-server: raft leader {self_id} replication stalled: \
                     peer {pid} made no progress for {stalled_for:?} \
                     (matched_seq={matched} last_log_seq={last_log_index} \
                     commit_seq={commit_index}) at term {}; peers={peers_status:?} \
                     snapshot_chunks_to_peer={} snapshot={:?} purged={:?} \
                     committed={:?}; bounded snapshot/settle and RPC-send paths \
                     should retry the peer — if this repeats, capture /proc \
                     threads (#101/#251)",
                    m.current_term,
                    runtime.faults.snapshot_chunks_sent_to(*pid),
                    meta.snapshot().snapshot,
                    meta.snapshot().purged,
                    meta.snapshot().committed,
                );
            }
        }
        let progress_key = (commit_index, last_log_index, peers_status.clone());
        if last_progress_key.as_ref() != Some(&progress_key) {
            last_progress_key = Some(progress_key);
            last_progress_at = std::time::Instant::now();
        } else if stalled.is_empty()
            && leader_replication_stalled(
                matches!(m.state, openraft::ServerState::Leader),
                commit_index,
                last_log_index,
                &peers_status,
                last_progress_at.elapsed(),
            )
            && last_watchdog_log.is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
        {
            last_watchdog_log = Some(std::time::Instant::now());
            crate::log_line!(
                "esuyo-server: raft leader {self_id} replication stalled: no commit/match \
                 progress for {:?} at term {}; commit_seq={commit_index} last_log_seq={} \
                 peers={peers_status:?} snapshot={:?} purged={:?} committed={:?}; \
                 bounded snapshot/settle and RPC-send paths should retry the peer — \
                 if this repeats, capture /proc threads + rename this line's first \
                 occurrence time (#101)",
                last_progress_at.elapsed(),
                m.current_term,
                last_log_index,
                meta.snapshot().snapshot,
                meta.snapshot().purged,
                meta.snapshot().committed,
            );
        }
        let raft_state = match m.state {
            openraft::ServerState::Leader => "leader",
            openraft::ServerState::Follower => "follower",
            openraft::ServerState::Candidate => "candidate",
            openraft::ServerState::Learner => "learner",
            openraft::ServerState::Shutdown => "shutdown",
        };
        // Quorum-contact freshness for `/ready` (#602): Openraft
        // keeps reporting `leader` on a node partitioned from its
        // majority, so readiness also needs the last quorum ack's
        // age against the lease bound.
        let voter_count = m.membership_config.voter_ids().count();
        let quorum_fresh = leader_quorum_fresh(
            matches!(m.state, openraft::ServerState::Leader),
            voter_count,
            m.millis_since_quorum_ack,
            runtime.election_timeout_max_ms,
        );
        let info = RaftStatusInfo {
            raft_state: raft_state.to_string(),
            leader_id: m.current_leader,
            leader_addr: leader_addr.unwrap_or_default(),
            commit_index,
            last_log_index: m.last_log_index.map(|i| i.saturating_add(1)).unwrap_or(0),
            peers: peers_status,
            elections,
            last_election_unix_ms: if elections > 0 {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0)
            } else {
                0
            },
            failed: if is_failed {
                failed_now.or_else(|| failed_reason.read().ok().and_then(|g| g.clone()))
            } else {
                None
            },
            read_mode: read_mode_str.clone(),
            millis_since_quorum_ack: m.millis_since_quorum_ack,
            voter_count,
            leader_quorum_fresh: quorum_fresh,
        };
        state.set_raft_info(info);
        if let Ok(Err(_)) = &changed {
            // Metrics sender dropped (raft core stopped): exit rather
            // than spin.
            break;
        }
    }
}

/// Whether a fenced node may vote again. It must hold everything it
/// could have acknowledged before the damage that counted toward a
/// commit: its log matches the current leader's up to at least that
/// leader's commit index, and the commit is from the leader's own
/// term (only then does it cover all earlier commits). Applying some
/// entry, or installing a snapshot, is not enough: the node could
/// then elect a candidate that lacks a committed entry.
pub(super) fn fence_can_lift(
    leader_term: u64,
    leader_commit: Option<openraft::LogId<u64>>,
    matched: Option<openraft::LogId<u64>>,
) -> bool {
    match (leader_commit, matched) {
        (Some(commit), Some(matched)) => {
            commit.leader_id.term == leader_term && matched.index >= commit.index
        }
        _ => false,
    }
}

/// Whether a fenced (damaged-log reset) node may grant its vote to
/// this candidate. The node's own log is empty, so the ordinary
/// election restriction ("candidate log at least as up-to-date as
/// mine") is vacuous and must not be consulted: the remembered
/// fence commit point (`fenced_committed`, the highest entry this
/// node provably committed before the damage) takes its place.
///
/// Grant-eligible iff ALL of:
///
/// * the fence commit point is known — a node fenced by an older
///   binary recorded none and never votes (unchanged behaviour);
/// * the candidate presents a last log covering the point in BOTH
///   dimensions: `index >= point.index` (its log is long enough to
///   contain the committed entry at all) and
///   `leader_id.term >= point.leader_id.term` (its tail is not from
///   an older branch that predates the commit). The term condition
///   is NOT implied by the index condition: an old, long log from
///   before the commit point's term can be longer yet lack the
///   committed entry, and openraft's lexicographic (term, index)
///   comparison alone would wrongly admit a shorter log from a
///   newer term. Component-wise coverage is strictly stronger
///   than the standard restriction applied to the point;
/// * the candidate's election term is not stale for this voter:
///   newer than our recorded vote, or equal only if we already
///   voted for this candidate (never vote twice in a term).
///
/// Safety: a candidate meeting the coverage test contains every
/// entry committed up to the point. Same-term tail: log matching
/// makes its entry at `point.index` the committed entry itself.
/// Newer-term tail with covering index: that log was built by
/// replication from leaders elected after the point's term; by
/// the usual Leader Completeness induction each such leader (and
/// hence every prefix it propagated) already contained the
/// committed entry — the first leader lacking it could not have
/// won an election against the majority that held it (that
/// majority also intersects this node's committed set). So
/// electing this candidate cannot lose a committed entry, which
/// is exactly the failure the blanket fence refusal guards.
/// Conversely a candidate that does not cover the point is
/// refused, so a fenced node can never be the majority-making
/// vote for a stale leader in 2- or 3-node (incl. joint) configs.
///
/// Both-fenced clusters stay deadlocked by design: neither node
/// campaigns (outbound votes refused, `enable_elect` off), and an
/// empty/short candidate log never covers the other's point, so
/// no vote is ever granted — with both logs wiped there is no
/// majority copy of committed data to elect on, and recovery is
/// an operator action (restore one node's data/meta from backup,
/// or re-bootstrap), never an automatic election.
///
/// When this returns true the caller forwards the request to the
/// Raft core (`Raft::vote`), which re-applies its own term and
/// never-vote-twice rules against the node's (empty) log; the
/// coverage test above is the additional guard the empty log
/// cannot provide. Granting a vote does NOT lift the fence: the
/// node still cannot campaign until `fence_can_lift` via the new
/// leader's AppendEntries.
pub(super) fn fenced_may_vote(
    fence_point: Option<openraft::LogId<u64>>,
    own_vote: Option<openraft::Vote<u64>>,
    candidate_last: Option<openraft::LogId<u64>>,
    candidate_vote: openraft::Vote<u64>,
) -> bool {
    let (Some(point), Some(last)) = (fence_point, candidate_last) else {
        return false;
    };
    if last.index < point.index || last.leader_id.term < point.leader_id.term {
        return false;
    }
    if let Some(own) = own_vote {
        let cand_term = candidate_vote.leader_id().term;
        let own_term = own.leader_id().term;
        if cand_term < own_term {
            return false;
        }
        if cand_term == own_term && own.leader_id().node_id != candidate_vote.leader_id().node_id {
            return false;
        }
    }
    true
}
