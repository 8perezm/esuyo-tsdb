use super::*;

/// In-flight state-machine work tracker (#414 drain): every
/// `RaftSM::apply` / `install_snapshot` call and every snapshot
/// build holds a guard from entry to exit, including a twin guard
/// owned by the `spawn_blocking` closure that runs the synchronous
/// column-store work (overlap verification pins snapshot mmaps
/// there; snapshot builds pin and stream the same files). The
/// twin matters: aborting the awaiting future on core shutdown
/// drops the async guard, but the detached blocking closure keeps
/// counting until its file work actually finishes.
/// `RaftRuntime::shutdown` waits for the count to reach zero
/// before returning, so no previous engine incarnation can still
/// be reading or writing the root files when the next incarnation
/// opens them and its startup heal cuts columns in place.
/// `openraft`'s `raft.shutdown()` stops the core but does not join
/// a blocking apply already dispatched, nor a detached build task,
/// and its SM worker can still dispatch queued batches after the
/// core stops. The tracker therefore CLOSES at shutdown entry
/// (`close`): `begin` is atomic with the count under one mutex, so
/// once closed no new guarded work can start — queued applies
/// refuse at entry instead of touching files — and `wait_drained`
/// then only has to outlast work that began before the close.
#[derive(Debug, Default)]
pub(crate) struct ApplyTracker {
    pub(super) state: std::sync::Mutex<ApplyTrackerState>,
    empty: tokio::sync::Notify,
    /// Guards dropped (completed applies/builds/installs, async
    /// and blocking twins counted separately) — the drain tests
    /// and the #414 count-after-shutdown probe read it.
    finished: AtomicU64,
}

#[derive(Debug, Default)]
pub(super) struct ApplyTrackerState {
    pub(super) active: u64,
    closed: bool,
}

pub(crate) struct ApplyInFlightGuard {
    tracker: Arc<ApplyTracker>,
}

impl ApplyTracker {
    /// Begin one unit of guarded work, or `None` once shutdown has
    /// closed the tracker (callers must refuse WITHOUT touching
    /// data files). Atomic with `close` under the state mutex: no
    /// begin can slip between close and the drain wait.
    pub(super) fn begin(self: &Arc<Self>) -> Option<ApplyInFlightGuard> {
        let mut g = crate::lock(&self.state);
        if g.closed {
            return None;
        }
        g.active += 1;
        Some(ApplyInFlightGuard {
            tracker: Arc::clone(self),
        })
    }

    /// Refuse all future begins (idempotent). Called first by
    /// `RaftRuntime::shutdown`.
    pub(super) fn close(&self) {
        crate::lock(&self.state).closed = true;
    }

    #[allow(dead_code)] // read by the drain tests
    pub(super) fn is_closed(&self) -> bool {
        crate::lock(&self.state).closed
    }

    pub(super) fn active_count(&self) -> u64 {
        crate::lock(&self.state).active
    }

    pub(super) fn finished_count(&self) -> u64 {
        self.finished.load(Ordering::SeqCst)
    }

    pub(super) async fn wait_drained(&self) {
        loop {
            if self.active_count() == 0 {
                return;
            }
            // Register before re-checking so a concurrent drop to
            // zero cannot miss the notification.
            let notified = self.empty.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.active_count() == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for ApplyInFlightGuard {
    fn drop(&mut self) {
        self.tracker.finished.fetch_add(1, Ordering::SeqCst);
        let now_zero = {
            let mut g = crate::lock(&self.tracker.state);
            g.active -= 1;
            g.active == 0
        };
        if now_zero {
            self.tracker.empty.notify_waiters();
        }
    }
}

pub struct RaftSM {
    pub(super) engine: Arc<crate::Engine>,
    pub(super) state: Arc<ReplState>,
    pub(super) meta: Arc<RaftMetaFile>,
    pub(super) faults: Arc<FaultControl>,
    pub(super) cache: SnapshotCache,
    /// Shared snapshot-settle cooldown (#101 round 2, review F3):
    /// after a build fails on the settle bound, the next builds are
    /// refused instantly (no barrier/write-lock acquisition at all)
    /// until the cooldown expires, so repeated retries cannot starve
    /// client writes behind a permanently unsettled seal.
    pub(super) snapshot_settle_cooldown: Arc<Mutex<SnapshotSettleCooldown>>,
    /// Follower-demand flag (#265): set by the watcher while this
    /// node is leader and some peer's matched index is behind the
    /// snapshot/purged coverage (that peer can only be healed by a
    /// snapshot install). While set, the snapshot builder retries a
    /// failed settle on a ≤5 s-stepped schedule instead of sleeping
    /// out the full exponential cooldown inside the build, so a
    /// follower is installed within seconds of the seal settling.
    /// Policy-triggered builds (no peer waiting) keep the long
    /// backoff. Written only by the watcher; read by builders.
    pub(super) snapshot_demand: Arc<AtomicBool>,
    /// Single-flight build slot (#281), shared with every
    /// `SnapshotBuilderImpl` this SM hands out.
    pub(super) build_flight: SnapshotBuildFlight,
    /// #304 cluster identity tag (see `cluster_tag_for_secret`):
    /// stamped into built package manifests and required by the
    /// persisted-package fast path. Set once at node start from
    /// the configured cluster secret; `None` when no secret mode.
    pub(super) cluster_tag: Option<String>,
    /// #414 drain tracker, shared with the runtime (see
    /// [`ApplyTracker`]): `RaftRuntime::shutdown` clones this Arc
    /// and waits on it after the core stops.
    pub(super) apply_tracker: Arc<ApplyTracker>,
}

#[derive(Debug, Default)]
pub(super) struct SnapshotSettleCooldown {
    pub(super) until: Option<Instant>,
    pub(super) consecutive_failures: u32,
    pub(super) last_skip_logged: Option<Instant>,
}

/// Backoff after a settle-bound snapshot-build failure: the settle
/// bound itself for the first failure, doubling per consecutive
/// failure, capped at 600 s.
pub(super) fn snapshot_settle_cooldown_duration(
    bound: Duration,
    consecutive_failures: u32,
) -> Duration {
    let exp = consecutive_failures.saturating_sub(1).min(4);
    let factor = 1u32 << exp;
    bound
        .checked_mul(factor)
        .unwrap_or(Duration::from_secs(600))
        .min(Duration::from_secs(600))
        .max(bound.min(Duration::from_secs(600)))
}

/// Retry step while a follower waits for a snapshot (#265): the
/// builder re-checks the settle at most this long after a failure
/// when a peer is behind the snapshot coverage, instead of sleeping
/// out the full (up to 600 s) exponential cooldown. The authoritative
/// locked settle still gates every attempt — a short step only
/// re-attempts sooner, it never captures unsettled state.
pub(super) const SETTLE_COOLDOWN_RETRY_STEP: Duration = Duration::from_secs(5);

/// True when the remaining settle cooldown exceeds one retry step
/// and a follower is waiting: the builder should stop sleeping and
/// retry the build now (the attempt itself re-checks the settle
/// authoritatively; if the seal is still unsettled it fails again
/// lock-free and re-arms).
pub(super) fn settle_cooldown_retry_now(remaining: Duration, follower_waiting: bool) -> bool {
    follower_waiting && remaining > SETTLE_COOLDOWN_RETRY_STEP
}

/// Follower-demand predicate for the watcher (#265): this node is
/// leader and some peer's matched index (WAL-seq space) is behind
/// `coverage_seq` — the snapshot/purged watermark — so that peer's
/// WAL is gone and only a snapshot install can heal it.
pub(super) fn snapshot_demand_needed(
    is_leader: bool,
    peers: &[(u64, u64)],
    coverage_seq: u64,
) -> bool {
    is_leader && coverage_seq > 0 && peers.iter().any(|(_, matched)| *matched < coverage_seq)
}

impl RaftSM {
    pub(crate) fn new(
        engine: Arc<crate::Engine>,
        state: Arc<ReplState>,
        meta: Arc<RaftMetaFile>,
        faults: Arc<FaultControl>,
    ) -> Self {
        RaftSM {
            engine,
            state,
            meta,
            faults,
            cache: Arc::new(RwLock::new(None)),
            snapshot_settle_cooldown: Arc::new(Mutex::new(SnapshotSettleCooldown::default())),
            snapshot_demand: Arc::new(AtomicBool::new(false)),
            build_flight: new_snapshot_build_flight(),
            cluster_tag: None,
            apply_tracker: Arc::new(ApplyTracker::default()),
        }
    }

    /// The shared #414 drain tracker (cloned into the runtime at
    /// node start; see [`ApplyTracker`]).
    pub(super) fn apply_tracker(&self) -> Arc<ApplyTracker> {
        Arc::clone(&self.apply_tracker)
    }

    /// #304: install the cluster identity tag derived from the
    /// configured cluster secret (called once at node start).
    pub(super) fn set_cluster_tag(&mut self, tag: Option<String>) {
        self.cluster_tag = tag;
    }

    /// The shared follower-demand flag (see the field): the runtime
    /// clones this Arc so the watcher can set it for builders.
    pub(super) fn snapshot_demand_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.snapshot_demand)
    }

    fn cache_write(&self, snap: Snapshot<TypeConfig>) {
        match self.cache.write() {
            Ok(mut g) => *g = Some(snap),
            Err(p) => *p.into_inner() = Some(snap),
        }
    }
}

impl RaftStateMachine<TypeConfig> for RaftSM {
    type SnapshotBuilder = SnapshotBuilderImpl;

    async fn applied_state(
        &mut self,
    ) -> std::result::Result<
        (Option<LogId<u64>>, StoredMembership<u64, BasicNode>),
        StorageError<u64>,
    > {
        let meta = self.meta.snapshot();
        // #400: never report more than the data-synced watermark.
        // `applied_seq` is persisted whenever role, term or leader
        // address changes (`set_role`/`set_term`/`set_leader_addr`
        // in the runtime loop) with no data sync, so the pair can
        // claim applied entries whose column writes exist only in
        // the page cache. A power loss drops that unsynced tail
        // while `.repl_state` still claims them applied; reporting
        // them here would make Openraft skip re-delivery forever
        // and the acknowledged rows vanish (review-heal-proof-371
        // experiment C). Clamp the reported position to
        // `min(applied, synced)`, raised only to purge/snapshot
        // coverage below — coverage is recorded solely after the
        // snapshot/purge syncs certify it (see `purge`), so it is
        // proven durable even when the synced watermark lags.
        // Entries between the clamped report and the committed
        // index are re-delivered by Openraft and re-land
        // positionally (`is_on_disk` uses the synced replay floor).
        // #397 Step 2a remainder (§5.2 step 6): the startup-derived
        // manifest floor (`certified_floor`, computed in
        // `load_replay_scope` from the live partitions' fsynced
        // manifest renames) is the same kind of proof as `synced`
        // and covers the window where certification landed but
        // `mark_synced_to` did not. `max` keeps the watermark path
        // byte-identical whenever it is ahead; the derived floor
        // is reset by every wholesale tree replacement, so it can
        // never name the discarded tree's positions.
        let synced = self
            .state
            .persisted_synced_seq()
            .max(self.state.certified_floor());
        // #498 round 2: never report past the seal watermark
        // either. A persisted pair can hold `synced_seq` ABOVE
        // `seal_synced_seq` while the record between them is a
        // seal/vacuum/close publish that never landed (written by
        // a build whose `mark_synced_to` clamped only the seal
        // watermark, or any legacy pair of that shape): reporting
        // it applied makes Openraft skip re-delivery, the publish
        // is never rescheduled after a restart, and the first
        // post-seal Append diverges into failed-stop. The derived
        // certified floor may raise this bound exactly as it
        // raises `synced`: the checkpoint writer caps every
        // manifest `lsn` below the lowest pending seal publish,
        // so `certified_floor >= a seal seq` proves that publish
        // landed and was certified (the same argument
        // `retention_floor_cap` makes). Purge/snapshot coverage
        // still overrides below: it is recorded only after a
        // certifying sync, and retention never purges past the
        // seal watermark, so coverage at/past a seal seq proves
        // the publish is reflected in the snapshot/tree.
        let seal_synced = self
            .state
            .persisted_seal_synced_seq()
            .max(self.state.certified_floor());
        let coverage_seq = purged_log_id_of(&self.state, &meta)?
            .map(|l| l.index.saturating_add(1))
            .unwrap_or(0);
        let applied = self.state.applied_seq();
        let proven = applied.min(synced).min(seal_synced).max(coverage_seq);
        if proven < applied {
            self.state.rewind_applied_in_memory(proven);
        }
        let applied = proven;
        // Purge/snapshot coverage: every entry at or below it is
        // provably reflected in the state machine (see
        // `purged_log_id_of`). The persisted `applied_seq` in
        // `.repl_state` is only fsynced opportunistically and can
        // lag far behind the true applied index across a SIGKILL,
        // while compaction has already removed the WAL entries
        // between the stale value and the coverage. Reporting the
        // stale index would make Openraft re-apply purged-away
        // entries at startup and fail-stop ("Failed to get log
        // entries ... got [None, None)"). Clamp up to the coverage
        // and raise the in-memory watermark to match; claiming
        // coverage is safe precisely because purge is
        // snapshot-gated and snapshots are built/installed only
        // from flushed column files.
        let coverage = purged_log_id_of(&self.state, &meta)?;
        // `applied` is a WAL seq; the raft index is one less.
        let mut last_applied = if applied == 0 {
            None
        } else {
            let raft_index = applied - 1;
            // Prefer a persisted whole LogId (snapshot/purged) when it
            // covers exactly this index: it carries the true leader
            // node id even if the WAL record itself was purged.
            if let Some(l) = coverage.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some(l) = meta.snapshot.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some(l) = meta.purged.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some((term, leader)) =
                self.state.wal().and_then(|w| w.term_leader_at(applied))
            {
                Some(make_log_id(term, leader, raft_index))
            } else {
                // No frame at `applied` and no persisted LogId at this
                // index: never invent a leader (#405). Fall back to
                // purge coverage (clamped in below) or `None` —
                // openraft then re-delivers from a truthful point.
                coverage
            }
        };
        if let Some(cov) = coverage {
            if last_applied.map(|l| l.index < cov.index).unwrap_or(true) {
                let _ = self.state.set_applied(cov.index.saturating_add(1));
                last_applied = Some(cov);
            }
        }
        let applied_for_scan = last_applied.map(|l| l.index.saturating_add(1)).unwrap_or(0);
        let membership = scan_membership(&self.state, &meta, applied_for_scan);
        Ok((last_applied, membership))
    }

    async fn apply<I>(&mut self, entries: I) -> std::result::Result<Vec<u64>, StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        // #414 drain: counted from entry (fault pause included) to
        // exit, so `RaftRuntime::shutdown` cannot return while this
        // apply — in particular its blocking closure below — is
        // still touching the root files. Both guards are taken
        // atomically at entry: once shutdown closes the tracker no
        // queued batch may begin file work at all (it refuses here).
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; apply refused without touching data files"
                    .to_string(),
            ));
        };
        let Some(blocking_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; apply refused without touching data files"
                    .to_string(),
            ));
        };
        // Fault-injection apply pause (tests only effect: blocks this
        // dedicated SM worker task, never the Raft core).
        while self.faults.apply_paused() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // One blocking task for the whole apply batch: column-store
        // apply is synchronous (file appends, fsyncs, publish locks),
        // so it runs on a blocking thread instead of parking an async
        // worker, mirroring install_snapshot — but per entry it used
        // to spawn a task AND deep-clone the decoded record (every
        // column vector of a coalesced Batch) just to move it across.
        // Entries now move into a single closure in order; awaiting
        // the join preserves entry order and the
        // commit-before-apply reply semantics, and a failure stops
        // the batch at the same entry the per-entry loop stopped at
        // (prior entries are still noted below, in the same order).
        let entries: Vec<RaftEntry> = entries.into_iter().collect();
        let log_ids: Vec<LogId<u64>> = entries.iter().map(|e| e.log_id).collect();
        let memberships: Vec<Option<Membership<u64, BasicNode>>> = entries
            .iter()
            .map(|e| match &e.payload {
                EntryPayload::Membership(m) => Some(m.clone()),
                _ => None,
            })
            .collect();
        let mut responses = Vec::new();
        if !entries.is_empty() {
            let engine = Arc::clone(&self.engine);
            // Timer inside the blocking closure: measures pure apply
            // work, not spawn_blocking queue delay (which is part of
            // bridge reply wait, already accounted there).
            // #414 cancel-safe twin guard (taken at entry above):
            // if the SM future is dropped by a core shutdown abort,
            // the async guard dies with it but this one keeps
            // counting until the detached blocking apply actually
            // finishes — the exact overlap-verification SIGBUS shape.
            let joined = tokio::task::spawn_blocking(move || {
                let _blocking_drain_guard = blocking_drain_guard;
                let mut outcomes: Vec<std::result::Result<u64, StorageError<u64>>> =
                    Vec::with_capacity(entries.len());
                for entry in &entries {
                    let log_id = entry.log_id;
                    let rec = match entry_to_record(entry) {
                        Ok(r) => r,
                        Err(se) => {
                            outcomes.push(Err(se));
                            break;
                        }
                    };
                    let prof_apply = RaftProfileTimer::new();
                    let res = engine.apply_log_record(&rec);
                    prof_apply.record(RAFT_PROFILE_SM_APPLY);
                    match res {
                        Ok(()) => outcomes.push(Ok(rec.seq)),
                        Err(e) => {
                            outcomes.push(Err(map_storage_err(
                                e,
                                openraft::ErrorSubject::Apply(log_id),
                                openraft::ErrorVerb::Write,
                            )));
                            break;
                        }
                    }
                }
                outcomes
            })
            .await;
            let outcomes = match joined {
                Ok(o) => o,
                Err(join_err) => {
                    let log_id = log_ids[0];
                    crate::log_line!(
                        "esuyo-server: raft sm apply task panicked at {log_id:?}: {join_err}"
                    );
                    return Err(map_storage_err(
                        Error::Io(std::io::Error::other(format!(
                            "raft sm apply task panicked: {join_err}"
                        ))),
                        openraft::ErrorSubject::Apply(log_id),
                        openraft::ErrorVerb::Write,
                    ));
                }
            };
            for (i, outcome) in outcomes.into_iter().enumerate() {
                let seq = match outcome {
                    Ok(s) => s,
                    Err(e) => {
                        crate::log_line!(
                            "esuyo-server: raft sm apply failed at {:?}: {e}",
                            log_ids[i]
                        );
                        return Err(e);
                    }
                };
                let log_id = log_ids[i];
                let _ = self.state.note_write(seq);
                if let Some(m) = &memberships[i] {
                    let sm = StoredMembership::new(Some(log_id), m.clone());
                    self.meta
                        .update(|meta| meta.membership = Some(sm))
                        .map_err(|e| {
                            StorageError::from_io_error(
                                openraft::ErrorSubject::Apply(log_id),
                                openraft::ErrorVerb::Write,
                                e,
                            )
                        })?;
                }
                responses.push(log_id.index);
            }
        }
        if self.faults.take_fail_next_apply() {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "injected apply failure (fail_next_apply)".to_string(),
            ));
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilderImpl {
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
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> std::result::Result<Box<FileSnapshotData>, StorageError<u64>> {
        let root = self.engine.root().map(|r| r.to_path_buf());
        let data = FileSnapshotData::new_recv(root.as_deref()).map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
            )
        })?;
        Ok(Box::new(data))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<FileSnapshotData>,
    ) -> std::result::Result<(), StorageError<u64>> {
        // #414 drain, as in `apply`: an install swaps the root tree,
        // so it must finish before shutdown returns and the root
        // can be reopened. Both guards are taken at entry; a
        // closed tracker refuses the install untouched.
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot install refused".to_string(),
            ));
        };
        let Some(blocking_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot install refused".to_string(),
            ));
        };
        // Test-only slow-install hook (snap1 proof (f)): a follower
        // whose install takes seconds must not look failed.
        let delay = self.faults.snapshot_install_delay();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let data = *snapshot;
        // Persist snapshot identity/membership before the root swap so
        // a crash mid-install still recovers the snapshot membership;
        // purged is recorded after the swap completes.
        let m_clone = meta.clone();
        self.meta
            .update(|m| {
                m.snapshot = m_clone.last_log_id;
                m.membership = Some(m_clone.last_membership.clone());
            })
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
        let engine = Arc::clone(&self.engine);
        let state = Arc::clone(&self.state);
        let data_file = data.clone();
        // Blocking install (streamed file writes + root swap +
        // barrier/lock waits) on a blocking thread, mirroring
        // build_snapshot: inline it parked a tokio worker for the
        // whole install. The package is streamed from disk file by
        // file (snap1) — never held whole in RAM.
        // #414 cancel-safe twin guard for the blocking install
        // (taken at entry above).
        let joined = tokio::task::spawn_blocking(move || {
            let _blocking_drain_guard = blocking_drain_guard;
            install_from_package_file(&engine, &state, &data_file)
        })
        .await;
        let install_res: Result<()> = match joined {
            Ok(r) => r,
            Err(e) => Err(Error::Io(std::io::Error::other(format!(
                "install_snapshot task failed: {e}"
            )))),
        };
        install_res.map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
            )
        })?;
        let purged = meta.last_log_id;
        self.meta
            .update(|m| {
                m.purged = purged;
                // The swap + WAL reset inside `finish()` completed:
                // the snapshot is now provably installed. It does not
                // lift the fence: the leader may have committed past
                // the snapshot (see `fence_can_lift`).
                m.snapshot_installed = purged;
                // #304: the installed package was built by the
                // leader, not by this node, so any package
                // identity this node recorded for an older local
                // build no longer names the installed snapshot's
                // last_log_id. Clear it (fail-closed): a future
                // leader fast path on this node rebuilds until it
                // builds and records a fresh identity of its own.
                m.snapshot_pkg_digest = None;
                m.snapshot_pkg_last_log_id = None;
                m.snapshot_pkg_id = None;
            })
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
        self.cache_write(Snapshot {
            meta: meta.clone(),
            snapshot: Box::new(data),
        });
        // #541: the install cleared any recorded local package
        // identity above, so every persisted `raft-*.pkg` on this
        // node is superseded; the installed snapshot is served
        // from its cache-owned `recv-*.pkg`, which the sweep never
        // touches. Reclaim now instead of at the next startup.
        // #557: the sweep skips packages still pinned by a live
        // handle, so a concurrent detached build's freshly
        // published package (or one a sender is about to open)
        // survives this empty-keeper sweep and is reclaimed by a
        // later sweep once its handles drop.
        if let Some(root) = self.engine.root() {
            let root = root.to_path_buf();
            sweep_superseded_snapshot_packages(&root, &[]);
        }
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> std::result::Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        // (a) In-memory cache.
        {
            let g = match self.cache.read() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if let Some(snap) = g.clone() {
                return Ok(Some(snap));
            }
        }
        // (b) Newest persisted package kept by the startup sweep,
        // verified (full package CRC walk, last_log_id <= applied,
        // recorded-snapshot identity, membership at its seq) and
        // then cached. This is the restarted-leader fast path: no
        // build is needed when the package survived.
        if let Some(root) = self.engine.root().map(|r| r.to_path_buf()) {
            let state = Arc::clone(&self.state);
            let meta = self.meta.snapshot();
            let cluster_tag = self.cluster_tag.clone();
            let loaded = tokio::task::spawn_blocking(move || {
                load_persisted_snapshot(&state, &meta, &root, cluster_tag.as_deref())
            })
            .await
            .ok()
            .flatten();
            if let Some(snap) = loaded {
                crate::log_line!(
                    "esuyo-server: raft snapshot serving persisted package {} \
                     last_log_id={:?} (#281)",
                    snap.snapshot.path().display(),
                    snap.meta.last_log_id
                );
                self.cache_write(snap.clone());
                return Ok(Some(snap));
            }
        }
        // Return `None` only when nothing was ever purged: then a
        // follower can always be healed by log replay, and Openraft
        // never needs to plan a snapshot install.
        let purged = purged_log_id_of(&self.state, &self.meta.snapshot())
            .ok()
            .flatten();
        if purged.is_none() {
            return Ok(None);
        }
        // (c) Build on demand (#281): the log is purged, the cache
        // is empty and no valid package persists, so a lagging
        // follower can only be healed by a fresh snapshot. Building
        // here (single-flight, off the replication task's locks:
        // the flight mutex and the cache lock are never held across
        // the build) replaces the old `Ok(None)` that Openraft
        // turned into a fatal fail-stop. A build failure must never
        // reach Openraft as an error either (also fatal), so retry
        // with 1 s doubling-to-30 s backoff, logging every retry;
        // heartbeats keep flowing throughout because the build runs
        // as a detached task while this loop merely awaits its cell.
        let builder = SnapshotBuilderImpl {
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
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match builder.build_snapshot_single_flight().await {
                Ok(snap) => return Ok(Some(snap)),
                Err(e) => {
                    // A concurrent install/build may have populated
                    // the cache meanwhile; serve it instead of
                    // building again. (Scoped so the read guard is
                    // never held across an await.)
                    let cached = {
                        let g = match self.cache.read() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        g.clone()
                    };
                    if let Some(snap) = cached {
                        return Ok(Some(snap));
                    }
                    let backoff = snapshot_build_retry_backoff(attempt);
                    crate::log_line!(
                        "esuyo-server: raft snapshot build on demand failed \
                         (attempt {attempt}): {e}; retrying in {backoff:?} (#281)"
                    );
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }
}

/// Receiver state for one chunked snapshot transfer (snap1).
pub(super) struct SnapshotRecvState {
    pub(super) snapshot_id: String,
    pub(super) total_len: u64,
    offset: u64,
    data: FileSnapshotData,
    writer: std::fs::File,
    /// Last accepted chunk instant (#266): the watcher abandons a
    /// receive whose chunks stopped advancing (leader died
    /// mid-transfer) and re-enables elections on this node.
    pub(super) last_chunk_at: Instant,
}

impl RaftRuntime {
    /// Follower side of the chunked snapshot transfer (snap1): one
    /// chunk per RPC. Returns the response frame like `raft_rpc`.
    /// Errors are plain strings (the connection closes with an error
    /// frame and the leader retries the whole transfer): a corrupt
    /// chunk or package must never become a Fatal storage error that
    /// stops this node's Raft core — only a fully validated package
    /// reaches `install_full_snapshot`.
    pub(super) async fn handle_snapshot_chunk(
        &self,
        body: &[u8],
    ) -> std::result::Result<(u8, Vec<u8>), String> {
        type SnapRes = std::result::Result<openraft::raft::SnapshotResponse<u64>, Fatal<u64>>;
        let mut r = net::Reader::new(body);
        let ver = r.u8().map_err(|e| e.to_string())?;
        if ver != SNAPSHOT_CHUNK_VERSION {
            return Err(format!(
                "unsupported raft snapshot chunk version {ver} \
                 (expected {SNAPSHOT_CHUNK_VERSION}); stop-all upgrade required"
            ));
        }
        let flags = r.u8().map_err(|e| e.to_string())?;
        let done = flags & 2 != 0;
        let vote_len = r.u32().map_err(|e| e.to_string())? as usize;
        let vote_bytes = r.take(vote_len).map_err(|e| e.to_string())?;
        let vote: Vote<u64> =
            serde_json::from_slice(vote_bytes).map_err(|e| format!("bad snapshot vote: {e}"))?;
        let meta_len = r.u32().map_err(|e| e.to_string())? as usize;
        let meta_bytes = r.take(meta_len).map_err(|e| e.to_string())?;
        let meta: SnapshotMeta<u64, BasicNode> =
            serde_json::from_slice(meta_bytes).map_err(|e| format!("bad snapshot meta: {e}"))?;
        let tl_len = r.u32().map_err(|e| e.to_string())? as usize;
        let tl_bytes = r.take(tl_len).map_err(|e| e.to_string())?;
        let offset = r.u64().map_err(|e| e.to_string())?;
        let total_len = r.u64().map_err(|e| e.to_string())?;
        let data_len = r.u32().map_err(|e| e.to_string())? as usize;
        let chunk_crc = r.u32().map_err(|e| e.to_string())?;
        let data = r.rest().to_vec();
        if data.len() != data_len {
            return Err(format!(
                "snapshot chunk length mismatch (header {data_len}, frame {})",
                data.len()
            ));
        }
        // Chunk CRC over offset||total||flags||data.
        let mut hasher = crate::partition::Crc32cStream::new();
        hasher.update(&offset.to_le_bytes());
        hasher.update(&total_len.to_le_bytes());
        hasher.update(&[flags]);
        hasher.update(&data);
        if hasher.finish() != chunk_crc {
            self.faults.note_snapshot_chunk_crc_refusal();
            crate::log_line!(
                "snap1: snapshot chunk crc mismatch at offset {offset} \
                 (computed {:08x} != header {chunk_crc:08x}); transfer aborted",
                hasher.finish()
            );
            // Abort any in-flight receive; the leader restarts the
            // whole transfer on a fresh connection.
            if let Ok(mut g) = self.snapshot_recv.lock() {
                *g = None;
            }
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot chunk crc mismatch at offset {offset} \
                 (computed {:08x} != header {chunk_crc:08x}); transfer aborted",
                hasher.finish()
            ));
        }
        let my_vote = self.raft.metrics().borrow().vote;
        if vote < my_vote {
            // Stale leader: reply with our higher vote; the sender
            // aborts the transfer.
            let res: SnapRes = Ok(openraft::raft::SnapshotResponse::new(my_vote));
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            return Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload));
        }
        // Fresh receive state at offset 0 (also aborts any previous
        // transfer — its receive file is unlinked on drop).
        if offset == 0 {
            // Issue #405: the legacy sender term->leader bytes
            // (`tl_bytes`, always empty from a v10 sender) are
            // ignored — frame v3 carries each entry's leader id.
            let _ = tl_len;
            let _ = tl_bytes;
            let boxed = self
                .raft
                .begin_receiving_snapshot()
                .await
                .map_err(|e| e.to_string())?;
            let data_file = *boxed;
            let writer = std::fs::OpenOptions::new()
                .write(true)
                .open(data_file.path())
                .map_err(|e| format!("open snapshot receive file: {e}"))?;
            let mut g = match self.snapshot_recv.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            *g = Some(SnapshotRecvState {
                snapshot_id: meta.snapshot_id.clone(),
                total_len,
                offset: 0,
                data: data_file,
                writer,
                last_chunk_at: Instant::now(),
            });
            drop(g);
            // #266: do not campaign while this transfer is in flight
            // (see `snapshot_receive_begin`). Restored on install,
            // on every abort path below, and by the watcher's
            // inactivity abandonment.
            self.snapshot_receive_begin();
        }
        // Append this chunk under the lock (bounded sync write).
        let mut finished: Option<(FileSnapshotData, u64)> = None;
        {
            let mut g = match self.snapshot_recv.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let st = match g.as_mut() {
                Some(st) => st,
                None => {
                    drop(g);
                    self.snapshot_receive_end();
                    return Err(
                        "snapshot chunk without a preceding first chunk; transfer aborted"
                            .to_string(),
                    );
                }
            };
            if st.snapshot_id != meta.snapshot_id
                || st.offset != offset
                || st.total_len != total_len
            {
                let msg = format!(
                    "snapshot chunk mismatch (state id={} offset={} total={} vs chunk id={} offset={offset} total={total_len}); transfer aborted",
                    st.snapshot_id, st.offset, st.total_len, meta.snapshot_id
                );
                *g = None;
                drop(g);
                self.snapshot_receive_end();
                return Err(msg);
            }
            let write_res = st.writer.write_all(&data);
            if let Err(e) = write_res {
                // Abort the receive and release its suppression
                // (#332 round 2): returning with the state (and the
                // elect(false) count) held leaked the suppression
                // until the watcher's 10 s abandonment — or forever
                // if the leader restarted the transfer (offset 0
                // overwrote the state and began a second count).
                *g = None;
                drop(g);
                self.snapshot_receive_end();
                return Err(format!("write snapshot chunk: {e}"));
            }
            st.offset += data.len() as u64;
            st.last_chunk_at = Instant::now();
            if done {
                let st = g.take().expect("receive state present");
                finished = Some((st.data, st.offset));
                // `st.writer` drops here, closing the file.
            }
        }
        if !done {
            let res: SnapRes = Ok(openraft::raft::SnapshotResponse::new(my_vote));
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            return Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload));
        }
        let (mut data_file, received) = finished.expect("done chunk finishes receive");
        if received != total_len {
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot transfer truncated: received {received} of {total_len} bytes"
            ));
        }
        data_file.set_len(received);
        // Full streaming validation before install (snap1): a bad
        // package is refused retryably, never installed, never Fatal.
        if let Err(e) = validate_package_file(data_file.path()) {
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot package validation failed: {e}; refusing install"
            ));
        }
        // #304: a CRC-valid package from another cluster (different
        // secret) is refused here too — retryable, never installed,
        // no fail-stop; the leader keeps asking with its own
        // packages.
        if let Err(e) = self.check_snapshot_cluster_tag(data_file.path()) {
            self.snapshot_receive_end();
            return Err(e);
        }
        let snap_id = meta.snapshot_id.clone();
        let snapshot = Snapshot {
            meta,
            snapshot: Box::new(data_file),
        };
        let res = self.raft.install_full_snapshot(vote, snapshot).await;
        // Transfer over (installed or refused): campaigns allowed
        // again unless fenced (#266, see `snapshot_receive_end`).
        self.snapshot_receive_end();
        if res.is_ok() {
            crate::log_line!(
                "snap1: snapshot transfer complete and installed ({received} bytes, \
                 snapshot {snap_id})"
            );
        }
        let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
        Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload))
    }
}
