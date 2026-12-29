use super::*;

/// Bound for one Raft snapshot build's settle/barrier waits (#101):
/// the Raft core awaits `build_snapshot`, so an unbounded settle
/// wedges the core (no dial, no campaign, no heartbeat) behind one
/// stalled background seal/vacuum job. On expiry the build fails and
/// Openraft retries it; the locked settle still never proceeds
/// unsettled. Default 120 s (`ESUYO_RAFT_SNAPSHOT_SETTLE_MS`,
/// clamped 1 s..600 s) — wide headroom over a multi-GiB seal build.
pub(super) fn raft_snapshot_settle_bound() -> Duration {
    let raw = std::env::var("ESUYO_RAFT_SNAPSHOT_SETTLE_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    Duration::from_millis(raw.clamp(1_000, 600_000))
}

/// Total bound for the #433 background settle at `RaftRuntime`
/// shutdown (tier mover stop + bg-seal/vacuum settle + detached
/// checkpoint wait share ONE deadline). Default 120 s
/// (`ESUYO_RAFT_SHUTDOWN_SETTLE_MS`, clamped 1 s..600 s) — the same
/// order as the snapshot settle bound: wide headroom over a seal
/// build, yet shutdown can never hang forever behind a stalled
/// background job. On expiry `shutdown` fails LOUDLY (panic from the
/// public entry point, see there), never silent success.
pub(super) fn raft_shutdown_settle_bound() -> Duration {
    let raw = std::env::var("ESUYO_RAFT_SHUTDOWN_SETTLE_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    Duration::from_millis(raw.clamp(1_000, 600_000))
}

/// #433 shutdown settle (blocking; run via `spawn_blocking`): stop
/// the tier mover, unregister this root from the vacuum sweep,
/// settle bg-seal then bg-vacuum jobs for `root`, wait out the
/// detached throttled-checkpoint worker, and re-check the bg
/// settles — all against one shared `deadline`. Returns `Err`
/// naming every phase that did not quiesce; the caller must not
/// treat that as success.
pub(super) fn settle_shutdown_bg_work(
    root: &Option<std::path::PathBuf>,
    tier_registry: &Option<Arc<crate::tiering::TierRegistry>>,
    state: &ReplState,
    deadline: std::time::Instant,
) -> std::result::Result<(), String> {
    let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
    let mut failures: Vec<String> = Vec::new();
    // Tier mover first: signal stop before settling anything else so
    // no new MOVE pass can start file work mid-settle. A pass in
    // flight finishes its current MOVE, then the thread exits.
    if let Some(tiers) = tier_registry {
        if !tiers.stop_mover_bounded(remaining()) {
            failures.push("tier mover thread still running".to_string());
        }
    }
    if let Some(root) = root {
        // No new vacuum jobs from the periodic sweep after this.
        crate::bg_vacuum::unregister_engine_for_root(root);
        if !crate::bg_seal::wait_all_settled_bounded(root, remaining()) {
            failures.push(format!(
                "bg-seal jobs unsettled for root {}",
                root.display()
            ));
        }
        if !crate::bg_vacuum::wait_all_settled_bounded(root, remaining()) {
            failures.push(format!(
                "bg-vacuum jobs unsettled for root {}",
                root.display()
            ));
        }
        // Detached `esuyo-checkpoint` worker (spawned from apply):
        // writes partition checksums + fsyncs the root; it is not
        // tracked by ApplyTracker and can outlive its apply.
        while state.checkpoint_in_flight() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10).min(remaining()));
        }
        if state.checkpoint_in_flight() {
            failures.push("detached throttled checkpoint still running".to_string());
        }
        // Final re-check: the bounded waits re-gather signals, so a
        // job scheduled during the settle is included; with the
        // mover stopped and the sweep unregistered, nothing of this
        // incarnation can schedule more bg work now.
        if failures.is_empty()
            && (!crate::bg_seal::wait_all_settled_bounded(root, remaining())
                || !crate::bg_vacuum::wait_all_settled_bounded(root, remaining()))
        {
            failures.push(format!(
                "bg work still pending for root {} at final settle check",
                root.display()
            ));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "root {} NOT quiescent after bounded shutdown settle; pending: {} \
             — do not reopen this root in-process; stop at the process boundary",
            root.as_ref()
                .map(|r| r.display().to_string())
                .unwrap_or_else(|| "<no-root>".to_string()),
            failures.join("; ")
        ))
    }
}

/// Abort every still-open orphan COPY transaction on this (new)
/// leader (design §3.4 / gap 2; owner decision): a client that
/// vanished without `CopyDone`/`CopyFail`, or an old leader's
/// transaction this node inherited via the log, would otherwise
/// pin the durable watermark forever and block log purge.
///
/// Discipline: take the write gate + pipeline barrier FIRST (the
/// barrier waits for the SM to apply the whole log, so the open-tx
/// listing below is complete and no in-flight append can still
/// land), THEN list open txids and abort each one that has no
/// live COPY frontend on this node — a transaction this node's
/// own client is still streaming is not an orphan and must never
/// be aborted from under it. Barrier/proposal failures retry
/// while this node is still leader (a transient failure must not
/// strand orphans until the next election). Proposals go through
/// the Raft pipeline under the barrier (never a direct WAL
/// append — followers would never see it and the open tx would
/// stay pinned there). No append tokens exist anymore to clear:
/// streaming COPY holds none.
pub(super) fn abort_open_txs_on_leader(
    engine: &Arc<crate::Engine>,
    rt: &RaftRuntime,
    state: &ReplState,
) {
    loop {
        // This runs on a blocking thread, which runtime shutdown waits for.
        if rt.core_stopped() {
            return;
        }
        let mut all_ok = true;
        // Log indices of submitted aborts; awaited AFTER the gate +
        // barrier drop below (HIGH-1 lock order). The SM apply of
        // TX_ABORT / DELETE_ABORT takes the table commit/delete
        // guards, which a concurrent COPY commit or unique INSERT
        // can hold while it waits for the write gate / submit lock -
        // waiting for apply under the gate here would close that
        // ABBA cycle.
        let mut waits: Vec<u64> = Vec::new();
        {
            let _gate = rt.lock_write_gate();
            let barrier = match rt.pipeline_barrier_begin(state) {
                Ok(g) => g,
                Err(_) => {
                    if rt.ensure_leader_for_write().is_err() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };
            let orphans: Vec<u64> = engine
                .open_tx_ids_snapshot()
                .into_iter()
                .filter(|txid| !engine.tx_has_live_frontend(*txid))
                .collect();
            for txid in orphans {
                if rt.ensure_leader_for_write().is_err() {
                    return;
                }
                let rx = match rt.pipeline_submit(vec![RecordKind::TxAbort { txid }]) {
                    Ok(rx) => rx,
                    Err(_) => {
                        all_ok = false;
                        continue;
                    }
                };
                match rt.await_pipeline_reply(rx) {
                    Ok(idx) => waits.push(idx + 1),
                    Err(_) => all_ok = false,
                }
            }
            // Orphaned chunked DELETEs from the previous term likewise:
            // abort unless this node is actively shipping one.
            let del_orphans: Vec<u64> = engine
                .open_delete_ids_snapshot()
                .into_iter()
                .filter(|txid| !engine.delete_has_live_frontend(*txid))
                .collect();
            for txid in del_orphans {
                if rt.ensure_leader_for_write().is_err() {
                    return;
                }
                let rx = match rt.pipeline_submit(vec![RecordKind::DeleteAbort { txid }]) {
                    Ok(rx) => rx,
                    Err(_) => {
                        all_ok = false;
                        continue;
                    }
                };
                match rt.await_pipeline_reply(rx) {
                    Ok(idx) => waits.push(idx + 1),
                    Err(_) => all_ok = false,
                }
            }
            drop(barrier);
        }
        for target in waits {
            // #526: `waits` holds WAL seqs (raft index + 1); the
            // shared wait ends promptly on a stopped core instead
            // of burning its full deadline here.
            if rt
                .wait_applied_after_commit_cancellable(state, target.saturating_sub(1), &|| Ok(()))
                .is_err()
            {
                all_ok = false;
            }
        }
        if all_ok {
            return;
        }
        if rt.ensure_leader_for_write().is_err() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Copy the log segments into `<wal>/damaged-<unix seconds>/` before
/// they are discarded, so an operator can still recover from them.
/// The directory lives under `wal/`, which snapshots exclude and
/// `reset_to` leaves alone.
fn preserve_damaged_log(wal_dir: &std::path::Path) -> Result<std::path::PathBuf> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let dest = wal_dir.join(format!("damaged-{stamp}"));
    std::fs::create_dir_all(&dest)?;
    for entry in std::fs::read_dir(wal_dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|x| x == "seg") {
            if let Some(name) = path.file_name() {
                let copy = dest.join(name);
                std::fs::copy(&path, &copy)?;
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&copy)?
                    .sync_all()?;
            }
        }
    }
    Ok(dest)
}

/// Startup reconciliation for genuinely damaged local Raft state.
///
/// Healthy states — including the stale-persisted-applied window
/// that `applied_state` clamps to purge/snapshot coverage — pass
/// through untouched. What remains irreconcilable (Openraft would
/// fail-stop startup with a log-gap Fatal) is a combination where
/// entries Openraft must re-apply or load are neither in the WAL
/// nor covered by a snapshot/purge proof:
///
/// * the WAL floor jumped past the coverage and entries above the
///   coverage exist (a crash window in install/compaction that
///   moved the floor without a durable snapshot base);
/// * the persisted committed index is beyond the applied clamp
///   and beyond the retained WAL (re-apply would read air);
/// * the persisted applied index is beyond the WAL tail without
///   coverage (state machine claims entries the log cannot back);
/// * a snapshot identity was persisted but its install never
///   completed and the WAL is empty (root swap happened, WAL
///   reset did not — the data root is ambiguous).
///
/// Recovery is a fenced reset, not an exit: discard the local log,
/// zero the applied/commit watermarks, and fence the node. The
/// node boots, accepts AppendEntries/snapshot RPCs, and the
/// leader heals it (snapshot install replaces the data root
/// wholesale; log catch-up replays positionally, which is safe
/// because the state machine only ever applied committed entries,
/// i.e. a true leader prefix). The persisted vote is kept so
/// terms never regress, and the membership *config* is kept so
/// the node still knows its voter set — but its log id is
/// dropped: seeding Openraft membership state with the old
/// entry's log id makes the leader's replayed membership entry
/// at that same log id fail Openraft's "new membership has to
/// have a greater log_id" invariant and kill the raft core,
/// whereas a `None` log id is exactly how pristine nodes are
/// seeded (and join via AppendEntries) in the first place.
/// While fenced the node
/// never solicits votes and grants one only to a candidate whose
/// log covers the remembered fence commit point (see
/// `fenced_may_vote`, `RaftNetworkImpl::vote` and
/// `RaftRuntime::raft_rpc`), so its empty log can never make a
/// stale candidate electable or let it lead: the one exception is
/// the covering candidate, whose log provably contains everything
/// this node committed before the damage. The covering exception
/// breaks the 2-node circular deadlock (survivor needs this vote
/// to lead; this node needs its AppendEntries to unfence) without
/// weakening that argument. A fenced node with no recorded fence
/// point (fenced by an older binary) still contributes no votes
/// until healed.
/// Acknowledged data is never at risk from the reset itself:
/// committed entries live on a quorum, and this node's copies
/// beyond the leader's snapshot point are by construction the
/// ones its quorum-backed log could not prove.
/// Seed the Raft log base from a backup-restored tree (HIGH-7).
///
/// Recognises exactly the restored-backup shape: WAL empty,
/// `applied_seq` equals a recorded snapshot base (`snap_base_seq`,
/// written by `ops::restore_backup` / PITR seeding), and no Raft
/// meta coverage yet (purged/snapshot/committed all absent — a
/// genuinely new cluster member). Anything else is untouched:
/// a node that already has log history or meta coverage keeps the
/// normal startup paths (including damaged-log reconciliation).
///
/// On a match: the restore already wrote the tree's live WAL
/// BASE header with the exact base LogId (#405 step 405-3), so
/// `Wal::open` rests the empty WAL at `base_seq + 1` (next append
/// is `base_seq + 1` in WAL space = raft index `base_seq`) with no
/// startup repair. Seeding reads that header — seq must equal the
/// snapshot base, and the recorded base LogId (raft index
/// `base_seq - 1`) takes its exact `(term, leader)` from it,
/// never a fabricated leader — and records it as
/// purged + snapshot + snapshot_installed + committed. The node
/// therefore reports the restored data as its applied prefix:
/// election sees a longer log than empty peers, `applied_state`
/// covers the base, and followers behind the base are healed by
/// snapshot install instead of silently diverging.
///
/// Membership and vote are seeded too — but ONLY for a bootstrap
/// from backup, never for a join from backup. Without them the
/// restored node can never bootstrap a *new* cluster. Openraft
/// reports a node with any log id as "already initialized", so the
/// smallest-id bootstrap node's `initialize()` call is skipped —
/// and a node with no membership is a learner that neither
/// campaigns nor counts votes, so no election ever happens (the
/// `raft-new-cluster-from-backup` failure this fixes: the
/// base was seeded, `membership` stayed null, and no leader was
/// elected). The configured peer set is exactly what
/// `initialize()` would have installed, so seeding it (at the base
/// LogId, like a snapshot install persists membership) plus an
/// uncommitted vote for this node in the backup term lets the
/// normal election machinery take over: this node campaigns at
/// `term + 1`, empty peers grant votes against its longer log,
/// and snapshot install heals them to the base.
///
/// Bootstrap vs join is decided the same way `start_raft_node`
/// decides who calls `initialize()`: this node is the smallest-id
/// peer. A restored node with a larger id would be *joining* an
/// existing cluster instead, and that is refused with a clear
/// error before anything is mutated (measured):
/// seeding self-membership (voters = configured peers) and a
/// self-vote makes it campaign against the live leader and
/// invent its own configuration, so the leader's `add-node`
/// fails (`has to forward request to: None, None` — the leader
/// stepped down); seeding only the fabricated base LogId makes
/// the leader's backtracking AppendEntries panic openraft's
/// follower handler (`entries[0] > last_log_id` assertion, the
/// fabricated `(term, this node, base-1)` lid sorts after the
/// leader's real entry at that index) and the node never
/// converges. The data-safe ways to grow or rebuild a cluster
/// are: a pristine empty node + `add-node` (snapshot install
/// populates it), or restoring the backup as the smallest-id
/// node of a *new* cluster (this bootstrap path).
pub(super) fn seed_backup_log_base(
    state: &ReplState,
    meta_file: &RaftMetaFile,
    raft_id: u64,
    peers: &BTreeMap<u64, BasicNode>,
) -> Result<()> {
    let Some(wal) = state.wal() else {
        return Ok(());
    };
    // Empty restored WAL: no retained frames — it rests at the
    // header base (`last_seq == base_seq`, first/next = base+1)
    // since #405-3 writes the header at restore. (The genesis
    // empty shape is the same equality at 0.)
    if wal.last_seq() != wal.wal_base().0 {
        return Ok(());
    }
    let Some((base_seq, base_term, _base_crc)) = state.snapshot_base() else {
        return Ok(());
    };
    if base_seq == 0 || state.applied_seq() != base_seq {
        return Ok(());
    }
    let meta = meta_file.snapshot();
    if meta.purged.is_some() || meta.snapshot.is_some() || meta.committed.is_some() {
        return Ok(());
    }
    let term = if base_term > 0 {
        base_term
    } else {
        state.term()
    };
    // Bootstrap-from-backup only: this node is the designated
    // initializer (smallest peer id, the same test
    // `start_raft_node` uses for `initialize()`). A restored node
    // with a larger id would be *joining* an existing cluster —
    // and that is refused here, before anything is mutated
    // (measured: seeding a fabricated base LogId
    // `(term, this node, base-1)` makes the leader's backtracking
    // AppendEntries violate openraft's follower invariant
    // (`entries[0] > last_log_id` assertion panics the follower),
    // while seeding no coverage cannot work either (the leader's
    // entries at/below the base cannot be appended above the WAL
    // floor the restored prefix implies, and the leader never
    // snapshots to a follower that merely conflicts). The honest,
    // data-safe answers are: grow the cluster with a pristine
    // empty node (`add-node` + snapshot install populates it), or
    // bootstrap a *new* cluster from the backup on its
    // smallest-id node. Refusing at startup — restored tree
    // untouched — is the clear error the operator needs.
    let is_bootstrap = peers.keys().next().is_some_and(|min_id| *min_id == raft_id);
    if !is_bootstrap {
        return Err(Error::Repl(format!(
            "restored backup tree (wal_seq {base_seq}, term {term}) with raft id {raft_id} \
             cannot join an existing Raft cluster as a seeded member: a backup-restored \
             tree is only seeded when bootstrapping a new cluster on its smallest-id \
             node. Start this node on an empty data directory and add it with \
             `admin add-node` (the leader's snapshot install populates it), or bootstrap \
             a new cluster from this backup on the smallest-id node. The restored tree \
             was not modified."
        )));
    }
    // #405 step 405-3: the restore wrote the live BASE header
    // (exact base LogId) into this tree, so seeding only *reads*
    // it — there is no floor reset here any more, and the base
    // LogId's leader is the header's, never this node's id. A
    // header whose seq is not the snapshot base is not a shape a
    // current restore produces: refuse loudly, tree untouched,
    // rather than guess a base (the #405-2 header discipline).
    let (hdr_seq, hdr_term, hdr_leader) = wal.wal_base();
    if hdr_seq != base_seq {
        return Err(Error::Repl(format!(
            "restored backup tree (wal_seq {base_seq}, term {term}) with raft id {raft_id}: \
             WAL BASE header base_seq {hdr_seq} does not match the snapshot base \
             wal_seq {base_seq}; the restored tree was not modified. Re-restore the \
             backup with this build (restore writes the matching BASE header), or \
             start this node on an empty data directory."
        )));
    }
    let term = hdr_term;
    let lid = make_log_id(term, hdr_leader, base_seq - 1);
    // The configured peers are the initial voter set of the new
    // cluster (the same set `initialize(peers_map)` installs on a
    // pristine bootstrap node).
    let membership_seed = if is_bootstrap && meta.membership.is_none() && !peers.is_empty() {
        let voters: BTreeSet<u64> = peers.keys().copied().collect();
        let membership = Membership::new(vec![voters], peers.clone());
        Some(StoredMembership::new(Some(lid), membership))
    } else {
        None
    };
    let vote_seed = if is_bootstrap && meta.vote.is_none() && term > 0 {
        Some(Vote::new(term, raft_id))
    } else {
        None
    };
    meta_file.update(|m| {
        m.purged = Some(lid);
        m.snapshot = Some(lid);
        m.snapshot_installed = Some(lid);
        m.committed = Some(lid);
        if let Some(sm) = membership_seed {
            m.membership = Some(sm);
        }
        if let Some(v) = vote_seed {
            m.vote = Some(v);
        }
    })?;
    crate::log_line!(
        "esuyo-server: raft: seeded log base at wal_seq {base_seq} (term {term} leader {hdr_leader}) \
         from restored backup WAL BASE header (bootstrap-from-backup: membership+vote \
         seeded); followers will converge via snapshot install"
    );
    Ok(())
}

/// Never resume leadership from a persisted committed self-vote.
///
/// Openraft's `Engine::startup` ("Previously it is a leader. restore
/// it as leader at once") resumes this node as leader whenever the
/// persisted vote is committed and names this node — without an
/// election and without comparing logs. That is only safe while the
/// local WAL is known to still hold every entry the vote covers. A
/// power cut can tear the WAL tail away (the meta file and the log
/// tail are different files with different fsync frontiers): the
/// vote survives, the tail does not, and the restarted node resumes
/// as leader with the shortest log in the cluster. Its commit index
/// then freezes at its own tail, followers holding longer (and
/// already-committed) logs can never be caught up by it, and the
/// first new write it appends truncates those committed entries —
/// the raft_powerloss non-convergence (cuts where the old leader's
/// surviving WAL is a strict prefix of a follower's).
///
/// Downgrading the persisted committed self-vote to an uncommitted
/// vote for the same (term, node) keeps the never-vote-twice
/// invariant (the voted-for leader in that term does not change),
/// but `is_leader` is now false, so the node boots as a follower and
/// leadership is decided by a fresh election at term+1, where the
/// election restriction (a voter grants only to a candidate whose
/// log is at least as up-to-date) guarantees the longest surviving
/// log wins. The cost is one election timeout per restart.
pub(super) fn downgrade_resumed_leader_vote(
    meta_file: &RaftMetaFile,
    raft_id: u64,
) -> std::result::Result<(), std::io::Error> {
    let meta = meta_file.snapshot();
    let Some(vote) = meta.vote else {
        return Ok(());
    };
    if !vote.is_committed() || vote.leader_id().node_id != raft_id {
        return Ok(());
    }
    let term = vote.leader_id().term;
    crate::log_line!(
        "esuyo-server: raft: node {raft_id} held a committed self-vote at term {term}; \
         downgrading it to uncommitted so leadership is re-decided by election \
         (a torn WAL tail must never resume as leader with a short log)"
    );
    meta_file.update(|m| {
        m.vote = Some(Vote::new(term, raft_id));
    })
}

pub(super) fn reconcile_damaged_log_at_startup(
    state: &ReplState,
    meta_file: &RaftMetaFile,
) -> Result<()> {
    let Some(wal) = state.wal() else {
        return Ok(());
    };
    let meta = meta_file.snapshot();
    let coverage = purged_log_id_of(state, &meta).ok().flatten();
    let coverage_wal = coverage.map(|l| l.index.saturating_add(1)).unwrap_or(0);
    let applied_wal = state.applied_seq();
    let clamped_applied_wal = applied_wal.max(coverage_wal);
    let committed_wal = meta
        .committed
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let snapshot_wal = meta
        .snapshot
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let snapshot_installed_wal = meta
        .snapshot_installed
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let (first_wal, wal_last) = (wal.first_seq(), wal.last_seq());
    // #314: an empty WAL whose meta claims coverage/snapshot past
    // the persisted applied watermark is unbacked. The raft meta
    // is a sibling of the data root, so wiping the data dir (disk
    // loss, operator rebuild) leaves meta claims (`purged`,
    // `snapshot`, `snapshot_installed`, `committed`) pointing at
    // seqs whose column files and `.repl_state` are gone
    // (`applied_wal == 0`). After a snapshot install
    // `snapshot == snapshot_installed == coverage` and the tiered
    // committed persist can sit at exactly that coverage, so every
    // clause above reads healthy — yet the node then reports the
    // fabricated coverage as its log state and the leader's next
    // entry (`seq == coverage + 1`) hits a WAL expecting seq 1:
    // `replication log gap: expected seq 1, got ...` fail-stops the
    // node. Treat any such claim as damaged: fence + reset below
    // makes the node ask the leader for a snapshot instead.
    let empty_wal_unbacked_claim =
        wal_last == 0 && (coverage_wal > applied_wal || snapshot_wal > applied_wal);
    let damaged = (first_wal > coverage_wal.saturating_add(1) && wal_last > coverage_wal)
        || (committed_wal > clamped_applied_wal
            && (committed_wal > wal_last || first_wal > clamped_applied_wal.saturating_add(1)))
        || (applied_wal > wal_last && applied_wal > coverage_wal)
        || (wal_last == 0 && snapshot_wal > coverage_wal && snapshot_wal > snapshot_installed_wal)
        || empty_wal_unbacked_claim;
    if !damaged {
        // #405 step 2: the installed shape this branch used to repair
        // (empty WAL reopening at seq 1 under a snapshot base) is
        // gone at the source — `reset_to` now advances the durable
        // BASE header, so `Wal::open` restores the exact floor
        // itself and no startup repair remains here.
        return Ok(());
    }
    crate::log_line!(
        "esuyo-server: raft: local log/state irreconcilable \
         (wal_first={first_wal} wal_last={wal_last} applied={applied_wal} \
         committed={committed_wal} coverage_wal={coverage_wal}); \
         resetting to an empty log and fencing this node until the \
         leader heals it (snapshot/log catch-up)"
    );
    let kept = preserve_damaged_log(&state.wal_dir())?;
    crate::log_line!(
        "esuyo-server: raft: damaged log segments kept in {}",
        kept.display()
    );
    wal.reset_to(0, 0, 0)?;
    state.force_set_applied_persisted(0)?;
    // Keep the membership config, drop its log id (see above):
    // the replayed membership entry carries that same log id and
    // Openraft requires every appended membership to be greater.
    let membership = meta
        .membership
        .as_ref()
        .map(|sm| StoredMembership::new(None, sm.membership().clone()));
    // Remember the highest provably-committed log id before it is
    // cleared below: while fenced, this is the coverage threshold
    // a candidate must meet to earn this node's vote
    // (`fenced_may_vote`). Every candidate source was, at some
    // point, a majority-committed entry on this node. A point
    // recorded by an earlier fence survives a re-trigger.
    let fence_point = [
        meta.committed,
        meta.purged,
        meta.snapshot,
        meta.snapshot_installed,
        meta.fenced_committed,
    ]
    .into_iter()
    .flatten()
    .max_by(|a, b| (a.index, a.leader_id.term).cmp(&(b.index, b.leader_id.term)));
    meta_file.update(|m| {
        m.committed = None;
        m.purged = None;
        m.snapshot = None;
        m.snapshot_installed = None;
        m.membership = membership.clone();
        m.fenced = true;
        m.fenced_committed = fence_point;
    })?;
    Ok(())
}

/// Start a Raft node on an engine whose `ReplState` is in Raft mode
/// and whose WAL is open. The repl listener should already be running
/// (`net::start_node` with the raft listen address; no follower loop).
pub async fn start_raft_node(
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    cfg: RaftConfig,
) -> Result<Arc<RaftRuntime>> {
    if !state.is_raft_mode() {
        return Err(Error::Repl(
            "start_raft_node requires a ReplState in raft mode (ReplConfig.mode = Raft)".into(),
        ));
    }
    if state.config().wal_sync == crate::repl::WalSync::None {
        return Err(Error::Repl(
            "raft mode refuses --wal-sync none: quorum-counted log entries must be fsynced before acknowledgement".into(),
        ));
    }
    if !matches!(state.config().ack_mode, crate::repl::AckMode::Local) {
        return Err(Error::Repl(format!(
            "raft mode refuses --ack-mode {}: Raft quorum commit replaces manual ack modes; use --ack-mode local",
            state.config().ack_mode.as_str()
        )));
    }
    let mut peers_map: BTreeMap<u64, BasicNode> = BTreeMap::new();
    let mut peers_plain: BTreeMap<u64, String> = BTreeMap::new();
    for (id, addr) in &cfg.peers {
        peers_map.insert(*id, BasicNode::new(addr.clone()));
        peers_plain.insert(*id, addr.clone());
    }
    if !peers_map.contains_key(&cfg.raft_id) {
        return Err(Error::Repl(format!(
            "raft peers do not include this node id {}",
            cfg.raft_id
        )));
    }
    if cfg.election_timeout_min_ms == 0
        || cfg.election_timeout_max_ms <= cfg.election_timeout_min_ms
    {
        return Err(Error::Repl(format!(
            "bad raft election timeout range {}-{}ms",
            cfg.election_timeout_min_ms, cfg.election_timeout_max_ms
        )));
    }
    engine.init_replication()?;
    let meta = RaftMetaFile::open(&state).map_err(Error::Io)?;
    // HIGH-7: a data tree restored from an online backup carries a
    // snapshot-equivalent log base (`applied_seq` = the backup's
    // `wal_seq`, recorded as the snapshot base in `.repl_state`)
    // and its live WAL BASE header (exact base LogId, written by
    // the restore — #405 step 405-3) but no WAL segments and no
    // Raft meta. Seed it before damaged-log reconciliation (which
    // would otherwise fence/reset it): record the header's exact
    // base as purged/snapshot/committed, so this node's log state
    // reports the restored prefix as already-applied history. It
    // then wins election over empty peers, and followers that
    // cannot match the base log id are healed by a snapshot
    // install of the restored tree; new entries append at
    // `wal_seq + 1` on every node. Bootstrap only: a
    // non-smallest-id restored node joining a live cluster is
    // refused inside `seed_backup_log_base` (see its doc
    // comment); the base LogId's leader is the restored header's,
    // not this node's configured raft id.
    seed_backup_log_base(&state, &meta, cfg.raft_id, &peers_map)?;
    // A single-voter cluster has nobody to heal from: resetting would
    // only discard its log and leave it unable to elect.
    if cfg.peers.len() > 1 {
        reconcile_damaged_log_at_startup(&state, &meta)?;
        // Never resume leadership from a persisted committed
        // self-vote: after a torn WAL tail the surviving vote would
        // make openraft restore this node as leader at once, with
        // the shortest log in the cluster, freezing commit at its
        // tail (see `downgrade_resumed_leader_vote`). A fresh
        // election at term+1 lets the longest surviving log win.
        // Skipped for a single-voter cluster, which has nobody else
        // to lead and must simply re-elect itself.
        downgrade_resumed_leader_vote(&meta, cfg.raft_id).map_err(Error::Io)?;
    }
    // Make the recovered log durable before Raft counts it: a killed
    // process can leave appended frames only in the page cache, and a
    // leader retry of those entries appends nothing, so it would not
    // fsync them either.
    if let Some(wal) = state.wal() {
        wal.sync()?;
    }
    // #281: sweep snapshot package files from a crashed previous
    // process (`<root>/.snapshots/*.pkg`): keep exactly the newest
    // valid package (so a restarted leader can serve it from
    // `get_current_snapshot` without rebuilding) and delete all
    // superseded/corrupt packages and `*.tmp` partials. No transfer
    // can be in flight yet (this process owns the root, Raft not
    // started).
    // #304: this cluster's identity tag, derived once from the
    // configured secret (never the secret itself).
    let cluster_tag = cluster_tag_for_secret(cfg.secret.as_deref());
    if let Some(root) = engine.root() {
        sweep_snapshot_packages(root, &meta.snapshot(), cluster_tag.as_deref());
    }
    // Design §2.4 step 4 (Raft form): truncate still-open tx tails
    // above the persisted blocked `applied_seq` before visible
    // seeding / SM re-apply, and pin the blocked watermark so no
    // setter advances past the open txs until re-apply rebuilds
    // the registry (see `Engine::recover_open_txs_from_wal`).
    engine.recover_open_txs_from_wal()?;
    // Cut physical rows no surviving log entry proves (raft
    // power-loss class: a follower live-applied entries whose WAL
    // frames the cut then lost, leaving column rows beyond the
    // log-proven end that positional re-apply would publish as
    // divergent contents). Multi-peer only, like the reconcile and
    // vote downgrade above: a single-voter cluster has no leader
    // to re-replicate entries it truncates here.
    if cfg.peers.len() > 1 {
        // Coverage (WAL seq) bounds the applied-proven floor the
        // heal truncates towards: the same purge/snapshot coverage
        // `applied_state` clamps to.
        let coverage_seq = purged_log_id_of(&state, &meta.snapshot())
            .ok()
            .flatten()
            .map(|l| l.index.saturating_add(1))
            .unwrap_or(0);
        engine.heal_excess_rows_beyond_log(coverage_seq)?;
    }
    // Effective timing floors. Floor the heartbeat at 150ms (the
    // production default): openraft derives the AppendEntries RPC
    // TTL from the heartbeat interval, and a very small heartbeat
    // leaves a large entry's serialize+transmit+parse no budget on
    // a slow or loaded node — the replication stream then cancels
    // every attempt at the TTL and the entry never commits
    // (followers ack Success into already-dropped futures).
    //
    // Floor the election timeouts to a lease margin over the
    // EFFECTIVE heartbeat: openraft's leader lease is
    // `election_timeout_max`, followers campaign only after
    // lease + rand(min..max), and with a floored 150ms heartbeat a
    // 300-600ms election range leaves only ~4 heartbeats of lease
    // margin — under load a follower missing a few heartbeats
    // campaigns with a stale log, forces the leader to step down
    // (HigherVote), and the cluster livelocks in election churn
    // without ever committing (measured in the raft visibility
    // test: terms climbing past 40, commit frozen). Production
    // defaults (500-1000ms at 150ms heartbeat) sit at a ~6.7x
    // lease margin; require at least 4x for the minimum (600ms)
    // and preserve the configured range width above it.
    let heartbeat_eff = cfg.heartbeat_ms.max(150);
    let election_min_eff = cfg
        .election_timeout_min_ms
        .max(heartbeat_eff.saturating_mul(4));
    let election_max_eff = cfg.election_timeout_max_ms.max(
        election_min_eff.saturating_add(cfg.election_timeout_max_ms - cfg.election_timeout_min_ms),
    );
    let config = Config {
        cluster_name: "esuyo".to_string(),
        election_timeout_min: election_min_eff,
        election_timeout_max: election_max_eff,
        heartbeat_interval: heartbeat_eff,
        // Openraft's own default (5000). Building a snapshot copies
        // the whole data directory under the repl write lock (see
        // `create_snapshot`), so at 500 logs a write-heavy leader
        // stalls SM apply — and with it every client ack — for the
        // full copy every 500 entries, a cost that grows with the
        // table while the trigger does not. 5000 logs of WAL
        // retention between snapshots is a few MB at typical entry
        // sizes and keeps log-based follower catch-up available
        // longer (purge is snapshot-gated).
        snapshot_policy: SnapshotPolicy::LogsSinceLast(5000),
        // Snap1: the old Openraft default (200 ms) was shorter than
        // most real installs (package validation + root swap happen
        // inside the final chunk's RPC), so slow followers looked
        // failed and the leader resent the whole snapshot in a loop.
        // 120 s covers a multi-GiB install on a slow disk with large
        // headroom while remaining far below operator timescales.
        install_snapshot_timeout: install_snapshot_timeout_ms(),
        snapshot_max_chunk_size: snapshot_chunk_bytes() as u64,
        replication_lag_threshold: 1000,
        max_in_snapshot_log_to_keep: 100,
        max_payload_entries: 300,
        // A fenced node (damaged-log reset) must not campaign: its
        // vote requests are refused locally, but each election would
        // still raise its term, and a leader behind that term cannot
        // heal it. Re-enabled when the fence lifts (`raft_rpc`).
        enable_elect: !meta.snapshot().fenced,
        ..Default::default()
    }
    .validate()
    .map_err(|e| Error::Repl(format!("invalid raft config: {e}")))?;
    let factory = RaftNetworkFactoryImpl {
        secret: cfg.secret.clone(),
        self_id: cfg.raft_id,
        dial: cfg.dial_overrides.clone(),
        faults: Arc::clone(&cfg.faults),
        meta: Arc::clone(&meta),
    };
    let log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&cfg.faults),
    );
    sm.set_cluster_tag(cluster_tag.clone());
    // #265: the watcher (via the runtime below) sets this flag; the
    // snapshot builder (inside the SM) reads it.
    let snapshot_demand = sm.snapshot_demand_flag();
    // #414: the runtime drains this node's in-flight applies on
    // shutdown (see `RaftRuntime::shutdown`).
    let apply_tracker = sm.apply_tracker();
    let raft = RaftHandle::new(cfg.raft_id, Arc::new(config), factory, log_store, sm)
        .await
        .map_err(|e| Error::Repl(format!("raft node failed to start: {e}")))?;
    let (bridge_tx, bridge_rx) = tokio::sync::mpsc::unbounded_channel();
    let failed = Arc::new(AtomicBool::new(false));
    let failed_reason: Arc<RwLock<Option<String>>> = Arc::new(RwLock::new(None));
    let watcher_iters = Arc::new(AtomicU64::new(0));
    let runtime = Arc::new(RaftRuntime {
        raft: raft.clone(),
        self_id: cfg.raft_id,
        peers: peers_plain.clone(),
        read_mode: cfg.read_mode,
        write_timeout: cfg.write_timeout(),
        election_timeout_min_ms: election_min_eff,
        election_timeout_max_ms: election_max_eff,
        write_gate: Mutex::new(()),
        pipeline_inner: Mutex::new(PipelineInner::default()),
        pipeline_cond: Condvar::new(),
        pipeline_submit_lock: Mutex::new(()),
        bridge_tx,
        handle: tokio::runtime::Handle::current(),
        faults: Arc::clone(&cfg.faults),
        failed: Arc::clone(&failed),
        failed_reason: Arc::clone(&failed_reason),
        meta: Arc::clone(&meta),
        watcher_iters: Arc::clone(&watcher_iters),
        snapshot_recv: Mutex::new(None),
        elect_suppress: AtomicU64::new(0),
        snapshot_suppress_held: AtomicBool::new(false),
        snapshot_demand,
        cluster_tag,
        apply_tracker,
        root: engine.root().map(|r| r.to_path_buf()),
        tier_registry: engine.tier_registry(),
        state: Arc::clone(&state),
    });
    engine.set_raft_runtime(Arc::clone(&runtime));
    bridge_loop(
        raft.clone(),
        bridge_rx,
        runtime.write_timeout,
        cfg.raft_id,
        peers_plain.clone(),
        Arc::clone(&failed),
        Arc::clone(&failed_reason),
    );
    let watcher_state = Arc::clone(&state);
    let watcher_failed = Arc::clone(&failed);
    let watcher_reason = Arc::clone(&failed_reason);
    let read_mode_str = cfg.read_mode.as_str().to_string();
    tokio::spawn(watcher_loop(
        raft.clone(),
        watcher_state,
        cfg.raft_id,
        peers_plain,
        read_mode_str,
        watcher_failed,
        watcher_reason,
        Arc::clone(&engine),
        Arc::clone(&runtime),
        Arc::clone(&meta),
        watcher_iters,
    ));
    // Bootstrap: initialize a pristine cluster with the full peer set.
    // ONLY the smallest-id peer calls initialize(): openraft's
    // initialize puts the calling node into Candidate state, so every
    // node initializing makes every node campaign in term 1 and
    // transiently act as leader, appending conflicting Blank entries
    // at the same indexes (fabricated LogIds then diverge across
    // nodes). The designated initializer campaigns alone; the other
    // pristine nodes stay learners and join via AppendEntries. If
    // the smallest-id node is absent at first-ever bootstrap, start
    // it once — after the cluster exists it is not needed.
    let is_bootstrap_node = peers_map
        .keys()
        .next()
        .map(|min_id| *min_id == cfg.raft_id)
        .unwrap_or(false);
    if is_bootstrap_node && !(raft.is_initialized().await.unwrap_or(false)) {
        match raft.initialize(peers_map).await {
            Ok(()) => {}
            Err(RaftError::APIError(openraft::error::InitializeError::NotAllowed(_))) => {}
            Err(e) => {
                return Err(Error::Repl(format!(
                    "raft cluster initialization failed: {e}"
                )));
            }
        }
    }
    Ok(runtime)
}
