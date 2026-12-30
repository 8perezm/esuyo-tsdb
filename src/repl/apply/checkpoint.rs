use super::*;

impl crate::Engine {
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
        self.checkpoint_applied_inner()
    }

    fn checkpoint_applied_inner(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        self.refresh_sync_roots(&state);
        // #613 certification barrier (sampled again at the sync
        // walk below on the disk path; the pre-walk sample here
        // covers the no-root/mem path, where nothing is synced).
        let mut mark_barrier = state.applied_seq_now();
        if let Some(root) = self.root() {
            // #392 S5 + #397 Step 1b §5.1 step 3: fsync the tier trees
            // BEFORE any manifest rename certifies tier-resident
            // bytes; a missing tier root fails the checkpoint here
            // (watermark and manifests unchanged) instead of after.
            // Unix scoped path (#495): the scoped pass below walks
            // the tier roots too (a missing root fails its stat
            // walk), syncs every changed tier file, and certification
            // syncs the files each manifest names before publishing
            // it — the two whole-tree `sync_extra_roots` sweeps that
            // used to bracket it re-synced every tier file twice
            // more per checkpoint and are dropped there. The
            // non-Unix fallback (certify_all without the scoped
            // sync) keeps both sweeps.
            #[cfg(not(unix))]
            state.sync_extra_roots()?;
            // Candidate manifest lsn, sampled once for this round:
            // never above `durable(g)` (below any open transaction,
            // the #412 cap) and below the lowest pending seal publish.
            let cand_lsn = state
                .durable_applied_seq()
                .min(state.pending_seal_cap().unwrap_or(u64::MAX));
            // #613 barrier: certification below may advance the
            // synced watermark at most to the applied seq sampled
            // HERE, before the scoped sync walks the tree. Records
            // applied after this sample (concurrent writers while
            // an unlocked caller — e.g. a tier MOVE — runs this
            // checkpoint: the scoped pass drops the repl guard
            // before its fsync loops) can land after their file's
            // fsync in the loop yet before `mark_synced`, which
            // would certify column bytes that were never synced.
            // Records at/below the barrier had their writes flushed
            // before `applied_seq` advanced to it, hence before
            // the walk below stamps them dirty and syncs them.
            // Under-lock callers see barrier == applied and this
            // is byte-identical to the old uncapped `mark_synced`.
            let barrier = state.applied_seq_now();
            mark_barrier = barrier;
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
                // Lock order repl-write -> seal-publish, as on the
                // unix scoped path below (#523).
                let _repl_guard = self.repl_write_lock().lock();
                let _seal_pub = crate::cluster::seal_publish_guard();
                let mut roots = vec![root.to_path_buf()];
                roots.extend(state.sync_roots_list());
                let sym = crate::manifest_writer::sample_sym_watermark(root)?;
                let st = Arc::clone(&state);
                crate::manifest_writer::certify_all(
                    &roots,
                    root,
                    state.wal_dir().is_dir(),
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
            // `root`; sync them before `mark_synced` below certifies
            // their bytes. On the scoped unix path the pass above
            // already synced every changed file + ancestor dir
            // under `root` AND under every registered tier root
            // (its walk covers both), and certification synced the
            // files each manifest names before publishing — so the
            // extra whole-tree sweep is redundant there (#495) and
            // only the non-unix fallback keeps it.
            #[cfg(not(unix))]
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
        // #613: certify at most to this round's barrier (sampled
        // before the sync walk), never to whatever applied
        // reached while the syncs ran — see the barrier comment
        // at the sample. `mark_synced_to` keeps the loaded-floor
        // tolerance (`synced` never moves backwards).
        state.mark_synced_to(mark_barrier)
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
        type Stamp = (u64, u64, u64, i64, u32, i64, u32, i64, u32);
        fn stamp_of(p: &std::path::Path) -> Option<Stamp> {
            let m = std::fs::metadata(p).ok()?;
            let (birth_s, birth_ns) = crate::partition::path_birth_time(p);
            Some((
                m.dev(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec() as u32,
                m.ctime(),
                m.ctime_nsec() as u32,
                birth_s,
                birth_ns,
            ))
        }
        // Hold the seal-publish guard across the stat walk +
        // sidecar certify below (released before the fsync loops,
        // which tolerate vanished paths): a background publish /
        // deferred cleanup must not remove a generation directory
        // mid-walk.
        // Lock order (repl-write -> seal-publish, matching snapshot
        // capture): take the repl write lock BEFORE the seal-publish
        // guard. `certify_partition` below re-acquires the same
        // reentrant lock for its phase samples, so apply-time
        // callers (already holding it) compose unchanged, while
        // unlocked callers (tier MOVE certification) can no longer
        // hold the seal guard parked behind a capture's repl lock
        // (#523). Released together with the seal guard below,
        // before the fsync loop.
        let _repl_guard = self.repl_write_lock().lock();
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
        // root and every registered tier root. The stamps captured
        // here are taken BEFORE `certify_partition` runs below
        // (#495 round 4 ordering audit, matching boot seeding): an
        // external flip during certify either fails its CRC pass or
        // mismatches these pre-certify stamps at the next checkpoint.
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
                wal_present: state.wal_dir().is_dir(),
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
                // stat), and sync it with the changed set. Unlike
                // the column stamps above (pre-certify), these two
                // files are written by certify itself, so their
                // stamp necessarily binds the post-publish bytes;
                // any later flip mismatches it at the next walk.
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
        drop(_repl_guard);
        #[cfg(any(test, feature = "fault-inject"))]
        checkpoint_sync_delay_hook();
        // #495: sync the changed files in parallel. Sequentially,
        // each fsync pays its own journal-commit wait under disk
        // saturation; parallel callers coalesce into shared
        // transactions. All files are attempted before any error
        // propagates, and the watermark still advances only after
        // every sync succeeded (the `?` below).
        let synced = crate::partition::sync_files_parallel(&sync_files)?;
        crate::note_checkpoint_fsync(synced);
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
                        st.wal_dir().is_dir(),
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
        crate::log_line!(
            "[repl] derived certified_global_floor={floor} over {} certified partitions \
             (applied {}, synced {}; §5.2 step 6)",
            lsns.len(),
            state.applied_seq(),
            state.persisted_synced_seq()
        );
    }
}
