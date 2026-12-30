use super::*;

impl Engine {
    /// Replication state, if this engine is a replicated node.
    pub fn replication(&self) -> Option<std::sync::Arc<crate::repl::ReplState>> {
        self.options.replication.clone()
    }

    /// Leader-side serial sequence allocator (design §10).
    pub(crate) fn sequences(&self) -> Arc<sequences::SequenceAllocator> {
        Arc::clone(&self.sequences)
    }

    /// Greatest value any session has obtained from a sequence (`NULL`
    /// when never advanced). Feeds the truthful `pg_sequences.last_value`.
    pub fn sequence_last_value(&self, seq_id: u64) -> Option<i64> {
        self.sequences.last_value(seq_id)
    }

    /// Attach declared constraints to a table. This is the single hook
    /// the keyed-table branch needs: call it with the constraints parsed
    /// from `CREATE TABLE ... PRIMARY KEY ...` and every client-introspection
    /// view (information_schema, pg_constraint, pg_index) reports them.
    pub fn set_table_constraints(
        &self,
        table: &str,
        constraints: Vec<catalog_meta::TableConstraint>,
    ) -> crate::error::Result<()> {
        let handle = {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            catalog
                .get(&table.to_ascii_lowercase())
                .cloned()
                .ok_or_else(|| crate::Error::TableNotFound(table.to_string()))?
        };
        handle.set_constraints(constraints);
        Ok(())
    }

    /// Test hook: the sequence id backing a serial column, so exhaustion
    /// can be exercised without inserting thousands of rows.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn sequence_id_for(&self, table: &str, column: &str) -> Option<u64> {
        let handle = self.lookup_table(table).ok()?;
        let def = handle.schema().iter().find(|c| c.name == column)?;
        match def.default {
            Some(crate::types::ColumnDefault::NextVal(id)) => Some(id),
            _ => None,
        }
    }

    /// Test hook: force a sequence's durable high-water (design §10.5
    /// exhaustion test). Only compiled with the fault-injection feature.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_sequence_next_for_test(&self, seq_id: u64, high_water: i64) {
        self.sequences.set_next_for_test(seq_id, high_water);
    }

    /// Test hook: direct `wal.append` calls from serial allocation. Zero
    /// once `SeqAlloc` is logged on the locked leader commit path.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn direct_wal_appends(&self) -> u64 {
        self.sequences.direct_wal_appends()
    }

    /// Metrics registry recording statements executed through this
    /// engine (see `crate::ops`).
    pub fn metrics_registry(&self) -> Arc<crate::ops::MetricsRegistry> {
        Arc::clone(&self.metrics)
    }

    pub(crate) fn repl_write_lock(&self) -> &parking_lot::ReentrantMutex<()> {
        self.repl_write_lock.as_ref()
    }

    /// Owned handle to the repl write lock, for handing to detached
    /// threads (#397 Step 1b checkpoint worker).
    pub(crate) fn repl_write_lock_arc(&self) -> std::sync::Arc<parking_lot::ReentrantMutex<()>> {
        std::sync::Arc::clone(&self.repl_write_lock)
    }

    /// Raft runtime attached to this engine, if in Raft mode.
    #[cfg(feature = "server")]
    pub fn raft_runtime(&self) -> Option<std::sync::Arc<crate::repl::raft::RaftRuntime>> {
        match self.raft_runtime.read() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    #[cfg(feature = "server")]
    pub(crate) fn set_raft_runtime(&self, rt: std::sync::Arc<crate::repl::raft::RaftRuntime>) {
        match self.raft_runtime.write() {
            Ok(mut g) => *g = Some(rt),
            Err(p) => *p.into_inner() = Some(rt),
        }
    }

    /// Whether this engine runs in Raft mode.
    pub fn is_raft_mode(&self) -> bool {
        self.replication()
            .map(|s| s.is_raft_mode())
            .unwrap_or(false)
    }

    /// Open the WAL (once), recover torn appends, and replay unapplied
    /// records. Disk engines call this from `open_with_options` when
    /// replication is configured; in-memory engines call it on first use
    /// when a `wal_dir` is configured.
    pub fn init_replication(&self) -> Result<()> {
        let mut first_err: Option<Error> = None;
        self.repl_init.call_once(|| {
            if let Err(e) = self.init_replication_inner() {
                first_err = Some(e);
            }
        });
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn init_replication_inner(&self) -> Result<()> {
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(()),
        };
        let is_disk = self.is_on_disk();
        // #505: the background tier-policy mover (started at open
        // when a policy is persisted, after this init) must skip
        // its passes while this node is apply-poisoned.
        if is_disk {
            if let Backend::Disk { db } = self.backend() {
                let tiers = db.tiers().clone();
                self.install_tier_poison_gate(&tiers);
            }
        }
        if is_disk {
            // Torn column-append recovery before WAL replay — but
            // never on a read-only open (another process holds the
            // writer lock): recovery was already skipped by
            // `Database::open`, and truncating here would race the
            // writer. A read-only replicated open must not write
            // ANYWHERE: skip recovery, the WAL open (which would
            // truncate torn tails and spawn a flusher against the
            // live writer's segments) and replay entirely, and
            // serve reads from the column files. Unapplied log
            // records are the writer's business; they become
            // visible here only once the writer applies them.
            //
            // Damaged partitions are skipped by `recover_all` (with
            // `skipped_error` reports; the open already warned).
            // #472 (superseding the earlier refuse-the-open policy):
            // startup replay skips records targeting a damaged
            // partition loudly (`replay_wal_skipping_damaged` below)
            // instead of failing the whole open — the partition
            // stays registered damaged and refuses every read/write,
            // healthy tables work. Live-stream replay is unchanged.
            // (In Raft mode the WAL is not replayed wholesale here;
            // SM re-apply after startup keeps its own fencing.)
            if let Backend::Disk { db } = self.backend() {
                if db.is_read_only() {
                    return Ok(());
                }
                // #450 F2: open the WAL before this boot-form
                // `recover_all` so its coverage gate reuses the
                // `Wal::open` scan tip instead of re-verifying
                // the segment in the standalone predicate. (The
                // common `<root>/wal` case already attached the
                // boot open's `Arc<Wal>` at engine open; this
                // covers custom wal dirs and lazily-attached
                // states. The mem path below keeps its open.)
                if state.wal().is_none() {
                    let wal = crate::repl::Wal::open(state.wal_dir(), state.config().wal_config())?;
                    state.attach_wal(wal);
                }
                if let Some(w) = state.wal() {
                    db.set_boot_wal_tip(w.last_seq());
                }
                let _ = db.recover_all()?;
            }
        } else if state.config().wal_dir.is_none() {
            // In-memory without an explicit WAL dir: log-less replication
            // state only (apply-driven tests use the follower path).
            return Ok(());
        }
        if !is_disk {
            // A mem engine has no table files to discover on open: ALL
            // state (including CREATE TABLE) lives in the WAL. A disk
            // engine resumes from its persisted applied watermark after
            // discovering its tables; a mem engine must rebuild from
            // seq 1 or every table is missing after a restart.
            state.force_set_applied_persisted(0)?;
            // #591: this WAL is the mem engine's only store, so
            // retention must never purge it (a purged early segment
            // is silent table loss on the next restart). The pin is
            // consulted by the manual retention sweep and cap.
            state.note_mem_replay_from_first();
            state.set_replay_scope(0, 0, 0, Default::default());
        }
        if state.wal().is_none() {
            let wal = crate::repl::Wal::open(state.wal_dir(), state.config().wal_config())?;
            state.attach_wal(wal);
        }
        // #472/#478: a previous boot skipped a record for a damaged
        // partition and left the durable fence marker. Restore it
        // before replay: if any earlier session managed to persist
        // the applied/synced watermarks at/past the fenced seq
        // (e.g. a checkpoint that certified while the tx machinery
        // had overwritten the in-memory blocked watermark), rewind
        // the durable floors below it first — the skipped record
        // must replay on this boot (after a restore it lands for
        // real; while still damaged the loop below skips it again
        // and re-fences). Manual mode only: Raft boot recovery owns
        // its watermark rewinds.
        let mut marker_floor = 0u64;
        if is_disk && !state.is_raft_mode() {
            if let Some(floor) = self.read_damaged_skip_marker() {
                marker_floor = floor;
                self.damaged_skip_floor
                    .store(floor, std::sync::atomic::Ordering::SeqCst);
                if state.persisted_synced_seq() >= floor || state.persisted_applied_seq() >= floor {
                    state.rewind_applied_for_recovery(floor - 1)?;
                }
                state.set_damaged_skip_floor(floor);
            }
        }
        self.load_replay_scope()?;
        // #205: a kill mid-ALTER/RENAME publish leaves partitions at
        // mixed schema versions (or flipped generations under old
        // `.schema` files) while discovery already derived the new
        // catalog from the first published partition. Roll the
        // pending WAL schema record forward BEFORE replay (manual
        // WAL below, Raft SM catch-up after the early return), or
        // the replay's pre-ALTER records brick on the lagging
        // partitions before reaching the ALTER record.
        crate::schema_alter::heal_interrupted_alter_from_wal(self)?;
        if state.is_raft_mode() {
            // Raft mode: never replay the WAL wholesale at startup —
            // an uncommitted tail must not be applied. Openraft's
            // state machine recovers `applied_state` and re-applies
            // committed entries above it (positional apply makes any
            // overlap with already-applied column data idempotent).
            return Ok(());
        }
        // #405 step 405-3: no restored-backup floor repair here.
        // A restore writes the live BASE header itself (exact base
        // LogId from the backup manifest; PITR from the last
        // replayed frame), so `Wal::open` above already rests an
        // empty restored WAL at `applied + 1` — the shape this
        // deleted repair used to manufacture at startup.
        // #472: when recovery skipped a partition as damaged (or a
        // fence marker from an earlier boot exists), startup replay
        // must not fail the whole open on a record targeting that
        // partition (the #468 damaged verdict makes the physical
        // count/apply refuse, which used to brick `Engine::open`
        // whenever the WAL still held an Append for the partition
        // above the synced floor — a ~1-in-30 flake in
        // `partial_read_468`). The damaged-tolerant replay below
        // skips those records for this boot only — loudly, without
        // ever advancing the durable watermarks, certification or
        // WAL retention past them (#478) — and applies everything
        // else in order; the damaged partition itself keeps refusing
        // every read/write through the registry, and healthy
        // partitions are unaffected. With neither damage nor a
        // fence marker the unchanged `replay_wal` runs.
        let damaged_open = marker_floor > 0
            || matches!(self.backend(), Backend::Disk { db } if db.damaged_nonempty());
        if damaged_open {
            self.replay_wal_skipping_damaged(&state)?;
        } else {
            self.replay_wal()?;
        }
        // Replay of an uncommitted matview build's staging-table
        // `CreateTable`/`Append` records recreates the staging
        // table + directory *after* `discover_disk_tables` swept
        // crash orphans; clean them again now that the log has been
        // replayed (records named by a committed publish record are
        // kept).
        self.cleanup_orphan_matview_staging_dirs();
        let _ = state.apply_retention();
        Ok(())
    }

    /// Path of the durable #472 skip fence (`<seq>\n`): the first
    /// WAL seq startup replay skipped for a damaged partition. The
    /// durable applied/synced watermarks must never reach it while
    /// it exists, so the skipped record stays replayable after the
    /// partition is restored/healed (#478).
    fn damaged_skip_marker_path(&self) -> Option<std::path::PathBuf> {
        self.root().map(|r| r.join(".damaged-skip-fence"))
    }

    fn read_damaged_skip_marker(&self) -> Option<u64> {
        let path = self.damaged_skip_marker_path()?;
        let text = std::fs::read_to_string(path).ok()?;
        text.trim().parse::<u64>().ok().filter(|s| *s > 0)
    }

    fn write_damaged_skip_marker(&self, seq: u64) -> Result<()> {
        let Some(path) = self.damaged_skip_marker_path() else {
            return Ok(());
        };
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{seq}\n"))?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    fn clear_damaged_skip_marker(&self) {
        if let Some(path) = self.damaged_skip_marker_path() {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Drop the #472 fence (partition healed / snapshot installed):
    /// clear the state fence (the watermark/purge choke points stop
    /// capping) and remove the durable marker. No per-statement
    /// re-assert exists anymore: the fence lives in `ReplState`
    /// itself, consulted only where watermarks are persisted,
    /// synced or purged — never on the statement/apply hot paths.
    pub(super) fn clear_damaged_skip_fence(&self) {
        self.damaged_skip_floor
            .store(0, std::sync::atomic::Ordering::SeqCst);
        if let Some(state) = self.replication() {
            state.set_damaged_skip_floor(0);
        }
        self.clear_damaged_skip_marker();
    }

    /// Startup WAL replay for a tree with a recovery-skipped damaged
    /// partition (#472; leader decision: the database opens, the
    /// damaged partition refuses every read/write, healthy tables
    /// work — and the durable watermarks never advance past a
    /// skipped record, #478). Mirrors `replay_wal`'s loop (open-tx
    /// cut, seal floor, snapshot fence, end-of-replay abort) with
    /// these differences:
    ///
    /// * A record whose apply refuses because its target partition
    ///   is registered damaged is skipped for *this boot only*: it
    ///   is logged loudly, the first such seq is fenced durably
    ///   (blocked watermark + `.damaged-skip-fence` marker), and
    ///   replay continues with later records in memory. The durable
    ///   applied/synced watermarks, manifest certification and WAL
    ///   retention all stay below the fenced seq, so after the
    ///   partition is restored/healed the next boot replays the
    ///   skipped record for real (healthy records in between are
    ///   positional/idempotent on re-apply). A `Batch` record
    ///   failing that way is retried entry by entry so healthy
    ///   entries in the same batch still land.
    /// * A record that landed but whose synchronous checkpoint
    ///   refused on the damaged partition (#388) counts as applied
    ///   (its publish already happened) — only the checkpoint is
    ///   deferred, never the record.
    /// * While any record was skipped, the end-of-replay checkpoint
    ///   does not run at all (it could certify/sync past the fence).
    ///
    /// Every other error propagates exactly as in `replay_wal`.
    /// Startup-only: live-stream apply keeps its loud refusal (a
    /// live record for a damaged partition must not be dropped
    /// silently — the node fences/heals by snapshot instead).
    fn replay_wal_skipping_damaged(
        &self,
        state: &std::sync::Arc<crate::repl::ReplState>,
    ) -> Result<usize> {
        use crate::repl::record::{LogRecord, RecordKind};

        // Two distinct damaged-partition refusals, told apart by
        // message (both gated on the registry being nonempty):
        // * target refusal — the #468 damaged verdict: apply never
        //   touched the partition, the record did not land, and it
        //   must stay replayable after a restore (fence it, #478).
        // * checkpoint refusal — the #388 re-certify refusal: the
        //   record itself landed and published, only the trailing
        //   synchronous checkpoint refused on the damaged partition;
        //   the record counts as applied, never as skipped.
        // Live paths keep both refusals.
        let damaged_nonempty =
            matches!(self.backend(), Backend::Disk { db } if db.damaged_nonempty());
        fn damaged_target_refusal(err: &Error, damaged_nonempty: bool) -> bool {
            damaged_nonempty
                && matches!(err, Error::CorruptColumnFile(msg)
                    if msg.contains("is damaged (skipped by recovery)"))
        }
        fn checkpoint_refusal(err: &Error, damaged_nonempty: bool) -> bool {
            damaged_nonempty
                && matches!(err, Error::CorruptColumnFile(msg)
                    if msg.contains("refusing to re-certify"))
        }

        let wal = match state.wal() {
            Some(w) => w,
            None => return Ok(0),
        };
        let _lock = self.repl_write_lock().lock();
        // No manifest certification during replay (same rule as
        // `replay_wal`): the guard clears before the checkpoint.
        let _replay_guard = state.begin_replay();
        crate::manifest_recovery::clear_manifest_lsn_cache();
        self.recover_open_txs_from_wal()?;
        if state.needs_snapshot() {
            return Ok(0);
        }
        let mut applied = state.applied_seq();
        // #613 follow-up (mirror `replay_wal`): persisted boot
        // high-water mark, restored at the end of a clean replay
        // so the rewind below cannot move the watermark backwards
        // past persisted evidence when the retained WAL ends
        // below it (snapshot-base shape).
        let boot_applied = applied;
        let seal_floor = state.seal_replay_floor();
        if seal_floor < applied {
            applied = seal_floor;
        }
        // #613: mirror `replay_wal` — start at the data/applied
        // replay floors too (load_replay_scope clamps the applied
        // floor to the synced data floor when persisted applied
        // ran ahead of it) and rewind the in-memory watermark to
        // the loop start so window records land positionally
        // instead of reading as already-applied in the guards.
        let data_floor = state.replay_floor();
        if data_floor < applied {
            applied = data_floor;
        }
        let applied_floor = state.applied_replay_floor();
        if applied_floor < applied {
            applied = applied_floor;
        }
        state.rewind_applied_in_memory(applied);
        let first = wal.first_seq();
        if first > applied + 1 {
            applied = first - 1;
            state.set_applied(applied)?;
        }
        let mut count = 0usize;
        let mut skipped = 0usize;
        // First seq skipped for a damaged partition this boot: the
        // durable fence. Healthy records after it still apply in
        // memory (positional/idempotent on the next boot's replay),
        // but durable applied/synced, certification and retention
        // stay below it until the partition is restored/healed.
        let mut first_skip: Option<u64> = None;
        loop {
            let next = applied + 1;
            let last = wal.last_seq();
            if next > last {
                break;
            }
            let record = match wal.read_at(next)? {
                Some(r) => r,
                None => {
                    return Err(Error::LogGap(format!(
                        "WAL replay missing seq {next} (first={}, last={last})",
                        wal.first_seq(),
                    )));
                }
            };
            match self.apply_log_record_locked_from_wal(&record) {
                Ok(()) => {}
                Err(e) if checkpoint_refusal(&e, damaged_nonempty) => {
                    // Landed + published; only the trailing
                    // checkpoint refused on the damaged partition.
                    crate::log_line!(
                        "[repl] startup replay: record seq {} applied; its checkpoint refused \
                         on the damaged partition (#388): {e}",
                        record.seq
                    );
                }
                Err(e) if damaged_target_refusal(&e, damaged_nonempty) => {
                    // Fence durably BEFORE any retry/persist below:
                    // the blocked watermark caps every later persist
                    // this boot, and the marker makes the next boot
                    // rewind/replay from below this seq (#478).
                    if first_skip.is_none() {
                        first_skip = Some(record.seq);
                        self.damaged_skip_floor
                            .store(record.seq, std::sync::atomic::Ordering::SeqCst);
                        state.set_damaged_skip_floor(record.seq);
                        self.write_damaged_skip_marker(record.seq)?;
                    }
                    // A batch may mix healthy and damaged targets:
                    // retry entry by entry so the healthy entries
                    // still land (positional idempotence makes the
                    // re-apply of the pre-failure prefix safe).
                    let mut batch_entries: Vec<RecordKind> = Vec::new();
                    if let RecordKind::Batch { entries } = &record.kind {
                        if entries.len() > 1 {
                            batch_entries = entries.clone();
                        }
                    }
                    if !batch_entries.is_empty() {
                        for entry in batch_entries {
                            let sub = LogRecord {
                                seq: record.seq,
                                term: record.term,
                                leader: record.leader,
                                kind: entry,
                            };
                            match self.apply_log_record_locked_from_wal(&sub) {
                                Ok(()) => {}
                                Err(e2) if checkpoint_refusal(&e2, damaged_nonempty) => {
                                    crate::log_line!(
                                        "[repl] startup replay: Batch entry at seq {} applied; \
                                         its checkpoint refused on the damaged partition (#388): {e2}",
                                        record.seq
                                    );
                                }
                                Err(e2) if damaged_target_refusal(&e2, damaged_nonempty) => {
                                    skipped += 1;
                                    crate::log_line!(
                                        "[repl] startup replay: skipping Batch entry at seq {} \
                                         targeting a damaged partition (#472): {e2}",
                                        record.seq
                                    );
                                }
                                Err(e2) => return Err(e2),
                            }
                        }
                    } else {
                        skipped += 1;
                        crate::log_line!(
                            "[repl] startup replay: skipping record seq {} targeting a damaged \
                             partition (#472, durable watermarks fenced below it): {e}",
                            record.seq
                        );
                    }
                    // Deliberately no `set_applied(record.seq)` and
                    // no persist here: the durable applied/synced
                    // watermarks stay below the fence so this record
                    // replays after the partition is restored (#478).
                }
                Err(e) => return Err(e),
            }
            applied = record.seq;
            count += 1;
            if count > 10_000_000 {
                break;
            }
        }
        // Re-assert before the abort too: any persist from here on
        // must stay capped below the fence (the state fence is not
        // driven by tx settlement, so this is belt-and-suspenders).
        if let Some(fence) = first_skip {
            state.set_damaged_skip_floor(fence);
        }
        if state.is_write_allowed() {
            self.abort_open_txs()?;
        }
        drop(_replay_guard);
        if let Some(fence) = first_skip {
            // Skipped records remain: NO end-of-replay checkpoint
            // (it could certify/sync past the fence) and no durable
            // watermark advance. Re-assert the fence last (tx
            // settlement during the loop may have overwritten the
            // blocked watermark; the marker is the durable record
            // and the next boot rewinds/re-fences from it).
            self.damaged_skip_floor
                .store(fence, std::sync::atomic::Ordering::SeqCst);
            state.set_damaged_skip_floor(fence);
            crate::log_line!(
                "[repl] startup replay (#472): skipped {skipped} record(s) targeting damaged \
                 partition(s); durable watermarks fenced below seq {fence} until the partition \
                 is restored or healed (skipped records stay in the WAL and replay then)"
            );
            return Ok(count);
        }
        // Clean path only (the fence return above keeps durable
        // watermarks below the first skipped seq): restore the
        // persisted boot high-water mark over the rewound
        // in-memory value when the retained WAL ends below it.
        let target = applied.max(boot_applied);
        if target > state.applied_seq() {
            state.set_applied(target)?;
        }
        // A clean replay (no skip this boot — e.g. the partition was
        // restored since the fence was written): release the fence
        // BEFORE the checkpoint so certification may cover the
        // previously skipped seq, now applied for real.
        self.clear_damaged_skip_fence();
        if count > 0 {
            // The end-of-replay checkpoint certifies every dirty
            // partition; a still-damaged one can never certify
            // (#388) and must not fail the open it just survived.
            // Its old manifest/sidecar stay untouched, so recovery
            // keeps reporting the damage on every open.
            match self.checkpoint_applied() {
                Ok(()) => {}
                Err(e)
                    if checkpoint_refusal(&e, damaged_nonempty)
                        || damaged_target_refusal(&e, damaged_nonempty) =>
                {
                    crate::log_line!(
                        "[repl] startup replay (#472): end-of-replay checkpoint refused on the \
                         damaged partition; continuing without certifying it: {e}"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        Ok(count)
    }
}
