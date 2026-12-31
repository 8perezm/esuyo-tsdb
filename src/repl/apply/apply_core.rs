use super::*;

impl crate::Engine {
    /// O(1) staleness check against durable on-disk state. A re-applied
    /// record belongs to a wiped generation iff any name it touches was
    /// reset by a *later* schema change this node has already applied.
    /// No WAL scanning: a fresh replica applying records in order can
    /// never see a later epoch, so it never skips a record.
    fn record_is_stale(&self, kind: &RecordKind, seq: u64) -> bool {
        let Some(state) = self.replication() else {
            return false;
        };
        let mut names = Vec::new();
        record_table_names(kind, &mut names);
        names
            .into_iter()
            .any(|name| state.name_epoch(name).is_some_and(|(s, _)| s > seq))
    }

    /// Commit the generations established by a schema record after its
    /// data change was applied: fsync first, then persist the epoch map
    /// atomically with `synced_seq` so a crash never leaves a durable
    /// marker without its data (a stale/lost marker only costs a
    /// harmless idempotent re-apply on the next restart).
    fn commit_schema_epochs(
        &self,
        state: &crate::repl::ReplState,
        kind: &RecordKind,
        seq: u64,
    ) -> Result<()> {
        let mut updates = Vec::new();
        schema_epoch_updates(kind, &mut updates);
        if updates.is_empty() {
            return Ok(());
        }
        if let Some(root) = self.root() {
            sync_filesystem(root)?;
        }
        if epoch_marker_fault_armed() {
            // Simulate a kill -9 in the window between the data fsync and
            // the marker landing: leave the durable epoch/applied state
            // behind (the next restart replays this schema change again).
            // Stay armed so the DROP/DELETE checkpoint cannot smuggle the
            // marker in; the test disarms it when it drops the engine.
            return Ok(());
        }
        for (name, id) in updates {
            state.set_name_epoch(name, seq, id);
        }
        state.persist_state()
    }

    /// Record the generation established by DDL that was applied directly
    /// (standalone path: no WAL record goes through `apply_log_record`).
    /// Without this, a node that later attaches a WAL and replays would
    /// have no durable epoch for the generation it already has on disk.
    /// Uses the current WAL tip as its seq (0 when there is no WAL), with
    /// `set_name_epoch`'s max semantics so it never moves a marker back.
    pub(crate) fn record_direct_schema_epochs(&self, kind: &RecordKind) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        let mut updates = Vec::new();
        schema_epoch_updates(kind, &mut updates);
        if updates.is_empty() {
            return Ok(());
        }
        let seq = state.wal().map_or(0, |w| w.last_seq());
        if let Some(root) = self.root() {
            sync_filesystem(root)?;
        }
        for (name, id) in updates {
            state.set_name_epoch(name, seq, id);
        }
        state.persist_state()
    }
}

impl crate::Engine {
    /// Partitions a record could VACUUM (seal away tombstoned rows).
    /// Replaying appends that precede such a seal into the already-
    /// vacuumed tree is not positional any more — the rows are gone —
    /// so the seal's apply must checkpoint `applied_seq` past those
    /// appends (see `apply_log_record_inner`). Unsealed, tombstoned,
    /// clustered disk partitions are the only ones a seal can shrink.
    fn vacuum_watch(&self, kind: &RecordKind) -> Vec<(Arc<TableHandle>, Date)> {
        let mut out: Vec<(Arc<TableHandle>, Date)> = Vec::new();
        let mut watch = |table: &str, date: Date| {
            if let Ok(handle) = self.lookup_table(table) {
                if auto_seal_vacuum_risk(&handle, date) {
                    out.push((handle, date));
                }
            }
        };
        // Only logged seal records need this: pipelined appends
        // apply in WAL order and never seal by themselves (logged
        // sealing), and every seal-logging path drains the pipeline
        // (barrier) before logging, so no reservation spans a
        // vacuum. Probing on every append would stat column files
        // on the hot path.
        match kind {
            RecordKind::SealPartition { table, date, .. }
            | RecordKind::ClosePartition { table, date } => watch(table, *date),
            _ => {}
        }
        out
    }

    /// Apply one WAL record (acquires the engine repl write lock and the
    /// snapshot gate), then advance `applied_seq`.
    pub fn apply_log_record(&self, record: &LogRecord) -> Result<()> {
        let _lock = self.repl_write_lock().lock();
        self.apply_log_record_locked(record)
    }

    pub(crate) fn apply_log_record_locked(&self, record: &LogRecord) -> Result<()> {
        self.apply_log_record_inner(record, false)
    }

    /// Replay variant of [`Self::apply_log_record_locked`] for records
    /// read out of this node's own WAL slot by `replay_wal`: the
    /// ghost-record identity check (re-read the slot and compare
    /// payloads) is vacuous for them by construction, and skipping
    /// it avoids two payload encodes plus a per-record WAL re-read
    /// on the startup path.
    pub(crate) fn apply_log_record_locked_from_wal(&self, record: &LogRecord) -> Result<()> {
        self.apply_log_record_inner_impl(record, false, true)
    }

    /// Apply with an explicit leader-write flag: leader writes advance
    /// `last_write_seq` together with `applied_seq` in the same
    /// in-memory update (one state update per record, no per-record
    /// state-file fsync — see `ReplState::set_applied`).
    pub(crate) fn apply_log_record_inner(
        &self,
        record: &LogRecord,
        leader_write: bool,
    ) -> Result<()> {
        self.apply_log_record_inner_impl(record, leader_write, false)
    }

    fn apply_log_record_inner_impl(
        &self,
        record: &LogRecord,
        leader_write: bool,
        from_wal_slot: bool,
    ) -> Result<()> {
        let state = self.replication();
        // Replay verify cache: a non-append-only record can rewrite
        // live partition files (seal/vacuum/delete/commit merges,
        // schema changes), so drop every cached snapshot before it
        // applies. Append-only records invalidate per-partition at
        // their landing points in `apply_append`.
        if from_wal_slot && replay_verify_enabled() && !replay_append_only(&record.kind) {
            replay_verify_clear_all();
        }
        // Write ban (failed COPY commit rollback): refuse further
        // log writes until restart rather than diverge physical
        // state further. Bookkeeping-only records still apply.
        if self.writes_banned()
            && !matches!(
                &record.kind,
                RecordKind::Noop
                    | RecordKind::TermStart { .. }
                    | RecordKind::TxAbort { .. }
                    | RecordKind::DeleteAbort { .. }
            )
        {
            return Err(self.write_ban_error());
        }
        // Snapshot gate: `create_snapshot` holds it WRITE through
        // both capture and copy phases, so non-append applies queue
        // behind a snapshot copy instead of unlinking/renaming live
        // files mid-copy (DROP TABLE deletes partition dirs before
        // unregistering; RENAME renames dirs before the catalog
        // swap). Append-class records are exempt: they only extend
        // live column files past the snapshot's captured limits
        // (Append), land in invisible staging (TxChunk seg files,
        // mem in-place staging), or stage tombstones in memory
        // (DeleteBegin/Chunk/Abort) — the copy reads at most the
        // captured prefix/bytes, and phase-1 capture consistency
        // never relied on this gate for them (the barrier + repl
        // write lock, taken by every apply path, already exclude
        // all applies during capture). INSERTs therefore keep
        // flowing while a snapshot copy runs; only destructive
        // applies wait for it.
        let _gate = state.as_ref().and_then(|s| {
            fn append_only(kind: &RecordKind) -> bool {
                match kind {
                    RecordKind::Append { .. }
                    | RecordKind::TxChunk { .. }
                    | RecordKind::SeqAlloc { .. }
                    | RecordKind::DeleteBegin { .. }
                    | RecordKind::DeleteChunk { .. }
                    | RecordKind::DeleteAbort { .. }
                    | RecordKind::Noop => true,
                    RecordKind::Batch { entries } => entries.iter().all(append_only),
                    _ => false,
                }
            }
            if append_only(&record.kind) {
                None
            } else {
                Some(s.snapshot_gate_read())
            }
        });
        // Watch partitions this record might vacuum: a filtering seal
        // removes rows, so replay of earlier appends into the sealed
        // tree would false-diverge. Checkpoint after apply if one did.
        let vacuum_watch = self.vacuum_watch(&record.kind);
        // #483/#484 round 4: no apply-time publish barrier — the
        // publish worker certifies itself just before its flip
        // (`bg_seal::certify_before_publish`), so apply never holds
        // `seal_publish_guard` across a checkpoint for a bg publish.
        // Background-seal determinism barrier. A `SealPartition`
        // record at an earlier log position only SCHEDULED a build on
        // this node; the publish (generation flip, and tombstone
        // vacuum when live) lands asynchronously. `start_row`s in the
        // log are canonical WAL coordinates: the physical count a
        // record addresses is the count AFTER every prior seal at its
        // log position (the synchronous-seal semantics). Two cases:
        //
        // * INSERT-path records wait only for a pending VACUUMING seal
        //   of the exact `(table, date)` partitions they touch. A
        //   non-vacuum seal leaves the physical count unchanged (it
        //   only permutes the body), so an Append may land before the
        //   publish (merged as tail) or after it (appended as tail)
        //   with identical bytes — and a rollover burst into the new
        //   day never waits on the old day's build at all. A vacuuming
        //   seal shrinks the count, so same-partition appends must
        //   apply after it publishes — exactly what the leader's
        //   reservation side waits for too (see `exec.rs`
        //   `wait_pending_vacuum` at the reserve sites), so no publish
        //   ever falls between a reservation and its apply.
        // * Records that name the partitions they fence against
        //   (DELETE/UPDATE/Tx commits, seal/vacuum/compress/close —
        //   #404 F3, `collect_apply_barrier_targets`) wait only for
        //   in-flight jobs on those partitions: a publish for an
        //   unrelated partition cannot move their positions/layouts.
        //   Chunked-delete staging records (`DeleteBegin`/`Chunk`/
        //   `Abort`) wait for nothing. Everything else (schema
        //   changes, DDL, …) still waits for all in-flight layout
        //   jobs to settle root-wide.
        //
        // Both waits settle fully (no timeout escape): proceeding on
        // a timeout would apply positions against the wrong layout.
        // The else branch takes the one-shot snapshot form (#366,
        // the replicated form of #348): apply is serial and, on a
        // follower, seal/vacuum jobs are scheduled only by applying
        // earlier log records, so the in-flight set at wait time is
        // exactly the jobs earlier log positions created — waiting
        // for that set in full preserves the log-order barrier
        // deterministically on every node. Jobs scheduled later
        // belong to later log positions and settle before those
        // records apply; they cannot publish "between" this record
        // and its successor on one node only. (`wait_all_settled`'s
        // re-gather loop could instead be extended indefinitely by a
        // continuous stream of later seal publications, freezing the
        // apply thread behind a stream that, by log order, has not
        // been reached yet.)
        // Append apply never seals by itself on a replicated node:
        // sealing happens only by applying logged SealPartition /
        // ClosePartition records, and every seal-logging path drains
        // the pipeline (barrier) before logging (see `vacuum_watch`).
        if let Some(root) = self.root() {
            let mut targets: Vec<(String, Date)> = Vec::new();
            if collect_insert_targets(&record.kind, &mut targets) {
                crate::bg_seal::wait_pending_vacuum(root, &targets);
                crate::bg_vacuum::wait_pending_vacuum(root, &targets);
                // #447: same-partition appends also wait a pending
                // compress publish (its revalidation discards builds
                // whose rows moved, and the record's codec fence
                // names the pre-append source). Other partitions'
                // appends never wait here.
                crate::bg_compress::wait_pending_compress(root, &targets);
            } else if collect_apply_barrier_targets(&record.kind, &mut targets) {
                // Targeted settle (#404 F3; the TxDmlCommit arm keeps
                // the txdml3 deadlock fix): a manual-mode leader
                // applies inline on the commit thread, which must not
                // hold the table commit guard across this apply (a bg
                // publish needs it) — the commit paths settle these
                // partitions before taking commit guards and drop
                // them before logging, so this wait on the apply
                // thread can always complete. Followers/Raft apply on
                // other threads and never held the guard. An empty
                // target list (chunked-delete staging records) waits
                // for nothing.
                targets.sort();
                targets.dedup();
                crate::bg_seal::wait_partitions_settled(root, &targets);
                crate::bg_vacuum::wait_partitions_settled(root, &targets);
                crate::bg_compress::wait_partitions_settled(root, &targets);
            } else {
                crate::bg_seal::wait_inflight_settled(root);
                crate::bg_vacuum::wait_inflight_settled(root);
                crate::bg_compress::wait_inflight_settled(root);
            }
            // #404 F4: every job this record had to wait for has
            // settled; one that failed leaves its publish missing, so
            // the record must not apply over it. A leader's own write
            // was checked before it was logged.
            if !leader_write {
                crate::bg_latch::refuse_record(root, &record.kind, record.seq)?;
            }
        }
        // #483/#484 root ordering: certification must be durable
        // BEFORE any publish that bakes pre-publish DELETE/UPDATE
        // records can become durable. Round 4: background publishes
        // certify in their worker just before the flip (see
        // `bg_seal::certify_before_publish`) — apply holds no guard
        // and runs no barrier checkpoint for them. A synchronous
        // close instead certifies BEFORE the apply (the inline seal
        // flips inside the apply and takes the guard itself).
        // EVERY synchronous close pre-certifies, not only
        // barrier-predicate ones — a sealed-clean partition's close
        // rewrites nothing, but its inline marker/dir syncs would
        // still surface a certification-class fsync failure as an
        // apply error.
        // #483/#484 round 4 sync-close failure: latch each
        // ClosePartition entry (Worker::Seal) and SKIP the entry
        // (see the ClosePartition arm: `bg_latch::holds_seq`) —
        // no wait under the repl write lock, no apply error. The
        // record stays applied; the close lands on restart replay
        // (the latch is forgotten at reopen). The divergence
        // window until restart is the accepted #404 latch semantics.
        let sync_publish = record_has_sync_publish(&record.kind);
        if sync_publish {
            if let Err(e) = self.checkpoint_applied() {
                match e {
                    Error::Io(io) => {
                        if let Some(root) = self.root() {
                            fn collect_closes(kind: &RecordKind, out: &mut Vec<(String, Date)>) {
                                match kind {
                                    RecordKind::ClosePartition { table, date } => {
                                        out.push((table.clone(), *date))
                                    }
                                    RecordKind::Batch { entries } => {
                                        for entry in entries {
                                            collect_closes(entry, out);
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            let mut closes: Vec<(String, Date)> = Vec::new();
                            collect_closes(&record.kind, &mut closes);
                            let err = (
                                io.kind(),
                                format!(
                                    "barrier certification failed before synchronous close \
                                     (record seq {}): {io}",
                                    record.seq
                                ),
                            );
                            for (table, date) in &closes {
                                let part_root = self
                                    .lookup_table(table)
                                    .ok()
                                    .and_then(|h| h.disk_table_clone())
                                    .and_then(|t| t.partition_path_bg(*date).ok())
                                    .unwrap_or_else(|| root.to_path_buf());
                                crate::bg_latch::latch(
                                    crate::bg_latch::Worker::Seal,
                                    root.to_path_buf(),
                                    &part_root,
                                    *date,
                                    record.seq,
                                    &err,
                                );
                            }
                            if closes.is_empty() {
                                return Err(Error::Io(io));
                            }
                        } else {
                            return Err(Error::Io(io));
                        }
                    }
                    other => return Err(other),
                }
            }
        }
        // One statement, one log record: entries apply in order
        // under the caller's write lock, collecting publish targets
        // WITHOUT publishing (§3.6): physical rows land per entry,
        // but the visible watermarks advance only after the whole
        // record applied, so a concurrent reader (which does not
        // take the repl write lock) sees either the pre-statement
        // row counts or the whole statement — never a prefix. On
        // apply failure the targets are dropped with the error:
        // physical partials stay invisible and a replay/rollback
        // reconciles them positionally.
        let mut publishes: Vec<PublishTarget> = Vec::new();
        let floor = state.as_ref().map_or(0, |s| s.replay_floor());
        // Positional/tx records at/below the persisted-applied
        // startup floor also enter per-entry filtering (their
        // `is_on_disk` floor), even when certification lag leaves
        // them above the data floor.
        let applied_floor = state.as_ref().map_or(0, |s| s.applied_replay_floor());
        // A re-apply of a record whose table name was reset by a later
        // schema change on this node belongs to a wiped generation. The
        // durable epoch map answers this in O(1), with no WAL scanning:
        // a fresh replica applying in order never sees a later epoch,
        // so it never skips a record. Skip the whole record — applying
        // only part of a wiped generation produces positional gaps.
        let stale_replay = state
            .as_ref()
            .is_some_and(|s| record.seq <= s.applied_seq())
            && self.record_is_stale(&record.kind, record.seq);
        // Ghost record from a truncated tail: `seq` is already
        // applied, yet the WAL slot at `seq` now holds a DIFFERENT
        // record (a promote truncated the unapplied tail this
        // record came from and reused the seq for TermStart, or a
        // snapshot reset rewrote the prefix). Applying it would
        // land rows/effects no log record contains — visible
        // divergence that a restart then silently replays
        // differently. The manual follower now holds the repl
        // lock across append_at+apply so promote cannot interleave
        // there; this identity guard is the defence in depth for
        // every other caller/order (Raft apply, replay helpers).
        // Genuine replays read the record from the very WAL slot
        // compared here, so they always match and apply normally;
        // an unavailable WAL slot (compacted/reset) proves nothing
        // and never skips.
        let ghost_record = !from_wal_slot
            && record.seq > floor
            && state.as_ref().is_some_and(|s| {
                record.seq <= s.applied_seq()
                    && s.wal().is_some_and(|wal| {
                        wal.read_at(record.seq).ok().flatten().is_some_and(|local| {
                            // Both-unencodable proves nothing
                            // (identical kinds encode-fail alike);
                            // exactly-one-encodable means the
                            // shapes differ.
                            let payload_differs = match (
                                crate::repl::record::encode_payload(&local.kind),
                                crate::repl::record::encode_payload(&record.kind),
                            ) {
                                (Ok(a), Ok(b)) => a != b,
                                (Err(_), Err(_)) => false,
                                _ => true,
                            };
                            local.term != record.term || payload_differs
                        })
                    })
            });
        if !stale_replay && !ghost_record {
            match &record.kind {
                // Re-applying history that is already on disk: only
                // what rebuilds a still-open transaction runs.
                kind if record.seq <= floor.max(applied_floor) => {
                    let entries = match kind {
                        RecordKind::Batch { entries } => entries.as_slice(),
                        other => std::slice::from_ref(other),
                    };
                    for entry in entries {
                        if state
                            .as_ref()
                            .is_some_and(|s| !s.is_on_disk(record.seq, entry))
                        {
                            publishes.extend(self.apply_kind_locked(
                                entry,
                                record.term,
                                record.seq,
                            )?);
                        }
                    }
                }
                RecordKind::Batch { entries } => {
                    self.apply_batch_entries_locked(
                        entries,
                        record.term,
                        record.seq,
                        &mut publishes,
                    )?;
                }
                kind => publishes.extend(self.apply_kind_locked(kind, record.term, record.seq)?),
            }
        }
        let mut delete_markers: Vec<u64> = Vec::new();
        if !stale_replay && !ghost_record {
            collect_delete_marker_txids(&record.kind, &mut delete_markers);
        }
        // Group by handle (a statement targets one table in
        // practice) and publish each group under one write hold.
        let mut groups: Vec<PublishGroup> = Vec::new();
        for (handle, date, rows) in publishes {
            match groups.iter_mut().find(|(h, _)| Arc::ptr_eq(h, &handle)) {
                Some((_, targets)) => targets.push((date, rows)),
                None => groups.push((handle, vec![(date, rows)])),
            }
        }
        for (handle, targets) in &groups {
            handle.publish_visible_batch_at(targets, record.seq);
        }
        // PRIMARY KEY index maintenance for row-removing / row-
        // rewriting commits: after this record's deferred publish,
        // the live-key index is rebuilt from the now-visible rows
        // (DELETE commits, chunked delete markers, COPY/TX commits,
        // and UPDATE commits that patch a key column — impossible
        // via SQL, rebuilt defensively). Appends maintain the index
        // incrementally in `apply_append`; plain UPDATEs never touch
        // key columns. Rebuild scans via the SELECT executor, so it
        // must run post-publish to see this record's effects.
        if !stale_replay && !ghost_record {
            fn pk_rebuild_tables(
                kind: &RecordKind,
                out: &mut Vec<String>,
                updates: &mut Vec<(String, Vec<String>)>,
            ) {
                match kind {
                    RecordKind::DeleteCommit { table, .. }
                    | RecordKind::DeleteCommitMarker { table, .. }
                    | RecordKind::TxCommit { table, .. } => out.push(table.clone()),
                    RecordKind::TxDmlCommit(commit) => {
                        for t in &commit.tables {
                            if !t.deletes.is_empty() {
                                out.push(t.table.clone());
                            }
                            if !t.updates.is_empty() {
                                updates.push((
                                    t.table.clone(),
                                    t.updates
                                        .iter()
                                        .flat_map(|u| {
                                            u.patches.iter().map(|patch| patch.column.clone())
                                        })
                                        .collect(),
                                ));
                            }
                        }
                    }
                    RecordKind::UpdateCommit {
                        table, partitions, ..
                    } => updates.push((
                        table.clone(),
                        partitions
                            .iter()
                            .flat_map(|p| p.patches.iter().map(|patch| patch.column.clone()))
                            .collect(),
                    )),

                    RecordKind::Batch { entries } => {
                        for e in entries {
                            pk_rebuild_tables(e, out, updates);
                        }
                    }
                    _ => {}
                }
            }
            let mut rebuild_names: Vec<String> = Vec::new();
            let mut update_checks: Vec<(String, Vec<String>)> = Vec::new();
            pk_rebuild_tables(&record.kind, &mut rebuild_names, &mut update_checks);
            for (table, patched_cols) in &update_checks {
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_keyed()
                        && patched_cols
                            .iter()
                            .any(|c| handle.primary_key().iter().any(|pk| pk == c))
                    {
                        rebuild_names.push(table.clone());
                    }
                }
            }
            rebuild_names.sort();
            rebuild_names.dedup();
            for name in &rebuild_names {
                if let Ok(handle) = self.lookup_table(name) {
                    crate::sql::keyed::rebuild_pk_index(self, &handle);
                }
            }
        }
        // Subscription cursor horizon for non-data records: a LIVE
        // subscriber starts at the handle's publish_seq, so schema/meta
        // records must advance it to their own seq — otherwise a
        // resubscribe after ALTER/RENAME/CREATE replays the WAL from
        // seq 0 (duplicated rows, then a spurious invalidation when
        // the producer reaches the alter record that is already
        // behind it). Advancing is coherence-safe: every data commit
        // at seq <= record.seq has already been published above.
        {
            fn meta_tables<'a>(kind: &'a RecordKind, out: &mut Vec<&'a str>) {
                match kind {
                    RecordKind::CreateTable { name, .. } => out.push(name),
                    RecordKind::AlterTable { table, .. }
                    | RecordKind::RepairPartitions { table, .. }
                    | RecordKind::SealPartition { table, .. }
                    | RecordKind::VacuumPartition { table, .. }
                    | RecordKind::ClosePartition { table, .. } => out.push(table),
                    RecordKind::RenameTable { new_name, .. } => out.push(new_name),
                    RecordKind::Batch { entries } => {
                        for e in entries {
                            meta_tables(e, out);
                        }
                    }
                    _ => {}
                }
            }
            let mut meta: Vec<&str> = Vec::new();
            meta_tables(&record.kind, &mut meta);
            for name in meta {
                if let Ok(handle) = self.lookup_table(name) {
                    handle.advance_publish_seq(record.seq);
                }
            }
        }
        if let Some(s) = &state {
            s.set_term(record.term).ok();
            if record.seq > s.applied_seq() {
                if leader_write {
                    s.set_applied_and_last_write(record.seq)?;
                } else {
                    s.set_applied(record.seq)?;
                }
                // The record is now shippable by the manual streamer
                // (it gates on `seq <= applied_seq`); wake it, since
                // advancing applied does not append to the WAL.
                if let Some(w) = s.wal() {
                    w.wake_streamers();
                }
            }
        }
        // Make any generation this record established durable before
        // later records can refer to it. Skipped (stale) records are
        // not committed: their generation was already superseded. Max
        // semantics in `set_name_epoch` make a floor-skipped re-apply
        // harmless. Schema changes are rare, so the fsync + state
        // persist here is not on the single-row INSERT path.
        if !stale_replay {
            if let Some(s) = &state {
                self.commit_schema_epochs(s, &record.kind, record.seq)?;
            }
        }
        // #397 Step 2a remainder: positional DELETE/UPDATE commits
        // no longer checkpoint synchronously here. A delete's
        // durability never depended on the checkpoint: the overlay
        // publish is strict (bitmap/patch file fsync + rename +
        // dirsync, then pointer temp fsync + rename + dirsync —
        // `partition.rs` `stage_*/publish_*` + `DeletedPointer::
        // write_atomic`), the WAL record is fsynced under
        // `wal-sync`, and on restart the §5.2 boot cut restores the
        // manifest-recorded pointers before the WAL re-lands any
        // piece above the manifest `lsn` (or Raft re-delivers from
        // the synced/derived floor and re-applies idempotently
        // over the strict-published overlay). The checkpoint did
        // cost O(tree) per delete commit — a whole-tree stat walk
        // plus a prefix-CRC pass over the dirty partition —
        // measured at 273/535/1064 ms for 1.1/2.2/4.3 GB trees
        // (#399 review) and +51%..+73% DELETE latency in the 1b
        // review (#382). Two of its old jobs are preserved by
        // narrower triggers:
        // (1) *Vacuum safety* (the original reason, §18): a seal
        // must not vacuum tombstoned rows away before the delete
        // is certified, or a crash would replay pre-delete appends
        // into the compacted tree. The `vacuumed` trigger below
        // still checkpoints synchronously — but at the SEAL/close
        // record whose apply makes the partition vacuumable,
        // before its background publish can flip the generation —
        // so filtering seals stay covered exactly as before, and
        // the checkpoint moves off the DELETE statement itself.
        // Explicit Vacuum/Compress records and seals carrying live
        // UPDATE overlays are certified by their publish worker just
        // before the flip (round 4), not at apply.
        // (2) *Chunked-delete staging anchors*: released below
        // without the checkpoint (their overlays are already
        // strict-published; `blocked_before` unpins in memory and
        // the persist journaled there carries applied past the
        // marker with synced unchanged — a crash before that
        // persist leaves applied below the marker, so restart
        // replay re-lands it from reconstructed staging; a crash
        // after it leaves the persisted-applied replay floor at
        // the marker, so replay skips its pointer publish instead
        // of re-landing it over any newer pointer — see
        // `ReplState::is_on_disk`).
        let vacuumed = vacuum_watch
            .iter()
            .any(|(handle, date)| !auto_seal_vacuum_risk(handle, *date));
        // #483/#484 round 4: a `VacuumPartition` record no longer
        // checkpoints at apply time for its publish barrier — the
        // vacuum worker certifies just before its flip, capped
        // below its own pending seq, certifying exactly the
        // pre-vacuum appends (the round-1..3 barrier's job, on the
        // publishing thread instead of the apply thread).
        let is_vacuum_record = matches!(&record.kind, RecordKind::VacuumPartition { .. });
        // Table-name removal keeps its synchronous checkpoint: the
        // name may be reused immediately, and earlier records must
        // not replay into the new table (see `checkpoint_applied`).
        // Pure-insert TxDmlCommits never checkpointed here either —
        // the WAL owns their durability and the throttled detached
        // checkpoint bounds the replay tail (#209).
        let need_checkpoint = !is_vacuum_record && (removes_a_table_name(&record.kind) || vacuumed);
        // #483/#484 cap fix: release each applied chunked-DELETE
        // staging anchor BEFORE the barrier checkpoint below.
        // The checkpoint persists `applied_seq = durable(g)`,
        // capped below `blocked_before_seq`; with a chunked-delete
        // marker in this same record (a coalesced batch), running
        // the checkpoint first persisted the floor below the
        // DeleteBegin even when the same record's vacuum baked the
        // delete — replay then re-landed the marker against the
        // baked body and refused boot. Finishing staging first
        // (its overlay pointer is already strict-published) lets
        // the checkpoint certify the marker in the same persist.
        // Release each applied chunked-DELETE staging anchor. When
        // no synchronous checkpoint runs below, the finish +
        // persist here journals the unblocked pair without
        // advancing `synced_seq` — certification of the delete is
        // deferred to the throttled checkpoint, never lost (the
        // deleted partitions keep their saved stamps/dirty state).
        let mut unblocked_markers = false;
        for txid in &delete_markers {
            if self.peek_delete_staging(*txid).is_some() {
                self.finish_delete_staging(*txid);
                unblocked_markers = true;
            }
        }
        if unblocked_markers && !epoch_marker_fault_armed() {
            // Without this persist the next boot re-iterates the
            // settled records and runs an end-of-replay checkpoint,
            // rewriting `.checksums` sidecars from whatever the
            // column files contain (which would bless bit-rot).
            if let Some(s) = &state {
                s.persist_state()?;
            }
            // #397 Step 1b/r2 (kept): take the NORMAL throttled
            // claim here — it spawns the detached worker only when
            // the usual progress/interval gates fire (at most ~1
            // run per interval during a delete loop); a forced
            // per-delete worker measured +19% DELETE latency
            // (worker CPU contention, #382). Paths with no
            // post-apply claim (direct `apply_log_record`
            // followers) certify at their next checkpoint.
            self.maybe_checkpoint_applied_locked();
        }
        if need_checkpoint {
            if let Err(e) = self.checkpoint_applied() {
                // #483/#484 round 4: a certification-class IO failure
                // on a record carrying a background publish is never
                // an apply error — the record stays applied exactly
                // as logged and the publish worker certifies (or
                // latches via #404) just before its flip. Table-name
                // removals keep their prior propagation: the name
                // reuse window needs the synchronous checkpoint.
                if matches!(e, Error::Io(_))
                    && record_has_bg_publish(&record.kind)
                    && !removes_a_table_name(&record.kind)
                {
                    crate::log_line!(
                        "[repl] certification checkpoint failed at record seq {} before \
                         bg publish: {e}; the publish worker will certify or latch (#404)",
                        record.seq
                    );
                } else {
                    return Err(e);
                }
            }
        }
        // heal-marker lifecycle: rewrite records
        // (vacuum/seal/compress/close) expire the partition's
        // heal provenance — full checks from now on.
        self.clear_heal_proof_for_kind(&record.kind);
        Ok(())
    }

    /// Work out, before anything is replayed or re-applied, which
    /// transaction records below the on-disk floor to skip. One
    /// whose table was dropped or renamed away is discarded: the
    /// name may since belong to another table.
    pub(crate) fn load_replay_scope(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        // #392 S5: startup registration of the tier roots, so even a
        // checkpoint-free first certification (retention sync, vacuum
        // checkpoint) covers tier trees from the first write.
        self.refresh_sync_roots(&state);
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        let floor = state.replay_floor().min(wal.last_seq());
        // Settled-tx scan extends to the persisted-applied floor
        // (#397 Step 2a remainder): positional/tx records judge
        // against that floor in `is_on_disk`, and a chunked-delete
        // marker between `synced_seq` and applied must read as
        // settled so replay skips its publish. The data floor
        // itself is unchanged.
        let mut applied_floor = state.applied_seq().min(wal.last_seq());
        let scan_floor = floor.max(applied_floor);
        let mut open: std::collections::HashMap<u64, String> = Default::default();
        let mut settled: std::collections::HashSet<u64> = Default::default();
        // #509 B-shape repair: live pointers whose payload rename
        // was lost (recovery deferred them to WAL replay) but whose
        // producing record sits at/below the persisted applied
        // floor would never be re-applied by replay. Producing
        // kinds matched below: DeleteCommit, DeleteCommitMarker
        // (the chunked replicated DELETE path — every replicated
        // DELETE), UpdateCommit, TxDmlCommit, and TxCommit (no
        // overlay today; matched harmlessly). Batch entries are
        // flattened above, so batched commits match at the batch
        // seq. Detect them
        // before the scan; the scan below already decodes every
        // retained record up to `scan_floor`, so noting the lowest
        // producing seq costs no extra WAL reads. After the scan
        // the applied floor is lowered to just below that seq
        // (seal-floor precedent): replay then re-applies the record
        // — positional/tx duplicates skip on payload presence —
        // and the payload-aware duplicate checks in the commit
        // applies rebuild exactly the missing payloads.
        let (need_del, need_upd) = self.missing_overlay_payload_txids();
        let mut repair_floor: Option<u64> = None;
        // Batched span reads (see `replay_wal`): one WAL lock hold
        // per segment run instead of a file open per record.
        let mut seq = wal.first_seq().max(1);
        while seq <= scan_floor {
            let to = seq.saturating_add(511).min(scan_floor);
            let frames = wal.read_range_raw(seq, to)?;
            if frames.is_empty() {
                return Err(Error::LogGap(format!("replay scan missing seq {seq}")));
            }
            for frame in &frames {
                let Some(record) = crate::repl::log::decode_frame_bytes(frame)? else {
                    return Err(Error::LogGap(format!("replay scan missing seq {seq}")));
                };
                let entries = match &record.kind {
                    RecordKind::Batch { entries } => entries.as_slice(),
                    other => std::slice::from_ref(other),
                };
                for entry in entries {
                    match entry {
                        RecordKind::TxBegin { txid, table, .. } => {
                            open.insert(*txid, table.clone());
                        }
                        RecordKind::TxCommit { txid, .. } => {
                            open.remove(txid);
                            settled.insert(*txid);
                            // #509 review: commit-kind audit for the
                            // repair floor. TxCommit (COPY appends)
                            // publishes no overlay today, but a txid
                            // match against a missing-payload pointer
                            // can only mean that tx produced it, and
                            // re-apply is idempotent — match it too,
                            // exactly like TxDmlCommit below.
                            if need_del.contains(txid) || need_upd.contains(txid) {
                                repair_floor = Some(
                                    repair_floor.map_or(record.seq, |f: u64| f.min(record.seq)),
                                );
                            }
                        }
                        RecordKind::TxAbort { txid } => {
                            open.remove(txid);
                            settled.insert(*txid);
                        }
                        RecordKind::DeleteBegin { txid, table, .. } => {
                            open.insert(*txid, table.clone());
                        }
                        RecordKind::DeleteCommitMarker { txid, .. } => {
                            open.remove(txid);
                            settled.insert(*txid);
                            // #509 review: ALL replicated DELETEs use
                            // the chunked path (Begin/Chunk + this
                            // marker), never DeleteCommit. Without
                            // this arm the B-shape repair silently
                            // missed every real replicated DELETE:
                            // replay re-applies the marker, which
                            // reconstructs its staging from the WAL
                            // chunks and rebuilds the payload.
                            if need_del.contains(txid) {
                                repair_floor = Some(
                                    repair_floor.map_or(record.seq, |f: u64| f.min(record.seq)),
                                );
                            }
                        }
                        RecordKind::DeleteAbort { txid } => {
                            open.remove(txid);
                            settled.insert(*txid);
                        }
                        RecordKind::DeleteCommit { txid, .. } if need_del.contains(txid) => {
                            repair_floor =
                                Some(repair_floor.map_or(record.seq, |f: u64| f.min(record.seq)));
                        }
                        RecordKind::UpdateCommit { txid, .. } if need_upd.contains(txid) => {
                            repair_floor =
                                Some(repair_floor.map_or(record.seq, |f: u64| f.min(record.seq)));
                        }
                        RecordKind::TxDmlCommit(commit)
                            if need_del.contains(&commit.txid)
                                || need_upd.contains(&commit.txid) =>
                        {
                            repair_floor =
                                Some(repair_floor.map_or(record.seq, |f: u64| f.min(record.seq)));
                        }
                        other => {
                            let Some(name) = removed_table_name(other) else {
                                continue;
                            };
                            open.retain(|txid, table| {
                                let gone = table == name;
                                if gone {
                                    settled.insert(*txid);
                                    self.discard_tx_of_removed_table(*txid, name);
                                    self.discard_delete_of_removed_table(*txid);
                                }
                                !gone
                            });
                        }
                    }
                }
                seq += 1;
            }
        }
        if let Some(min_seq) = repair_floor {
            let lowered = min_seq.saturating_sub(1);
            if lowered < applied_floor {
                eprintln!(
                    "[repl] #509: overlay payload missing under live pointer(s) with \
                     producing record at seq {min_seq}; lowering applied replay floor \
                     {applied_floor} -> {lowered} so replay rebuilds the payload from \
                     the retained WAL record"
                );
                applied_floor = lowered;
            }
        }
        let seal_floor = state.seal_replay_floor().min(floor);
        // #613: the persisted applied watermark can run ahead of
        // the synced data floor (lazy `.repl_state` persists from
        // role/epoch/checkpoint paths carry applied with no column
        // sync; the power-loss reconstruction seed 4001 shape:
        // applied=15, synced=11, lost COPY rows in the window).
        // Tx/positional records in (floor, applied] were judged
        // on-disk against the applied floor + settled set, so a
        // settled TxCommit there was skipped whole and its column
        // landing — never fsynced past the data floor — was lost
        // silently at boot. Their applies are positional and land
        // at absolute start rows (overlap-verified in
        // `apply_append`), and replay runs in seq order, so
        // re-applying the window is the safe direction: clamp the
        // applied replay floor to the data floor. The settled-tx
        // scan above still covers the full persisted-applied
        // range, so records at/below the data floor keep the
        // settled filter; the #509 repair lowering composes (min).
        if applied_floor > floor {
            eprintln!(
                "[repl] #613: persisted applied replay floor {applied_floor} is ahead of \
                 the synced data floor {floor}; clamping the applied replay floor to \
                 {floor} so replay re-lands window records from the retained WAL"
            );
            applied_floor = floor;
        }
        state.set_replay_scope(floor, seal_floor, applied_floor, settled);
        // #397 Step 2a remainder: derive the manifest floor for
        // `applied_state`/retention at the same startup point.
        self.refresh_certified_floor();
        Ok(())
    }

    /// #509: txids of live deleted/update pointers whose payload file
    /// is missing (the payload rename was lost while the pointer
    /// rename survived power loss; staging likewise gone, else
    /// partition recovery already renamed it). Walks the hot root
    /// and every registered tier root once at boot; with no such
    /// pointer the sets are empty and the caller changes nothing.
    /// Pointers recovery already judged inert are GC'd before this
    /// runs; a stray inert match here would only lower the replay
    /// floor unnecessarily (idempotent re-apply), never corrupt.
    pub(crate) fn missing_overlay_payload_txids(
        &self,
    ) -> (
        std::collections::HashSet<u64>,
        std::collections::HashSet<u64>,
    ) {
        let mut need_del: std::collections::HashSet<u64> = Default::default();
        let mut need_upd: std::collections::HashSet<u64> = Default::default();
        let Some(state) = self.replication() else {
            return (need_del, need_upd);
        };
        let mut roots: Vec<std::path::PathBuf> = Vec::new();
        if let Some(r) = self.root() {
            roots.push(r.to_path_buf());
        }
        roots.extend(state.sync_roots_list());
        roots.sort();
        roots.dedup();
        for root in roots {
            let Ok(date_dirs) = std::fs::read_dir(&root) else {
                continue;
            };
            for date_entry in date_dirs.flatten() {
                if !date_entry.path().is_dir() {
                    continue;
                }
                let Ok(table_dirs) = std::fs::read_dir(date_entry.path()) else {
                    continue;
                };
                for table_entry in table_dirs.flatten() {
                    let part_root = table_entry.path();
                    if !part_root.is_dir() || !part_root.join(".schema").is_file() {
                        continue;
                    }
                    if let Ok(Some(p)) = crate::partition::DeletedPointer::read_from(&part_root) {
                        if p.bitmap_len > 0 && !p.bitmap_path(&part_root).is_file() {
                            need_del.insert(p.txid);
                        }
                    }
                    if let Ok(Some(p)) = crate::partition::UpdatedPointer::read_from(&part_root) {
                        if !p.patch_path(&part_root).is_file() {
                            need_upd.insert(p.txid);
                        }
                    }
                }
            }
        }
        (need_del, need_upd)
    }

    /// True when the live tombstone/update overlay on this partition
    /// was committed by a log record AFTER `record_seq`. A lagging
    /// checkpoint can persist an `applied_seq` behind commits whose
    /// files already landed (crash inside the commit's checkpoint
    /// persist), so a restart replays intervening records against a
    /// tree that already contains their successors' effects. A
    /// seal-performing replay at such a position (the inline seal in
    /// `close_partition_date`, vacuum-on-seal included) would consume
    /// the later overlay and publish a generation the first apply at
    /// this log position never produced — breaking the positional
    /// idempotence every later replayed record (compress fences,
    /// tombstone positions) depends on. Unpackaged or purged history
    /// proves nothing and reports false (the pre-existing path).
    fn overlay_commits_after(
        &self,
        handle: &crate::sql::catalog::TableHandle,
        table: &str,
        date: Date,
        record_seq: u64,
    ) -> bool {
        let Ok(snap) = handle.disk_snapshot(date) else {
            return false;
        };
        let mut txids: Vec<u64> = Vec::new();
        if let Some(d) = &snap.deleted {
            if d.deleted_count > 0 {
                txids.push(d.txid);
            }
        }
        if let Some(u) = &snap.updated {
            txids.push(u.txid);
        }
        if txids.is_empty() {
            return false;
        }
        let Some(state) = self.replication() else {
            return false;
        };
        let Some(wal) = state.wal() else {
            return false;
        };
        overlay_commit_after_seq(&wal, table, &txids, record_seq)
    }

    /// Apply one record kind; returns publish targets
    /// `(handle, date, visible_rows)` for the caller to publish once
    /// the WHOLE record succeeded (see `apply_log_record_inner`).
    pub(super) fn apply_kind_locked(
        &self,
        kind: &RecordKind,
        _record_term: u64,
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        let state = self.replication();
        match kind {
            RecordKind::Noop => {}
            RecordKind::SeqAlloc { seq_id, high_water } => {
                // Absolute max-set (design §10.4): replay/re-delivery
                // can never lower a high-water, so a value already handed
                // out (and carried by an Append earlier in the log) is
                // never reallocated. Followers never allocate themselves.
                // `observe` persists `.seq` durably before this record
                // counts as applied, so a later restart below the replay
                // floor still knows the high-water (review issue 2).
                self.sequences.observe(*seq_id, *high_water)?;
            }
            RecordKind::SeqSetVal {
                seq_id,
                value,
                is_called,
            } => {
                // Explicit operator action: absolute set in log order, not
                // behind the max-set rule (design §10.6). Applied on leader
                // and followers alike; `observe_setval` persists `.seq`
                // before this record counts as applied.
                self.sequences.observe_setval(*seq_id, *value, *is_called)?;
            }
            RecordKind::TermStart { term } => {
                if let Some(s) = &state {
                    s.set_term(*term)?;
                }
            }
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
                primary_key,
            } => {
                // A v1-codec CREATE carries no ids (decode yields id
                // 0); normalize so it compares equal to the existing
                // handle schema, whose ids were assigned at
                // creation/discovery (design §4.1). Idempotent for
                // fully assigned v2 schemas.
                let mut schema_owned = schema.clone();
                crate::types::normalize_column_ids(&mut schema_owned);
                let schema = &schema_owned;
                // PRIMARY KEY names resolved from the stable ids the
                // payload carries (validated at decode). Empty for
                // unkeyed tables and pre-keyed logs.
                let pk_names = crate::sql::keyed::primary_key_names(schema, primary_key);
                // Idempotent re-apply needs a same-schema/cluster hit.
                // A mismatch means the table currently registered is a
                // LATER generation than this record: startup replay
                // starts from the persisted `applied_seq`, which lags
                // the true applied watermark across a crash (applied
                // state is persisted lazily, see `set_applied`), so
                // replaying history reaches this table's first
                // `CreateTable` while disk already holds the schema of
                // a later `DROP` + `CREATE OR REPLACE`. The old code
                // answered `CorruptLog`, bricking the data dir forever
                // (every restart replayed into the same wall). Instead
                // this replaces the existing generation wholesale —
                // disk partitions + catalog entry, exactly like
                // `DropTable` — and falls through to create; the
                // replay continues positionally and the later
                // Drop+Create reproduces the final generation. A
                // mismatch on a live stream would be a genuinely
                // divergent log, but it loses only this table's local
                // state and a later corrective record rebuilds it,
                // whereas bricking the node loses everything.
                let mut needs_create = false;
                if self.table_exists(name) {
                    let handle = self.lookup_table(name)?;
                    let mismatch = handle.schema() != schema.as_slice()
                        || handle.cluster_by() != cluster_by.as_deref()
                        || handle.primary_key() != pk_names.as_slice();
                    if mismatch && handle.schema_version() > 1 {
                        // ALTER replay hazard (design §5.2, task B4):
                        // the existing handle is a LATER generation than
                        // this replayed CREATE (an ALTER advanced the
                        // schema past v1). Replacing here would install
                        // an obsolete shape and the Appends that follow
                        // would fail loudly. Stale name-reuse ancestors
                        // are already skipped at the apply entry point
                        // via the durable epoch map.
                        crate::log_line!(
                            "[repl] CreateTable for {name:?} is a superseded ancestor \
                             (catalog at schema v{}) — keeping current generation",
                            handle.schema_version()
                        );
                    } else if mismatch {
                        crate::log_line!(
                            "[repl] CreateTable for {name:?} replaces existing table \
                             with a different schema/cluster (replay reconciliation)"
                        );
                        if !handle.is_in_memory() {
                            if let Some(root) = self.root() {
                                let root = root.to_path_buf();
                                handle.remove_disk_partitions(&root)?;
                            }
                        }
                        self.remove_table(name);
                        drop(handle);
                        needs_create = true;
                    } else if !mismatch && !handle.is_in_memory() {
                        // Idempotent re-apply of a CREATE whose table
                        // is registered: materialise/heal the epoch
                        // partition so the acknowledged CREATE stays
                        // discoverable after reopen. This must not gate
                        // on "no dates": a SIGKILL landing between the
                        // `.schema` write and the empty column files in
                        // `open_writer` leaves a torn epoch partition
                        // (date present, `.schema` only) that discovery
                        // registers happily — gating on empty dates
                        // would skip the heal forever and leave this
                        // node physically divergent from peers that
                        // finished the create (missing column files vs
                        // empty ones, identical query answers).
                        // `ensure_epoch_partition` is safe to re-run:
                        // an existing writer is touched, a sealed epoch
                        // partition is a no-op, and a torn one is
                        // recovered by `open_writer` as on any append.
                        handle.ensure_epoch_partition()?;
                        // Heal a torn/missing PRIMARY KEY config the
                        // same way (idempotent rewrite of the same ids).
                        if !primary_key.is_empty() {
                            if let Some(root) = self.root() {
                                crate::sql::keyed::write_primary_key_file(root, name, primary_key)?;
                            }
                        }
                    }
                    // Same schema/cluster: idempotent re-apply, no-op.
                } else {
                    needs_create = true;
                }
                if needs_create {
                    // Deferred DROP removal (issue #240) may have left
                    // a pending marker/trash for this name on this
                    // follower: resolve it so the CREATE gets a fresh
                    // directory, exactly as on the leader.
                    self.resolve_pending_drop_for_create(name)?;
                    let handle = self.make_table_handle_cluster_pk(
                        name.clone(),
                        schema.clone(),
                        cluster_by.clone(),
                        pk_names.clone(),
                    )?;
                    if !self.register_table(handle) {
                        // Lost a race with a concurrent create; verify.
                        let existing = self.lookup_table(name)?;
                        if existing.schema() != schema.as_slice() {
                            return Err(Error::CorruptLog(format!(
                                "CreateTable for {name:?} conflicts with existing schema"
                            )));
                        }
                    } else {
                        let handle = self.lookup_table(name)?;
                        handle.ensure_epoch_partition()?;
                        if !primary_key.is_empty() {
                            if let Some(root) = self.root() {
                                crate::sql::keyed::write_primary_key_file(root, name, primary_key)?;
                            }
                        }
                    }
                }
            }
            RecordKind::DropTable { name } => {
                // Stale ancestors are skipped whole at the apply entry
                // point (durable epoch map), so a DROP reaching here is
                // current: remove the table if it is present.
                if let Ok(handle) = self.lookup_table(name) {
                    if !handle.is_in_memory() {
                        if let Some(root) = self.root() {
                            let root = root.to_path_buf();
                            handle.remove_disk_partitions(&root)?;
                            crate::sql::constraints::remove_constraints_file(&root, name);
                        }
                    }
                    self.remove_table(name);
                }
                self.catalog_object_dropped_applied(name);
                // Missing table: idempotent no-op.
            }
            RecordKind::CreateView { name, query } => {
                // Views replicate as definition text (kinds 27/28;
                // older binaries refuse them as CorruptLog — see
                // USER-GUIDE). Apply stores the definition in the
                // same registry + `.views/<name>.sql` file a
                // standalone CREATE VIEW writes.
                self.store_view(name, query)?;
            }
            RecordKind::DropView { name } => {
                self.remove_view(name);
                self.catalog_object_dropped_applied(name);
            }
            RecordKind::RoleCatalog { text } => {
                self.apply_role_catalog_text(text)?;
            }
            RecordKind::CreateFunction { name, definition } => {
                // Functions replicate as definition text (kind 29;
                // older binaries refuse it as CorruptLog — see
                // USER-GUIDE). Apply parses and stores it in the
                // same registry + `.functions/` file a standalone
                // CREATE FUNCTION writes.
                //
                // Fail-soft (review F1): a definition that cannot
                // be parsed/applied (e.g. a kind-29 record written
                // by a pre-fix binary whose rendering did not
                // round-trip) is skipped with a loud warning
                // instead of failing apply — failing here poisons
                // the leader and, because the record replays at
                // open, makes the data directory unopenable.
                // Leaders validate round-tripping before logging
                // (`UserFunction::check_roundtrip`), so new records
                // always apply; this path only absorbs legacy or
                // hand-corrupted records. The cost is divergence
                // (this node lacks the function) surfaced on
                // stderr, strictly better than a bricked node.
                let applied = (|| -> Result<()> {
                    let func = crate::sql::udf::UserFunction::parse_definition(definition)?;
                    if func.name != *name {
                        return Err(Error::CorruptLog(format!(
                            "CreateFunction name {name:?} does not match definition for {:?}",
                            func.name
                        )));
                    }
                    self.store_user_function(&func)
                })();
                if let Err(e) = applied {
                    crate::log_line!(
                        "warning: skipping unappliable CreateFunction record for {name:?} \
                         (function will be missing on this node): {e}"
                    );
                }
            }
            RecordKind::DropFunction { name, signature } => {
                self.remove_user_function_by_signature_str(name, signature);
                self.catalog_object_dropped_applied(&format!("func:{name}"));
            }
            RecordKind::CreateIndex { name, definition } => {
                // Indexes replicate as definition text (kinds
                // 31/32; older binaries refuse them as
                // CorruptLog — see USER-GUIDE). Apply stores the
                // definition in the same registry +
                // `.indexes/<name>.sql` file a standalone CREATE
                // INDEX writes; derived structures (`.gidx`,
                // entry caches) rebuild lazily from partition
                // data, never from a shipped file.
                //
                // Fail-soft like CreateFunction: leaders validate
                // before logging (including UNIQUE over live
                // data), so new records always parse; this path
                // only absorbs legacy/hand-corrupted records
                // instead of bricking the node at replay.
                let applied = (|| -> Result<()> {
                    let def = crate::sql::indexes::IndexDef::parse_definition(definition)?;
                    if def.name != *name {
                        return Err(Error::CorruptLog(format!(
                            "CreateIndex name {name:?} does not match definition for {:?}",
                            def.name
                        )));
                    }
                    self.store_index(&def)?;
                    Ok(())
                })();
                if let Err(e) = applied {
                    crate::log_line!(
                        "warning: skipping unappliable CreateIndex record for {name:?} \
                         (index will be missing on this node): {e}"
                    );
                }
            }
            RecordKind::DropIndex { name } => {
                self.remove_index(name);
            }
            RecordKind::MatViewPublish {
                name,
                physical,
                populated,
                auto_refresh_secs,
                last_refresh_ms,
                invalid,
                query,
                sources,
                key_columns,
                watermarks,
            } => {
                // Materialized-view publish (kind 34): the
                // staging table `physical` already holds the new
                // contents (ordinary CreateTable/Append records
                // applied before this one); replicas NEVER
                // recompute the defining query. Apply persists
                // the registry record and atomically swaps the
                // staging handle in under the logical name.
                let def = crate::sql::matview::MatViewDef {
                    name: name.clone(),
                    query_sql: query.clone(),
                    sources: sources.clone(),
                    populated: *populated,
                    current_physical: physical.clone(),
                    auto_refresh_secs: if *auto_refresh_secs == 0 {
                        None
                    } else {
                        Some(*auto_refresh_secs)
                    },
                    key_columns: key_columns.clone(),
                    watermarks: watermarks
                        .iter()
                        .map(|w| crate::sql::matview::Watermark {
                            table: w.table.clone(),
                            date: w.date.clone(),
                            rows: w.rows,
                            gen: w.gen,
                        })
                        .collect(),
                    invalid: if invalid.is_empty() {
                        None
                    } else {
                        Some(invalid.clone())
                    },
                    last_refresh_ms: *last_refresh_ms,
                };
                // Restart window (see
                // `reconstruct_matview_staging_for_publish`): a
                // follower killed after the staging APPENDs applied
                // but before this PUBLISH restarts with the staging
                // build swept by discovery, so the physical table is
                // absent here although its CREATE and APPENDs are in
                // the local WAL. Rebuild it (and replay its appends)
                // so this publish ends exactly as a from-scratch
                // replay of the same records ends. When no eligible
                // handle exists and reconstruction is impossible,
                // `apply_matview_publish` fails loudly before storing
                // the definition — never a silent stale/empty view.
                if def.current_physical != def.name
                    && self.lookup_table(&def.current_physical).is_err()
                    && !self
                        .lookup_table(&def.name)
                        .map(|h| h.name() == def.current_physical)
                        .unwrap_or(false)
                {
                    self.reconstruct_matview_staging_for_publish(
                        &def.current_physical,
                        record_seq,
                    )?;
                }
                self.apply_matview_publish(&def)?;
            }
            RecordKind::DropMatView { name } => {
                self.apply_drop_matview(name)?;
            }
            RecordKind::RenameMatView { old, new } => {
                self.apply_rename_matview(old, new)?;
            }
            RecordKind::SetTableConstraints { table, payload } => {
                // Kind 33: install the enforcement state on every node
                // from the serialized payload. The matching CreateTable /
                // AlterTable entry precedes this one in the same batch,
                // so the table exists when replay applies it. Leaders
                // validate before logging; fail softly on a stale or
                // hand-corrupted record so replay never bricks a node.
                let state = crate::sql::catalog_meta::EnforcementState::from_text(payload);
                if let Err(e) = crate::sql::constraints::publish_enforcement(self, table, state) {
                    crate::log_line!(
                        "warning: skipping unappliable SetTableConstraints record for {table:?}: {e}"
                    );
                }
            }
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } => {
                return Ok(self
                    .apply_append(table, *date, *start_row, columns, record_seq)?
                    .into_iter()
                    .collect());
            }
            RecordKind::TxBegin {
                txid,
                table,
                schema_version,
                purpose,
            } => {
                self.apply_tx_begin(record_seq, *txid, table, *schema_version, *purpose)?;
            }
            RecordKind::TxChunk {
                txid,
                chunk_seq,
                partitions,
            } => {
                self.apply_tx_chunk(*txid, *chunk_seq, partitions)?;
            }
            RecordKind::TxCommit {
                txid,
                table,
                schema_version,
                partitions,
            } => {
                // Byte moves happen inside; publish targets are
                // published by apply_log_record_inner after the
                // whole record succeeds (deferred publish, §3.6).
                let targets =
                    self.apply_tx_commit(*txid, table, *schema_version, partitions, record_seq)?;
                // Heal-marker lifecycle (#383): a landed TxCommit
                // advances/clears the marker exactly like an Append
                // land in `apply_append`. Discarded commits (dropped
                // table, schema change, closed partition) return no
                // targets and advance nothing; already-merged redos
                // also return none (their first land advanced it).
                // Without this, a COPY-only partition healed to an
                // understated proof kept a stale proven-0 marker
                // after catch-up re-landed its rows.
                for (_handle, date, end) in &targets {
                    self.advance_heal_proof(table, *date, record_seq, *end as u64);
                }
                return Ok(targets);
            }
            RecordKind::TxAbort { txid } => {
                self.apply_tx_abort(*txid)?;
            }
            RecordKind::ClosePartition { table, date } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // #483/#484 round 4: the pre-apply certification
                    // failed and latched this entry (see the
                    // sync-publish pre-block in `apply_log_record_inner`):
                    // skip the inline close — no apply error, no wait
                    // under the repl write lock. Restart replay (latch
                    // forgotten at reopen) lands it.
                    let part_root = handle
                        .disk_table_clone()
                        .and_then(|t| t.partition_path_bg(*date).ok())
                        .unwrap_or_else(|| {
                            self.root()
                                .map(std::path::Path::to_path_buf)
                                .unwrap_or_default()
                        });
                    if crate::bg_latch::holds_seq(&part_root, record_seq) {
                        return Ok(Vec::new());
                    }
                    // A seal-performing close must defer while an
                    // in-place tx tail is open on this partition
                    // (seal permutation would scramble the tail).
                    if self.tx_must_defer_seal(&handle, *date) {
                        self.tx_defer_close(table, *date, record_seq);
                        return Ok(Vec::new());
                    }
                    // Closing a clustered disk partition seals it
                    // first; an invalid effective cluster column
                    // (config or persisted `.attrs` line) would fail
                    // there deterministically on every replay. Skip
                    // such an already-logged record as a warned
                    // no-op instead of wedging the node (mirrors
                    // SealPartition below).
                    let invalid_seal = !handle.is_in_memory()
                        && handle
                            .seal_column_for_date(*date)
                            .is_some_and(|col| handle.validate_seal_column(&col).is_err());
                    if invalid_seal {
                        crate::log_line!(
                            "[repl] skipping ClosePartition for {table:?} at {date}: invalid cluster column"
                        );
                    } else if self.overlay_commits_after(&handle, table, *date, record_seq) {
                        // Replay behind disk state (see
                        // `overlay_commits_after`): the first apply
                        // of this close sealed with no overlay live,
                        // so the seal part must not vacuum-filter the
                        // later commits' tombstones now. Flush and
                        // mark closed only; the later records replay
                        // positionally against the untouched body.
                        handle.close_partition_date_no_seal(*date)?;
                    } else {
                        handle.close_partition_date(*date)?;
                    }
                }
                // Missing table: idempotent no-op (close of a dropped table).
            }
            RecordKind::SealPartition {
                table,
                date,
                target_rows,
                expected_epoch,
            } => {
                if let Ok(handle) = self.lookup_table(table) {
                    // Defer while an in-place tx tail is open here:
                    // sealing permutes all physical rows, and a
                    // later abort-truncate to `start_row` would cut
                    // the wrong rows. Drained at tx resolution
                    // (tx.rs); a crash loses the deferral but the
                    // logical state is identical (seal is physical
                    // only), and the WAL record replays first. The
                    // deferral carries the record's fence
                    // (target rows/epoch/seq): the drained build must
                    // target the log position, not whatever tail is
                    // live when the tx resolves.
                    if self.tx_must_defer_seal(&handle, *date) {
                        self.tx_defer_seal(table, *date, *target_rows, *expected_epoch, record_seq);
                        return Ok(Vec::new());
                    }
                    // Deterministic + idempotent: every node rewrites
                    // the same rows into byte-identical files.
                    // Poison-record guard: builds before leader-side
                    // seal validation logged seals for unclustered
                    // tables, and every replay then failed — bricking
                    // the directory. An invalid seal (no usable
                    // cluster column on this node) is a deterministic
                    // warned no-op so replay, followers and Raft state
                    // machines advance past it.
                    match handle.validate_sealable(*date) {
                        Ok(()) => {
                            // Record-fence epoch check (disk tables):
                            // the live epoch reaching `expected_epoch`
                            // means this seal already published (e.g.
                            // a restart replaying past a publish whose
                            // checkpoint lagged) — scheduling again
                            // would bump generation/epoch and sort the
                            // live tail into the body on this node
                            // only. An epoch that is neither the
                            // expected one nor its predecessor means
                            // local layout history diverged from the
                            // leader's: fence for snapshot resync,
                            // never guess.
                            let mut already_published = false;
                            if !handle.is_in_memory() {
                                if let Some(expected) = expected_epoch {
                                    let live_epoch =
                                        handle.current_layout_desc_for_date(*date)?.epoch;
                                    if live_epoch >= *expected {
                                        already_published = true;
                                    } else if live_epoch + 1 != *expected {
                                        return Err(self.layout_mismatch(
                                            record_seq,
                                            &format!(
                                                "SealPartition for {table:?} at {date} expects \
                                                 layout epoch {expected}, live epoch is \
                                                 {live_epoch}"
                                            ),
                                        ));
                                    }
                                }
                            }
                            if !already_published {
                                // Background build: applying the log record is
                                // short on every node; the streaming rewrite
                                // runs off the apply path (bg-seal module).
                                // Replicas still seal only through the log.
                                crate::bg_seal::schedule_handle_at(
                                    Arc::clone(&handle),
                                    *date,
                                    false,
                                    record_seq,
                                    *target_rows,
                                    *expected_epoch,
                                )?;
                            }
                        }
                        Err(e) => crate::log_line!(
                            "[repl] skipping invalid SealPartition for {table:?} at {date}: {e}"
                        ),
                    }
                }
                // Missing table: idempotent no-op (seal of a dropped table).
            }
            RecordKind::CompressPartition {
                table,
                date,
                source_desc,
                expected_desc,
                suite,
                plan_id,
            } => {
                // COMPRESSION §8.4 fence: verify the source layout
                // at apply; the deterministic re-encode and its
                // codec_crc/expected-descriptor requirement run in
                // the background compress job (#447), which refuses
                // to publish any generation whose codec_crc differs
                // from the leader's expected descriptor and records
                // the mismatch as a settled error under the record's
                // seal-watermark clamp — a divergent node never
                // publishes, never silently applies. Replay/skip
                // arms below are unchanged and still fence
                // synchronously on the exact post-state descriptor.
                // Missing table: poison-skip no-op (dropped table).
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_in_memory() {
                        crate::log_line!(
                            "[repl] skipping CompressPartition for in-memory table {table:?} at {date}"
                        );
                    } else if *suite != crate::compress::SUITE_VERSION {
                        return Err(self.layout_mismatch(
                            record_seq,
                            &format!(
                                "CompressPartition for {table:?} at {date} names unknown codec suite {suite}"
                            ),
                        ));
                    } else {
                        // Justified supersession: a lagged-checkpoint
                        // restart replays this record against a disk
                        // state a LATER log event already published.
                        // The fence accepts the live descriptor only
                        // when every field is explained — by this
                        // record's expected post-state identity
                        // (`body_rows`/`parted_crc` never move under a
                        // compress), by a later WAL record
                        // (`wal_layout_explains`: a later
                        // CompressPartition naming this exact
                        // descriptor, or a SealPartition fencing this
                        // exact epoch), by the live generation itself
                        // (derived body/parted/rows, computed codec
                        // over the live manifest/containers,
                        // `.checksums` sidecar), or by the legacy
                        // pins below. Anything else fences with the
                        // pre-existing messages: fail closed. (#197
                        // round 1 accepted any epoch-ahead descriptor
                        // with matching rows/parted and a
                        // genuine-looking codec; #204 showed that
                        // ignores `body_crc`, accepts an arbitrary
                        // raw `body_crc` at epoch+2, and serves a
                        // foreign compressed generation wholesale.
                        // The WAL lookahead pins the descriptor to
                        // the record that published it.)
                        //
                        // * Compressed live generation: `codec_crc`
                        //   must equal the codec computed from the
                        //   live manifest/containers (which CRC-checks
                        //   every encoded payload, so a flipped or
                        //   truncated container fences — and a codec
                        //   open-time heal merely rewrote to the
                        //   computed value is NOT accepted on that
                        //   ground alone). Accept iff a later
                        //   CompressPartition expected_desc is exactly
                        //   the live descriptor (the #197 shape:
                        //   COMPRESS -> ALTER -> [SEAL] -> COMPRESS;
                        //   that record explains epoch, body_crc and
                        //   codec_crc/`plan_id`), or the legacy
                        //   seal-heal pin: same codec as this record's
                        //   expected post-state (== `plan_id`) with
                        //   `body_crc` either the expected content CRC
                        //   or exactly the run-based derivation from
                        //   the live generation (all fields). The heal
                        //   shape is reachable only from
                        //   directories/logs written by the pre-fix
                        //   binary; it is pinned exactly, not loosened.
                        // * Raw live generation: no encoded `<col>.cz`
                        //   containers may sit in it (a compressed
                        //   generation whose `.compression` manifest
                        //   was deleted is not a raw generation).
                        //   Accept iff a later CompressPartition
                        //   expected_desc is exactly the live
                        //   descriptor (root `.layout` left naming
                        //   that post-state over the raw rebuild a
                        //   further ALTER flipped in), or a later
                        //   SealPartition fences exactly `live.epoch`
                        //   AND the descriptor is the seal-published
                        //   raw shape (codec 0; body/parted/rows
                        //   exactly the derivation from the live
                        //   generation over the current schema), or
                        //   the legacy raw-preserved pin:
                        //   rows/parted/body/codec exactly the
                        //   recorded source identity AND `body_crc`
                        //   exactly the content CRC derived from the
                        //   live raw generation (the bytes on disk
                        //   are the recorded body, not merely a
                        //   copied descriptor field).
                        //
                        // Byte identity (#207): descriptor pins alone
                        // do not tie the live generation's bytes to
                        // the log — a wholesale foreign generation
                        // (another table's files with its own
                        // consistent `.checksums`, and for small
                        // partitions an identical all-Raw manifest
                        // whose codec_crc covers no column bytes)
                        // satisfies every field pin. So a
                        // compress-explained supersession additionally
                        // requires (a) the derived-from-live
                        // `parted_crc`/`body_rows` to equal the live
                        // descriptor, and (b) the seal body CRC
                        // recorded in that descriptor to recompute
                        // from the live decoded bytes (surviving
                        // columns) plus WAL append values matched by
                        // body position (dropped/retyped columns) —
                        // see `wal_seal_body_pin`. Residuals, stated
                        // plainly: a column ADDed after the seal is
                        // not part of the seal CRC, so its final bytes
                        // are pinned only by the parted/codec pins;
                        // a retyped column's final bytes are not
                        // compared against a cast of its append
                        // values (the CRC pins the pre-retype
                        // segment). Both can only carry values the
                        // corresponding ALTER published, and a foreign
                        // generation still has to match the seal CRC
                        // over every surviving column.
                        let wal_explains = |live: &crate::partition::LayoutDesc| {
                            let Some(state) = self.replication() else {
                                return (false, false, None);
                            };
                            let Some(wal) = state.wal() else {
                                return (false, false, None);
                            };
                            wal_layout_explains(&wal, table, *date, live, record_seq)
                        };
                        // Byte-identity pin for a compress-explained
                        // supersession (#207): the later record naming
                        // the descriptor is necessary but not sufficient
                        // — a wholesale foreign generation (its own
                        // consistent `.checksums`, an identical all-Raw
                        // manifest) satisfies every descriptor pin while
                        // serving another table's bytes. The seal body
                        // CRC recorded in the live descriptor must
                        // recompute from the live bytes + the WAL (see
                        // `wal_seal_body_pin`). Fail closed on `None`.
                        let wal_content_pin = |live: &crate::partition::LayoutDesc,
                                               expl_seq: Option<u64>,
                                               part_root: &std::path::Path,
                                               storage: &std::path::Path,
                                               schema: &[crate::types::ColumnDef],
                                               compressed: bool,
                                               engine_root: Option<&std::path::Path>|
                         -> Option<bool> {
                            let expl_seq = expl_seq?;
                            let state = self.replication()?;
                            let wal = state.wal()?;
                            wal_seal_body_pin(
                                &wal,
                                table,
                                *date,
                                part_root,
                                storage,
                                schema,
                                live,
                                expl_seq,
                                compressed,
                                engine_root,
                            )
                        };
                        let seal_heal_superseded = |live: &crate::partition::LayoutDesc| {
                            if live.epoch <= expected_desc.epoch {
                                return false;
                            }
                            if live.body_rows != expected_desc.body_rows
                                || live.parted_crc != expected_desc.parted_crc
                            {
                                return false;
                            }
                            let Some((part_root, schema)) = handle.vacuum_root_schema(*date) else {
                                return false;
                            };
                            let storage = crate::partition::resolve_storage_dir(&part_root);
                            // Hard `.checksums` corruption (malformed
                            // sidecar / checkpointed bytes no longer
                            // matching it, or a recorded file now
                            // missing/shorter — #536) is never a
                            // justified supersession. Absent sidecars
                            // and prefix-only (append-tail) sidecars
                            // report Ok (unverified), exactly as the
                            // recovery gate treats them; only boot
                            // recovery's stale-short completion
                            // tolerates the short shape.
                            if crate::partition::verify_partition_checksums(&storage, &schema)
                                .is_err()
                            {
                                return false;
                            }
                            let derived = crate::partition::derive_layout_desc(&part_root).ok();
                            let derived_body_matches = derived.as_ref().is_some_and(|d| {
                                d.body_crc == live.body_crc
                                    && d.parted_crc == live.parted_crc
                                    && d.body_rows == live.body_rows
                            });
                            let derived_full_matches = derived.as_ref().is_some_and(|d| {
                                derived_body_matches && d.codec_crc == live.codec_crc
                            });
                            // The `.parted` offsets file is pinned by
                            // the descriptor in every supersession
                            // shape: a foreign generation's offsets
                            // differ from the victim descriptor's
                            // `parted_crc` even when its sidecar and
                            // manifest travel with it (#207 probe).
                            let parted_pin = derived.as_ref().is_some_and(|d| {
                                d.parted_crc == live.parted_crc && d.body_rows == live.body_rows
                            });
                            match crate::partition::CompressionPlan::load(&storage, &schema) {
                                Ok(Some(plan)) => {
                                    if !plan
                                        .computed_codec_crc(&storage, &schema)
                                        .map(|c| c == live.codec_crc)
                                        .unwrap_or(false)
                                    {
                                        return false;
                                    }
                                    let (compress_explained, _seal_explained, expl_seq) =
                                        wal_explains(live);
                                    if compress_explained {
                                        return parted_pin
                                            && wal_content_pin(
                                                live,
                                                expl_seq,
                                                &part_root,
                                                &storage,
                                                &schema,
                                                true,
                                                handle.engine_root().as_deref(),
                                            ) == Some(true);
                                    }
                                    // Legacy seal-heal pin (see the
                                    // shape comment above). Byte identity
                                    // for this pre-#197 shape rests on
                                    // the computed-codec pin plus the
                                    // parted pin; the content pin is not
                                    // required here because the healed
                                    // descriptor's `body_crc` is the
                                    // run-based derivation, not a seal
                                    // content CRC.
                                    parted_pin
                                        && live.codec_crc == *plan_id
                                        && live.codec_crc == expected_desc.codec_crc
                                        && (live.body_crc == expected_desc.body_crc
                                            || derived_full_matches)
                                }
                                Ok(None) => {
                                    // Encoded containers in a supposedly
                                    // raw generation: a compressed
                                    // generation missing its manifest,
                                    // never a legitimate raw rebuild.
                                    if schema.iter().any(|def| {
                                        storage
                                            .join(crate::compress::cz_file_name(
                                                &crate::types::column_file_name(&def.name),
                                            ))
                                            .exists()
                                    }) {
                                        return false;
                                    }
                                    let (compress_explained, seal_explained, expl_seq) =
                                        wal_explains(live);
                                    if compress_explained {
                                        return parted_pin
                                            && wal_content_pin(
                                                live,
                                                expl_seq,
                                                &part_root,
                                                &storage,
                                                &schema,
                                                false,
                                                handle.engine_root().as_deref(),
                                            ) == Some(true);
                                    }
                                    if seal_explained && live.codec_crc == 0 && derived_body_matches
                                    {
                                        return true;
                                    }
                                    // Legacy raw-preserved pin (see
                                    // the shape comment above).
                                    live.body_rows == source_desc.body_rows
                                        && live.parted_crc == source_desc.parted_crc
                                        && live.body_crc == source_desc.body_crc
                                        && live.codec_crc == source_desc.codec_crc
                                        && derived_body_matches
                                }
                                Err(_) => false,
                            }
                        };
                        // Cheap `.parted` pin for the exact-post
                        // arms below: the live offsets file must
                        // hash to the descriptor's `parted_crc`
                        // (a foreign generation's offsets differ
                        // even when its manifest/sidecar travel).
                        let desc_parted_pin = |desc: &crate::partition::LayoutDesc| -> bool {
                            if desc.body_rows == 0 && desc.parted_crc == 0 {
                                return true;
                            }
                            let Some((proot, _)) = handle.vacuum_root_schema(*date) else {
                                return false;
                            };
                            let storage = crate::partition::resolve_storage_dir(&proot);
                            let Some(cluster) = crate::attributes::read_cluster(&proot) else {
                                return false;
                            };
                            match PartedIndex::load(&storage, &cluster) {
                                Ok(Some(pi)) => {
                                    if pi.body_rows() as u64 != desc.body_rows {
                                        return false;
                                    }
                                    let mut buf = Vec::with_capacity(pi.offsets().len() * 8);
                                    for &o in pi.offsets() {
                                        buf.extend_from_slice(&o.to_le_bytes());
                                    }
                                    crate::partition::crc32c_fast(&buf) == desc.parted_crc
                                }
                                _ => false,
                            }
                        };
                        match handle.validate_compressible(*date) {
                            Ok(None) => {
                                // Already compressed: idempotent replay
                                // iff the live descriptor is exactly the
                                // expected post-event descriptor, or it
                                // is the seal-heal supersession above.
                                // At the expected epoch itself the
                                // payload must match exactly — same
                                // epoch with a different codec/body is
                                // a genuinely different layout and
                                // fences loudly.
                                let cur = handle.current_layout_desc_for_date(*date)?;
                                let exact_post = cur == *expected_desc
                                    && cur.codec_crc == *plan_id
                                    && desc_parted_pin(&cur);
                                let superseded = seal_heal_superseded(&cur);
                                if exact_post || superseded {
                                    if superseded {
                                        crate::log_line!(
                                            "[repl] CompressPartition replay for {table:?} at {date} \
                                             already superseded by later layout epoch {} (expected {})",
                                            cur.epoch, expected_desc.epoch
                                        );
                                    }
                                } else {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition replay for {table:?} at {date}: live layout {cur:?} != expected {expected_desc:?}"
                                        ),
                                    ));
                                }
                            }
                            Ok(Some(src)) => {
                                // Already-applied replay over a raw live
                                // generation: the persisted descriptor is
                                // exactly this event's post-state (a later
                                // ALTER flipped a rebuilt raw generation
                                // over the compressed one without
                                // rewriting `.layout`), or it is the
                                // seal-heal supersession (see the
                                // `Ok(None)` arm). Same-epoch mismatches
                                // and unjustified epoch-ahead layouts
                                // still fence below.
                                let already_post = src == *expected_desc
                                    && src.codec_crc == *plan_id
                                    && desc_parted_pin(&src);
                                let superseded = seal_heal_superseded(&src);
                                if already_post || superseded {
                                    crate::log_line!(
                                        "[repl] CompressPartition replay for {table:?} at {date} \
                                         already applied over raw generation (live epoch {}, expected {})",
                                        src.epoch, expected_desc.epoch
                                    );
                                } else if src != *source_desc {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition for {table:?} at {date}: source layout {src:?} != recorded {source_desc:?}"
                                        ),
                                    ));
                                } else {
                                    // #447: schedule the background
                                    // compress instead of encoding
                                    // synchronously inside apply (the
                                    // stall grew with partition size
                                    // and blocked every record queued
                                    // behind this one). The fences that
                                    // ran here stay, moved to where
                                    // they are still O(1)-at-apply:
                                    // source_desc equality above (this
                                    // arm), and the codec_crc fence
                                    // inside the build on the in-memory
                                    // encode, before publish
                                    // (`CompressOptions::expected_codec_crc`)
                                    // plus the worker's post-publish
                                    // descriptor check. A divergent
                                    // node therefore never publishes;
                                    // its settled error + seal clamp
                                    // keep the record replayable and
                                    // uncertified. Same-partition
                                    // appends wait the job out at the
                                    // apply barrier; later positional
                                    // records settle it before applying.
                                    crate::bg_compress::schedule_handle_at(
                                        Arc::clone(&handle),
                                        *date,
                                        *source_desc,
                                        *expected_desc,
                                        *suite,
                                        *plan_id,
                                        record_seq,
                                    )?;
                                }
                            }
                            Err(e) => {
                                // Already-applied replay behind disk
                                // state: the live descriptor is exactly
                                // this record's post-state (or its
                                // justified seal-heal supersession),
                                // but `validate_compressible` refuses
                                // locally for a reason that postdates
                                // the record in the log — a DELETE's
                                // tombstone already on disk, or a
                                // later ALTER growing the schema past
                                // the compression manifest. The first
                                // apply succeeded from the same
                                // descriptor pin the arms above use,
                                // so accept it here too instead of
                                // fail-stopping a replay that is
                                // positionally idempotent. Any other
                                // live layout still fences with the
                                // local refusal.
                                let already_post = handle
                                    .current_layout_desc_for_date(*date)
                                    .map(|cur| {
                                        (cur == *expected_desc
                                            && cur.codec_crc == *plan_id
                                            && desc_parted_pin(&cur))
                                            || seal_heal_superseded(&cur)
                                    })
                                    .unwrap_or(false);
                                if !already_post {
                                    return Err(self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "CompressPartition for {table:?} at {date} not compressible locally: {e}"
                                        ),
                                    ));
                                }
                                crate::log_line!(
                                    "[repl] CompressPartition replay for {table:?} at {date} \
                                     already applied (live layout is the expected post-state) \
                                     despite local refusal: {e}"
                                );
                            }
                        }
                    }
                }
            }
            RecordKind::VacuumPartition {
                table,
                date,
                source_desc,
                deleted_txid,
                deleted_count,
                updated_txid,
                deleted_crc32c,
                updated_crc32c,
                post_body_rows,
                post_parted_crc,
                ..
            } => {
                // DELETE §9 fence, #404 F1+#456 shape: verify the
                // source layout, the tombstone/UPDATE overlay
                // identities and their stored pointer CRCs (all fixed
                // by earlier records, O(1) to read), then schedule the
                // bg build. No predicted post-state descriptor is
                // computed here — predicting it rewrote every survivor
                // column inside apply, under the table lock INSERTs
                // take, on every node. The stored bitmap/patch CRCs
                // fence a node whose overlay *bytes* differ (same
                // txid/popcount) at this log position — the check
                // main's predicted descriptor used to make — without
                // reading a column byte.
                // Missing table: poison-skip no-op (dropped table).
                // In-memory: successful no-op (DELETE reclaims there;
                // the leader never logs a record for mem tables).
                if let Ok(handle) = self.lookup_table(table) {
                    if handle.is_in_memory() {
                        crate::log_line!(
                            "[repl] skipping VacuumPartition for in-memory table {table:?} at {date}"
                        );
                    } else {
                        let cur = handle.current_layout_desc_for_date(*date)?;
                        if cur.epoch > source_desc.epoch {
                            // Already-published replay: skip ONLY when
                            // the live layout is verifiably this
                            // vacuum's output (#456 — an unconditional
                            // epoch skip also accepted a divergent
                            // local publish). The record carries the
                            // post-vacuum body_rows/parted_crc derived
                            // from stored offsets + bitmap; a
                            // generation published from different
                            // survivors has different parted offsets.
                            // 0/0 means no parted index survives (plain
                            // raw / unclustered compressed / cluster
                            // bake): no stored post-state value exists
                            // for those kinds, so epoch+1 alone is the
                            // check — main's exact behaviour there.
                            let post_matches = cur.epoch == source_desc.epoch.saturating_add(1)
                                && ((*post_body_rows == 0 && *post_parted_crc == 0)
                                    || (cur.body_rows == *post_body_rows
                                        && cur.parted_crc == *post_parted_crc));
                            // #501: a LATER publish may have superseded
                            // this vacuum before the restart replay
                            // reached it (the seal floor lagged the
                            // vacuum record while the seal's publish
                            // already landed). Skip only when the
                            // retained WAL explains every epoch step
                            // from this vacuum to the live layout AND
                            // the live generation's bytes re-derive to
                            // the live descriptor; anything else keeps
                            // the refusal below (fail closed — never a
                            // bare `cur.epoch >= source + 1`, #456).
                            let chain_skip =
                                !post_matches
                                    && self.replication().is_some_and(|state| {
                                        state.wal().is_some_and(|wal| {
                                            wal_vacuum_chain_explains(
                                                &wal,
                                                table,
                                                *date,
                                                source_desc,
                                                *post_body_rows,
                                                *post_parted_crc,
                                                &cur,
                                                record_seq,
                                            )
                                            .is_some_and(|chain| {
                                                vacuum_chain_content_ok(
                                                    &handle, &wal, table, *date, &cur, &chain,
                                                )
                                            })
                                        })
                                    });
                            if chain_skip {
                                crate::log_line!(
                                    "[repl] VacuumPartition replay for {table:?} at {date} \
                                     superseded by later layout epoch {} (WAL chain + \
                                     live content verified, #501)",
                                    cur.epoch
                                );
                            } else if !post_matches {
                                return Err(self.layout_mismatch(
                                    record_seq,
                                    &format!(
                                        "VacuumPartition for {table:?} at {date}: source layout {cur:?} != recorded {source_desc:?} \
                                         (epoch advanced past the vacuum without its post-state \
                                         body_rows={post_body_rows} parted_crc={post_parted_crc:08x})"
                                    ),
                                ));
                            }
                            // Verified already-published: a restart
                            // replay behind disk state must not
                            // schedule a second epoch+1 publish.
                        } else if cur != *source_desc {
                            return Err(self.layout_mismatch(
                                record_seq,
                                &format!(
                                    "VacuumPartition for {table:?} at {date}: source layout {cur:?} != recorded {source_desc:?}"
                                ),
                            ));
                        } else {
                            // Overlay-identity fence: the local
                            // tombstone state (txid + popcount) and
                            // UPDATE overlay (txid) must be exactly
                            // the ones the leader fenced at this log
                            // position. Reading them validates the
                            // pointer states but touches no column
                            // byte (the bg build re-reads its fence).
                            let local = handle
                                .vacuum_root_schema(*date)
                                .ok_or_else(|| {
                                    self.layout_mismatch(
                                        record_seq,
                                        &format!(
                                            "VacuumPartition for {table:?} at {date} not vacuumable locally: no partition root"
                                        ),
                                    )
                                })
                                .and_then(|(root, schema)| {
                                    crate::vacuum::vacuum_fence_of(
                                        &root,
                                        &schema,
                                        handle.schema_version(),
                                    )
                                    .map_err(|e| {
                                        self.layout_mismatch(
                                            record_seq,
                                            &format!(
                                                "VacuumPartition for {table:?} at {date} not vacuumable locally: {e}"
                                            ),
                                        )
                                    })
                                })?;
                            let local_deleted_txid = local.deleted.as_ref().map(|d| d.txid);
                            let local_deleted_count =
                                local.deleted.as_ref().map_or(0, |d| d.deleted_count as u64);
                            let local_updated_txid = local.updated.as_ref().map(|u| u.txid);
                            // Stored pointer CRCs (#456): bitmap CRC
                            // over the loaded bitmap bytes (the same
                            // value the `.deleted` pointer stores;
                            // whole mode is empty ⇒ 0) and the patch
                            // CRC carried on the loaded updated state.
                            let local_deleted_crc = local
                                .deleted
                                .as_ref()
                                .map_or(0, |d| crate::partition::crc32c_fast(&d.bitmap) as u64);
                            let local_updated_crc =
                                local.updated.as_ref().map_or(0, |u| u.file_crc32c as u64);
                            if local_deleted_txid != *deleted_txid
                                || local_deleted_count != *deleted_count
                                || local_updated_txid != *updated_txid
                                || local_deleted_crc != *deleted_crc32c
                                || local_updated_crc != *updated_crc32c
                            {
                                return Err(self.layout_mismatch(
                                    record_seq,
                                    &format!(
                                        "VacuumPartition for {table:?} at {date}: overlay identity mismatch \
                                         (local deleted_txid={local_deleted_txid:?} deleted_count={local_deleted_count} \
                                         deleted_crc32c={local_deleted_crc:016x} updated_txid={local_updated_txid:?} \
                                         updated_crc32c={local_updated_crc:016x} != recorded \
                                         deleted_txid={deleted_txid:?} deleted_count={deleted_count} \
                                         deleted_crc32c={deleted_crc32c:016x} updated_txid={updated_txid:?} \
                                         updated_crc32c={updated_crc32c:016x})"
                                    ),
                                ));
                            }
                            if self.tx_must_defer_seal(&handle, *date) {
                                self.tx_defer_vacuum(table, *date, record_seq);
                            } else {
                                crate::bg_vacuum::schedule_handle_at(
                                    Arc::clone(&handle),
                                    *date,
                                    false,
                                    record_seq,
                                )?;
                            }
                        }
                    }
                }
            }
            // Schema-change records (design §5.1, kinds 14–16):
            // build+publish in `crate::schema_alter` (task B4),
            // idempotent per §5.2 version/existence rules there.
            RecordKind::AlterTable {
                txid,
                table,
                expected_version,
                final_schema,
                final_cluster_by,
                ops,
            } => {
                crate::schema_alter::apply_alter_table_record(
                    self,
                    *txid,
                    table,
                    *expected_version,
                    final_schema,
                    final_cluster_by.as_deref(),
                    ops,
                    record_seq,
                )?;
                // Dependent materialized views re-validate their
                // defining queries against the new schema (a view
                // whose query no longer plans is marked invalid).
                self.matview_on_source_altered(table);
            }
            RecordKind::RenameTable {
                txid,
                table_id,
                old_name,
                new_name,
            } => {
                // Index definitions follow their table (names
                // unchanged, caches dropped and rebuilt lazily).
                // Retarget BEFORE the rename apply: it swaps handles
                // via `remove_table(old)`, whose index cleanup must
                // find the definitions already pointing at the new
                // name.
                self.rename_indexes_for_table(old_name, new_name);
                crate::schema_alter::apply_rename_table_record(
                    self, *txid, *table_id, old_name, new_name, record_seq,
                )?;
                // Dependent materialized views follow the rename
                // (source lists + defining-query text).
                self.matview_on_source_renamed(old_name, new_name);
                self.catalog_object_renamed_applied(old_name, new_name);
            }
            RecordKind::RepairPartitions {
                txid,
                table,
                schema_version,
            } => {
                crate::schema_alter::apply_repair_record(
                    self,
                    *txid,
                    table,
                    *schema_version,
                    record_seq,
                )?;
            }
            RecordKind::DeleteCommit {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_delete_commit(*txid, table, *schema_version, partitions, record_seq)?;
            }
            RecordKind::UpdateCommit {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_update_commit(*txid, table, *schema_version, partitions, record_seq)?;
            }
            RecordKind::TxDmlCommit(commit) => {
                self.apply_tx_dml_commit(commit, record_seq)?;
            }
            RecordKind::DeleteBegin {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            } => {
                self.apply_delete_begin(
                    record_seq,
                    *txid,
                    table,
                    *schema_version,
                    *now_ns,
                    partitions,
                )?;
            }
            RecordKind::DeleteChunk {
                txid,
                date,
                offset,
                bytes,
            } => {
                self.apply_delete_chunk(record_seq, *txid, *date, *offset, bytes)?;
            }
            RecordKind::DeleteCommitMarker {
                txid,
                table,
                schema_version,
                now_ns: _,
                partitions,
            } => {
                self.apply_delete_commit_marker(
                    *txid,
                    table,
                    *schema_version,
                    partitions,
                    record_seq,
                )?;
            }
            RecordKind::DeleteAbort { txid } => {
                self.apply_delete_abort(*txid)?;
            }
            RecordKind::Batch { .. } => {
                return Err(Error::CorruptLog("nested Batch entry reached apply".into()));
            }
            RecordKind::RaftMembership { .. } => {
                // Raft-mode membership log entry: column-store no-op
                // (membership is tracked by the Raft state machine).
            }
        }
        Ok(Vec::new())
    }

    /// Re-establish a materialized-view staging table that this
    /// node's catalog no longer holds although its CREATE record
    /// sits in the local WAL below `before_seq`.
    ///
    /// How the gap opens (raft restart mid-refresh): a follower
    /// applies `CREATE_TABLE __mvstage_src_…`, is killed before the
    /// staging `APPEND`/`MatViewPublish`, and restarts. Raft-mode
    /// open never replays the WAL: discovery sweeps every staging
    /// directory the persisted matview records do not name as
    /// `current_physical` (an unsubmitted refresh build looks like
    /// a crash orphan), so the table is neither on disk nor in the
    /// catalog, while the persisted applied watermark already
    /// covers its CREATE — openraft therefore never re-delivers
    /// the CREATE, only the APPEND, which then finds no table.
    /// With the schema epoch persisted the append was silently
    /// dropped (the view then publishes stale contents); without
    /// it (epoch persist lost in the set-applied/commit window)
    /// the append fail-stopped the node as a LogGap claiming no
    /// CREATE in the log. The WAL is the authority that proves the
    /// lifecycle: scan it backwards from the append for the
    /// nearest lifecycle record naming this staging table. A
    /// CREATE (with no intervening DROP/publish/rename) rebuilds
    /// the handle exactly as the CREATE apply does; anything else
    /// (or no CREATE retained) falls through to the existing
    /// unknown-table handling. Failure-path only: the hot path
    /// never scans.
    pub(super) fn reconstruct_matview_staging_table(
        &self,
        table: &str,
        before_seq: u64,
    ) -> Option<(Arc<TableHandle>, u64)> {
        if !crate::sql::matview::is_matview_staging(table) || before_seq == 0 {
            return None;
        }
        let state = self.replication()?;
        let wal = state.wal()?;
        let first = wal.first_seq().max(1);
        // (seq, schema, cluster_by, primary_key) of the CREATE found.
        type FoundCreate = (u64, Vec<crate::types::ColumnDef>, Option<String>, Vec<u32>);
        let mut found: Option<FoundCreate> = None;
        let mut hi = before_seq - 1;
        'scan: while hi >= first {
            let lo = hi.saturating_sub(511).max(first);
            let frames = wal.read_range_raw(lo, hi).ok()?;
            if frames.is_empty() {
                return None;
            }
            for frame in frames.iter().rev() {
                let rec = match crate::repl::log::decode_frame_bytes(frame) {
                    Ok(Some(r)) => r,
                    _ => return None,
                };
                let entries: Vec<&RecordKind> = match &rec.kind {
                    RecordKind::Batch { entries } => entries.iter().rev().collect(),
                    other => vec![other],
                };
                for entry in entries {
                    match entry {
                        RecordKind::CreateTable {
                            name,
                            schema,
                            cluster_by,
                            primary_key,
                        } if name == table => {
                            found = Some((
                                rec.seq,
                                schema.clone(),
                                cluster_by.clone(),
                                primary_key.clone(),
                            ));
                            break 'scan;
                        }
                        RecordKind::DropTable { name } if name == table => return None,
                        RecordKind::MatViewPublish { physical, .. } if physical == table => {
                            return None
                        }
                        RecordKind::RenameTable {
                            old_name, new_name, ..
                        } if old_name == table || new_name == table => return None,
                        _ => {}
                    }
                }
            }
            if lo == first {
                break;
            }
            hi = lo - 1;
        }
        let (create_seq, schema, cluster_by, primary_key) = found?;
        let mut schema_owned = schema.clone();
        crate::types::normalize_column_ids(&mut schema_owned);
        let pk_names = crate::sql::keyed::primary_key_names(&schema_owned, &primary_key);
        // Best-effort: a deferred DROP of this generation may still
        // be pending (issue #240); detach it so the heal does not
        // seed from the damaged files it is about to replay over.
        let _ = self.resolve_pending_drop_for_create(table);
        let handle = self
            .make_table_handle_cluster_pk(
                table.to_string(),
                schema_owned.clone(),
                cluster_by.clone(),
                pk_names,
            )
            .ok()?;
        if !self.register_table(Arc::clone(&handle)) {
            let existing = self.lookup_table(table).ok()?;
            return (existing.schema() == schema_owned.as_slice())
                .then_some((existing, create_seq));
        }
        let _ = handle.ensure_epoch_partition();
        if !primary_key.is_empty() {
            if let Some(root) = self.root() {
                let _ = crate::sql::keyed::write_primary_key_file(root, table, &primary_key);
            }
        }
        // Re-commit the epoch the restart lost/swept so later
        // dropped-table replays keep skipping correctly.
        let _ = self.commit_schema_epochs(
            &state,
            &RecordKind::CreateTable {
                name: table.to_string(),
                schema,
                cluster_by,
                primary_key,
            },
            create_seq,
        );
        crate::log_line!(
            "[repl] reconstructed matview staging table {table:?} from its \
             CREATE_TABLE record at seq {create_seq} (restart orphan sweep \
             had removed it before seq {before_seq} applied)"
        );
        self.lookup_table(table)
            .ok()
            .or(Some(handle))
            .map(|h| (h, create_seq))
    }

    /// Rebuild a matview staging table swept away by the restart
    /// orphan sweep, for a `MatViewPublish` that names it, replaying
    /// the staging APPENDs the WAL holds between its CREATE and the
    /// publish record at `publish_seq`.
    ///
    /// The window: a follower applies `CREATE_TABLE __mvstage_…` and
    /// its staging `APPEND` batch, is killed before `MatViewPublish`
    /// applies, and restarts in raft mode. Discovery deletes every
    /// staging directory the persisted matview records do not name
    /// (the persisted record still names the previous generation),
    /// while the persisted applied watermark already covers the
    /// CREATE and APPENDs, so openraft re-delivers only the PUBLISH.
    /// Without this rebuild the publish stored the new definition
    /// over a missing physical table (reads serve the stale previous
    /// generation, or nothing after the next restart sweeps that
    /// too) — silently divergent from every node that applied the
    /// staging writes. A from-scratch replay of the same records
    /// ends with the staging rows published, so the rebuild replays
    /// exactly those appends, in WAL order and under their original
    /// record seqs, ending identical on every node.
    ///
    /// Returns `Ok(None)` when no WAL CREATE proves the table (the
    /// caller then lets `apply_matview_publish` fail loudly before
    /// storing anything). A CREATE whose intervening records cannot
    /// be replayed faithfully (a lifecycle record naming the table,
    /// an unsupported record touching it, an undecodable frame, a
    /// divergent append) is an `Err`: loud, never a partial publish.
    /// The leader's refresh path emits only the CREATE, one APPEND
    /// batch, and the PUBLISH for a staging table, so anything else
    /// naming it between CREATE and PUBLISH is outside the proven
    /// shape and must not be guessed at. Failure-path only: the
    /// publish hot path never scans.
    fn reconstruct_matview_staging_for_publish(
        &self,
        table: &str,
        publish_seq: u64,
    ) -> Result<Option<Arc<TableHandle>>> {
        let Some((handle, create_seq)) = self.reconstruct_matview_staging_table(table, publish_seq)
        else {
            return Ok(None);
        };
        // The CREATE handle is registered (empty). Replay the WAL
        // forward from that CREATE to just before the publish,
        // applying this table's APPENDs under their original seqs
        // and publishing each record's visible watermarks as the
        // ordinary apply path did. Streaming (no collection): an
        // error unregisters the partial build so no half-replayed
        // staging table stays registered.
        let replay = (|| -> Result<usize> {
            let state = self
                .replication()
                .ok_or_else(|| Error::LogGap("staging reconstruction without repl state".into()))?;
            let wal = state
                .wal()
                .ok_or_else(|| Error::LogGap("staging reconstruction without WAL".into()))?;
            let mut seen_create = false;
            let mut replayed_rows: usize = 0;
            let mut seq = create_seq;
            while seq < publish_seq {
                let hi = (seq + 511).min(publish_seq - 1);
                let frames = wal.read_range_raw(seq, hi).map_err(|e| {
                    Error::LogGap(format!("staging replay read {table:?} at {seq}: {e}"))
                })?;
                if frames.is_empty() {
                    return Err(Error::LogGap(format!(
                        "staging replay for {table:?}: WAL range {seq}..={hi} is empty \
                         before publish at {publish_seq}"
                    )));
                }
                let mut last_seq = seq;
                for frame in &frames {
                    let rec = crate::repl::log::decode_frame_bytes(frame)
                        .map_err(|e| {
                            Error::LogGap(format!(
                                "staging replay for {table:?}: undecodable WAL frame \
                                 in {seq}..={hi}: {e}"
                            ))
                        })?
                        .ok_or_else(|| {
                            Error::LogGap(format!(
                                "staging replay for {table:?}: empty WAL frame in {seq}..={hi}"
                            ))
                        })?;
                    last_seq = rec.seq;
                    let entries: Vec<&RecordKind> = match &rec.kind {
                        RecordKind::Batch { entries } => entries.iter().collect(),
                        other => vec![other],
                    };
                    let mut targets: Vec<(Date, usize)> = Vec::new();
                    for entry in entries {
                        match entry {
                            RecordKind::CreateTable { name, .. } if name == table => {
                                if seen_create {
                                    return Err(Error::LogGap(format!(
                                        "staging replay for {table:?}: second CREATE_TABLE \
                                         at seq {} before publish at {publish_seq}",
                                        rec.seq
                                    )));
                                }
                                seen_create = true;
                            }
                            RecordKind::Append {
                                table: t,
                                date,
                                start_row,
                                columns,
                            } if t == table => {
                                if !seen_create {
                                    continue;
                                }
                                if let Some((_, d, rows)) =
                                    self.apply_append(t, *date, *start_row, columns, rec.seq)?
                                {
                                    replayed_rows += rows.saturating_sub(
                                        match targets.iter().find(|(td, _)| *td == d) {
                                            Some((_, prev)) => *prev,
                                            None => 0,
                                        },
                                    );
                                    match targets.iter_mut().find(|(td, _)| *td == d) {
                                        Some((_, prev)) => *prev = (*prev).max(rows),
                                        None => targets.push((d, rows)),
                                    }
                                }
                            }
                            _ => {
                                let mut names: Vec<&str> = Vec::new();
                                record_table_names(entry, &mut names);
                                if seen_create && names.contains(&table) {
                                    return Err(Error::LogGap(format!(
                                        "staging replay for {table:?}: unsupported record \
                                         at seq {} naming the staging table between its \
                                         CREATE and publish at {publish_seq}; refusing a \
                                         partial reconstruction",
                                        rec.seq
                                    )));
                                }
                            }
                        }
                    }
                    if !targets.is_empty() {
                        handle.publish_visible_batch_at(&targets, rec.seq);
                    }
                }
                if last_seq < hi {
                    return Err(Error::LogGap(format!(
                        "staging replay for {table:?}: WAL range {seq}..={hi} yielded \
                         frames only through {last_seq} before publish at {publish_seq}"
                    )));
                }
                seq = hi + 1;
            }
            if !seen_create {
                return Err(Error::LogGap(format!(
                    "staging replay for {table:?}: CREATE_TABLE not found in WAL \
                     before publish at {publish_seq}"
                )));
            }
            Ok(replayed_rows)
        })();
        match replay {
            Ok(rows) => {
                crate::log_line!(
                    "[repl] reconstructed matview staging table {table:?} for publish \
                     at seq {publish_seq} (restart orphan sweep had removed it after \
                     its APPENDs applied; replayed {rows} WAL rows)"
                );
                Ok(self.lookup_table(table).ok().or(Some(handle)))
            }
            Err(e) => {
                let _ = self.remove_table(table);
                Err(e)
            }
        }
    }

    /// Positionally apply one Append. Returns the publish target
    /// `(handle, date, visible_rows)` for the caller to publish
    /// after the whole record applied (see
    /// `apply_log_record_inner`), or `None` when nothing was
    /// appended. All position arithmetic is PHYSICAL: intra-record
    /// appends to the same partition (physical but unpublished)
    /// must chain, and overlap verification reads physical rows.
    /// Feed the checkpoint byte-bound trigger (#397 Step 1b, plan
    /// §8): approximate the on-disk bytes this append landed and add
    /// them to the state's dirty-bytes counter. O(columns) in
    /// vector lengths (plus symbol string lengths), never per-row IO.
    pub(super) fn record_append_dirty(&self, columns: &[ColumnData]) {
        let Some(state) = self.replication() else {
            return;
        };
        let mut bytes: u64 = 0;
        for col in columns {
            let width = col.width() as u64;
            bytes += (col.len() as u64) * if width == 0 { 24 } else { width };
            if let ColumnData::SymbolStr(values) = col {
                bytes += values
                    .iter()
                    .map(|v| v.as_ref().map_or(0, |s| s.len() as u64))
                    .sum::<u64>();
            }
        }
        if bytes > 0 {
            state.record_checkpoint_dirty_bytes(bytes);
        }
    }

    /// Intern every symbol string in `columns` in the leader's
    /// original order (column-major over the whole record, exactly
    /// as `Table::materialize` interns on first apply), returning the
    /// dictionary indexes per column (`None` entries for non-symbol
    /// columns). Re-interning a symbol whose dictionary tail was
    /// lost to a crash re-appends it — at its original index when
    /// replay proceeds in log order — which is what heals dict-loss
    /// during replay; verification then compares those indexes
    /// against the stored column.
    pub(crate) fn intern_record_symbols(
        &self,
        columns: &[ColumnData],
        schema: &[crate::types::ColumnDef],
    ) -> Result<Vec<Option<Vec<u32>>>> {
        let mut out = Vec::with_capacity(columns.len());
        for (ci, col) in columns.iter().enumerate() {
            // Declared TEXT/VARCHAR on a disk table (issue #226):
            // never interned, on leader or follower. `None` here
            // means "written as strings" (see `record_row_keys`).
            let text_var = matches!(self.backend(), Backend::Disk { .. })
                && schema.get(ci).is_some_and(|d| d.is_text_var_column());
            match col {
                ColumnData::SymbolStr(_) if text_var => out.push(None),
                ColumnData::SymbolStr(values) => {
                    let mut idxs = Vec::with_capacity(values.len());
                    for v in values {
                        match v {
                            Some(s) => idxs.push(match self.backend() {
                                Backend::Disk { db } => db.intern_symbol(s)?,
                                Backend::Mem { symbols } => symbols.intern(s)?,
                            }),
                            None => idxs.push(SYMBOL_NULL),
                        }
                    }
                    out.push(Some(idxs));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    /// Make replay-healed dictionary entries durable (disk backend;
    /// a dirty-check no-op when nothing was re-interned).
    pub(crate) fn flush_replayed_symbols(&self) -> Result<()> {
        match self.backend() {
            Backend::Disk { db } => db.flush(),
            Backend::Mem { .. } => Ok(()),
        }
    }

    /// In-memory arm of [`Self::verify_overlapping_prefix`]: one
    /// partitions read guard covers the parted-index probe and
    /// every row read. A mem seal permutes the columns and
    /// publishes its parted index under the partitions write lock
    /// (see `MemTable::seal_partition`), so the guard makes the
    /// probe + reads atomic against a seal publish (#224).
    pub(super) fn verify_overlapping_prefix_mem<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        divergent: &F,
    ) -> Result<()> {
        let guard = handle
            .mem_guard()
            .ok_or_else(|| Error::CorruptLog("internal: mem table without mem guard".into()))?;
        let cols = guard.get(&date).ok_or_else(|| {
            Error::CorruptLog(format!(
                "internal: overlapping Append to absent mem partition {date}"
            ))
        })?;
        let sealed = self.sealed_parted_index_mem(handle, date)?;
        overlap_verify_pause_after_probe();
        if let Some((cluster_idx, pi)) = sealed {
            let body_rows = pi.body_rows();
            if body_rows > 0 && (body_rows as u64) > start_row {
                return self.verify_sealed_overlap_mem(
                    handle,
                    cols,
                    start_row,
                    overlap,
                    record_keys,
                    cluster_idx,
                    &pi,
                    divergent,
                );
            }
        }
        let lo = start_row as usize;
        for (i, rec) in record_keys.iter().enumerate().take(overlap) {
            let mut row = Vec::with_capacity(cols.len());
            for col in cols.iter() {
                row.push(mem_cell_key(col, lo + i)?);
            }
            if row != *rec {
                return Err(divergent(format!(
                    "record row {i} {:?} != stored row {} {:?}",
                    rec,
                    lo + i,
                    row
                )));
            }
        }
        Ok(())
    }

    /// Sealed probe for an in-memory table, mirroring
    /// [`Self::sealed_parted_index_compute`]: only a configured
    /// cluster column seals a mem partition.
    fn sealed_parted_index_mem(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        let Some(col) = handle.cluster_by() else {
            return Ok(None);
        };
        let schema = handle.schema();
        let Some(idx) = schema.iter().position(|c| c.name == col) else {
            return Err(Error::CorruptLog(format!(
                "cluster column {col:?} not in schema of {:?}",
                handle.name()
            )));
        };
        Ok(handle.parted_index_for(date)?.map(|pi| (idx, pi)))
    }

    /// The one physical snapshot a disk verification reads
    /// (#224): in startup replay, the cached snapshot (invalidated
    /// per-partition when an apply lands rows and wholesale at
    /// non-append-only records); live, a fresh pinned physical
    /// snapshot. Either way the returned partition is
    /// generation-pinned for the whole verification.
    pub(super) fn verify_partition_snapshot(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Arc<Partition>> {
        if replay_verify_enabled() {
            let key = replay_cache_key(handle, date);
            return REPLAY_VERIFY_CACHE.with(|c| {
                let mut guard = c.borrow_mut();
                let map = guard.as_mut().expect("replay verify cache enabled");
                if map.len() >= 32 && !map.contains_key(&key) {
                    map.clear();
                }
                let entry = map.entry(key).or_insert(ReplayVerifyEntry {
                    count: None,
                    pi: None,
                    snap: None,
                });
                if entry.snap.is_none() {
                    entry.snap = Some(handle.disk_snapshot_physical(date)?);
                }
                Ok(Arc::clone(
                    &entry.snap.as_ref().expect("snapshot just stored").partition,
                ))
            });
        }
        Ok(handle.disk_snapshot_physical(date)?.partition)
    }

    /// Sealed probe against ONE already-acquired partition
    /// snapshot (#224), mirroring
    /// [`Self::sealed_parted_index_compute`] but reading the
    /// parted index from `part` itself — never a second snapshot
    /// acquisition that a concurrent seal publish could straddle.
    pub(super) fn sealed_parted_index_in_partition(
        &self,
        handle: &Arc<TableHandle>,
        part: &Partition,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        let schema = handle.schema();
        let idx_of = |name: &str| schema.iter().position(|c| c.name == name);
        if let Some(col) = handle.cluster_by() {
            let Some(idx) = idx_of(col) else {
                return Err(Error::CorruptLog(format!(
                    "cluster column {col:?} not in schema of {:?}",
                    handle.name()
                )));
            };
            return Ok(part.parted_index(col)?.map(|pi| (idx, pi)));
        }
        if let Some((col, pi)) = part.cluster_parted_index()? {
            let Some(idx) = idx_of(&col) else {
                return Err(Error::CorruptLog(format!(
                    "cluster column {col:?} not in schema of {:?}",
                    handle.name()
                )));
            };
            return Ok(Some((idx, pi)));
        }
        Ok(None)
    }

    /// Sealed-prefix verification split at `body_rows` (disk arm):
    /// the body part goes to `verify_sealed_body`; the tail part
    /// (record rows claiming positions `>= body_rows`) must match
    /// the stored tail positionally, exactly like the unsealed
    /// branch. Every read comes from the ONE pinned snapshot the
    /// caller already probed (#224) — the sealed body being
    /// verified may include rows appended earlier in this record,
    /// which the physical snapshot includes.
    pub(super) fn verify_sealed_overlap_disk<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        part: &Partition,
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        cluster_idx: usize,
        pi: &Arc<PartedIndex>,
        divergent: &F,
    ) -> Result<()> {
        let body_rows = pi.body_rows();
        let start = start_row as usize;
        debug_assert!(start < body_rows);
        let body_overlap = overlap.min(body_rows - start);
        let schema = handle.schema();
        let slices: Vec<ColumnSlice<'_>> = schema
            .iter()
            .map(|def| part.column(&def.name))
            .collect::<Result<Vec<_>>>()?;
        let row_key = |r: usize| -> Result<Vec<CellKey>> {
            let mut row = Vec::with_capacity(slices.len());
            for slice in &slices {
                row.push(slice_cell_key(slice, r)?);
            }
            Ok(row)
        };
        if overlap > body_overlap {
            for (k, rec) in record_keys[body_overlap..].iter().enumerate() {
                let stored = row_key(body_rows + k)?;
                if stored != *rec {
                    return Err(divergent(format!(
                        "record row {} {:?} != stored tail row {} {:?}",
                        body_overlap + k,
                        rec,
                        body_rows + k,
                        stored
                    )));
                }
            }
        }
        if body_overlap == 0 {
            return Ok(());
        }
        let body_keys = &record_keys[..body_overlap];
        let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
        let ts_at = |r: usize| -> Result<i64> {
            match ts_idx {
                Some(ti) => match slice_cell_key(&slices[ti], r)? {
                    CellKey::Int(v) => Ok(v),
                    other => Err(divergent(format!(
                        "stored timestamp cell at row {r} is {other:?}, not an integer"
                    ))),
                },
                None => Err(divergent(
                    "internal: timestamp probe on a schema without a timestamp column".to_string(),
                )),
            }
        };
        self.verify_sealed_body(
            body_keys,
            &row_key,
            &ts_at,
            cluster_idx,
            ts_idx,
            pi,
            divergent,
        )
    }

    /// Sealed-prefix verification split at `body_rows` (mem arm):
    /// like [`Self::verify_sealed_overlap_disk`] but reading the
    /// caller's guard-held columns, so probe and rows stay atomic
    /// against a mem seal publish (#224).
    fn verify_sealed_overlap_mem<F: Fn(String) -> Error>(
        &self,
        handle: &Arc<TableHandle>,
        cols: &[MemColumn],
        start_row: u64,
        overlap: usize,
        record_keys: &[Vec<CellKey>],
        cluster_idx: usize,
        pi: &Arc<PartedIndex>,
        divergent: &F,
    ) -> Result<()> {
        let body_rows = pi.body_rows();
        let start = start_row as usize;
        debug_assert!(start < body_rows);
        let body_overlap = overlap.min(body_rows - start);
        let row_key = |r: usize| -> Result<Vec<CellKey>> {
            let mut row = Vec::with_capacity(cols.len());
            for col in cols.iter() {
                row.push(mem_cell_key(col, r)?);
            }
            Ok(row)
        };
        if overlap > body_overlap {
            for (k, rec) in record_keys[body_overlap..].iter().enumerate() {
                let stored = row_key(body_rows + k)?;
                if stored != *rec {
                    return Err(divergent(format!(
                        "record row {} {:?} != stored tail row {} {:?}",
                        body_overlap + k,
                        rec,
                        body_rows + k,
                        stored
                    )));
                }
            }
        }
        if body_overlap == 0 {
            return Ok(());
        }
        let body_keys = &record_keys[..body_overlap];
        let ts_idx = handle.schema().iter().position(|c| c.is_timestamp_column());
        let ts_at = |r: usize| -> Result<i64> {
            match ts_idx {
                Some(ti) => match mem_cell_key(&cols[ti], r)? {
                    CellKey::Int(v) => Ok(v),
                    other => Err(divergent(format!(
                        "stored timestamp cell at row {r} is {other:?}, not an integer"
                    ))),
                },
                None => Err(divergent(
                    "internal: timestamp probe on a schema without a timestamp column".to_string(),
                )),
            }
        };
        self.verify_sealed_body(
            body_keys,
            &row_key,
            &ts_at,
            cluster_idx,
            ts_idx,
            pi,
            divergent,
        )
    }

    /// Owned comparable keys for stored rows `range` of one pinned
    /// disk partition snapshot (#224). Symbol cells compare by
    /// dictionary index — the record side was interned through the
    /// same dictionary, so a healed dictionary makes the indexes
    /// directly comparable. In startup replay the caller passes
    /// the replay cache's snapshot (invalidated per-partition when
    /// an apply lands rows and cleared wholesale at
    /// non-append-only records; see the cache notes above), so the
    /// snapshot is built once per unchanged partition and reused
    /// across records.
    pub(super) fn row_keys_from_partition(
        part: &Partition,
        schema: &[crate::types::ColumnDef],
        range: Range<usize>,
    ) -> Result<Vec<Vec<CellKey>>> {
        let slices: Vec<ColumnSlice<'_>> = schema
            .iter()
            .map(|def| part.column(&def.name))
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(range.end.saturating_sub(range.start));
        for r in range {
            let mut row = Vec::with_capacity(slices.len());
            for slice in &slices {
                row.push(slice_cell_key(slice, r)?);
            }
            out.push(row);
        }
        Ok(out)
    }

    /// Wait for the configured ack mode for `seq` (leader write path).
    pub(crate) fn wait_ack_mode(&self, seq: u64) -> Result<()> {
        // Record capture: ack waits happen at the atomic flush.
        if crate::sql::keyed::capture_active() {
            return Ok(());
        }
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(()),
        };
        match state.config().ack_mode {
            super::super::state::AckMode::Local => Ok(()),
            super::super::state::AckMode::Replicas(n) => {
                let timeout =
                    std::time::Duration::from_millis(state.config().ack_timeout_ms.max(1));
                if state.wait_for_replica_acks(seq, n, timeout) {
                    Ok(())
                } else {
                    // Logged and applied locally (#688): the client
                    // must check before retrying, so this is an
                    // unknown outcome (40003), not a generic XX000.
                    Err(Error::OutcomeUnknown(format!(
                        "ack-mode replicas={n} timeout after {}ms waiting for seq {seq}; \
                         the record is logged and applied locally but was not acknowledged \
                         by enough replicas; check whether the write applied before \
                         retrying",
                        state.config().ack_timeout_ms
                    )))
                }
            }
        }
    }

    /// Promote this node to leader: bump persisted term and log TermStart.
    pub fn promote(&self) -> Result<u64> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        if state.is_raft_mode() {
            return Err(Error::Repl(
                "manual promote is disabled in raft mode; leader election is automatic".into(),
            ));
        }
        if state.needs_snapshot() {
            return Err(Error::Repl(
                "cannot promote while a layout fence requires a snapshot resync".into(),
            ));
        }
        let _barrier = state.pipeline_barrier_begin()?;
        let _lock = self.repl_write_lock().lock();
        let term = state.bump_term()?;
        state.set_role(crate::repl::Role::Leader)?;
        if state.wal().is_some() {
            let wal = state
                .wal()
                .ok_or_else(|| Error::Repl("wal missing".into()))?;
            // Drop any appended-but-unapplied tail (a follower frame
            // racing this promotion): appending TermStart at
            // wal_last+1 and applying it would jump `applied_seq`
            // over those records, silently skipping their data
            // while keeping their seqs — acked-looking history with
            // holes. Truncating reuses the seqs from applied+1;
            // this node never acked the tail (ack follows apply),
            // and peers rejoining under the probe resync if their
            // history differs at the reused seqs.
            let applied = state.applied_seq();
            if wal.last_seq() > applied {
                wal.truncate_after(applied)?;
            }
            let record = wal.append(RecordKind::TermStart { term }, term)?;
            self.apply_log_record_inner(&record, true)?;
            // The old leader's clients are gone.
            self.abort_open_txs()?;
        }
        Ok(term)
    }

    /// Demote this node to replica following `leader_addr` (persisted).
    pub fn demote(&self, leader_addr: Option<String>) -> Result<()> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        if state.is_raft_mode() {
            return Err(Error::Repl(
                "manual demote is disabled in raft mode; leader election is automatic".into(),
            ));
        }
        let _barrier = state.pipeline_barrier_begin()?;
        let _lock = self.repl_write_lock().lock();
        if let Some(a) = leader_addr {
            state.set_leader_addr(Some(a))?;
        }
        state.set_role(crate::repl::Role::Replica)?;
        Ok(())
    }

    /// Close one partition through the log (leader) or directly (standalone).
    pub fn close_partition(&self, table: &str, date: Date) -> Result<()> {
        // Validate BEFORE logging/proposing: the table must exist,
        // and a clustered disk partition's effective cluster column
        // must be usable (close seals first). Otherwise the record
        // would be logged and then fail on every apply/replay.
        let handle = self.lookup_table(table)?;
        if !handle.is_in_memory() {
            if let Some(col) = handle.seal_column_for_date(date) {
                handle.validate_seal_column(&col)?;
            }
        }
        #[cfg(feature = "server")]
        if let Some(rt) = self.raft_runtime() {
            let _gate = rt.lock_write_gate();
            // Drain pipelined appends + clear positional counters
            // before the serial close proposes (Phase 7b barrier).
            let state = self
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            rt.propose_blocking(vec![RecordKind::ClosePartition {
                table: table.to_string(),
                date,
            }])?;
            return Ok(());
        }
        if let Some(state) = self.replication() {
            if state.wal().is_some() {
                let _barrier = state.pipeline_barrier_begin()?;
                let _lock = self.repl_write_lock().lock();
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                let record = self.log_and_apply_locked(RecordKind::ClosePartition {
                    table: table.to_string(),
                    date,
                })?;
                self.wait_ack_mode(record.seq)?;
                return Ok(());
            }
        }
        let handle = self.lookup_table(table)?;
        handle.close_partition_date(date)
    }

    /// Type helper retained for schema validation in apply.
    #[allow(dead_code)]
    fn _schema_types(&self, schema: &[crate::types::ColumnDef]) -> Vec<ColumnType> {
        schema.iter().map(|c| c.ty).collect()
    }
}
