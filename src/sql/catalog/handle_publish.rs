use super::*;

/// Writer-preferring read/write gate for atomic publish (design
/// §3.6). Readers share; the (brief) publisher takes it exclusively.
/// Once a writer is QUEUED, new readers block instead of barging in
/// ahead of it: on Windows `SRWLOCK` (std `RwLock`) a steady stream
/// of staggered readers can starve a waiting writer indefinitely —
/// measured in the Raft visibility test, where three polling
/// readers repeatedly delayed the state-machine apply's publish
/// under parallel-suite load until entry replies timed out far
/// downstream. Writers among themselves are not FIFO (publishers
/// are effectively serialized upstream: standalone by
/// `commit_lock`, replicated by the apply order), but every queued
/// writer eventually wins ahead of any new reader.
pub(crate) struct PublishGate {
    state: Mutex<PublishGateState>,
    available: Condvar,
}

#[derive(Default)]
pub(super) struct PublishGateState {
    readers: usize,
    writer_active: bool,
    pub(super) writers_waiting: usize,
}

/// Shared (read) hold on a [`PublishGate`]; released on drop.
pub(super) struct PublishReadGuard<'a> {
    gate: &'a PublishGate,
}

/// Exclusive (write) hold on a [`PublishGate`]; released on drop.
pub(crate) struct PublishWriteGuard<'a> {
    gate: &'a PublishGate,
}

impl PublishGate {
    pub(super) fn new() -> Self {
        PublishGate {
            state: Mutex::new(PublishGateState::default()),
            available: Condvar::new(),
        }
    }

    /// Lock the gate state, recovering the guard if a previous
    /// holder panicked (same poison discipline as [`crate::lock`]).
    pub(super) fn lock_state(&self) -> std::sync::MutexGuard<'_, PublishGateState> {
        crate::lock(&self.state)
    }

    fn wait<'a>(
        &self,
        guard: std::sync::MutexGuard<'a, PublishGateState>,
    ) -> std::sync::MutexGuard<'a, PublishGateState> {
        match self.available.wait(guard) {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Acquire a shared hold, blocking while a writer is active OR
    /// waiting (writer preference — no reader barging).
    pub(super) fn read(&self) -> PublishReadGuard<'_> {
        let mut state = self.lock_state();
        while state.writer_active || state.writers_waiting > 0 {
            state = self.wait(state);
        }
        state.readers += 1;
        PublishReadGuard { gate: self }
    }

    /// Acquire the exclusive hold, blocking until all current
    /// readers drain and any earlier writer finishes.
    pub(crate) fn write(&self) -> PublishWriteGuard<'_> {
        let mut state = self.lock_state();
        state.writers_waiting += 1;
        while state.writer_active || state.readers > 0 {
            state = self.wait(state);
        }
        state.writers_waiting -= 1;
        state.writer_active = true;
        PublishWriteGuard { gate: self }
    }
}

impl Drop for PublishReadGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock_state();
        state.readers -= 1;
        if state.readers == 0 {
            // Wake a queued writer (readers cannot barge ahead of
            // it); harmless when nobody waits.
            self.gate.available.notify_all();
        }
    }
}

impl Drop for PublishWriteGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock_state();
        state.writer_active = false;
        self.gate.available.notify_all();
    }
}

/// RAII wrapper around a per-table commit/delete guard that registers
/// the holder with the runtime watchdog (`crate::rt_watchdog`) for its
/// whole lifetime and unregisters on drop.  Guards are used purely as
/// RAII tokens at every call site (held, option-wrapped, vec-collected,
/// explicitly dropped — never inspected), so the wrapper is a drop-in
/// replacement for the raw `parking_lot` guard while making the holder
/// of a wedged guard identifiable by kind, table, thread and site.
pub(crate) struct TrackedGuard<'a> {
    inner: parking_lot::ReentrantMutexGuard<'a, ()>,
    pub(super) id: u64,
}

impl<'a> std::ops::Deref for TrackedGuard<'a> {
    type Target = parking_lot::ReentrantMutexGuard<'a, ()>;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Drop for TrackedGuard<'_> {
    fn drop(&mut self) {
        crate::rt_watchdog::unregister_guard(self.id);
    }
}

/// #414 live-cut invariant (see `TableHandle::truncate_partition_date`):
/// refuse `keep_rows < W`, where `W` is this handle's published
/// (visible) row count for `date` when one has been published.
/// An absent entry means no reader ever snapshot this partition
/// through this handle, so there is no published watermark to
/// strand; the lazy-load in `visible_count` would only restate
/// the physical length, which a legitimate rollback of an
/// unpublished tail is exactly entitled to cut below.
///
/// This is a returned error, deliberately NOT a panic (#414
/// production-hit review): a panic here unwinds through rollback
/// cleanup that callers only complete on the `Err` path
/// (auto-seal holds, WAL poison/outcome-unknown handling) and
/// kills the connection or SM-apply task; the locks themselves
/// would survive (`crate::lock` recovers poison, the publish
/// gate guard drops cleanly), but the torn caller state would
/// not. `Err` keeps the refusal loud (callers poison/log) with
/// the partition untouched — the check runs before any cut.
pub(super) fn check_live_cut_above_published(
    disk: &DiskTable,
    table: &str,
    date: Date,
    keep_rows: u64,
) -> Result<()> {
    if let Some(w) = crate::lock(&disk.visible).get(&date).copied() {
        if keep_rows < w as u64 {
            return Err(Error::CorruptColumnFile(format!(
                "#414: live cut to {keep_rows} rows goes below the published \
                 row count {w} for table {table:?} partition {date}; cuts below \
                 the published watermark are boot-only (previous incarnation \
                 drained, no mapping exists) and must use \
                 truncate_partition_date_at_boot"
            )));
        }
    }
    Ok(())
}

impl TableHandle {
    /// Copy a shadow's partition image into this live in-memory handle
    /// (explicit-transaction COMMIT).
    pub(crate) fn publish_mem_shadow(&self, shadow: &TableHandle) -> Result<()> {
        let (TableKind::Mem(dst), TableKind::Mem(src)) = (&self.kind, &shadow.kind) else {
            return Err(Error::Unsupported(
                "publish_mem_shadow on a non-memory table".to_string(),
            ));
        };
        dst.replace_partitions(&self.schema, src.snapshot_partitions());
        Ok(())
    }

    /// Statement-writer serialization lock for this table (see the
    /// `commit_lock` field docs).
    #[track_caller]
    pub(crate) fn commit_guard(&self) -> TrackedGuard<'_> {
        let inner = self.commit_lock.lock();
        let id = crate::rt_watchdog::register_guard(
            "commit",
            self.name(),
            std::panic::Location::caller(),
        );
        TrackedGuard { inner, id }
    }

    /// Cancellable [`Self::commit_guard`] for statement paths
    /// (DELETE/UPDATE/COPY commits, #382 round 8): spin on
    /// `try_lock` with the same 1 ms cadence as [`Self::delete_guard`]
    /// (immediate success for the owning thread, which nested
    /// keyed/DELETE-USING reacquisitions rely on), checking the
    /// cancel token between polls. A statement cancelled — by the
    /// client or by `statement_timeout` — while queued behind a long
    /// commit-guard holder errors before touching durable state
    /// instead of waiting out the holder. With no token this is the
    /// plain blocking lock, byte-for-byte the old wait.
    #[track_caller]
    pub(crate) fn commit_guard_cancellable(
        &self,
        cancel: Option<&super::super::cancel::CancelToken>,
    ) -> Result<TrackedGuard<'_>> {
        if cancel.is_none() {
            return Ok(self.commit_guard());
        }
        loop {
            if let Some(inner) = self.commit_lock.try_lock() {
                let checked = super::super::cancel::check_token(cancel);
                if checked.is_ok() {
                    let id = crate::rt_watchdog::register_guard(
                        "commit",
                        self.name(),
                        std::panic::Location::caller(),
                    );
                    return Ok(TrackedGuard { inner, id });
                }
                drop(inner);
                checked?;
            }
            super::super::cancel::check_token(cancel)?;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Owned handle to the commit lock, for builders that must hold
    /// it only around their publish phase (compression flip).
    pub(crate) fn commit_lock_arc(&self) -> std::sync::Arc<parking_lot::ReentrantMutex<()>> {
        std::sync::Arc::clone(&self.commit_lock)
    }

    /// Non-blocking [`Self::commit_guard`]: `None` when another
    /// thread holds it (reentrant acquisition by this thread still
    /// succeeds). advice-382b §3 step 3: deferred-guard statements
    /// try-lock every guard and retry holding nothing, so no
    /// statement ever waits on another's fsync while holding one.
    #[track_caller]
    pub(crate) fn try_commit_guard(&self) -> Option<TrackedGuard<'_>> {
        let inner = self.commit_lock.try_lock()?;
        let id = crate::rt_watchdog::register_guard(
            "commit",
            self.name(),
            std::panic::Location::caller(),
        );
        Some(TrackedGuard { inner, id })
    }

    /// Non-blocking [`Self::delete_guard`]; see
    /// [`Self::try_commit_guard`].
    #[track_caller]
    pub(crate) fn try_delete_guard(&self) -> Option<TrackedGuard<'_>> {
        let inner = self.delete_lock.try_lock()?;
        let id = crate::rt_watchdog::register_guard(
            "delete",
            self.name(),
            std::panic::Location::caller(),
        );
        Some(TrackedGuard { inner, id })
    }

    /// The per-table DELETE lock (design §6.1), acquired
    /// cancellably: a statement cancelled while queued behind
    /// another DELETE errors before touching any state.
    #[track_caller]
    pub(crate) fn delete_guard(
        &self,
        cancel: Option<&super::super::cancel::CancelToken>,
    ) -> Result<TrackedGuard<'_>> {
        // `ReentrantMutex` has no timed try-lock in parking_lot 0.12;
        // spin on `try_lock` (immediate success for the owning
        // thread, which is what keyed upserts' nested UPDATEs need)
        // with the same cancellation cadence as before.
        loop {
            if let Some(inner) = self.delete_lock.try_lock() {
                super::super::cancel::check_token(cancel)?;
                let id = crate::rt_watchdog::register_guard(
                    "delete",
                    self.name(),
                    std::panic::Location::caller(),
                );
                return Ok(TrackedGuard { inner, id });
            }
            super::super::cancel::check_token(cancel)?;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Exclusive publish-gate hold (ALTER/RENAME publish, design
    /// §4.3 step 5/§4.8): blocks NEW snapshot acquisitions on this
    /// handle while generation flips / directory renames land, so a
    /// reader starting mid-publish either waits and then fails the
    /// retired-handle check, or already holds a snapshot of the old
    /// generation.
    pub(crate) fn publish_write_guard(&self) -> PublishWriteGuard<'_> {
        self.publish_gate.write()
    }

    /// Publish `rows` as the visible row count of `date` (disk tables
    /// only; in-memory tables are a no-op — their publish discipline
    /// lands with task B5, design §4.6). Monotonic, brief: the
    /// publish-write lock is held only to advance the watermark map
    /// and bump the cache generation.
    pub(crate) fn publish_visible(&self, date: Date, rows: usize) {
        self.publish_visible_batch(&[(date, rows)]);
    }

    /// Publish a whole statement's watermarks under ONE publish-write
    /// hold. This is what makes multi-partition publish atomic: a
    /// reader's grouped acquisition (one read hold) runs either
    /// entirely before the batch or entirely after it — per-partition
    /// publish acquisitions would let a reader legitimately start
    /// between partitions and observe a mixed watermark set.
    pub(crate) fn publish_visible_batch(&self, targets: &[(Date, usize)]) {
        self.publish_visible_batch_at(targets, 0);
    }

    /// As [`Self::publish_visible_batch`], but also advances the
    /// subscription cursor `publish_seq` to `seq` inside the same
    /// write hold and feeds the live ring (after the hold is released).
    /// `seq == 0` means "no durable seq" (embedded/no-WAL writes): the
    /// watermark is left unchanged and live-only seqs are allocated by
    /// [`Self::allocate_live_seq`] at the call site instead.
    pub(crate) fn publish_visible_batch_at(&self, targets: &[(Date, usize)], seq: u64) {
        self.publish_visible_batch_inner(targets, seq, true);
    }

    /// [`Self::publish_visible_batch_at`] for standalone live-only
    /// writes: allocates a process-local live seq, publishes the
    /// watermarks and advances `publish_seq` inside the same gate hold
    /// (so a baseline captured under one gate read sees exactly the
    /// commits with `seq <= publish_seq`), but does NOT feed the hub —
    /// the caller pushes the rows tick (or a seq-only/overflow marker)
    /// itself once its row payload is decided. Returns the seq.
    #[cfg(feature = "server")]
    pub(crate) fn publish_visible_batch_live(&self, targets: &[(Date, usize)]) -> u64 {
        let seq = self.allocate_live_seq();
        self.publish_visible_batch_inner(targets, seq, false);
        seq
    }

    fn publish_visible_batch_inner(&self, targets: &[(Date, usize)], seq: u64, feed_hub: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for &(date, rows) in targets {
                    disk.publish_visible_inner(date, rows);
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 && feed_hub {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            if feed_hub {
                self.subscription_hub.publish(seq);
            }
        }
    }

    /// Publish one explicit transaction's disk-DML effects on this
    /// table under ONE publish-write hold: new visible row counts for
    /// staged inserts plus tombstone and update overlay successors.
    /// Readers see either the pre-transaction table or the whole
    /// transaction's effect for this table, never a prefix.
    pub(crate) fn publish_tx_dml_batch_at(
        &self,
        visible: &[(Date, usize)],
        deleted: &[(Date, Arc<DeletedState>)],
        updated: &[(Date, Arc<UpdatedState>)],
        seq: u64,
    ) {
        if !deleted.is_empty() {
            let n: usize = deleted.iter().map(|(_, s)| s.deleted_count).sum();
            let txid = deleted.first().map_or(0, |(_, s)| s.txid);
            self.stats.record_deletes(n, txid);
        }
        if !updated.is_empty() {
            let n: usize = updated
                .iter()
                .map(|(_, s)| s.patches.first().map_or(0, |p| p.positions.len()))
                .sum();
            let txid = updated.first().map_or(0, |(_, s)| s.txid);
            self.stats.record_updates(n, txid);
        }
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for &(date, rows) in visible {
                    disk.publish_visible_inner(date, rows);
                }
                for (date, state) in deleted {
                    crate::lock(&disk.deleted).insert(*date, Some(Arc::clone(state)));
                }
                for (date, state) in updated {
                    crate::lock(&disk.updated).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Advance the subscription cursor to at least `seq` (monotonic).
    /// Data publishes call this under the publish gate write hold to
    /// stay coherent with a grouped baseline snapshot; meta-record
    /// horizon advances (apply path) only ever move it forward to a
    /// seq whose rows are already published, so the same coherence
    /// argument applies.
    pub(crate) fn advance_publish_seq(&self, seq: u64) {
        let p = &self.publish_seq;
        let mut cur = p.load(std::sync::atomic::Ordering::Relaxed);
        while cur < seq {
            match p.compare_exchange_weak(
                cur,
                seq,
                std::sync::atomic::Ordering::Release,
                std::sync::atomic::Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Current subscription cursor value (may be read without the gate;
    /// a coherent `(rows, seq)` pair requires
    /// [`Self::baseline_snapshot`]).
    pub(crate) fn publish_seq(&self) -> u64 {
        self.publish_seq.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Capture a coherent `(publish_seq, snapshots)` pair under ONE
    /// publish gate read hold (PUBSUB design §6.3). Callers must use
    /// this helper rather than taking two separate holds, which would
    /// reopen the baseline/replay straddle window.
    ///
    /// Retained for in-band baseline emission (PUBSUB §6.3 follow-up);
    /// v1 subscriptions with a stale cursor fail explicitly instead of
    /// silently skipping rows, so this coherent-scan primitive is not
    /// yet on the live path.
    #[allow(dead_code)]
    pub(crate) fn baseline_snapshot(&self, dates: &[Date]) -> Result<(u64, Vec<DiskSnapshot>)> {
        self.check_not_retired()?;
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                self.check_not_retired()?;
                let seq = self.publish_seq.load(std::sync::atomic::Ordering::Acquire);
                let mut out = Vec::with_capacity(dates.len());
                for date in dates {
                    out.push(disk.snapshot_inner(*date, false)?);
                }
                Ok((seq, out))
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk snapshot".into(),
            )),
        }
    }

    /// Process-local seq for live-only (no durable WAL) writes. Used by
    /// `:memory:` subscriptions, which have no replay-after-restart but a
    /// monotonic in-process counter.
    #[cfg(feature = "server")]
    pub(crate) fn allocate_live_seq(&self) -> u64 {
        static LIVE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        LIVE_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
    }

    /// Whether any subscription producer is attached to this handle.
    /// Standalone writers check this under the commit lock to decide
    /// whether to decode/retain live rows at all.
    #[cfg(feature = "server")]
    pub(crate) fn has_live_subscribers(&self) -> bool {
        self.subscription_hub.subscriber_count() > 0
    }

    /// Feed a live-only (no-WAL) commit: allocate a process-local seq,
    /// advance the cursor and enqueue the decoded rows. Returns the seq.
    #[cfg(feature = "server")]
    pub(crate) fn publish_live_kind(
        &self,
        kind: super::super::subscription::TickKind,
        rows: Vec<super::super::subscription::TickRow>,
    ) -> u64 {
        let seq = self.allocate_live_seq();
        self.advance_publish_seq(seq);
        self.subscription_hub.publish_kind(seq, kind, rows);
        seq
    }

    /// Wake live-only subscribers pinned to this (about-to-be-retired /
    /// removed) handle with an `Invalidated` tick, so they emit their
    /// control row and end instead of parking forever on a dead hub.
    /// WAL-mode producers ignore hub rows and read the durable
    /// Alter/Rename/Drop record instead. Uses `publish_seq + 1` without
    /// advancing `publish_seq` (the handle is going away; a WAL seq
    /// watermark must never be overwritten by a live seq).
    #[cfg(feature = "server")]
    pub(crate) fn publish_invalidated_live(&self) {
        let seq = self.publish_seq().saturating_add(1);
        self.subscription_hub.publish_kind(
            seq,
            super::super::subscription::TickKind::Invalidated,
            Vec::new(),
        );
    }

    /// Set the visible watermark of `date` absolutely (gate-held).
    /// Used only where physical rows legitimately shrink under
    /// the watermark: vacuum-on-seal filtering tombstoned rows
    /// out of the sealed body (design §9.1) drops physical rows,
    /// so the watermark must drop by exactly the tombstoned count
    /// below it — `visible > physical` would otherwise (and does,
    /// loudly, in snapshot acquisition) read as corruption.
    pub(crate) fn set_visible_count(&self, date: Date, rows: usize) {
        if let TableKind::Disk(disk) = &self.kind {
            let _gate = self.publish_gate.write();
            disk.set_visible_inner(date, rows);
        }
    }

    /// Like [`Self::set_visible_count`] but for callers already
    /// holding the publish-write gate (the bg-seal publish path,
    /// which holds it across flip + invalidate + adjust so a
    /// snapshot acquisition can never straddle the flip).
    pub(crate) fn set_visible_count_gated(&self, date: Date, rows: usize) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.set_visible_inner(date, rows);
        }
    }

    /// Publish a whole DELETE statement's tombstone states under
    /// ONE publish-write hold (design §4.3/§6.2 step 5): a reader's
    /// grouped snapshot acquisition runs either entirely before
    /// the batch (pre-delete state pinned) or entirely after it,
    /// so no reader ever observes a prefix of a DELETE (§2.3).
    /// `visible` never moves — DELETE changes no physical counts.
    pub(crate) fn publish_deleted_batch(&self, targets: &[(Date, Arc<DeletedState>)]) {
        self.publish_deleted_batch_at(targets, 0);
    }

    /// As [`Self::publish_deleted_batch`], advancing `publish_seq` and
    /// feeding the live ring at the delete commit's durable seq (PUBSUB
    /// design §9 DELETE consistency).
    pub(crate) fn publish_deleted_batch_at(&self, targets: &[(Date, Arc<DeletedState>)], seq: u64) {
        let deleted: usize = targets.iter().map(|(_, s)| s.deleted_count).sum();
        let txid = targets.first().map_or(0, |(_, s)| s.txid);
        self.stats.record_deletes(deleted, txid);
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for (date, state) in targets {
                    crate::lock(&disk.deleted).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Publish a whole UPDATE statement's overlay states under ONE
    /// publish-write hold (UPDATE design §4.3): a reader's grouped
    /// snapshot acquisition runs either entirely before the batch
    /// (pre-update image pinned) or entirely after it, so no reader
    /// ever observes a prefix of an UPDATE (§2.3). `visible` never
    /// moves — UPDATE changes no physical counts.
    pub(crate) fn publish_updated_batch(&self, targets: &[(Date, Arc<UpdatedState>)]) {
        self.publish_updated_batch_at(targets, 0);
    }

    /// As [`Self::publish_updated_batch`], advancing `publish_seq` and
    /// feeding the live ring at the update commit's durable seq.
    pub(crate) fn publish_updated_batch_at(&self, targets: &[(Date, Arc<UpdatedState>)], seq: u64) {
        let updated: usize = targets
            .iter()
            .map(|(_, s)| s.patches.first().map_or(0, |p| p.positions.len()))
            .sum();
        let txid = targets.first().map_or(0, |(_, s)| s.txid);
        self.stats.record_updates(updated, txid);
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for (date, state) in targets {
                    crate::lock(&disk.updated).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Current seeded `updated`-overlay map entry for `date`
    /// (`None` = no entry; `Some(None)` = entry present, no overlay).
    /// Used by the record-capture undo path (see `sql::keyed`) to
    /// snapshot and later restore the exact pre-statement entry.
    pub(crate) fn updated_entry(
        &self,
        date: Date,
    ) -> Option<Option<std::sync::Arc<crate::partition::UpdatedState>>> {
        match &self.kind {
            TableKind::Disk(disk) => crate::lock(&disk.updated).get(&date).cloned(),
            TableKind::Mem(_) => None,
        }
    }

    /// Restore a seeded `updated`-overlay entry previously taken with
    /// [`Self::updated_entry`] (removing the entry when `prev` is
    /// `None`). Takes the publish-write gate so grouped snapshots
    /// observe the restore atomically.
    pub(crate) fn restore_updated_entry(
        &self,
        date: Date,
        prev: Option<Option<std::sync::Arc<crate::partition::UpdatedState>>>,
    ) {
        if let TableKind::Disk(disk) = &self.kind {
            let _gate = self.publish_gate.write();
            let mut map = crate::lock(&disk.updated);
            match prev {
                Some(entry) => {
                    map.insert(date, entry);
                }
                None => {
                    map.remove(&date);
                }
            }
        }
    }

    /// Whether any partition of this (disk) table carries a live
    /// tombstone pointer with at least one deleted row. Retained for
    /// diagnostics: ALTER/REPAIR no longer refuse while this holds
    /// (they carry committed tombstones forward, design §22.2).
    #[allow(dead_code)]
    pub(crate) fn has_live_tombstones(&self) -> Result<bool> {
        if self.is_in_memory() {
            return Ok(false);
        }
        let dates = self.list_dates()?;
        for snap in self.disk_snapshots_grouped(&dates) {
            let snap = snap?;
            if snap.deleted.as_ref().is_some_and(|s| s.deleted_count > 0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Live row count from this handle's in-memory published
    /// watermarks and seeded tombstone states only — no snapshot
    /// construction and no column-file stats. Explicit-tx BEGIN
    /// needs a per-table count for every table on every BEGIN, and
    /// snapshotting each partition there made a one-row transaction
    /// pay milliseconds of file I/O at its BEGIN statement before
    /// any row was staged (measured ~0.9 ms median at 10M rows,
    /// #230). Partitions with no seeded watermark count 0: they
    /// were empty or absent when this handle was seeded, and any
    /// later append publishes a watermark here. Tombstones come
    /// from the seeded deleted states (loaded at handle creation,
    /// maintained by every delete publish, and carried across
    /// ALTER/RENAME handle swaps by `seed_deleted_map`). If a
    /// visible partition has NO seeded tombstone entry at all
    /// (not yet loaded), the fast sum cannot know its deletions,
    /// so this falls back to the exact [`Self::row_count_total`]
    /// for the whole table rather than overstating — exactness
    /// first, speed on every seeded handle (the common case).
    /// The count feeds only the `n_live_tup` estimate correction
    /// at ROLLBACK, whose after-count is also exact.
    pub(crate) fn live_row_count_fast(&self) -> usize {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                guard
                    .values()
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .sum()
            }
            TableKind::Disk(disk) => {
                // Clone both maps, then sum lock-free: no nested
                // lock hold against a concurrent publish.
                let visible = crate::lock(&disk.visible).clone();
                let deleted = crate::lock(&disk.deleted).clone();
                // A visible partition with no seeded tombstone entry
                // may carry deletions we cannot see in memory (e.g. a
                // freshly swapped handle before its first snapshot, or
                // after a cache clear). Fall back to the exact count
                // (no map locks held here) instead of overstating.
                if visible.keys().any(|d| !deleted.contains_key(d)) {
                    return self.row_count_total();
                }
                let mut total = 0usize;
                for (date, &rows) in &visible {
                    let live = match deleted.get(date) {
                        Some(Some(state)) => state.live_below(rows),
                        _ => rows,
                    };
                    total = total.saturating_add(live);
                }
                total
            }
        }
    }

    /// Live (post-tombstone) row count of one partition (design
    /// §4.4): `visible − deleted_below(visible)` under the snapshot's
    /// pinned tombstone state. This is the count user-facing stats
    /// and `count(*)`-style reporting observe; [`Self::row_count_for_date`]
    /// stays the PHYSICAL published watermark for snapshot manifests,
    /// TX publish and positional replication. 0 when absent.
    pub fn live_row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(_) => self.row_count_for_date(date),
            TableKind::Disk(disk) => {
                if !disk.dates()?.contains(&date) {
                    return Ok(0);
                }
                let snap = self.disk_snapshot(date)?;
                Ok(match &snap.deleted {
                    Some(state) => state.live_below(snap.row_count),
                    None => snap.row_count,
                })
            }
        }
    }
}
