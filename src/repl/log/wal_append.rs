use super::*;

impl WalInner {
    /// Clone the writer for an off-lock fsync (#425). A failed clone
    /// (e.g. EMFILE from `try_clone`) or a missing writer while data
    /// is unsynced is a sync FAILURE: callers must route it through
    /// the same sticky-error path as a failed fsync and must not
    /// advance `synced_seq`. Mapping either to `Ok(None)` (the old
    /// `.ok()` + `None => Ok(())`) acked commits without any fsync.
    pub(super) fn clone_writer_for_sync(&self) -> std::io::Result<File> {
        if self.fault_clone {
            return Err(std::io::Error::other(
                "injected wal writer clone failure (fault_clone)",
            ));
        }
        match self.writer.as_ref() {
            Some(w) => w.try_clone(),
            None => Err(std::io::Error::other(
                "wal writer unavailable for sync: missing writer with unsynced data",
            )),
        }
    }
}

impl Wal {
    /// Tokio notification woken on every append (leader streamer waits
    /// on this instead of polling). Server feature only.
    #[cfg(feature = "server")]
    pub fn append_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }

    #[cfg(feature = "server")]
    fn notify_append_waiters(&self) {
        self.notify.notify_waiters();
    }
    #[cfg(not(feature = "server"))]
    fn notify_append_waiters(&self) {}

    /// Wake manual-mode streamer tasks so they re-check the applied
    /// watermark (a record becomes shippable when leader apply
    /// advances `applied_seq`, which does not append to the WAL).
    pub(crate) fn wake_streamers(&self) {
        self.notify_append_waiters();
    }

    /// Append a new record with the next seq. Returns the stored record.
    ///
    /// Under `WalSync::Batch` this waits (group commit) until the
    /// record's seq is fsynced before returning, so a statement that
    /// returns success is durable; concurrent committers coalesce into
    /// the fsync already in flight or the next one. Under `Always` the
    /// same group commit applies on this leader path (`append_at`
    /// keeps its inline sync). Under `None` it returns after the OS
    /// write.
    pub fn append(&self, kind: RecordKind, term: u64) -> Result<LogRecord> {
        self.append_with_leader(kind, term, 0)
    }

    /// [`Self::append`] with an explicit proposing-leader node id
    /// stamped into the v3 frame (Raft paths; manual mode uses
    /// [`Self::append`], whose leader is `0` — it has no u64 id).
    pub fn append_with_leader(
        &self,
        kind: RecordKind,
        term: u64,
        leader: u64,
    ) -> Result<LogRecord> {
        let (record, sync_mode) = {
            let mut g = self.lock();
            if g.closed {
                return Err(Error::Repl("wal is closed".into()));
            }
            let seq = g.next_seq;
            let record = LogRecord::new_with_leader(seq, term, leader, kind);
            let sync_mode = g.config.sync;
            // Phase 7b: leader-side appends group-commit under both
            // Batch and Always (the flusher fsyncs without the inner
            // lock held; concurrent committers coalesce). `append_at`
            // on the replica/Raft-storage path keeps inline sync.
            self.append_locked(&mut g, &record, false)?;
            (record, sync_mode)
        };
        if matches!(sync_mode, WalSync::Batch | WalSync::Always) {
            self.wait_synced(record.seq)?;
        }
        Ok(record)
    }

    /// Append a record WITHOUT waiting for the group fsync: write the
    /// frame, index it and notify the flusher, then return. The
    /// caller waits afterwards via [`Self::wait_synced_through`],
    /// which is what lets several committers share one fsync wave
    /// (manual group commit, the group-commit design notes).
    ///
    /// Failure semantics mirror [`Self::append`]'s append step: an
    /// error from `append_locked` may still have indexed the record
    /// (the `WalSync::Always` + `fault_fsync` path returns after
    /// indexing); callers distinguish "indexed but failed" from
    /// "nothing logged" by comparing [`Self::last_seq`] against the
    /// value before the call, exactly like `log_and_apply_locked`.
    pub fn append_no_wait(&self, kind: RecordKind, term: u64) -> Result<LogRecord> {
        self.append_no_wait_with_leader(kind, term, 0)
    }

    /// [`Self::append_no_wait`] with an explicit leader node id
    /// stamped into the v3 frame (see [`Self::append_with_leader`]).
    pub fn append_no_wait_with_leader(
        &self,
        kind: RecordKind,
        term: u64,
        leader: u64,
    ) -> Result<LogRecord> {
        let mut g = self.lock();
        if g.closed {
            return Err(Error::Repl("wal is closed".into()));
        }
        let record = LogRecord::new_with_leader(g.next_seq, term, leader, kind);
        self.append_locked(&mut g, &record, false)?;
        Ok(record)
    }

    /// Block until `synced_seq >= seq`. Errors (rather than hanging or
    /// falsely succeeding) when the background fsync failed, the
    /// segment write path is broken, or the WAL is closed first. The
    /// flusher is kicked on every timeout as a safety net; in practice
    /// appends notify it immediately and completion notifies us.
    fn wait_synced(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        loop {
            if g.synced_seq >= seq {
                return Ok(());
            }
            if g.fault_fsync {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected fsync failure (fault_fsync)",
                )));
            }
            if let Some(m) = &g.broken {
                return Err(Error::Io(std::io::Error::new(g.kind(), m.clone())));
            }
            if let Some(m) = &g.sync_error {
                return Err(Error::Io(std::io::Error::new(
                    g.kind(),
                    format!("wal fsync failed: {m}"),
                )));
            }
            if g.closed {
                return Err(Error::Repl("wal closed while waiting for sync".to_string()));
            }
            // Inline sync leader: when no fsync wave is in flight,
            // this committer runs the wave itself instead of waking
            // the flusher thread and sleeping on a condvar for it.
            // The thread-hop cost two condvar wakeups (here and back)
            // per statement — at low concurrency that dominated the
            // fsync itself. The claim is the same `sync_in_flight`
            // flag the flusher uses, the fsync runs off-lock on a
            // cloned writer, and waiters arriving mid-wave keep
            // coalescing exactly as before; a waiter whose seq lands
            // past this wave's target simply becomes the next leader.
            // Failure recording mirrors the flusher exactly (sticky
            // `sync_error`, no `synced_seq` advance, generation guard
            // against a concurrent truncate/reset).
            if matches!(g.config.sync, WalSync::Batch | WalSync::Always)
                && g.dirty_seq > g.synced_seq
                && !g.sync_in_flight
                && g.sync_error.is_none()
                && !g.fault_fsync
                && g.broken.is_none()
            {
                g.sync_in_flight = true;
                let target = g.dirty_seq;
                let generation = g.sync_generation;
                let writer_clone = g.clone_writer_for_sync();
                let presized = g.presized;
                drop(g);
                let sync_result: std::result::Result<(), std::io::Error> = match writer_clone {
                    Ok(mut w) => w
                        .flush()
                        .and_then(|()| wal_sync_mode(&w, presized))
                        .inspect(|()| crate::note_insert_fsync()),
                    Err(e) => Err(e),
                };
                let mut g2 = self.lock();
                g2.sync_in_flight = false;
                match sync_result {
                    Ok(()) => {
                        if g2.sync_generation == generation && target > g2.synced_seq {
                            g2.synced_seq = target;
                        }
                        if g2.dirty_seq <= g2.synced_seq {
                            g2.dirty = false;
                        }
                    }
                    Err(e) => {
                        if g2.sync_generation == generation && g2.sync_error.is_none() {
                            g2.fail_kind = Some(e.kind());
                            g2.sync_error = Some(e.to_string());
                        }
                    }
                }
                self.synced_wake.notify_all();
                g = g2;
                continue;
            }
            let (g2, _) = match self.synced_wake.wait_timeout(g, Duration::from_millis(100)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            // Safety kick in case the flusher missed a notification.
            self.flusher_wake.notify_one();
        }
    }

    /// Block until `seq` is durable (fsynced) under the current sync
    /// policy, group-committing through the background flusher
    /// exactly like [`Self::append`]. Errors promptly on an injected
    /// fsync fault, a sticky flusher failure, or close — never
    /// releases early. Used by the Raft log store so its appends
    /// share one off-lock fsync wave instead of taking a second,
    /// lock-held `sync_all` after the flusher's.
    pub fn wait_synced_through(&self, seq: u64) -> Result<()> {
        self.wait_synced(seq)
    }

    /// Append a record with an explicit seq (replica path). Idempotent for
    /// already-present seqs: returns Ok(false) if seq already stored with
    /// the same term.
    pub fn append_at(&self, record: &LogRecord) -> Result<bool> {
        let mut g = self.lock();
        if g.closed {
            return Err(Error::Repl("wal is closed".into()));
        }
        if record.seq < g.next_seq {
            if let Some(e) = g.index.get(record.seq) {
                if e.term != record.term || e.leader != record.leader {
                    return Err(corrupt(format!(
                        "seq {} (term,leader) mismatch: stored ({},{}), incoming ({},{})",
                        record.seq, e.term, e.leader, record.term, record.leader
                    )));
                }
                return Ok(false);
            }
            // seq < first retained (compacted away): treat as present.
            if record.seq < g.first_seq {
                return Ok(false);
            }
            return Err(Error::LogGap(format!(
                "seq {} below next {} but not retained",
                record.seq, g.next_seq
            )));
        }
        if record.seq > g.next_seq {
            return Err(Error::LogGap(format!(
                "expected seq {}, got {}",
                g.next_seq, record.seq
            )));
        }
        self.append_locked(&mut g, record, true)?;
        Ok(true)
    }

    fn append_locked(
        &self,
        g: &mut WalInner,
        record: &LogRecord,
        inline_always_sync: bool,
    ) -> Result<()> {
        if let Some(m) = &g.broken {
            return Err(Error::Io(std::io::Error::new(g.kind(), m.clone())));
        }
        // F1 (durability audit): a sticky flusher `sync_error` means
        // the tail of this WAL is NOT durable (an fsync wave failed
        // with EIO/ENOSPC and `synced_seq` never advanced past it).
        // Refuse further appends instead of growing a page-cache-only
        // tail that callers could ack as durable: the leader/Raft
        // paths surface this immediately (and `sync()` /
        // `truncate_after` / reopen clear the error), the manual
        // replica path ends its session without acking, so
        // `--ack-mode replicas=N` can never rest on unsynced bytes.
        if let Some(m) = &g.sync_error {
            return Err(Error::Io(std::io::Error::new(
                g.kind(),
                format!("wal fsync previously failed; refusing appends until sync/reopen: {m}"),
            )));
        }
        let frame = encode_frame(record)?;
        let frame_len = frame.len() as u64;
        let need_rotate = g.active_first != 0
            && g.active_len > 0
            // The index holds 4-byte frame offsets.
            && (g.active_len + frame_len > g.config.segment_bytes
                || g.active_len > u64::from(u32::MAX));
        if g.active_first == 0 || need_rotate {
            // Sync & close current before rotating. F-01: a failed
            // rotation sync must fail this append BEFORE the new
            // segment is opened or the record written — otherwise
            // the flusher would later advance `synced_seq` past the
            // never-synced sealed segment and ack the record as
            // durable when power loss can still lose it. Restore
            // the writer and fail-stop (broken) so no later append
            // can slip past the unsynced sealed segment either.
            if let Some(mut w) = g.writer.take() {
                let sync_res: std::io::Result<()> = if g.fault_fsync || g.fault_rotation_fsync {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (rotation sync)",
                    ))
                } else {
                    w.flush().and_then(|()| wal_sync_mode(&w, g.presized))
                };
                match sync_res {
                    Ok(()) => {
                        crate::note_insert_fsync();
                        drop(w);
                        // F1: a sealed segment must be byte-identical in
                        // form to what the previous binary writes: shrink
                        // its preallocated zero slack to the logical end
                        // and fsync BEFORE the successor becomes active.
                        // Only the active segment keeps a zero tail.
                        //
                        // N4 durability argument (why both rotation
                        // fsyncs are kept): the `wal_sync_mode` above
                        // makes the sealed record *bytes* durable before
                        // the successor opens (F-01: otherwise a crash
                        // could acknowledge a record that only lived in
                        // the page cache). This `sync_all` after
                        // `set_len` makes the truncate *metadata*
                        // durable; skipping it can resurrect the zero
                        // slack after a crash, breaking the sealed-format
                        // invariant. They cover different things, so
                        // neither is redundant. The `insert_fsync_count`
                        // counter records the first sync; the metadata
                        // sync is deliberately not counted (it is not an
                        // INSERT data sync). No fsync removed.
                        if g.presized {
                            let sealed = g.dir.join(segment_name(g.active_first));
                            let logical_len = g.active_len;
                            let shrink = (|| -> std::io::Result<()> {
                                let f = OpenOptions::new().write(true).open(&sealed)?;
                                f.set_len(logical_len)?;
                                f.sync_all()
                            })();
                            if let Err(e) = shrink {
                                let msg = e.to_string();
                                g.fail_kind = Some(e.kind());
                                g.sync_error = Some(format!("wal segment shrink failed: {msg}"));
                                g.broken = Some(format!("wal segment shrink failed: {msg}"));
                                return Err(Error::Io(e));
                            }
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        g.fail_kind = Some(e.kind());
                        g.sync_error = Some(format!("wal segment rotation sync failed: {msg}"));
                        g.broken = Some(format!("wal segment rotation sync failed: {msg}"));
                        g.writer = Some(w);
                        return Err(Error::Io(e));
                    }
                }
            }
            Self::open_segment_locked(g, record.seq)?;
        }
        // F9: retry the fast path lazily. A failed preallocation no
        // longer poisons the WAL: writes use fsync until the retry
        // succeeds once space comes back.
        if !g.presized {
            g.prealloc_retry_in = g.prealloc_retry_in.saturating_sub(1);
            if g.prealloc_retry_in == 0 {
                let logical = g.active_len;
                let seg_bytes = g.config.segment_bytes;
                let res = match g.writer.as_mut() {
                    Some(w) => preallocate_segment(w, logical, seg_bytes),
                    None => Ok(()),
                };
                match res {
                    Ok(()) => g.presized = true,
                    Err(_) => {
                        note_prealloc_failure();
                        g.prealloc_retry_in = 64;
                    }
                }
            }
        }
        let seg_first = g.active_first;
        let offset = g.active_len;
        let entry = IndexEntry {
            term: record.term,
            leader: record.leader,
            segment_first: seg_first,
            offset,
            total_len: frame_len,
        };
        // Refuse before writing if the index cannot take this record
        // (#389): in release builds a silently ignored `push` refusal
        // would ack a frame the index then lacks, so reads would meet
        // a hole where an acked record should be. This is an internal
        // invariant (seq follows the last indexed one, the offset
        // follows the segment's last frame -- or starts a new segment
        // -- and fits the index's 4-byte offsets, all checked above),
        // so a refusal here means the in-memory state has diverged
        // from disk; fail-stop like the other invariant breaks
        // instead of writing an unindexable frame. Reopen rescans the
        // segment and rebuilds a consistent index.
        if !g.index.can_push(record.seq, entry) {
            let msg = format!(
                "wal index would refuse seq {} at offset {offset} in segment {seg_first}",
                record.seq
            );
            g.fail_kind = Some(std::io::ErrorKind::InvalidData);
            g.broken = Some(msg.clone());
            return Err(corrupt(msg));
        }
        let write_res = (|| -> std::io::Result<()> {
            let w = g
                .writer
                .as_mut()
                .ok_or_else(|| std::io::Error::other("wal writer missing"))?;
            // The segment is pre-sized, so append at the logical end rather
            // than the physical (full-size) end.
            w.seek(SeekFrom::Start(offset))?;
            w.write_all(&frame)
        })();
        if let Err(e) = write_res {
            // Partial frame at the segment tail (e.g. ENOSPC mid-write):
            // roll the file back to `offset` so later appends (and the
            // in-memory index, which has not advanced) stay consistent.
            // If the rollback itself fails, mark the WAL broken: all
            // further appends error until truncate/reset/reopen.
            let msg = e.to_string();
            let path = g.dir.join(segment_name(seg_first));
            g.writer.take();
            let recovered = (|| -> std::io::Result<()> {
                #[cfg(target_os = "linux")]
                {
                    // The segment is already full size. Clear only the
                    // partial frame and keep the file size intact: a
                    // truncate + re-preallocate here would issue writes
                    // past the failing limit and poison the WAL.
                    let f = OpenOptions::new().write(true).open(&path)?;
                    rollback_tail(&f, offset, frame_len)?;
                    f.sync_all()?;
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(offset)?;
                    f.sync_all()?;
                }
                let mut wf = OpenOptions::new().read(true).write(true).open(&path)?;
                wf.seek(SeekFrom::Start(offset))?;
                g.writer = Some(wf);
                Ok(())
            })();
            if let Err(rb) = recovered {
                g.fail_kind = Some(e.kind());
                g.broken = Some(format!(
                    "wal write failed ({msg}); segment tail rollback to {offset} also failed ({rb})"
                ));
            }
            return Err(Error::Io(e));
        }
        g.active_len += frame_len;
        if let Some(info) = g.segments.get_mut(&seg_first) {
            info.file_len = g.active_len;
            info.last_seq = record.seq;
        }
        let indexed = g.index.push(record.seq, entry);
        if !indexed {
            // Unreachable while `can_push` above mirrors `push`, but
            // never silently continue in release builds either (the
            // debug_assert this replaces was compiled out): the frame
            // is on disk but unindexed, so fail-stop and let a reopen
            // rescan rebuild the index (#389).
            let msg = format!(
                "wal index refused seq {} at offset {offset} in segment {seg_first}",
                record.seq
            );
            g.fail_kind = Some(std::io::ErrorKind::InvalidData);
            g.broken = Some(msg.clone());
            return Err(corrupt(msg));
        }
        g.last_seq = record.seq;
        g.next_seq = record.seq + 1;
        if record.seq < g.first_seq {
            g.first_seq = record.seq;
        }
        g.dirty = true;
        g.dirty_seq = record.seq;
        self.maybe_prepare_standby(g);
        match g.config.sync {
            WalSync::Always => {
                if g.fault_fsync {
                    return Err(Error::Io(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (fault_fsync)",
                    )));
                }
                if inline_always_sync {
                    let presized = g.presized;
                    // #425: a missing writer here must fail the append,
                    // not advance `synced_seq` past an unsynced record.
                    // (Unreachable while the write above succeeded, but
                    // the unavailable handle must never map to success.)
                    let w = g.writer.as_mut().ok_or_else(|| {
                        std::io::Error::other(
                            "wal writer unavailable for sync: missing writer with unsynced data",
                        )
                    })?;
                    w.flush()?;
                    wal_sync_mode(w, presized)?;
                    g.synced_seq = record.seq;
                    g.dirty = false;
                }
                // Otherwise (`append` leader path): the group-commit
                // flusher fsyncs off-lock and `append` waits for
                // `synced_seq`, so concurrent Always committers share
                // one fsync instead of serialising inline syncs under
                // the WAL lock (Phase 7b).
            }
            WalSync::Batch => {
                // The flusher group-commits immediately. Leader
                // `append` callers wait for synced_seq before
                // applying; replica (`append_at`) callers MUST wait
                // via `wait_synced_through` before applying/acking
                // (F1: the manual-replication follower waits once
                // per Entries frame, so a whole frame shares one
                // fsync wave). `append_at` alone never implies
                // durability under Batch.
            }
            WalSync::None => {
                g.synced_seq = record.seq;
                g.dirty = false;
            }
        }
        // Wake the flusher only on the replica (`append_at`) path:
        // leader appends (`append` / `append_no_wait`) are always
        // followed by `wait_synced` on the appending thread, which
        // claims the sync wave inline (see `wait_synced`). Notifying
        // the flusher there too would race that claim — the flusher
        // often wins, reintroducing the two thread hops the inline
        // leader exists to remove. The flusher's 50 ms timeout loop
        // remains as the safety net for any wave nobody waits on.
        if inline_always_sync {
            self.flusher_wake.notify_one();
        }
        self.notify_append_waiters();
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        let mut g = self.lock();
        if g.fault_fsync {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected fsync failure (fault_fsync)",
            )));
        }
        // F6: with no writer there is nothing to sync. Advancing
        // `synced_seq` here would ack an unsynced tail (snapshot
        // capture / Raft startup call this).
        // #425: with a dirty/unsynced tail and no writer, `Ok(())`
        // would tell those callers the tail is durable when no fsync
        // ran at all — fail like a failed fsync instead. With nothing
        // unsynced, no writer is a clean no-op as before.
        if g.writer.is_none() && (g.dirty_seq > g.synced_seq || g.last_seq > g.synced_seq) {
            return Err(Error::Io(std::io::Error::other(
                "wal writer unavailable for sync: missing writer with unsynced data",
            )));
        }
        let presized = g.presized;
        let mut synced = false;
        if let Some(w) = g.writer.as_mut() {
            w.flush()?;
            wal_sync_mode(w, presized)?;
            crate::note_insert_fsync();
            synced = true;
        }
        if synced {
            g.dirty = false;
            g.synced_seq = g.last_seq;
            g.sync_error = None;
        }
        Ok(())
    }
}
