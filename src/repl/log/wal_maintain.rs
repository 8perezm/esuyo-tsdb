use super::*;

impl Wal {
    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn config(&self) -> WalConfig {
        self.lock().config.clone()
    }
    pub fn first_seq(&self) -> u64 {
        self.lock().first_seq
    }
    pub fn last_seq(&self) -> u64 {
        self.lock().last_seq
    }
    pub fn next_seq(&self) -> u64 {
        self.lock().next_seq
    }
    /// The durable WAL base `(seq, term, leader)` from the BASE
    /// header (#405 step 2): the exact identity of the last record
    /// no longer retained. Always `first_seq() - 1 == seq`.
    pub fn wal_base(&self) -> (u64, u64, u64) {
        let g = self.lock();
        (g.base_seq, g.base_term, g.base_leader)
    }
    /// Highest seq known durable on disk (fsynced) under the current
    /// sync policy. For `Batch`/`Always`, `append` returns only once
    /// this reaches the appended seq.
    pub fn synced_seq(&self) -> u64 {
        self.lock().synced_seq
    }

    pub fn term_at(&self, seq: u64) -> Option<u64> {
        self.lock().index.get(seq).map(|e| e.term)
    }

    /// `(term, leader)` stored in the frame at `seq` (frame v3, #405):
    /// the exact pair a Raft `LogId` for that seq must carry.
    pub fn term_leader_at(&self, seq: u64) -> Option<(u64, u64)> {
        self.lock().index.get(seq).map(|e| (e.term, e.leader))
    }

    pub fn segment_infos(&self) -> Vec<(u64, u64, u64)> {
        // (first_seq, last_seq, file_len)
        self.lock()
            .segments
            .values()
            .map(|s| (s.first_seq, s.last_seq, s.file_len))
            .collect()
    }

    /// Logical WAL bytes (sum of segment logical ends). This is the
    /// number retention enforces and the number the metric reports;
    /// the active segment may be physically larger because of F8/F7
    /// preallocation.
    pub fn logical_bytes(&self) -> u64 {
        self.lock().segments.values().map(|s| s.file_len).sum()
    }

    /// Test-only fault injection: when enabled, fsyncs fail with an I/O
    /// error (simulating a dead disk / fsyncgate). Only compiled under
    /// `cfg(test)` or the `fault-inject` feature; production binaries
    /// never arm it. Raft mode must fail-stop when a sync fails.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_fsync(&self, on: bool) {
        {
            let mut g = self.lock();
            g.fault_fsync = on;
            if !on {
                // Disarming the injected fault also clears a sticky
                // group-commit failure it caused, so the flusher can
                // retry the unsynced tail.
                g.sync_error = None;
            }
        }
        self.flusher_wake.notify_one();
        self.synced_wake.notify_all();
    }

    #[cfg(any(test, feature = "fault-inject"))]
    pub fn fault_fsync_enabled(&self) -> bool {
        self.lock().fault_fsync
    }

    /// Arm a failure of ONLY the segment-closing sync during rotation
    /// (F-01). Group commit and `wait_synced` stay healthy, so a test
    /// can prove the failing append is rejected by the rotation fix
    /// itself rather than by the general fsync fault.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_rotation_fsync(&self, on: bool) {
        self.lock().fault_rotation_fsync = on;
    }

    /// Arm a failure of the writer clone used by group-commit fsyncs
    /// (#425), simulating e.g. EMFILE at `try_clone`. The sync wave
    /// must fail like a failed fsync: sticky `sync_error`, no
    /// `synced_seq` advance. Disarming clears a sticky failure the
    /// clone fault caused (mirrors `set_fault_fsync`).
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_clone(&self, on: bool) {
        {
            let mut g = self.lock();
            g.fault_clone = on;
            if !on {
                g.sync_error = None;
            }
        }
        self.flusher_wake.notify_one();
        self.synced_wake.notify_all();
    }

    #[cfg(any(test, feature = "fault-inject"))]
    pub fn fault_clone_enabled(&self) -> bool {
        self.lock().fault_clone
    }

    /// Truncate everything after `seq` (divergent-tail removal).
    /// Truncation never moves the durable base (#405 step 2): a
    /// `seq` below the base clamps to the base, i.e. the WAL empties
    /// with `first_seq == last_seq + 1 == base_seq + 1`.
    pub fn truncate_after(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        let seq = seq.max(g.base_seq);
        if seq >= g.last_seq {
            // Still sweep orphans: an earlier failed segment creation
            // may have left one even when there is nothing to truncate.
            // A no-op truncate must not reset the standby backoff (N1).
            sweep_orphans(&g.dir, &g.segments);
            return Ok(());
        }
        // N3: cancel any background zero-fill and drop its staged file
        // before rewriting segments (a stale rename could resurrect a
        // segment that truncate just deleted).
        self.cancel_standby(&mut g, false);
        g.writer.take();
        let keep_seg = g.index.get(seq).map(|e| e.segment_first);
        let new_len_in_keep: Option<u64> = g.index.get(seq).map(|e| e.offset + e.total_len);
        let seg_firsts: Vec<u64> = g.segments.keys().copied().collect();
        let seg_bytes = g.config.segment_bytes;
        let mut io_err: Option<std::io::Error> = None;

        // 1. Truncate the kept segment to the logical end only. The
        // zero-fill happens LAST (step 5): a failure there is then only
        // a lost optimisation, not a state-machine corruption (F4/F6).
        let mut truncated_len = None;
        if let (Some(kf), Some(nl)) = (keep_seg, new_len_in_keep) {
            let path = g.dir.join(segment_name(kf));
            match (|| -> std::io::Result<()> {
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(nl)?;
                f.sync_all()
            })() {
                Ok(()) => truncated_len = Some(nl),
                Err(e) => io_err = Some(e),
            }
        }
        // 2. Delete later (or all) segments, and any orphan files not
        // present in the in-memory map. Clearing `broken` is only safe
        // once these are gone (F5).
        let mut deleted_any = false;
        for f in &seg_firsts {
            if keep_seg.map(|kf| *f > kf).unwrap_or(true) {
                let path = g.dir.join(segment_name(*f));
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        if io_err.is_none() {
                            io_err = Some(e);
                        }
                    }
                }
                deleted_any = true;
                g.segments.remove(f);
            }
        }
        deleted_any |= sweep_orphans(&g.dir, &g.segments);
        if deleted_any || truncated_len.is_some() {
            if let Err(e) = crate::partition::sync_dir(&g.dir) {
                if io_err.is_none() {
                    io_err = Some(std::io::Error::other(e.to_string()));
                }
            }
        }

        // 3. Commit the logical state unconditionally, even on an I/O
        // error: index, writer, active_len, last_seq and next_seq always
        // agree with what is on disk. Never leave writer=None with stale
        // offsets (F4).
        g.index.truncate_after(seq);
        if let (Some(kf), Some(nl)) = (keep_seg, truncated_len) {
            if let Some(info) = g.segments.get_mut(&kf) {
                info.file_len = nl;
                info.last_seq = seq;
            }
            g.active_first = kf;
            g.active_len = nl;
            let path = g.dir.join(segment_name(kf));
            match OpenOptions::new().read(true).write(true).open(&path) {
                Ok(mut w) => {
                    let _ = w.seek(SeekFrom::Start(nl));
                    g.writer = Some(w);
                }
                Err(e) => {
                    if io_err.is_none() {
                        io_err = Some(e);
                    }
                }
            }
        } else {
            g.active_first = 0;
            g.active_len = 0;
            g.writer = None;
            g.first_seq = seq + 1;
        }
        g.last_seq = seq;
        g.next_seq = seq + 1;
        g.dirty = false;
        g.dirty_seq = seq;
        g.synced_seq = seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);

        // 4. Re-extend the kept segment last. Failure is non-fatal: the
        // segment stays appendable on the old grow-on-write path and a
        // later append retries (F9). An earlier I/O error is still
        // reported, but with consistent state and sticky `broken`.
        g.presized = false;
        g.prealloc_retry_in = 64;
        if let Some(e) = io_err.as_ref() {
            g.fail_kind = Some(e.kind());
            g.broken = Some(format!("wal truncate_after failed: {e}"));
            g.sync_error = Some(format!("wal truncate_after failed: {e}"));
        } else if truncated_len.is_some() {
            #[cfg(any(test, debug_assertions))]
            let injected = fault::check(5).is_err();
            #[cfg(not(any(test, debug_assertions)))]
            let injected = false;
            let logical = g.active_len;
            if injected {
                note_prealloc_failure();
            } else if let Some(w) = g.writer.as_mut() {
                match preallocate_segment(w, logical, seg_bytes) {
                    Ok(()) => g.presized = true,
                    Err(_) => note_prealloc_failure(),
                }
            }
        }
        match io_err {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Delete whole segments whose last seq is < `before_seq`.
    ///
    /// Every compaction that drops segments FIRST writes the new
    /// durable base (#405 step 2, sonnet change): `BASE =
    /// (new_first_seq - 1, term/leader of the frame about to be
    /// deleted)`, fsynced before any unlink, so the invariant
    /// `first_seq - 1 == base_seq` holds on disk at every instant
    /// and the base LogId stays exact even for a non-empty
    /// compacted WAL. A crash between the header write and the
    /// unlinks is swept at open. A compaction that drops nothing
    /// never touches the header (and never moves the floor of an
    /// empty WAL).
    pub fn compact_before(&self, before_seq: u64) -> Result<()> {
        let mut g = self.lock();
        let to_delete: Vec<u64> = g
            .segments
            .values()
            .filter(|s| s.last_seq < before_seq)
            .map(|s| s.first_seq)
            .collect();
        let mut deleted_any = false;
        let mut advanced: Option<(u64, u64, u64)> = None;
        if !to_delete.is_empty() {
            // The new base is the last seq before the first RETAINED
            // segment; its frame is still indexed here, before any
            // removal, so its (term, leader) is exact. Retained =
            // not unlinked below: the active segment is never
            // unlinked even when `before_seq` is past its last seq
            // (review #463 — deriving the base from "not in
            // to_delete" alone found no retained segment in that
            // shape, skipped the header, and the next open refused
            // the directory). The Raft purge reaches exactly that
            // shape when applied == last_seq (before == last+1).
            if let Some(&new_first) = g
                .segments
                .keys()
                .find(|f| **f == g.active_first || !to_delete.contains(f))
            {
                let new_base = new_first - 1;
                if new_base > g.base_seq {
                    let (term, leader) = g
                        .index
                        .get(new_base)
                        .map(|e| (e.term, e.leader))
                        .unwrap_or((g.base_term, g.base_leader));
                    write_base_header(
                        &g.dir,
                        WalBase {
                            seq: new_base,
                            term,
                            leader,
                            resetting: false,
                        },
                    )?;
                    advanced = Some((new_base, term, leader));
                }
            }
        }
        for f in to_delete {
            if g.active_first == f {
                continue;
            }
            if let Some(info) = g.segments.get(&f) {
                // F-04: propagate deletion failures and sync the
                // directory afterwards so a "purged" segment cannot
                // resurrect after power loss (purge ordering in
                // raft.rs relies on the marker-before-deletion
                // sequence being power-loss safe too).
                let path = info.path.clone();
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                g.segments.remove(&f);
                deleted_any = true;
            }
        }
        if deleted_any {
            crate::partition::sync_dir(&g.dir)?;
        }
        if let Some((seq, term, leader)) = advanced {
            g.base_seq = seq;
            g.base_term = term;
            g.base_leader = leader;
        }
        // Trim the in-memory index to the PUBLISHED durable floor,
        // never to the requested `before_seq` (review #466): when
        // `before_seq` is past the active segment's last seq, the
        // active segment is retained on disk but trimming to
        // `before_seq` blanked its index entries, so the LIVE Wal
        // answered LogGap for frames it still held until restart.
        // `base_seq + 1` is exactly the retained floor (and equals
        // the old trim whenever the compaction dropped segments up
        // to `before_seq` as requested).
        let durable_floor = g.base_seq.saturating_add(1);
        g.index.remove_before(durable_floor);
        if let Some(&f) = g.segments.keys().next() {
            g.first_seq = f;
        }
        // Empty WAL: first_seq stays base_seq + 1 (the pre-#405 code
        // moved it to before_seq in memory only — exactly the
        // in-memory-base class the BASE header deletes).
        Ok(())
    }

    /// Drop all segments; next appended seq will be `base_seq + 1`.
    ///
    /// `advance_base` (#405 step 2): the durable base moves through
    /// the resetting protocol — write `resetting(base)` (the commit
    /// point), delete every segment, dirsync, then rewrite `live`.
    /// A crash anywhere after the resetting write completes the
    /// reset at the next open instead of resurrecting segments.
    /// `(term, leader)` is the exact frame identity at `base_seq`,
    /// supplied by the caller from its own exact source (snapshot
    /// manifest, persisted LogId, …); the WAL never invents it.
    pub fn reset_to(&self, base_seq: u64, term: u64, leader: u64) -> Result<()> {
        let mut g = self.lock();
        self.cancel_standby(&mut g, false);
        g.writer.take();
        write_base_header(
            &g.dir,
            WalBase {
                seq: base_seq,
                term,
                leader,
                resetting: true,
            },
        )?;
        let files: Vec<PathBuf> = g.segments.values().map(|s| s.path.clone()).collect();
        for p in files {
            match fs::remove_file(p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Also sweep any stray .seg files.
        if let Ok(rd) = fs::read_dir(&g.dir) {
            for e in rd.flatten() {
                if e.path().extension().map(|x| x == "seg").unwrap_or(false) {
                    match fs::remove_file(e.path()) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        // F-04: journal the deletions before reporting the reset.
        crate::partition::sync_dir(&g.dir)?;
        write_base_header(
            &g.dir,
            WalBase {
                seq: base_seq,
                term,
                leader,
                resetting: false,
            },
        )?;
        g.segments.clear();
        g.index.clear();
        g.active_first = 0;
        g.active_len = 0;
        g.first_seq = base_seq + 1;
        g.next_seq = base_seq + 1;
        g.last_seq = base_seq;
        g.base_seq = base_seq;
        g.base_term = term;
        g.base_leader = leader;
        g.dirty = false;
        g.dirty_seq = base_seq;
        g.synced_seq = base_seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        // F-12: surface the first final-sync failure instead of
        // reporting a clean close over an unsynced tail — but still
        // mark closed and join the flusher so callers never hang or
        // leak the thread on the error path.
        let mut first_err: Option<Error> = None;
        {
            let mut g = self.lock();
            if g.closed {
                return Ok(());
            }
            // N3: join the standby worker and remove its staged file so
            // close() leaves no thread or .wal-new-standby-*.tmp behind.
            self.cancel_standby(&mut g, true);
            if g.fault_fsync {
                first_err = Some(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected fsync failure (fault_fsync): wal close sync failed",
                )));
            }
            let mut synced_ok = false;
            let presized = g.presized;
            if let Some(mut w) = g.writer.take() {
                if first_err.is_none() {
                    match w.flush().and_then(|()| wal_sync_mode(&w, presized)) {
                        Err(e) => {
                            first_err = Some(Error::Io(e));
                        }
                        Ok(()) => {
                            synced_ok = true;
                            crate::note_insert_fsync();
                        }
                    }
                }
            }
            // A successful final sync makes the tail durable even if
            // an earlier sticky error was recorded; without a writer
            // to sync, surface any sticky failure instead.
            if first_err.is_none() && !synced_ok {
                if let Some(m) = &g.sync_error {
                    first_err = Some(Error::Io(std::io::Error::new(
                        g.kind(),
                        format!("wal fsync failed: {m}"),
                    )));
                } else if let Some(m) = &g.broken {
                    first_err = Some(Error::Io(std::io::Error::new(g.kind(), m.clone())));
                } else if g.dirty_seq > g.synced_seq || g.last_seq > g.synced_seq {
                    // #425: no writer ran a final sync, yet unsynced
                    // data remains — a clean close would ack it.
                    first_err = Some(Error::Io(std::io::Error::other(
                        "wal writer unavailable for sync: missing writer with unsynced data",
                    )));
                }
            }
            g.closed = true;
            g.dirty = false;
        }
        self.flusher_wake.notify_all();
        self.synced_wake.notify_all();
        if let Ok(mut slot) = self.flusher.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        // Best effort: mark closed so the flusher exits; don't join here
        // (Drop may run on the flusher's own thread via Arc cycles — there
        // are none, but joining in drop can deadlock if called from a
        // thread holding... keep it simple and non-blocking).
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            // Cancel the standby worker too: it holds no reference to
            // self, so joining it here cannot deadlock.
            if let Ok(mut s) = g.standby.lock() {
                s.closed = true;
                s.generation = s.generation.wrapping_add(1);
                if let Some(p) = s.path.take() {
                    let _ = fs::remove_file(&p);
                }
            }
        }
        self.flusher_wake.notify_all();
        self.synced_wake.notify_all();
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
    }
}
