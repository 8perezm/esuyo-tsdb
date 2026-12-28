use super::*;

impl Wal {
    pub fn open(dir: impl AsRef<Path>, config: WalConfig) -> Result<Arc<Self>> {
        let dir = dir.as_ref().to_path_buf();
        let segment_bytes = config.segment_bytes;
        let existed = dir.exists();
        // #430: creation plus ALL of its syncs are one proven unit.
        // A wal dir that is new — or was left unproven by an earlier
        // failed attempt in this process — is registered unproven
        // before creation and cleared only after BOTH the inner
        // sync (`dir` itself) and the parent sync succeed; a
        // failure at either step (the inner sync was the #430 hole:
        // it returned before any marking, so the retry skipped the
        // parent sync) leaves the mark for the retry to re-sync.
        let needs_prove = !existed || crate::partition::entry_unproven(&dir);
        if needs_prove {
            crate::partition::mark_entry_unproven(&dir);
        }
        if let Err(e) = fs::create_dir_all(&dir) {
            if needs_prove {
                let _ = fs::remove_dir(&dir);
            }
            return Err(e.into());
        }
        // F-02: the directory (and a newly created parent entry for
        // it) must be synced before any segment creation inside it
        // can be acked durable; otherwise power loss can make the
        // whole WAL directory vanish while callers believed records
        // were synced.
        let mut dirs = vec![dir.clone()];
        if needs_prove {
            if let Some(parent) = dir.parent() {
                if !parent.as_os_str().is_empty() {
                    dirs.push(parent.to_path_buf());
                }
            }
        }
        crate::partition::prove_entry_unit(&dir, &dirs, || {
            let _ = fs::remove_dir(&dir);
        })?;
        // Discover segments.
        let mut seg_files: Vec<(u64, PathBuf)> = Vec::new();
        let mut removed_base_tmp = false;
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            // Stale staging files from a crashed BASE publish are
            // never live headers: sweep them before resolving BASE.
            if name_str.starts_with("BASE.tmp-") {
                match fs::remove_file(entry.path()) {
                    Ok(()) => removed_base_tmp = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                continue;
            }
            if let Some(n) = name.to_str().and_then(parse_segment_name) {
                seg_files.push((n, entry.path()));
            }
        }
        if removed_base_tmp {
            crate::partition::sync_dir(&dir)?;
        }
        seg_files.sort();
        // Resolve the durable WAL base (#405 step 2) BEFORE touching
        // any segment: a corrupt header refuses with every segment
        // byte-identical, and a `resetting` header (the reset_to
        // commit point landed, the segment sweep did not) completes
        // the reset now.
        let mut header = match read_base_header(&dir)? {
            Some(h) => h,
            None if !seg_files.is_empty() => {
                return Err(corrupt(format!(
                    "wal BASE header missing in {} but {} segment(s) are present; \
                     refusing to guess the WAL base",
                    dir.display(),
                    seg_files.len()
                )));
            }
            None => {
                // New/empty wal dir: create the genesis base durably.
                let h = WalBase {
                    seq: 0,
                    term: 0,
                    leader: 0,
                    resetting: false,
                };
                write_base_header(&dir, h)?;
                h
            }
        };
        if header.resetting {
            for (_, path) in &seg_files {
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            seg_files.clear();
            crate::partition::sync_dir(&dir)?;
            let live = WalBase {
                resetting: false,
                ..header
            };
            write_base_header(&dir, live)?;
            header = live;
        }
        // Remove zero-length trailing segment files (created but never written).
        let mut index = WalIndex::default();
        let mut segments: BTreeMap<u64, SegmentInfo> = BTreeMap::new();
        let mut removed_empty_segment = false;
        let mut prev_scanned: Option<u64> = None;
        for (i, (first, path)) in seg_files.iter().enumerate() {
            let is_last = i + 1 == seg_files.len();
            let meta_len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if meta_len == 0 && is_last {
                fs::remove_file(path)?;
                removed_empty_segment = true;
                continue;
            }
            let scanned = scan_segment(path, *first, is_last, true)?;
            let mut last = scanned.last_seq;
            if last == 0 {
                last = first.saturating_sub(1);
            }
            segments.insert(
                *first,
                SegmentInfo {
                    first_seq: *first,
                    path: path.clone(),
                    file_len: scanned.valid_len,
                    last_seq: last,
                },
            );
            // A seq gap between segments is not pushed; it is reported by
            // the contiguity check below. Any other refusal (a record
            // that follows its predecessor but does not fit the index)
            // is corruption, not a gap: fail the open loudly instead
            // of serving a WAL whose index silently lacks records
            // (#389).
            for (seq, entry) in scanned.records_index {
                let follows = prev_scanned.is_none_or(|prev| seq == prev + 1);
                let bad_offset = entry.offset;
                let pushed = index.push(seq, entry);
                if follows && !pushed {
                    return Err(corrupt(format!(
                        "wal segment {first} record {seq} refused by index at offset {bad_offset}"
                    )));
                }
                prev_scanned = Some(seq);
            }
        }
        if removed_empty_segment {
            crate::partition::sync_dir(&dir)?;
        }
        if sweep_orphans(&dir, &segments) {
            crate::partition::sync_dir(&dir)?;
        }
        // Crash window between a compaction's BASE write and its
        // unlinks (#405 step 2): whole segments at or below the base
        // are swept now. A segment straddling the base can never be
        // produced by the compaction protocol (the base is always a
        // segment boundary) — refuse rather than guess.
        let base_seq = header.seq;
        let mut swept_any = false;
        let swept: Vec<u64> = segments
            .iter()
            .filter(|(_, s)| s.last_seq <= base_seq && s.first_seq <= base_seq)
            .map(|(&f, _)| f)
            .collect();
        for (&f, s) in &segments {
            if f <= base_seq && s.last_seq > base_seq {
                return Err(corrupt(format!(
                    "wal BASE header base_seq {base_seq} cuts segment starting {f} \
                     (last seq {}); refusing to guess the WAL base",
                    s.last_seq
                )));
            }
        }
        for f in swept {
            if let Some(info) = segments.remove(&f) {
                match fs::remove_file(&info.path) {
                    Ok(()) => swept_any = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        if swept_any {
            crate::partition::sync_dir(&dir)?;
            index.remove_before(base_seq.saturating_add(1));
        }
        // Invariant: first_seq - 1 == base_seq. An empty WAL rests
        // exactly at the base — this is the rule that replaces the
        // three startup floor repairs.
        let (first_seq, next_seq, last_seq) = if let Some((&f, _)) = segments.iter().next() {
            if f.checked_sub(1) != Some(base_seq) {
                return Err(corrupt(format!(
                    "wal BASE header base_seq {base_seq} does not match first retained \
                     seq {f}; refusing to guess the WAL base"
                )));
            }
            let last = segments
                .values()
                .map(|s| s.last_seq)
                .max()
                .unwrap_or(base_seq);
            (f, last + 1, last)
        } else {
            (base_seq + 1, base_seq + 1, base_seq)
        };
        // Contiguity across segments.
        if let Some(mut prev) = segments.keys().next().copied() {
            for &f in segments.keys().skip(1) {
                let prev_last = segments.get(&prev).map(|s| s.last_seq).unwrap_or(0);
                if f != prev_last + 1 {
                    return Err(corrupt(format!(
                        "wal segment gap: segment starting {f} follows last seq {prev_last}"
                    )));
                }
                prev = f;
            }
        }
        let (active_first, active_len, writer, presized) =
            if let Some((&f, info)) = segments.iter().last() {
                // Writes go to an explicit logical offset, not to the physical
                // end of the file. Preallocation failure is NON-FATAL (F3):
                // keep the writer at the logical end and fall back to the old
                // grow-on-write + fsync path until it can be retried.
                let mut file = OpenOptions::new().read(true).write(true).open(&info.path)?;
                let presized = match preallocate_segment(&file, info.file_len, segment_bytes) {
                    Ok(()) => true,
                    Err(e) => {
                        note_prealloc_failure();
                        if cfg!(any(test, debug_assertions)) {
                            crate::log_line!("warning: WAL preallocation deferred: {e}");
                        }
                        false
                    }
                };
                file.seek(SeekFrom::Start(info.file_len))?;
                (f, info.file_len, Some(file), presized)
            } else {
                (0, 0, None, true)
            };
        let wal = Arc::new(Wal {
            inner: Arc::new(Mutex::new(WalInner {
                dir: dir.clone(),
                config,
                index,
                segments,
                writer,
                active_first,
                active_len,
                presized,
                standby: Arc::new(Mutex::new(StandbyState::default())),
                prealloc_retry_in: 64,
                first_seq,
                next_seq,
                last_seq,
                base_seq: header.seq,
                base_term: header.term,
                base_leader: header.leader,
                dirty: false,
                dirty_seq: 0,
                synced_seq: last_seq,
                sync_in_flight: false,
                sync_error: None,
                fail_kind: None,
                sync_generation: 0,
                closed: false,
                fault_fsync: false,
                fault_rotation_fsync: false,
                fault_clone: false,
                broken: None,
            })),
            flusher_wake: Arc::new(Condvar::new()),
            synced_wake: Arc::new(Condvar::new()),
            flusher: Mutex::new(None),
            standby_thread: Mutex::new(None),
            dir,
            #[cfg(feature = "server")]
            notify: Arc::new(tokio::sync::Notify::new()),
        });
        wal.start_flusher();
        Ok(wal)
    }

    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, WalInner> {
        match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn start_flusher(&self) {
        let inner = Arc::clone(&self.inner);
        let wake = Arc::clone(&self.flusher_wake);
        let synced_wake = Arc::clone(&self.synced_wake);
        let handle = std::thread::spawn(move || loop {
            let mut g = match inner.lock() {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            if g.closed {
                return;
            }
            // True group commit (Batch mode): if unsynced data exists and
            // no fsync is in flight, start one *immediately* — no timer
            // delay. The fsync itself runs on a cloned handle without
            // the inner lock, so appends are not blocked behind it;
            // committers wait on the condvar for their seq to sync.
            if matches!(g.config.sync, WalSync::Batch | WalSync::Always)
                && g.dirty_seq > g.synced_seq
                && !g.sync_in_flight
                && g.sync_error.is_none()
                && !g.fault_fsync
            {
                g.sync_in_flight = true;
                let target = g.dirty_seq;
                let generation = g.sync_generation;
                let writer_clone = g.clone_writer_for_sync();
                let fault = g.fault_fsync;
                let presized = g.presized;
                drop(g);
                // Capture the sync outcome: a failed fsync must NOT
                // advance `synced_seq` (that would release committers
                // believing unsynced data is durable). The error is
                // recorded sticky and surfaced to waiters instead.
                let sync_result: std::result::Result<(), std::io::Error> = if fault {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (fault_fsync)",
                    ))
                } else {
                    match writer_clone {
                        Ok(mut w) => w
                            .flush()
                            .and_then(|()| wal_sync_mode(&w, presized))
                            .inspect(|()| crate::note_insert_fsync()),
                        Err(e) => Err(e),
                    }
                };
                let mut g = match inner.lock() {
                    Ok(x) => x,
                    Err(p) => p.into_inner(),
                };
                g.sync_in_flight = false;
                match sync_result {
                    Ok(()) => {
                        if g.sync_generation == generation && target > g.synced_seq {
                            g.synced_seq = target;
                        }
                        if g.dirty_seq <= g.synced_seq {
                            g.dirty = false;
                        }
                    }
                    Err(e) => {
                        if g.sync_generation == generation && g.sync_error.is_none() {
                            g.fail_kind = Some(e.kind());
                            g.sync_error = Some(e.to_string());
                        }
                    }
                }
                synced_wake.notify_all();
                continue;
            }
            // Nothing to sync (or a sync is already in flight on this
            // thread's previous iteration): wait for the next append.
            // The timeout is only a safety net for close(); appends
            // notify immediately, so it is not on the latency path.
            let (g2, _) = match wake.wait_timeout(g, Duration::from_millis(50)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            if g.closed {
                return;
            }
        });
        if let Ok(mut slot) = self.flusher.lock() {
            *slot = Some(handle);
        }
    }

    /// Stage the successor segment's zero-fill in a background thread
    /// once the active segment is half full. Rotation then only renames
    /// the prepared file (plus a directory fsync), removing the ~80 ms
    /// zero-fill from the WAL-lock critical path (F8).
    ///
    /// Physical footprint bound (review N2): the worker keeps at most
    /// one staged file, so the *idle* footprint of the active+standby
    /// pair is bounded by ~2x `segment_bytes`. A sealed segment stays
    /// until retention compacts it; that is bounded by the retention
    /// setting, not by this worker.
    pub(super) fn maybe_prepare_standby(&self, g: &WalInner) {
        if !g.presized || g.active_len.saturating_mul(2) < g.config.segment_bytes {
            return;
        }
        let st = g.standby.clone();
        let (dir, seg_bytes, generation) = {
            let mut s = st.lock().unwrap_or_else(|p| p.into_inner());
            if s.busy || s.path.is_some() || s.closed {
                return;
            }
            // N1: after a failed prefill (ENOSPC/EFBIG), never attempt
            // more than once per second, and back off exponentially
            // (1, 2, 4, ... seconds, capped at an hour). Without this,
            // every append respawns a worker and the counter runs away.
            if let Some(last) = s.last_failure {
                if last.elapsed() < standby_retry_delay(s.backoff_secs) {
                    return;
                }
            }
            s.busy = true;
            (g.dir.clone(), g.config.segment_bytes, s.generation)
        };
        let handle = std::thread::spawn(move || {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let temp = dir.join(format!(
                ".wal-new-standby-{}-{}.tmp",
                std::process::id(),
                SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            ));
            let res = (|| -> std::io::Result<()> {
                let f = OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&temp)?;
                preallocate_segment(&f, 0, seg_bytes)?;
                f.sync_all()
            })();
            let mut s = st.lock().unwrap_or_else(|p| p.into_inner());
            s.busy = false;
            // N3: a truncate/reset/close that ran while we were filling
            // invalidates this generation; drop the temp file rather
            // than staging a stale segment or leaving an orphan.
            let cancelled = s.closed || s.generation != generation;
            match res {
                Ok(()) if !cancelled => {
                    s.path = Some(temp);
                    s.backoff_secs = 0;
                    s.last_failure = None;
                }
                Ok(()) => {
                    let _ = fs::remove_file(&temp);
                }
                Err(_) => {
                    note_prealloc_failure();
                    s.last_failure = Some(std::time::Instant::now());
                    s.backoff_secs = next_standby_backoff(s.backoff_secs);
                    let _ = fs::remove_file(&temp);
                }
            }
        });
        // Keep at most one tracked worker: the `busy` flag above already
        // prevents a second live one, so any previous handle is finished
        // and joining it is immediate.
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(old) = slot.take() {
                let _ = old.join();
            }
            *slot = Some(handle);
        }
    }

    /// Cancel any in-flight standby worker and drop its staged file.
    /// Callers hold the WAL inner lock, which serialises this with
    /// `maybe_prepare_standby` (so no handle is stored after we join).
    pub(super) fn cancel_standby(&self, g: &mut WalInner, close: bool) {
        {
            let mut s = g.standby.lock().unwrap_or_else(|p| p.into_inner());
            s.generation = s.generation.wrapping_add(1);
            if let Some(p) = s.path.take() {
                let _ = fs::remove_file(&p);
            }
            if close {
                s.closed = true;
            }
            // Clear backoff so a reopened/truncated WAL can try again
            // immediately rather than inheriting an old failure streak.
            s.backoff_secs = 0;
            s.last_failure = None;
        }
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
    }

    pub(super) fn open_segment_locked(g: &mut WalInner, first_seq: u64) -> Result<()> {
        // F5: create the segment under a temporary name. Only after the
        // zero-fill, the segment fsync and the directory fsync do we rename
        // it into its final `.seg` name. A failure at any step removes the
        // temporary file, so no orphan is ever visible to a later append
        // (and a crash leaves at most a `.wal-new-*.tmp`, which open and
        // truncate_after sweep). The logical offset of a brand-new segment
        // is ALWAYS 0, never `metadata().len()`.
        static TEMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = g.dir.join(segment_name(first_seq));
        if path.exists() {
            if g.segments.contains_key(&first_seq) {
                return Err(corrupt(format!(
                    "wal segment {first_seq} already exists in the segment map"
                )));
            }
            // Orphan from an older binary / earlier failed creation.
            unlink_and_sync_dir(&g.dir, &path);
        }
        // Prefer a segment staged by the background thread (F8): its
        // zero-fill and file fsync are already done, so rotation only
        // pays for the rename + directory fsync.
        let staged = match g.standby.lock() {
            Ok(mut s) => s.path.take(),
            Err(p) => p.into_inner().path.take(),
        };
        let fresh_temp = || {
            g.dir.join(format!(
                ".wal-new-{}-{}-{}.tmp",
                std::process::id(),
                first_seq,
                TEMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            ))
        };
        // A truncate/reset orphan sweep may have removed a staged file
        // while the standby still held its path; fall back to creating
        // a fresh temporary segment in that case.
        let mut from_standby = false;
        let mut opened = None;
        let temp = if let Some(p) = staged {
            match OpenOptions::new().read(true).write(true).open(&p) {
                Ok(f) => {
                    from_standby = true;
                    opened = Some(f);
                    p
                }
                Err(_) => fresh_temp(),
            }
        } else {
            fresh_temp()
        };
        let mut file = match opened {
            Some(f) => f,
            None => OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&temp)?,
        };
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(1) {
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        let mut presized = true;
        let prealloc_res = if from_standby {
            Ok(())
        } else {
            preallocate_segment(&file, 0, g.config.segment_bytes)
        };
        if prealloc_res.is_err() {
            note_prealloc_failure();
            // Degrade gracefully: a short segment is still appendable
            // in place with the old grow-on-write + fsync path (F3/F9).
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            presized = false;
            file = match OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&temp)
            {
                Ok(f) => f,
                Err(e2) => return Self::fail_segment_open(g, first_seq, Error::Io(e2)),
            };
        }
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(3) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        // The zero-filled extents must be durable before the directory
        // entry becomes durable and before any frame is written into it.
        if let Err(e) = file.sync_all() {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        if let Err(e) = fs::rename(&temp, &path) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(4) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &path);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        if let Err(e) = crate::partition::sync_dir(&g.dir) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &path);
            return Self::fail_segment_open(g, first_seq, e);
        }
        file.seek(SeekFrom::Start(0))?;
        g.writer = Some(file);
        g.active_first = first_seq;
        g.active_len = 0;
        g.presized = presized;
        g.prealloc_retry_in = 64;
        g.segments.insert(
            first_seq,
            SegmentInfo {
                first_seq,
                path,
                file_len: 0,
                last_seq: first_seq.saturating_sub(1),
            },
        );
        if g.segments.len() == 1 && g.index.is_empty() {
            g.first_seq = first_seq;
        }
        Ok(())
    }

    /// A failed segment creation must never leave a writer or an entry in
    /// the segment map: the file was removed (or never visible), so the
    /// only safe state is sticky-broken with no active segment. Orphan
    /// sweep in `truncate_after`/`reset_to` clears `broken` safely.
    fn fail_segment_open(g: &mut WalInner, _first_seq: u64, e: Error) -> Result<()> {
        let msg = format!("wal segment creation failed: {e}");
        g.fail_kind = Some(match &e {
            Error::Io(io) => io.kind(),
            _ => std::io::ErrorKind::Other,
        });
        g.broken = Some(msg.clone());
        g.sync_error = Some(msg);
        g.writer = None;
        Err(e)
    }
}
