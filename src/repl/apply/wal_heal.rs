use super::*;

impl crate::Engine {
    /// Fence a replica that cannot apply a record because its local
    /// physical layout differs from the one the record's positions were
    /// computed under (design §1.7/§8.4.5). The reason is persisted, so
    /// a restart skips replay and resyncs from a snapshot instead of
    /// wedging on the same record. We still return `CorruptLog`: apply
    /// stops at this record and nothing from it is published.
    pub(super) fn layout_mismatch(&self, record_seq: u64, reason: &str) -> Error {
        if let Some(state) = self.replication() {
            // A Raft node has no resync for this yet, so it must not be
            // marked as waiting for one: the error stops it.
            if state.role() == Role::Replica && !state.is_raft_mode() {
                let _ = state.note_layout_fence(record_seq, reason.to_string());
            }
        }
        Error::CorruptLog(reason.to_string())
    }

    /// heal-marker lifecycle, append side: this Append (or landed
    /// TxCommit partition) just landed (or was verified as already
    /// landed) ending at `end_row`. If its partition carries a heal
    /// marker and this
    /// record is above the marker floor:
    /// * `seq <= horizon` (SM catch-up re-apply of an append the
    ///   heal cut): ADVANCE the marker to `(seq, end_row)` so the
    ///   offline cross-check's bounded exemption keeps tracking
    ///   the true proven end mid-catch-up — and, once catch-up
    ///   completes, a later column tamper moves the physical
    ///   count off the advanced `proven_end` and fails loudly.
    /// * `seq > horizon` (a genuinely new write): CLEAR the
    ///   entry — from here the partition verifies with FULL
    ///   checks. This is what makes post-heal tampering
    ///   detectable even when `proven_end == 0` (there the
    ///   freshly-healed and the converged-then-zeroed column
    ///   files are byte-identical, so only the marker's lifetime
    ///   can distinguish them).
    ///   Best-effort: failures are logged; the next startup heal
    ///   re-derives provenance. The unmarked common case is one
    ///   cached hash lookup.
    pub(super) fn advance_heal_proof(&self, table: &str, date: Date, seq: u64, end_row: u64) {
        let Some(root) = self.root() else { return };
        let date_s = date.to_string();
        let Some((floor, _end, horizon)) =
            crate::partition::heal_proof_cached(root, table, &date_s)
        else {
            return;
        };
        if seq <= floor {
            return;
        }
        if seq <= horizon {
            if let Err(e) = crate::partition::write_heal_proof(
                root,
                &[(table.to_string(), date_s, seq, end_row, horizon)],
            ) {
                crate::log_line!(
                    "[repl] heal-proof advance for {table:?} {date} failed ({e}); \
                     marker remains at floor {floor}"
                );
            }
        } else if let Err(e) =
            crate::partition::clear_heal_proof_partitions(root, &[(table.to_string(), date_s)])
        {
            crate::log_line!(
                "[repl] heal-proof expiry for {table:?} {date} failed ({e}); \
                 marker remains at floor {floor}"
            );
        }
    }

    /// heal-marker lifecycle, rewrite side: a
    /// vacuum/seal/compress/close record rewrites the partition
    /// wholesale, so any heal provenance for it expires here and
    /// the partition verifies with full checks from now on.
    /// Recurses into batches. Best-effort (logged).
    pub(super) fn clear_heal_proof_for_kind(&self, kind: &RecordKind) {
        let Some(root) = self.root() else { return };
        let mut keys: Vec<(String, String)> = Vec::new();
        fn collect(kind: &RecordKind, keys: &mut Vec<(String, String)>) {
            match kind {
                RecordKind::Batch { entries } => {
                    for e in entries {
                        collect(e, keys);
                    }
                }
                RecordKind::VacuumPartition { table, date, .. }
                | RecordKind::CompressPartition { table, date, .. }
                | RecordKind::SealPartition { table, date, .. }
                | RecordKind::ClosePartition { table, date } => {
                    keys.push((table.clone(), date.to_string()));
                }
                _ => {}
            }
        }
        collect(kind, &mut keys);
        if keys.is_empty() {
            return;
        }
        keys.sort();
        keys.dedup();
        let live: Vec<(String, String)> = keys
            .into_iter()
            .filter(|(t, d)| crate::partition::heal_proof_cached(root, t, d).is_some())
            .collect();
        if !live.is_empty() {
            if let Err(e) = crate::partition::clear_heal_proof_partitions(root, &live) {
                crate::log_line!("[repl] heal-proof clear on rewrite record failed ({e})");
            }
        }
    }

    /// F4 (durability audit) heal gate for a divergent overlapping
    /// Append found during startup replay: the overlap may be
    /// truncated away and re-landed from the WAL only when ALL of
    /// these hold:
    ///
    /// * we are inside `replay_wal` on this thread (the
    ///   [`ReplayVerifyGuard`] thread-local is installed) — a live
    ///   stream never heals: divergence there is a divergent log
    ///   and stays `CorruptLog`;
    /// * the record is past the startup checkpoint floor
    ///   ([`ReplState::replay_floor`]): at/below the floor the
    ///   durable bytes are checkpointed state (F3 checksums guard
    ///   them) and replay must never rewrite them from the log;
    /// * the overlap does not reach into a sealed clustered body
    ///   (no parted index, or the record starts at/after
    ///   `body_rows` in the post-seal tail): the body's storage
    ///   order is permuted, so truncating to `start_row` would cut
    ///   the sealed generation.
    pub(super) fn torn_tail_healable(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
        start_row: u64,
        record_seq: u64,
    ) -> bool {
        if !replay_verify_enabled() {
            return false;
        }
        let Some(state) = self.replication() else {
            return false;
        };
        if record_seq <= state.replay_floor() {
            return false;
        }
        match self.sealed_parted_index(handle, date) {
            Ok(None) => true,
            Ok(Some((_, pi))) => start_row >= pi.body_rows() as u64,
            Err(_) => false,
        }
    }

    /// Verify the overlapping prefix of an Append against stored
    /// rows. `overlap` rows of `columns` (from row 0) claim to
    /// already be stored at `start_row` in this partition.
    ///
    /// * Unsealed partition (or a post-seal tail record,
    ///   `start_row >= body_rows`): storage order is append order,
    ///   so the prefix must match positionally, cell for cell.
    /// * Sealed partition with `start_row < body_rows`: a seal has
    ///   physically reordered the body by `(sym, ts)`, so positional
    ///   comparison against pre-seal offsets is meaningless and
    ///   legitimate replay must not error. The prefix is split at
    ///   `body_rows`: rows claiming body positions must be a
    ///   sub-multiset of the sealed **body**, rows past it are the
    ///   post-seal tail and must match positionally. Body membership
    ///   is checked structurally (see `verify_sealed_body`): group by
    ///   cluster symbol, binary-search the timestamp inside the
    ///   symbol's contiguous `.parted` slice, and multiset-compare
    ///   only the candidate stored rows — O(record rows × log n),
    ///   never a whole-partition key map. (Rows are append-only and
    ///   seals only permute them, so a genuinely replayed record's
    ///   rows are all still present in the body segment they were
    ///   appended to.)
    ///
    /// The probe and every stored-row read below use ONE pinned
    /// snapshot of the partition (disk) or one read guard held
    /// across both (mem), so a seal publish landing mid-verification
    /// cannot mix a pre-seal probe with post-seal rows (#224).
    ///
    /// Any mismatch is a divergent log: fail loudly with
    /// `CorruptLog` and do not advance `applied_seq` (the caller
    /// only advances it after apply succeeds).
    pub(super) fn verify_overlapping_prefix(
        &self,
        handle: &Arc<TableHandle>,
        table: &str,
        date: Date,
        start_row: u64,
        current: u64,
        overlap: usize,
        columns: &[ColumnData],
    ) -> Result<()> {
        let _ = current;
        let interned = self.intern_record_symbols(columns, handle.schema())?;
        let divergent = |detail: String| {
            Error::CorruptLog(format!(
                "divergent overlapping Append to {table:?} partition {date} \
                 start_row={start_row}: {detail}"
            ))
        };
        let record_keys = record_row_keys(columns, &interned, 0..overlap)?;
        if handle.is_in_memory() {
            return self.verify_overlapping_prefix_mem(
                handle,
                date,
                start_row,
                overlap,
                &record_keys,
                &divergent,
            );
        }
        // ONE pinned physical snapshot feeds both the sealed probe
        // and every stored-row read below (#224). The previous code
        // probed the parted index through one snapshot acquisition
        // and read the stored rows through a second, independent
        // one; a background seal publish landing between the two
        // (Append records deliberately do not wait for a
        // non-vacuum seal) mixed the pre-seal probe (`None`) with
        // the post-seal reordered rows, false-diverging a
        // legitimate replay with CorruptLog. A physical snapshot
        // pins its generation (files, `.attrs` and parted metadata
        // under the table lock), so probe and rows always describe
        // the same generation whichever side of a publish this
        // verification lands on.
        let part = self.verify_partition_snapshot(handle, date)?;
        let sealed = self.sealed_parted_index_in_partition(handle, &part)?;
        overlap_verify_pause_after_probe();
        if let Some((cluster_idx, pi)) = sealed {
            let body_rows = pi.body_rows();
            if body_rows > 0 && (body_rows as u64) > start_row {
                return self.verify_sealed_overlap_disk(
                    handle,
                    &part,
                    start_row,
                    overlap,
                    &record_keys,
                    cluster_idx,
                    &pi,
                    &divergent,
                );
            }
        }
        let lo = start_row as usize;
        let stored = Self::row_keys_from_partition(&part, handle.schema(), lo..lo + overlap)?;
        for i in 0..overlap {
            if stored[i] != record_keys[i] {
                return Err(divergent(format!(
                    "record row {i} {:?} != stored row {} {:?}",
                    record_keys[i],
                    lo + i,
                    stored[i]
                )));
            }
        }
        Ok(())
    }

    /// `(cluster column index, parted index)` for a sealed
    /// partition, from table config or (offline-converted, disk
    /// only) the partition's persisted `.attrs` cluster line.
    /// `None` = not (yet) sealed clustered.
    pub(super) fn sealed_parted_index(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
    ) -> Result<Option<(usize, Arc<PartedIndex>)>> {
        if replay_verify_enabled() {
            let key = replay_cache_key(handle, date);
            let hit = REPLAY_VERIFY_CACHE.with(|c| {
                c.borrow()
                    .as_ref()
                    .and_then(|m| m.get(&key))
                    .and_then(|e| e.pi.clone())
            });
            if let Some(pi) = hit {
                return Ok(pi);
            }
            let pi = self.sealed_parted_index_compute(handle, date)?;
            REPLAY_VERIFY_CACHE.with(|c| {
                if let Some(map) = c.borrow_mut().as_mut() {
                    if map.len() >= 32 && !map.contains_key(&key) {
                        map.clear();
                    }
                    map.entry(key)
                        .or_insert(ReplayVerifyEntry {
                            count: None,
                            pi: None,
                            snap: None,
                        })
                        .pi = Some(pi.clone());
                }
            });
            return Ok(pi);
        }
        self.sealed_parted_index_compute(handle, date)
    }

    fn sealed_parted_index_compute(
        &self,
        handle: &Arc<TableHandle>,
        date: Date,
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
            return Ok(handle.parted_index_for(date)?.map(|pi| (idx, pi)));
        }
        if !handle.is_in_memory() {
            let snap = handle.disk_snapshot(date)?;
            if let Some((col, pi)) = snap.partition.cluster_parted_index()? {
                let Some(idx) = idx_of(&col) else {
                    return Err(Error::CorruptLog(format!(
                        "cluster column {col:?} not in schema of {:?}",
                        handle.name()
                    )));
                };
                return Ok(Some((idx, pi)));
            }
        }
        Ok(None)
    }

    /// Check that every record body row (the first `body_keys.len()`
    /// record rows, claiming pre-seal positions `< body_rows`) is
    /// present in the sealed body with exact duplicate counts,
    /// without materialising keys for the whole partition:
    ///
    /// * group record rows by their cluster-symbol cell — every
    ///   stored row with that symbol lives in the one contiguous
    ///   `.parted` slice for it (`null_slice` for NULL symbols);
    /// * with a timestamp column (the seal order is
    ///   `(sym, ts, old_pos)`, so timestamps are non-decreasing
    ///   inside each slice): sort each group's rows by ts,
    ///   binary-search the ts run inside the slice, and
    ///   multiset-compare only those candidate stored rows;
    /// * without a timestamp column: multiset-compare against the
    ///   symbol's whole slice (still bounded by that slice, not the
    ///   partition).
    ///
    /// Decomposition is exact: a candidate stored row can only match
    /// a record row sharing its symbol and ts cells, both of which
    /// are part of every row key, so the (symbol, ts) groups
    /// partition both sides and per-group sub-multiset containment
    /// is equivalent to whole-body containment — including duplicate
    /// counts within each run.
    pub(super) fn verify_sealed_body<F: Fn(String) -> Error>(
        &self,
        body_keys: &[Vec<CellKey>],
        row_key: &dyn Fn(usize) -> Result<Vec<CellKey>>,
        ts_at: &dyn Fn(usize) -> Result<i64>,
        cluster_idx: usize,
        ts_idx: Option<usize>,
        pi: &PartedIndex,
        divergent: &F,
    ) -> Result<()> {
        let mut groups: HashMap<CellKey, Vec<usize>> = HashMap::new();
        for (i, row) in body_keys.iter().enumerate() {
            let sym = row
                .get(cluster_idx)
                .cloned()
                .ok_or_else(|| divergent(format!("record row {i} has no cluster cell")))?;
            groups.entry(sym).or_default().push(i);
        }
        for (sym, idxs) in groups {
            let slice = match &sym {
                CellKey::SymIdx(id) => pi.slice(*id),
                CellKey::SymNull => pi.null_slice(),
                other => {
                    return Err(divergent(format!(
                        "cluster cell {other:?} is not a symbol key"
                    )))
                }
            };
            if let Some(ti) = ts_idx {
                // Sort this group's record rows by ts value.
                let mut keyed: Vec<(i64, usize)> = Vec::with_capacity(idxs.len());
                for &i in &idxs {
                    let v = match body_keys[i].get(ti) {
                        Some(CellKey::Int(v)) => *v,
                        other => {
                            return Err(divergent(format!(
                                "record row {i} timestamp cell {other:?} is not an integer"
                            )))
                        }
                    };
                    keyed.push((v, i));
                }
                keyed.sort_by_key(|&(v, _)| v);
                let mut run_start = 0usize;
                while run_start < keyed.len() {
                    let v = keyed[run_start].0;
                    let mut run_end = run_start + 1;
                    while run_end < keyed.len() && keyed[run_end].0 == v {
                        run_end += 1;
                    }
                    let lo = ts_lower_bound(ts_at, &slice, v, false)?;
                    let hi = ts_lower_bound(ts_at, &slice, v, true)?;
                    if lo >= hi {
                        let i = keyed[run_start].1;
                        return Err(divergent(format!(
                            "record row {i} {:?} (ts={v}) is not present in the \
                             sealed body slice {slice:?} for symbol {sym:?}",
                            body_keys[i]
                        )));
                    }
                    let mut counts: HashMap<Vec<CellKey>, usize> = HashMap::new();
                    for r in lo..hi {
                        *counts.entry(row_key(r)?).or_insert(0) += 1;
                    }
                    for &(_, i) in &keyed[run_start..run_end] {
                        match counts.get_mut(&body_keys[i]) {
                            Some(c) if *c > 0 => *c -= 1,
                            _ => {
                                return Err(divergent(format!(
                                    "record row {i} {:?} is not present in the \
                                     sealed body (ts={v} run at stored rows \
                                     {lo}..{hi} of symbol {sym:?}'s slice {slice:?})",
                                    body_keys[i]
                                )))
                            }
                        }
                    }
                    run_start = run_end;
                }
            } else {
                let mut counts: HashMap<Vec<CellKey>, usize> = HashMap::new();
                for r in slice.clone() {
                    *counts.entry(row_key(r)?).or_insert(0) += 1;
                }
                for &i in &idxs {
                    match counts.get_mut(&body_keys[i]) {
                        Some(c) if *c > 0 => *c -= 1,
                        _ => {
                            return Err(divergent(format!(
                                "record row {i} {:?} is not present in the \
                                 sealed body slice {slice:?} for symbol {sym:?} \
                                 (no timestamp column to narrow by)",
                                body_keys[i]
                            )))
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Append entry whose `LogGap` message matches the given apply error:
    /// `(table, date, start_row)`. Batches are checked entry-by-entry.
    fn append_target_matching(kind: &RecordKind, msg: &str) -> Option<(String, Date, u64)> {
        if let RecordKind::Append {
            table,
            date,
            start_row,
            ..
        } = kind
        {
            let needle = format!(
                "Append to {table:?} partition {date} start_row={start_row} ahead of current rows="
            );
            if msg.contains(&needle) {
                return Some((table.clone(), *date, *start_row));
            }
        }
        None
    }

    /// Whether a record (or any entry of a Batch) creates `table`.
    fn record_creates_table(kind: &RecordKind, table: &str) -> bool {
        match kind {
            RecordKind::CreateTable { name, .. } => name == table,
            RecordKind::Batch { entries } => {
                entries.iter().any(|e| Self::record_creates_table(e, table))
            }
            _ => false,
        }
    }

    /// Decide whether a startup replay `LogGap` may be healed by
    /// discarding and rebuilding one table generation from its CREATE
    /// record in the WAL. Requires proof from the durable epoch map and
    /// an actual `CreateTable` at that exact WAL seq (never guesses via
    /// RENAME or a compacted-away CREATE).
    fn startup_heal_candidate(
        &self,
        record: &LogRecord,
        err: &Error,
        state: &Arc<super::super::state::ReplState>,
        wal: &Arc<super::super::log::Wal>,
        applied: u64,
        healed: &mut std::collections::HashSet<(String, u64)>,
    ) -> Result<Option<(String, u64)>> {
        let Error::LogGap(msg) = err else {
            return Ok(None);
        };
        let target = match &record.kind {
            RecordKind::Batch { entries } => entries
                .iter()
                .find_map(|e| Self::append_target_matching(e, msg)),
            other => Self::append_target_matching(other, msg),
        };
        let Some((table, _date, _start_row)) = target else {
            return Ok(None);
        };
        let Some((epoch_seq, id)) = state.name_epoch(&table) else {
            return Ok(None);
        };
        if id == 0 || epoch_seq == 0 || epoch_seq < wal.first_seq() || epoch_seq >= record.seq {
            return Ok(None);
        }
        let rewind_to = epoch_seq - 1;
        if rewind_to >= applied {
            return Ok(None);
        }
        if healed.contains(&(table.clone(), epoch_seq)) {
            return Ok(None);
        }
        let creates = match wal.read_at(epoch_seq)? {
            Some(rec) => Self::record_creates_table(&rec.kind, &table),
            None => false,
        };
        if !creates {
            return Ok(None);
        }
        healed.insert((table.clone(), epoch_seq));
        Ok(Some((table, epoch_seq)))
    }

    /// Replay WAL records with seq > applied_seq (startup recovery).
    /// Returns the number of records applied.
    pub fn replay_wal(&self) -> Result<usize> {
        let state = match self.replication() {
            Some(s) => s,
            None => return Ok(0),
        };
        let wal = match state.wal() {
            Some(w) => w,
            None => return Ok(0),
        };
        let _lock = self.repl_write_lock().lock();
        // #397 Step 1b (plan §4.2 rule 6): no manifest certification
        // while this loop applies records — replayed pieces may be
        // shape-skipped/converted against a newer generation, and
        // certifying them would poison the Step 1c cut. The guard
        // clears just before the single end-of-replay checkpoint
        // below, which certifies replay-written bytes only.
        let _replay_guard = state.begin_replay();
        // #397 Step 1c: manifests are static during replay (rule 6 —
        // nothing certifies while this loop applies), so drop any
        // piece-skip cache a previous replay/live apply on this thread
        // loaded and re-read the certified lsns as they are now.
        crate::manifest_recovery::clear_manifest_lsn_cache();
        // Cut the landed rows of unresolved txs first: visible counts
        // load from file lengths, and the replay below re-lands them.
        self.recover_open_txs_from_wal()?;
        // A fenced replica must not replay the record it could not
        // apply: the tree will be replaced wholesale by a snapshot at
        // a seq >= the fence, so replaying here would either wedge
        // startup again or apply positions against the wrong layout.
        if state.needs_snapshot() {
            return Ok(0);
        }
        let mut applied = state.applied_seq();
        // #613 follow-up: the persisted high-water mark before any
        // floor clamp/rewind below. Restored at the end of replay
        // (see the `set_applied` block) so the in-memory rewind
        // cannot move the watermark backwards past evidence a
        // previous boot persisted — e.g. a snapshot follower whose
        // retained WAL ends at the snapshot base while the
        // persisted applied already covers an applied tail record
        // the local WAL no longer holds (`snapshot_two_phase`).
        let boot_applied = applied;
        // A seal/vacuum/close record whose background publish had
        // not landed when the data watermark checkpointed past it
        // must replay even though `applied_seq` already covers it:
        // start at the seal floor and let `is_on_disk` skip every
        // non-seal record up to the data floor positionally. The
        // already-published case is safe too — the epoch/desc
        // fences in those records' apply turn a re-applied publish
        // into a no-op.
        let seal_floor = state.seal_replay_floor();
        if seal_floor < applied {
            applied = seal_floor;
        }
        // #509 B-shape: `load_replay_scope` may have lowered the
        // applied replay floor below the persisted applied seq to
        // rebuild a missing overlay payload from its retained WAL
        // record (see `missing_overlay_payload_txids`). Start the
        // loop there too; normally the floors are equal and this
        // clamp is a no-op.
        let applied_floor = state.applied_replay_floor();
        if applied_floor < applied {
            applied = applied_floor;
        }
        // #613: `load_replay_scope` clamps the applied replay
        // floor to the synced data floor (see there), so the
        // clamp above already starts this loop at the data floor
        // whenever persisted applied ran ahead of it. Rewind the
        // IN-MEMORY applied watermark to the loop start as well
        // (Raft `applied_state` precedent): window records must
        // not read as already-applied inside the apply guards
        // (`replay` shape-discard relaxation, stale/ghost skips),
        // or a torn pre-ALTER/COPY landing discards silently
        // instead of landing positionally. Fresh-window applies
        // advance it record by record; the end-of-replay
        // `set_applied` below restores the high-water mark.
        // The persisted file is untouched (rewind is in-memory
        // only and recomputes identically next boot).
        let data_floor = state.replay_floor();
        if data_floor < applied {
            applied = data_floor;
        }
        state.rewind_applied_in_memory(applied);
        // Snapshot base / compacted prefix: if the retained WAL starts
        // beyond the persisted applied seq, adopt the base. This also
        // covers a lazily-persisted applied_seq (see
        // `ReplState::set_applied`): replay from the first retained seq
        // is positional/idempotent against the column files.
        let first = wal.first_seq();
        if first > applied + 1 {
            applied = first - 1;
            state.set_applied(applied)?;
        }
        // Share per-partition snapshots across consecutive replay
        // records (dropped on every exit via the guard).
        let _verify_guard = ReplayVerifyGuard::new();
        // Batched WAL reads: `read_range_raw` holds the WAL lock for
        // one span read per segment run (frames are contiguous on
        // disk), instead of an open+seek+read per record in
        // `read_at`. On a never-checkpointed multi-million-record
        // WAL the per-record path dominated restart time; the
        // applies run outside the WAL lock exactly as before.
        const REPLAY_CHUNK: u64 = 512;
        let mut count = 0usize;
        // Guard: heal a damaged table generation at most once per
        // (table, CREATE epoch) during this replay, so a persistent
        // gap fails loudly instead of looping.
        let mut healed_generations: std::collections::HashSet<(String, u64)> = Default::default();
        // Set only by the startup-heal rewind below, which
        // intentionally replays a damaged generation from its
        // CREATE: the high-water restore must not override it.
        let mut heal_rewound = false;
        'restart: loop {
            let mut restart = false;
            'replay: loop {
                let next = applied + 1;
                let last = wal.last_seq();
                if next > last {
                    break 'replay;
                }
                let to = next.saturating_add(REPLAY_CHUNK - 1).min(last);
                let frames = wal.read_range_raw(next, to)?;
                if frames.is_empty() {
                    return Err(Error::LogGap(format!(
                        "WAL replay missing seq {next} (first={}, last={last})",
                        wal.first_seq(),
                    )));
                }
                for frame in &frames {
                    let record = match crate::repl::log::decode_frame_bytes(frame)? {
                        Some(r) => r,
                        None => {
                            let missing = applied + 1;
                            return Err(Error::LogGap(format!(
                                "WAL replay missing seq {missing} (first={}, last={last})",
                                wal.first_seq(),
                            )));
                        }
                    };
                    match self.apply_log_record_locked_from_wal(&record) {
                        Ok(()) => {}
                        Err(_) if state.needs_snapshot() => {
                            // A layout mismatch fenced this node during replay.
                            // Stop here (applied_seq stays below the offending
                            // record); startup succeeds and the follower asks
                            // the leader for a snapshot instead of failing on
                            // every restart (design §8.4.5).
                            break 'replay;
                        }
                        Err(e) => {
                            // Startup recovery (F-R1): an Append that is
                            // ahead of the partition's physical rows means
                            // this table generation's on-disk state is
                            // damaged (typically an interrupted DROP left a
                            // half-deleted partition). If the durable epoch
                            // map names a CREATE epoch for this table and
                            // the WAL at that exact seq is a CreateTable for
                            // it, discard the damaged generation and replay
                            // it from the CREATE. Never guess and never run
                            // on a live stream (this function is startup
                            // replay only).
                            if let Some((table, epoch_seq)) = self.startup_heal_candidate(
                                &record,
                                &e,
                                &state,
                                &wal,
                                applied,
                                &mut healed_generations,
                            )? {
                                let rewind_to = epoch_seq - 1;
                                crate::log_line!(
                                    "[repl] startup recovery: table {table:?} partition state \
                                     is behind WAL (record seq {}); discarding damaged \
                                     generation and replaying from CREATE at seq {epoch_seq}",
                                    record.seq
                                );
                                if let Ok(handle) = self.lookup_table(&table) {
                                    if !handle.is_in_memory() {
                                        if let Some(root) = self.root() {
                                            let root = root.to_path_buf();
                                            handle.remove_disk_partitions(&root)?;
                                        }
                                    }
                                    drop(handle);
                                }
                                self.remove_table(&table);
                                replay_verify_clear_all();
                                state.rewind_applied_for_recovery(rewind_to)?;
                                self.clear_tx_registry();
                                self.load_replay_scope()?;
                                applied = rewind_to;
                                heal_rewound = true;
                                restart = true;
                                break 'replay;
                            }
                            // Defence in depth (#358): a TxDmlCommit
                            // retained in the WAL by a pre-fix build
                            // whose insert hits a closed partition can
                            // never apply at its log position. Refuse
                            // the open naming the exact record instead
                            // of the bare io error — skipping it silently
                            // would break the record's cross-partition
                            // atomicity and every positional successor.
                            if let Error::PartitionClosed(date) = e {
                                let is_txdml = match &record.kind {
                                    RecordKind::TxDmlCommit(_) => true,
                                    RecordKind::Batch { entries } => entries
                                        .iter()
                                        .any(|en| matches!(en, RecordKind::TxDmlCommit(_))),
                                    _ => false,
                                };
                                if is_txdml {
                                    return Err(Error::CorruptLog(format!(
                                        "WAL replay refused record seq {} \
                                         (TxDmlCommit): insert partition {date} \
                                         is closed (late rows for a \
                                         closed/compressed date are refused); \
                                         record retained unshipped by a \
                                         pre-fix build — refusing to open the \
                                         data directory; truncate the WAL \
                                         after seq {} to roll this \
                                         never-applied transaction back, or \
                                         restore from backup",
                                        record.seq,
                                        record.seq - 1
                                    )));
                                }
                                return Err(Error::PartitionClosed(date));
                            }
                            return Err(e);
                        }
                    }
                    applied = record.seq;
                    count += 1;
                    if count > 10_000_000 {
                        break 'replay;
                    }
                }
            }
            if !restart {
                break 'restart;
            }
        }
        // Design §2.4 step 4: on a node that takes writes, a tx still
        // open after the whole log was abandoned by its client. A
        // replica keeps it: its leader may still be streaming chunks.
        if state.is_write_allowed() {
            self.abort_open_txs()?;
        }
        // #613 follow-up: never end replay below the persisted
        // boot high-water mark (the #613 rewind above is in-memory
        // scratch for the apply guards, not a watermark rollback):
        // when the retained WAL ends below `boot_applied` (snapshot
        // base shape), the loop's last record is not the high-water
        // mark — the persisted value is. The startup-heal path is
        // the one intentional exception.
        let target = if heal_rewound {
            applied
        } else {
            applied.max(boot_applied)
        };
        if target > state.applied_seq() {
            state.set_applied(target)?;
        }
        // End of replay: certification resumes for the bytes replay
        // itself wrote/verified (rule 6), still subject to the
        // writer's generation-change abort and prefix verify.
        drop(_replay_guard);
        if count > 0 {
            // Once per startup replay, not per record. The data goes to
            // disk before the state says it did.
            self.checkpoint_applied()?;
        }
        Ok(count)
    }

    /// Startup heal for the Raft power-loss class where column files
    /// are AHEAD of the surviving log (raft_powerloss cut 28 shape):
    /// a follower live-applied entries whose WAL frames were then
    /// lost to the cut, so its column files hold rows from log
    /// entries no surviving log contains. Torn-append recovery only
    /// equalizes column lengths (to the minimum), the visible
    /// watermark is seeded from those physical lengths, and
    /// positional re-apply published the surplus — so the node
    /// served rows no leader could prove, permanently divergent
    /// contents on an otherwise-converged Raft log.
    ///
    /// Fix: scan the surviving local WAL once and fold the
    /// APPLIED-proven physical end each `(table, partition)` is
    /// proven to have at the startup applied floor (persisted
    /// `applied_seq` raised to purge/snapshot coverage — the same
    /// watermark the Raft SM reports; `Append`/`TxDmlCommit`
    /// inserts carry absolute `start_row`s, so the proof needs no
    /// knowledge of the purged prefix). Any partition whose
    /// physical rows exceed its applied-proven end is truncated
    /// back to that end. Rows above the floor belong to entries
    /// that are either uncommitted on this log (the next leader
    /// may truncate them), committed-but-not-yet-applied here
    /// (the SM re-applies them after startup and re-lands their
    /// rows), or applied-but-not-yet-persisted (the persisted
    /// `applied_seq` can lag the persisted synced watermark when
    /// a checkpoint persisted while an open tx clamped the durable
    /// applied value; #371/#383 — the heal floor includes
    /// `synced_seq`, so fsynced-and-certified rows are proven at
    /// their absolute ends and only rows above every persisted
    /// watermark are cut) —
    /// cutting the unlanded surplus is safe in both directions, and it
    /// stops the visible watermark (seeded from physical files at
    /// open) from ever exceeding what the applied log proves.
    /// Partitions of a table created above coverage with no
    /// append in the surviving log at all are proven to 0.
    ///
    /// Why trusting persisted `synced_seq` in the floor is safe
    /// (#392 round 4): `mark_synced_to` is the only path that
    /// advances it, capped at the in-memory applied seq; in Raft
    /// mode that seq advances only on SM-delivered committed
    /// entries (or snapshot install, which zeroes synced first and
    /// bases applied at the snapshot's committed seq). A persisted
    /// pair with applied < synced therefore requires an open
    /// transaction's blocked watermark in (applied, synced] at
    /// persist time, with every record up to synced already landed
    /// by the SM — it cannot name uncommitted or foreign rows
    /// (the review's S1/S2/S3 hand-built `.repl_state` shapes have
    /// no WAL record that could have produced them, and fix-heal
    /// epoch/mode discipline refuses Raft opens on manual data).
    /// Experiment B (round 4: tracker in persisted writes over the
    /// Raft integration suites) found no execution with persisted
    /// synced above the highest SM-committed seq. Checkpoints also
    /// fsync the registered tier roots before certifying (#392 S5),
    /// so synced covers tier-resident column files too.
    ///
    /// Conservative by construction: a partition is truncated only
    /// on exact proof. Record kinds that rewrite physical rows in
    /// ways the fold cannot model exactly (vacuum, compression,
    /// ALTER, repair, chunked explicit transactions) mark their
    /// partition "unknown" and are skipped; tombstone deletes and
    /// sparse updates never move the physical end and leave the
    /// proof intact. A cut never reaches into a sealed clustered
    /// body. Truncation is a no-op when physical <= proven, and a
    /// scan failure abandons the heal (no truncation) rather than
    /// guessing — SM apply remains the authority and fails loudly
    /// on its own. Startup-only: the live stream never heals.
    pub fn heal_excess_rows_beyond_log(&self, coverage_seq: u64) -> Result<()> {
        // #397 Step 1c: Raft SM re-apply after this heal consults the
        // piece-skip cache on its own thread; clear ours so the heal
        // thread itself never acts on a pre-restart snapshot.
        crate::manifest_recovery::clear_manifest_lsn_cache();
        let Some(state) = self.replication() else {
            return Ok(());
        };
        // #392 S5: keep the registered tier roots current so the
        // next checkpoint certifies them too.
        self.refresh_sync_roots(&state);
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        if state.needs_snapshot() {
            // Fenced: the tree will be replaced wholesale by a
            // snapshot install; truncating towards the local log
            // would fight the coming replacement.
            return Ok(());
        }
        // #397 Step 2a remainder: (re)derive the manifest floor
        // here too — the Raft startup path reaches `applied_state`
        // through this heal, and the heal's own manifest subset
        // below only covers fold-proven partitions.
        self.refresh_certified_floor();
        let _lock = self.repl_write_lock().lock();
        // Proven floor (#383): persisted `applied_seq` raised to
        // purge/snapshot coverage AND to the persisted data-synced
        // watermark. `synced_seq` is persisted evidence the apply
        // landed and its column writes were fsynced before the
        // checkpoint that persisted it; it legitimately exceeds
        // the durable `applied_seq` when an open tx's blocked
        // watermark clamped the latter at persist time. Rows from
        // entries above every persisted watermark are cut here
        // and re-landed by SM re-apply iff they commit (their seqs
        // exceed the replay floor, so re-delivery is never
        // skipped); rows at/below synced must NOT be cut, because
        // replay skips them as already on disk and they would be
        // lost permanently. No per-write cost: both watermarks
        // already exist in `.repl_state`.
        let applied_floor = state
            .applied_seq()
            .max(coverage_seq)
            .max(state.persisted_synced_seq());
        // (table, date) -> proven physical end (`Some`), or unknown
        // (`None`): present-but-unknown partitions are never cut.
        let mut proven: HashMap<(String, Date), Option<u64>> = HashMap::new();
        let mut tx_tables: HashMap<u64, String> = HashMap::new();
        let mut created_after_coverage: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let first = wal.first_seq();
        let last = wal.last_seq();
        if last == 0 || last < first {
            return Ok(());
        }
        const SCAN_CHUNK: u64 = 512;
        let mut seq = first;
        let mut scan_complete = true;
        while seq <= last {
            let to = seq.saturating_add(SCAN_CHUNK - 1).min(last);
            let frames = match wal.read_range_raw(seq, to) {
                Ok(f) => f,
                Err(e) => {
                    crate::log_line!(
                        "[repl] startup heal: WAL scan failed at seq {seq} ({e}); \
                         abandoning excess-row heal (no truncation)"
                    );
                    scan_complete = false;
                    break;
                }
            };
            if frames.is_empty() {
                crate::log_line!(
                    "[repl] startup heal: WAL scan missing seq {seq}; \
                     abandoning excess-row heal (no truncation)"
                );
                scan_complete = false;
                break;
            }
            for frame in &frames {
                match crate::repl::log::decode_frame_bytes(frame) {
                    Ok(Some(record)) => fold_proven_rows_inner(
                        &record.kind,
                        record.seq,
                        applied_floor,
                        coverage_seq,
                        &mut proven,
                        &mut tx_tables,
                        &mut created_after_coverage,
                    ),
                    Ok(None) => {
                        scan_complete = false;
                        crate::log_line!(
                            "[repl] startup heal: undecodable WAL frame in scan; \
                             abandoning excess-row heal (no truncation)"
                        );
                        break;
                    }
                    Err(e) => {
                        scan_complete = false;
                        crate::log_line!(
                            "[repl] startup heal: WAL frame decode failed ({e}); \
                             abandoning excess-row heal (no truncation)"
                        );
                        break;
                    }
                }
            }
            if !scan_complete {
                break;
            }
            seq = to.saturating_add(1);
        }
        if !scan_complete {
            return Ok(());
        }
        // Zero-proof partitions: a table created above coverage
        // holds rows only from appends in this scan, so any of its
        // physical partitions with no append proof is proven to 0
        // rows (the cut took every append frame — its surplus must
        // not survive as visible rows).
        for table in &created_after_coverage {
            let handle = match self.lookup_table(table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if let Ok(dates) = handle.list_dates() {
                for date in dates {
                    proven.entry((table.clone(), date)).or_insert(Some(0));
                }
            }
        }
        // #397 Step 2a (first part): partitions the fold proves
        // (`Some`) heal as before, but a partition with a strict
        // manifest covering the heal floor (§5.2 cut: same
        // generation, schema pin matches, prefix CRCs verify,
        // `lsn >= applied_floor`, WAL covers the persisted
        // applied watermark — the 1c `cut_floor` gate) is cut to
        // the manifest-certified row count instead, with no
        // `.healproof` marker: the manifest is its provenance.
        // This also covers fold-poisoned (`None`) partitions the
        // fold could never cut (vacuum/compress/ALTER/TxChunk
        // rewrites) whenever their manifest certifies them. The
        // fold remains the fallback for uncertified partitions;
        // deleting it wholesale needs the derived-floor replay
        // resume (plan §5.2 step 6 wiring) — see the 2a report.
        let mut targets: Vec<((String, Date), Option<u64>)> = proven.into_iter().collect();
        targets.sort();
        // Pass 1: measure every proven partition first, so the
        // heal-provenance marker (F3) can be published BEFORE any
        // column file is cut. marker_ok=false (marker write
        // failed) vetoes truncations: cutting rows without
        // provenance would recreate the verify-data rc=1 shape.
        let root: Option<std::path::PathBuf> = self.root().map(std::path::Path::to_path_buf);
        let pre_marker = match &root {
            Some(r) => crate::partition::read_heal_proof(r),
            None => HashMap::new(),
        };
        // §5.2 manifest proof for one partition: strict manifest
        // (same generation + schema pin), `lsn >= applied_floor`,
        // prefix CRCs re-verified now, and the WAL covering the
        // persisted applied watermark (the 1c `cut_floor` gate —
        // never cut rows replay cannot re-land). Returns
        // `(certified_rows, manifest_lsn)`.
        // #450 F2: this heal only runs with the WAL open (early
        // return above when `state.wal()` is `None`), so coverage
        // reuses that `Wal::open` scan's tip instead of paying a
        // second full verification pass in the predicate.
        let wal_covers = wal.last_seq() >= state.applied_seq();
        let mut manifest_lsns: Vec<u64> = Vec::new();
        let manifest_proof = |table: &str,
                              date: Date,
                              handle: &crate::sql::catalog::TableHandle|
         -> Option<(u64, u64, crate::manifest_recovery::BootCut)> {
            if !wal_covers {
                return None;
            }
            let r = root.as_ref()?;
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(r, date),
            }
            .ok()?;
            let part = date_root.join(table);
            let storage = crate::partition::resolve_storage_dir(&part);
            let schema = handle.schema();
            let cut =
                crate::manifest_recovery::prepare_boot_cut(&part, &storage, schema, 0).ok()??;
            if !cut.strict || cut.manifest.lsn < applied_floor {
                return None;
            }
            crate::manifest_recovery::verify_boot_cut_prefix(&cut, &storage, schema).ok()?;
            let rows = cut.target_rows as u64;
            let lsn = cut.manifest.lsn;
            Some((rows, lsn, cut))
        };
        // plan: table, date, proven rows, physical rows, manifest-covered, cut
        let mut plan: Vec<(
            String,
            Date,
            u64,
            u64,
            bool,
            Option<crate::manifest_recovery::BootCut>,
        )> = Vec::new();
        for ((table, date), fold_proof) in targets {
            let handle = match self.lookup_table(&table) {
                Ok(h) => h,
                Err(e) => {
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         lookup failed ({e}); skipping excess-row truncation"
                    );
                    continue;
                }
            };
            let physical = match handle.physical_row_count_for_date(date) {
                Ok(n) => n as u64,
                Err(e) => {
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         physical row count failed ({e}); skipping"
                    );
                    continue;
                }
            };
            match manifest_proof(&table, date, &handle) {
                Some((certified_rows, lsn, cut))
                    if fold_proof.is_none_or(|f| certified_rows <= f) =>
                {
                    manifest_lsns.push(lsn);
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         manifest-certified cut to {certified_rows} rows (manifest lsn={lsn} \
                         >= heal floor {applied_floor}; fold proof {:?})",
                        fold_proof
                    );
                    plan.push((table, date, certified_rows, physical, true, Some(cut)));
                }
                Some((certified_rows, lsn, _cut)) => {
                    // The fold proves FEWER rows than the manifest
                    // certifies at its lsn: the manifest was blessed
                    // over bytes replay never proved (end-of-replay
                    // checkpoint sampling lengths incl. surplus).
                    // The tighter fold proof wins and keeps its
                    // `.healproof` provenance — never trust the
                    // looser certified count over the log proof.
                    manifest_lsns.push(lsn);
                    let proven_rows = fold_proof.expect("fold proof present in this arm");
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         fold proof {proven_rows} tighter than manifest rows \
                         {certified_rows} (lsn={lsn}); fold proof wins"
                    );
                    plan.push((table, date, proven_rows, physical, false, None));
                }
                None => {
                    let Some(proven_rows) = fold_proof else {
                        continue;
                    };
                    plan.push((table, date, proven_rows, physical, false, None));
                }
            }
        }
        if !manifest_lsns.is_empty() {
            crate::log_line!(
                "[repl] startup heal: derived certified_global_floor={} \
                 (min over {} manifest-covered partition lsns, applied floor {applied_floor}; \
                 stored floor {} now feeds applied_state/retention, §5.2 step 6)",
                crate::manifest_recovery::certified_global_floor(&manifest_lsns, applied_floor),
                manifest_lsns.len(),
                state.certified_floor()
            );
        }
        let mut marker_ok = true;
        // Horizon = last seq in the surviving WAL at heal time:
        // SM re-apply advances the marker up to it; the first
        // applied append above it clears the entry (round-3
        // bounded lifecycle — see `HealProofEntry`).
        // Manifest-covered partitions carry their provenance in
        // the manifest itself: no `.healproof` entry is written
        // for them (2a). Fold-cut partitions keep the marker.
        let marker_entries: Vec<(String, String, u64, u64, u64)> = plan
            .iter()
            .filter(|(_, _, proven_rows, physical, manifest_covered, _)| {
                physical > proven_rows && !manifest_covered
            })
            .map(|(t, d, p, _, _, _)| (t.clone(), d.to_string(), applied_floor, *p, last))
            .collect();
        if !marker_entries.is_empty() {
            if let Some(r) = &root {
                if let Err(e) = crate::partition::write_heal_proof(r, &marker_entries) {
                    crate::log_line!(
                        "[repl] startup heal: heal-proof marker write failed ({e}); \
                         abandoning excess-row truncation (no unprovenanced cuts)"
                    );
                    marker_ok = false;
                }
            }
            // No root (in-memory engine): no files, no marker, no
            // offline verifier — the cut proceeds unmarked.
        }
        // Pass 2: cut. After each successful cut, rewrite the
        // partition's `.checksums` sidecar from the truncated
        // bytes (unique staging + atomic rename inside
        // `write_partition_checksums`), so the offline verifier
        // never sees ShorterThanRecorded for a healed partition.
        // A partition carrying a PRE-EXISTING marker whose rows
        // are already at/below the proof gets the same sidecar
        // rewrite: that is the crash-during-heal completion path
        // (kill after the marker, before/during the cut or the
        // sidecar rewrite) — this heal is idempotent, so the next
        // startup finishes exactly those steps.
        //
        // The rewrite fires ONLY when a sidecar already exists:
        // an absent sidecar verifies clean as Unverified, and
        // creating one on the healed node alone would diverge
        // its file tree from peers that checkpointed nothing
        // (byte-identical-tree invariant).
        // Partition root for the certified-state restore (#459):
        // same tier-aware resolution as `rewrite_sidecar` below.
        let part_path_for =
            |table: &str, date: Date, handle: &TableHandle| -> Option<std::path::PathBuf> {
                let r = root.as_ref()?;
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(date),
                    None => crate::tiering::date_root_on_disk(r, date),
                }
                .ok()?;
                Some(date_root.join(table))
            };
        let rewrite_sidecar = |table: &str, date: Date, handle: &TableHandle| {
            let Some(r) = &root else { return };
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(r, date),
            };
            // #343: unconfigured tier — skip the heal rewrite (never
            // write a sidecar into the hot tree for a tiered date).
            let Ok(date_root) = date_root else { return };
            let part = date_root.join(table);
            let storage = crate::partition::resolve_storage_dir(&part);
            if !storage.is_dir() {
                return;
            }
            if !storage.join(crate::partition::CHECKSUMS_FILE).exists() {
                return;
            }
            // #388: trusted form — this heal just cut (or verified
            // already-cut) bytes against its WAL proof above, so
            // the sidecar rewrite is this operation's own
            // provenance, not a checkpoint re-certifying disk bytes.
            if let Err(e) =
                crate::partition::write_partition_checksums_trusted(&storage, handle.schema())
            {
                crate::log_line!(
                    "[repl] startup heal: table {table:?} partition {date}: \
                     post-heal sidecar rewrite failed ({e}); will retry next startup"
                );
            }
        };
        // #468: when the fold proof cuts a partition BELOW its
        // manifest-certified row count (the fold wins over a
        // manifest blessed over unproven surplus), the manifest no
        // longer describes the live files: reads would refuse a
        // legitimately healed partition forever ("shorter than the
        // manifest-certified N"). Drop the superseded `.manifest`
        // after the cut lands — the heal marker + trusted sidecar
        // carry provenance until the next checkpoint re-certifies.
        // Idempotent: a crash between cut and drop replays the
        // same fold proof next startup and drops it then.
        let drop_superseded_manifest =
            |table: &str, date: Date, handle: &TableHandle, proven_rows: u64| {
                let Some(part) = part_path_for(table, date, handle) else {
                    return;
                };
                if let Ok(Some(m)) = crate::manifest::PartitionManifest::read_from(&part) {
                    if m.rows > proven_rows {
                        let _ = std::fs::remove_file(part.join(".manifest"));
                        crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             dropped superseded manifest (certified {} rows > \
                             log-proven {proven_rows}); next checkpoint re-certifies",
                            m.rows
                        );
                    }
                }
            };
        let mut stale_clears: Vec<(String, String)> = Vec::new();
        for (table, date, proven_rows, physical, manifest_covered, cut) in plan {
            let handle = match self.lookup_table(&table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if physical <= proven_rows {
                // #468: crash-during-heal completion — a prior heal
                // cut the files but died before dropping the
                // superseded manifest (fold proof below certified);
                // finish the drop now (no-op when the manifest
                // certifies at/below the proven rows).
                drop_superseded_manifest(&table, date, &handle, proven_rows);
                // #459 §5.2 step 3: even with no surplus to cut, a
                // manifest-covered partition's overlay pointers are
                // restored from the certified pointer bytes — a
                // newer uncertified on-disk pointer (snapshot_end
                // within the certified rows) must not survive.
                if manifest_covered {
                    if let (Some(cut), Some(part_path)) =
                        (&cut, part_path_for(&table, date, &handle))
                    {
                        match crate::manifest_recovery::restore_certified_state(&part_path, cut) {
                            Ok(()) => handle.invalidate_date_bg(date),
                            Err(e) => crate::log_line!(
                                "[repl] startup heal: table {table:?} partition {date}: \
                                 certified overlay restore failed ({e}); partition left as-is"
                            ),
                        }
                    }
                }
                if pre_marker.contains_key(&(table.clone(), date.to_string())) {
                    rewrite_sidecar(&table, date, &handle);
                    if manifest_covered {
                        // The manifest supersedes any fold-era
                        // provenance marker for this partition.
                        stale_clears.push((table.clone(), date.to_string()));
                        continue;
                    }
                }
                // Legacy/expired marker (round-3): horizon already
                // at/below its floor (no catch-up appends remain
                // for it to track) yet the applied floor has since
                // moved past it — expire it now so this partition
                // verifies with full checks. New-format markers
                // with horizon > floor keep the advance path.
                if let Some((mfloor, _mend, mhorizon)) =
                    pre_marker.get(&(table.clone(), date.to_string()))
                {
                    if *mhorizon <= *mfloor && applied_floor > *mfloor {
                        stale_clears.push((table.clone(), date.to_string()));
                    }
                }
                continue;
            }
            if !marker_ok && !manifest_covered {
                continue;
            }
            // Never cut into a live tombstone/update overlay: the
            // overlay's `snapshot_end` indexes physical rows, so
            // truncating below it would leave a committed pointer
            // whose snapshot_end exceeds the recovered physical
            // rows (the seed-13 `.updated` corruption shape,
            // #362). The proof fold models every row-landing kind,
            // so this should be unreachable; if it ever fires, the
            // surplus stays (loudly logged) instead of corrupting
            // the partition. A snapshot that cannot even be taken
            // (e.g. an already-corrupt overlay) likewise vetoes
            // the cut.
            // #459: for a manifest-covered partition the certified
            // overlay boundaries govern (snapshot_end <= certified
            // rows by manifest invariant); probing the on-disk
            // pointer would let a rogue uncertified pointer veto
            // (or survive) the certified cut. Certified payloads
            // are verified explicitly just before the truncate.
            if !manifest_covered && !handle.is_in_memory() {
                let overlay_end = match handle.disk_snapshot(date) {
                    Ok(snap) => {
                        let upd = snap.updated.as_ref().map_or(0, |u| u.snapshot_end);
                        let del = snap.deleted.as_ref().map_or(0, |d| d.snapshot_end);
                        Some(upd.max(del) as u64)
                    }
                    Err(e) => {
                        crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             overlay snapshot probe failed ({e}); skipping truncation"
                        );
                        None
                    }
                };
                match overlay_end {
                    Some(end) if end > proven_rows => {
                        crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             {physical} physical rows exceed log-proven {proven_rows} but a \
                             live overlay indexes {end} rows; skipping truncation"
                        );
                        continue;
                    }
                    Some(_) => {}
                    None => continue,
                }
            }
            match self.sealed_parted_index(&handle, date) {
                Ok(Some((_, pi))) if (proven_rows as usize) < pi.body_rows() => {
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         {physical} physical rows exceed log-proven {proven_rows} but the \
                         cut reaches into the sealed body ({} rows); skipping",
                        pi.body_rows()
                    );
                    continue;
                }
                Ok(_) => {}
                Err(e) => {
                    crate::log_line!(
                        "[repl] startup heal: table {table:?} partition {date}: \
                         sealed-body probe failed ({e}); skipping"
                    );
                    continue;
                }
            }
            // #459: certified overlay payloads must verify BEFORE
            // the cut — truncating first and failing the restore
            // would leave a rogue on-disk pointer beside cut columns.
            if manifest_covered {
                if let (Some(cut), Some(part_path)) = (&cut, part_path_for(&table, date, &handle)) {
                    if let Err(e) =
                        crate::manifest_recovery::verify_certified_overlay_payloads(&part_path, cut)
                    {
                        crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             certified overlay payload verification failed ({e}); \
                             skipping truncation"
                        );
                        continue;
                    }
                }
            }
            // Boot heal (#414 exempt): runs at node start, after
            // the previous incarnation drained on shutdown, so
            // cutting below the seeded published-looking physical
            // count strands no mapping.
            // #556/mg78: cutting a marked published-copy generation
            // to the log-proven 0 in place leaves an emptied husk;
            // the replayed COPY would then flip a FRESH gen-N
            // beside it and node file sets would diverge from
            // peers that never rewound. Remove the marked husk
            // generation instead (boot-only: this incarnation
            // serves no readers yet): the replay re-flips a fresh
            // gen-000001 exactly like peers. Publishes never reuse
            // a generation name (#578). Manifest-covered
            // partitions keep the certified-restore path below.
            let mut husk_cleared = false;
            if proven_rows == 0 && !manifest_covered {
                if let Some(part_path) = part_path_for(&table, date, &handle) {
                    let _ = handle.drop_partition_writer(date);
                    match crate::partition::remove_live_marked_generation(&part_path) {
                        Ok(true) => {
                            husk_cleared = true;
                            handle.invalidate_date_bg(date);
                            crate::log_line!(
                                "[repl] startup heal: table {table:?} partition {date}: \
                                 removed marked published-copy generation husk \
                                 ({physical} surplus rows belonged to entries absent \
                                 from the surviving log and will re-land iff the \
                                 leader replicates them)"
                            );
                        }
                        Ok(false) => {}
                        Err(e) => crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: \
                             marked husk removal failed ({e}); truncating in place"
                        ),
                    }
                }
            }
            match if husk_cleared {
                // The removal already cut the bytes; this call
                // resets the visible watermark to the actual
                // post-removal physical count (0 — every column
                // missing under the legacy root is the allowed
                // interrupted-creation shape), so no stale
                // visible>physical watermark survives the husk
                // removal (startup_heal torn-edge cases).
                handle.truncate_partition_date_at_boot(date, 0)
            } else {
                handle.truncate_partition_date_at_boot(date, proven_rows)
            } {
                Ok(actual) => {
                    if !husk_cleared {
                        crate::log_line!(
                            "[repl] startup heal: table {table:?} partition {date}: truncated \
                             {physical} physical rows to the log-proven {proven_rows} \
                             ({actual} rows remain; surplus rows belonged to entries absent \
                             from the surviving log and will re-land iff the leader \
                             replicates them)"
                        );
                    }
                    // #459 §5.2 step 3: restore the certified
                    // overlay pointers (or remove uncertified ones
                    // the manifest certifies none of) + `.closed` /
                    // `CURRENT` / `.attrs` from the manifest, then
                    // drop any overlay state seeded from the rogue
                    // on-disk pointers.
                    if manifest_covered {
                        if let (Some(cut), Some(part_path)) =
                            (&cut, part_path_for(&table, date, &handle))
                        {
                            match crate::manifest_recovery::restore_certified_state(&part_path, cut)
                            {
                                Ok(()) => handle.invalidate_date_bg(date),
                                Err(e) => crate::log_line!(
                                    "[repl] startup heal: table {table:?} partition {date}: \
                                     certified overlay restore failed ({e})"
                                ),
                            }
                        }
                    }
                    rewrite_sidecar(&table, date, &handle);
                    // #468: fold proof below the manifest-certified
                    // count supersedes the manifest (see helper).
                    drop_superseded_manifest(&table, date, &handle, proven_rows);
                    if manifest_covered
                        && pre_marker.contains_key(&(table.clone(), date.to_string()))
                    {
                        stale_clears.push((table.clone(), date.to_string()));
                    }
                }
                Err(e) => crate::log_line!(
                    "[repl] startup heal: table {table:?} partition {date}: \
                     truncation to {proven_rows} rows failed ({e}); skipping"
                ),
            }
        }
        if !stale_clears.is_empty() {
            if let Some(r) = &root {
                if let Err(e) = crate::partition::clear_heal_proof_partitions(r, &stale_clears) {
                    crate::log_line!(
                        "[repl] startup heal: stale heal-marker expiry failed ({e}); \
                         will retry next startup"
                    );
                }
            }
        }
        Ok(())
    }

    /// Undo a leader record whose apply failed (layer 3 above).
    /// Always returns `Err`: the original apply error when rollback
    /// fully succeeded (statement applied nowhere, retryable), or
    /// [`Error::OutcomeUnknown`] after poisoning the node when it
    /// could not.
    pub(super) fn rollback_failed_leader_record(
        &self,
        state: &std::sync::Arc<crate::repl::state::ReplState>,
        wal: &std::sync::Arc<crate::repl::log::Wal>,
        record: &LogRecord,
        pre_rows: &[(String, Date, u64)],
        orig: Error,
    ) -> Result<LogRecord> {
        // A serial INSERT is logged as a batch of `[SeqAlloc..., Append...]`.
        // Sequence records write no partitions, so they do not turn a
        // rollback-able all-Append statement into an OutcomeUnknown poison
        // case (a `setval` in the same statement behaves the same way).
        let all_append = match &record.kind {
            RecordKind::Append { .. } => true,
            RecordKind::Batch { entries } => entries.iter().all(|e| {
                matches!(
                    e,
                    RecordKind::Append { .. }
                        | RecordKind::SeqAlloc { .. }
                        | RecordKind::SeqSetVal { .. }
                )
            }),
            _ => false,
        };
        let poison = |state: &std::sync::Arc<crate::repl::state::ReplState>,
                      reason: String,
                      msg: String|
         -> Result<LogRecord> {
            state.poison_apply(reason);
            Err(Error::OutcomeUnknown(msg))
        };
        // #483/#484 round 4: certification failures no longer reach
        // this rollback at all — background publishes certify in
        // their worker (or latch via #404), and a synchronous
        // close's failed pre-certification latches and skips the
        // entry, returning Ok. What remains is
        // an IO failure inside a synchronous
        // close's inline seal: the pre-apply certification can pass
        // vacuously (nothing dirty to sync), after which the close's
        // own staging/dir syncs are the first strict syncs to meet
        // the fault — before any `CURRENT` flip or `.closed` marker
        // lands. The close is idempotent and the record is retained
        // for replay/peers; the retry is a new close record that
        // re-seals deterministically on every node. Poisoning here
        // wedged the node for a transient fsync failure (the round-2
        // compress case).
        if matches!(orig, Error::Io(_)) && record_has_sync_publish(&record.kind) {
            // Advance the in-memory applied watermark past this
            // retained record (the successful-apply path sets it
            // after the entries run; here the entries failed first).
            // Without this the record sits below `applied_seq`
            // forever and every later pipelined statement waits
            // indefinitely for its apply turn behind it. In-memory
            // only (no fsync), so the fault cannot fail it; the WAL
            // record itself is retained for replay/peers as above.
            let _ = state.set_applied_and_last_write(record.seq);
            wal.wake_streamers();
            return Err(orig);
        }
        if all_append {
            // Roll partitions back first (reverse touch order), then
            // drop the WAL record. Either step failing leaves the
            // outcome unknown: the retained record may apply on
            // restart replay, and the streamer gate meanwhile keeps
            // it off replicas (`seq > applied_seq`).
            let mut rollback_err: Option<Error> = None;
            for (table, date, keep) in pre_rows.iter().rev() {
                let res = self
                    .lookup_table(table)
                    .and_then(|h| h.truncate_partition_date(*date, *keep))
                    .map(|_| ());
                if let Err(e) = res {
                    if rollback_err.is_none() {
                        rollback_err = Some(e);
                    }
                }
            }
            if let Some(rb) = rollback_err {
                return poison(
                    state,
                    format!("apply failed ({orig}); partition rollback failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: partition rollback \
                         failed ({rb}); WAL record seq {} retained unshipped; node \
                         poisoned until restart",
                        record.seq
                    ),
                );
            }
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); record seq {} retained unshipped; node poisoned \
                         until restart",
                        record.seq
                    ),
                ),
            };
        }
        // Layout-fenced generated commits (leader rollback): a Batch /
        // UpdateCommit / DeleteCommit(Marker) / TxDmlCommit whose layout
        // prevalidation (Phase 1 validates every partition before any
        // file is written) raced a seal/vacuum publish before logging. The
        // prevalidation runs before ANY batch entry applies, so nothing
        // from this record touched disk or memory; drop any chunked
        // DELETE staging named by the marker, truncate the WAL record,
        // and report a retryable SchemaChanged — never poison the
        // leader (and never retain an unrollback-able kind 22 whose
        // replay at restart would fence).
        let layout_fence = matches!(
            &orig,
            Error::CorruptLog(msg)
                if msg.starts_with("UpdateCommit layout mismatch")
                    || msg.starts_with("DeleteCommit layout mismatch")
                    || msg.starts_with("TxDmlCommit layout mismatch")
        );
        if layout_fence {
            let retry_msg = match &orig {
                Error::CorruptLog(msg) => msg.clone(),
                _ => "captured statement layout mismatch".to_string(),
            };
            match wal.truncate_after(record.seq - 1) {
                Ok(()) => {
                    match &record.kind {
                        RecordKind::DeleteCommitMarker { txid, .. } => {
                            if self.peek_delete_staging(*txid).is_some() {
                                self.finish_delete_staging(*txid);
                            }
                        }
                        RecordKind::Batch { entries } => {
                            for entry in entries {
                                if let RecordKind::DeleteCommitMarker { txid, .. } = entry {
                                    if self.peek_delete_staging(*txid).is_some() {
                                        self.finish_delete_staging(*txid);
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                    return Err(Error::SchemaChanged(format!(
                        "{retry_msg}; retry the statement"
                    )));
                }
                Err(rb) => {
                    return poison(
                        state,
                        format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                        format!(
                            "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                             failed ({rb}); record seq {} retained unshipped; node poisoned \
                             until restart",
                            record.seq
                        ),
                    );
                }
            }
        }
        // Closed-partition refusal (#358): a TxDmlCommit (possibly in a
        // Batch with SeqAlloc/SeqSetVal bookkeeping) whose Phase-1 fence
        // refused an insert into a closed/compressed partition. Phase 1
        // validates every partition before any file is written, so
        // nothing from this record landed; truncate the WAL record and
        // return the clean PartitionClosed (55000) — never poison, and
        // never retain a record whose replay at restart would refuse
        // the whole data directory.
        let closed_txdml = matches!(orig, Error::PartitionClosed(_))
            && match &record.kind {
                RecordKind::TxDmlCommit(_) => true,
                RecordKind::Batch { entries } => entries
                    .iter()
                    .any(|e| matches!(e, RecordKind::TxDmlCommit(_))),
                _ => false,
            };
        if closed_txdml {
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); record seq {} retained unshipped; node poisoned \
                         until restart",
                        record.seq
                    ),
                ),
            };
        }
        if let RecordKind::CreateTable { name, .. } = &record.kind {
            // Single-table create: remove the half-created table,
            // then drop the WAL record.
            let mut remove_err: Option<Error> = None;
            if let Ok(handle) = self.lookup_table(name) {
                if !handle.is_in_memory() {
                    if let Some(root) = self.root() {
                        let root = root.to_path_buf();
                        if let Err(e) = handle.remove_disk_partitions(&root) {
                            remove_err = Some(e);
                        }
                        crate::sql::constraints::remove_constraints_file(&root, name);
                    }
                }
            }
            self.remove_table(name);
            if let Some(rb) = remove_err {
                return poison(
                    state,
                    format!("apply failed ({orig}); create rollback failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: CreateTable rollback \
                         failed ({rb}); node poisoned until restart"
                    ),
                );
            }
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); node poisoned until restart"
                    ),
                ),
            };
        }
        // ALTER_TABLE / RENAME_TABLE (review fix 1): the publish
        // itself undoes every converted partition while holding
        // the commit lock (schema_alter rollback), swapping the
        // catalog only on full success. When the on-disk state
        // verifiably matches the pre-statement generation, the
        // statement applied nowhere: drop the WAL record and
        // report the original error WITHOUT poisoning, exactly
        // like the Append/CreateTable rollbacks above. Anything
        // else (partial conversion, unreadable schema) keeps the
        // poison-until-restart behavior below.
        let clean_alter = match &record.kind {
            RecordKind::AlterTable {
                table,
                expected_version,
                ..
            } => match self.lookup_table(table) {
                Ok(h) if h.is_in_memory() => true,
                _ => self.root().is_some_and(|root| {
                    crate::schema_alter::alter_partitions_at_version(root, table, *expected_version)
                }),
            },
            RecordKind::RenameTable { new_name, .. } => self
                .root()
                .is_some_and(|root| crate::schema_alter::rename_fully_undone(root, new_name)),
            _ => false,
        };
        if clean_alter {
            return match wal.truncate_after(record.seq - 1) {
                Ok(()) => Err(orig),
                Err(rb) => poison(
                    state,
                    format!("apply failed ({orig}); wal rollback truncate failed ({rb})"),
                    format!(
                        "apply failed ({orig}); outcome unknown: WAL rollback truncate \
                         failed ({rb}); record seq {} retained unshipped; node poisoned \
                         until restart",
                        record.seq
                    ),
                ),
            };
        }
        poison(
            state,
            format!(
                "apply failed ({orig}); kind {} is not rollback-able",
                record.kind_byte()
            ),
            format!(
                "apply failed ({orig}); outcome unknown: statement kind {} cannot be \
                 rolled back; WAL record seq {} retained unshipped; node poisoned \
                 until restart",
                record.kind_byte(),
                record.seq
            ),
        )
    }
}
