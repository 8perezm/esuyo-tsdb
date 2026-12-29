use super::*;

impl Table {
    /// Truncate partition `date` back to `keep_rows` rows: flush and
    /// drop its writer, then shorten every column file to
    /// `keep_rows * width` bytes. Used to roll back a partially
    /// applied replicated statement on the leader (the WAL record is
    /// truncated away in the same operation; see
    /// `Engine::log_and_apply_locked`). A missing partition is a
    /// no-op; a column file missing from the resolved generation is
    /// a loud error unless the shape is the all-missing or the
    /// `keep_rows == 0` COPY segment-rollback shape for the
    /// rolling-back txid passed to `truncate_partition_to_for_txid`
    /// (#274/#287), never a silent skip. The next append
    /// reopens the writer and re-derives sorted/last-ts state from
    /// the truncated files.
    pub(crate) fn truncate_partition_to(&self, date: Date, keep_rows: u64) -> Result<()> {
        self.truncate_partition_to_for_txid(date, keep_rows, None)
    }

    /// `truncate_partition_to` for a caller rolling back one specific
    /// transaction (`rollback_txid = Some(txid)`, the COPY Segment
    /// rollback in `src/sql/tx.rs`, threaded through
    /// `TableHandle::truncate_partition_date_for_txid`): at
    /// `keep_rows == 0` a missing live column is legitimized only by
    /// that txid's complete segment file per missing column plus its
    /// `.seg-<txid>--start` meta (`#287` round 3). Every other caller
    /// goes through `truncate_partition_to` (`None`) and gets the
    /// strict rule: any missing column beside a present file is
    /// `CorruptColumnFile`. Lock order unchanged.
    pub(crate) fn truncate_partition_to_for_txid(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
    ) -> Result<()> {
        self.truncate_partition_to_inner(
            date,
            keep_rows,
            rollback_txid.map(crate::partition::SegmentRollbackProof::MetaFile),
        )
    }

    /// `truncate_partition_to_for_txid` for the replicated apply path
    /// (#287 round 4): allocation evidence is the commit record's
    /// recorded start (`committed_start`), not a `--start` meta file
    /// (the replicated path writes none). Legitimizes only when
    /// `committed_start == keep_rows`; completeness checks unchanged.
    pub(crate) fn truncate_partition_to_for_commit_record(
        &self,
        date: Date,
        keep_rows: u64,
        txid: u64,
        committed_start: u64,
    ) -> Result<()> {
        self.truncate_partition_to_inner(
            date,
            keep_rows,
            Some(crate::partition::SegmentRollbackProof::CommitRecord {
                txid,
                start_row: committed_start,
            }),
        )
    }

    fn truncate_partition_to_inner(
        &self,
        date: Date,
        keep_rows: u64,
        proof: Option<crate::partition::SegmentRollbackProof>,
    ) -> Result<()> {
        truncate_fault_check()?;
        // Fence the by-path truncate (#243): the partition path is
        // resolved once below and files are opened by path, so a
        // MOVE must not relocate/delete the tree mid-truncate.
        let _tier_guard = self.tier_write_guard(date)?;
        let path = self.partition_path(date)?;
        // Lock order (#286): exactly `tier -> publish_gate ->
        // writers -> writer_guard` (see `src/partition.rs`). Take
        // `writers` FIRST, then the writer guard inside it — the
        // same order `append_inner` / `ensure_partition_writer`
        // use — so no AB-BA cycle against an append is possible
        // (`writers` is a non-reentrant `std` mutex; the guard's
        // reentrancy does not protect an inversion). The guard is
        // acquired while `writers` is held, flush/drop/`take_dirty`
        // run under both, then `writers` is released and the guard
        // alone is held across `resolve_storage_dir`, the
        // pre-flight check and the whole `set_len` + sync loop.
        // Every generation switch (`flip_current` /
        // `remove_current` plus superseded-generation deletion)
        // takes this same guard, so the generation resolved here
        // cannot be flipped away and deleted between resolve and
        // cut — the window in which the pre-#274 code silently
        // skipped every column and returned `Ok(())` with the
        // rolled-back rows still live in the successor generation.
        let was_dirty;
        let writer_guard: Arc<crate::partition::WriterGuardEntry>;
        let _writer_guard_lock;
        {
            let mut writers = crate::lock(&self.writers);
            writer_guard = writers
                .map
                .get(&date)
                .map(|w| Arc::clone(&w.writer_guard))
                .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
            _writer_guard_lock = writer_guard.mutex.lock();
            if let Some(writer) = writers.map.get_mut(&date) {
                // Best-effort (#381): the cut below sets absolute
                // lengths and drops this writer, so a flush failure
                // here (the ENOSPC that provoked the rollback) must
                // not abort the truncation before any file is cut.
                let _ = writer.flush_buffers();
            }
            if let Some(writer) = writers.remove(date) {
                drop(writer);
            }
            // The truncation below (set_len + sync, or the dirty sync
            // for unshortened files) makes the partition durable, so
            // it leaves the dirty-evicted set either way.
            was_dirty = writers.take_dirty(date);
        }
        if !path.is_dir() {
            return Ok(());
        }
        let storage = resolve_storage_dir(&path);
        // Test/fault-inject pause in the resolve->truncate window
        // (#274): a generation switch attempted while parked must
        // block on the writer guard held above.
        truncate_pause_checkpoint(&self.name);
        // A compressed generation is immutable whole-file state:
        // truncating its RAW siblings to a smaller row count would
        // corrupt it. Refuse loudly (mirrors `truncate_partition_tail`).
        if crate::compression::generation_is_compressed(&storage) {
            return Err(Error::Unsupported(
                "cannot truncate a compressed partition generation".into(),
            ));
        }
        // Pre-flight (#274, refined #287): under the writer guard
        // the resolved generation cannot move, so missing column
        // files are never the silent-skip signature of the pre-#274
        // bug (every lookup missed the deleted generation, `Ok(())`
        // was returned, and the caller published the untruncated
        // physical count over rolled-back rows). Checked BEFORE the
        // first `set_len` so a loud error never leaves a half-cut
        // partition behind. Missing files stay loud — mirroring
        // `recover_partition_dir`'s refusal of a torn generation —
        // unless the shape is provably not torn:
        //   * every column missing with the storage dir present
        //     (interrupted creation: nothing to cut, the physical
        //     count derives as 0), or
        //   * `keep_rows == 0`, the caller is rolling back a specific
        //     txid (`rollback_txid`), that txid's `.seg-<txid>--start`
        //     meta exists, and each missing live column has its
        //     complete `.seg-<txid>--<column>` segment file (the
        //     COPY-commit rollback shape: renamed columns restored
        //     as empty live placeholders by
        //     `rollback_segment_rename`, not-yet-renamed columns
        //     still only in segment files; cut the present files
        //     to 0).
        // Any other missing column beside a present file — kept
        // rows or not, present files empty or not, complete segments
        // of another/mixed txid or without the start meta aside — is
        // `CorruptColumnFile`: on a torn live generation
        // (`recover_partition_dir` refuses the same directory)
        // `keep_rows == 0` must not silently cut the survivors.
        let storage_exists = storage.is_dir();
        let mut metas: Vec<Option<fs::Metadata>> = Vec::with_capacity(self.schema.len());
        let mut missing_flags: Vec<bool> = Vec::with_capacity(self.schema.len());
        let mut first_missing: Option<PathBuf> = None;
        let mut any_present = false;
        for definition in &self.schema {
            let file_path = storage.join(crate::types::column_file_name(&definition.name));
            match fs::metadata(&file_path) {
                Ok(meta) => {
                    any_present = true;
                    missing_flags.push(false);
                    metas.push(Some(meta));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if first_missing.is_none() {
                        first_missing = Some(file_path);
                    }
                    missing_flags.push(true);
                    metas.push(None);
                }
                Err(e) => return Err(Error::Io(e)),
            }
        }
        if let Some(missing) = &first_missing {
            let copy_rollback_shape = keep_rows == 0
                && crate::partition::missing_columns_have_complete_segments_proof(
                    &path,
                    &self.schema,
                    &missing_flags,
                    proof,
                    keep_rows,
                );
            let missing_allowed = storage_exists && (!any_present || copy_rollback_shape);
            if !missing_allowed {
                return Err(Error::CorruptColumnFile(format!(
                    "truncate_partition_to: column file {} missing from the \
                     live generation while the partition writer guard is held \
                     (keep_rows={keep_rows}, storage_exists={storage_exists}); \
                     refusing to report a rollback that did not cut",
                    missing.display()
                )));
            }
        }
        // #381: plan EVERY cut (and validate every precondition)
        // before the first `set_len`. The previous loop validated
        // lazily per column — `var_blob_len_at` for a torn-short
        // blob failed only after every earlier column had already
        // been shortened, leaving a half-cut partition that live
        // reads reject as corrupt; and a file already shorter than
        // its desired length was silently left short while the
        // rollback reported success. Preconditions that fail here
        // (a present file shorter than `keep_rows` requires, or a
        // blob shorter than `offsets[keep_rows]`) mean acked bytes
        // are already gone: refuse loudly with NOTHING cut, so the
        // caller poisons (outcome unknown) instead of publishing a
        // rollback that did not happen, and boot recovery reconciles
        // the untouched torn shape. The one extension allowed is a
        // zero-length var offsets placeholder at `keep_rows == 0`
        // (COPY segment-rollback shape): extending it to the single
        // zero entry is semantically exact, not fabricated rows.
        struct Cut {
            path: PathBuf,
            desired: u64,
            actual: u64,
        }
        // Nothing-landed case: when EVERY present column already
        // holds fewer complete rows than `keep_rows`, this rollback
        // has nothing to cut — the failed statement never landed
        // its rows (e.g. a positional LogGap whose `start_row` is
        // ahead of the physical count: leader rollback truncates to
        // that ahead `start_row` and must succeed as a no-op, not
        // poison the node). Only when some column DOES hold rows
        // beyond `keep_rows` is a short file evidence of lost acked
        // bytes worth refusing over (plan validation below).
        let mut phys_max_rows: Option<u64> = None;
        for (definition, meta) in self.schema.iter().zip(metas.iter()) {
            let Some(meta) = meta else { continue };
            let rows = if definition.is_var_blob_storage() {
                (meta.len() / 8).saturating_sub(1)
            } else {
                meta.len() / definition.width().max(1) as u64
            };
            phys_max_rows = Some(phys_max_rows.map_or(rows, |m: u64| m.max(rows)));
        }
        if let Some(max_rows) = phys_max_rows {
            if max_rows < keep_rows {
                return Ok(());
            }
        }
        let mut cuts: Vec<Cut> = Vec::new();
        for (definition, meta) in self.schema.iter().zip(metas.iter()) {
            let Some(meta) = meta else {
                continue;
            };
            let file_path = storage.join(crate::types::column_file_name(&definition.name));
            if definition.is_var_blob_storage() {
                // Offset pairs: keep `keep_rows + 1` offset entries and
                // truncate the blob to `offsets[keep_rows]` (design §5.4).
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &file_path.to_string_lossy(),
                ));
                let desired_offsets = (keep_rows + 1).saturating_mul(8);
                if meta.len() == 0 && keep_rows == 0 {
                    cuts.push(Cut {
                        path: file_path,
                        desired: desired_offsets,
                        actual: 0,
                    });
                    continue;
                }
                if meta.len() < desired_offsets {
                    return Err(Error::CorruptColumnFile(format!(
                        "truncate_partition_to: column file {} is {} bytes, shorter than the {} bytes keep_rows={keep_rows} requires; acked bytes lost, refusing a half rollback",
                        file_path.display(),
                        meta.len(),
                        desired_offsets
                    )));
                }
                // Validates offsets[keep_rows] against the blob
                // BEFORE any file is cut (see plan comment above).
                let blob_len =
                    crate::partition::var_blob_len_at(&file_path, &blob_path, keep_rows)?;
                cuts.push(Cut {
                    path: file_path,
                    desired: desired_offsets,
                    actual: meta.len(),
                });
                if let Ok(bmeta) = fs::metadata(&blob_path) {
                    cuts.push(Cut {
                        path: blob_path,
                        desired: blob_len,
                        actual: bmeta.len(),
                    });
                }
                continue;
            }
            let desired = keep_rows.saturating_mul(definition.require_fixed_width()? as u64);
            if meta.len() < desired {
                return Err(Error::CorruptColumnFile(format!(
                    "truncate_partition_to: column file {} is {} bytes, shorter than the {} bytes keep_rows={keep_rows} requires; acked bytes lost, refusing a half rollback",
                    file_path.display(),
                    meta.len(),
                    desired
                )));
            }
            cuts.push(Cut {
                path: file_path,
                desired,
                actual: meta.len(),
            });
        }
        // Cut EVERY planned file even when one cut/sync fails: the
        // lengths must move together or the partition is torn.
        // Report the first failure after the last attempt.
        // #388: track real shrinkage so a successful cut can
        // rewrite an existing sidecar under this operation's own
        // provenance (see `write_partition_checksums_trusted`).
        let shrank_any = cuts.iter().any(|c| c.actual > c.desired);
        let mut cut_err: Option<Error> = None;
        for cut in &cuts {
            let step: Result<()> = (|| {
                if cut.actual != cut.desired {
                    if cut.actual < cut.desired {
                        // `actual < desired` reaches here only for the
                        // validated zero-length offsets placeholder
                        // (8 zero bytes = the single entry 0); every
                        // other short file was refused in the plan.
                        // Growing in place cannot strand a mapping.
                        let file = OpenOptions::new().write(true).open(&cut.path)?;
                        file.set_len(cut.desired)?;
                        file.sync_all()?;
                    } else {
                        // Shrink (#420): COW cut — pinned snapshots
                        // keep the old inode, hardlinked siblings
                        // cut along (#428), and an unmaterialisable
                        // copy fails loudly instead of truncating
                        // the pinned inode in place (#429).
                        crate::partition::cut_column_file_to_len(&cut.path, cut.desired)?;
                    }
                    record_synced_file(&cut.path);
                } else if was_dirty {
                    // Unshortened but flushed-but-unsynced (evicted):
                    // sync so a later flush does not miss it.
                    let file = OpenOptions::new().append(true).open(&cut.path)?;
                    file.sync_all()?;
                    record_synced_file(&cut.path);
                }
                Ok(())
            })();
            if let Err(e) = step {
                if cut_err.is_none() {
                    cut_err = Some(e);
                }
            }
        }
        // #434: any cut that actually changed a live file's length
        // (shrink, or the validated zero-placeholder extension) is a
        // non-append mutation — bump the writer-guard epoch under
        // the guard held above, on the error path too (earlier
        // files may already be cut), so a `#382` pre-sync watermark
        // recorded before this rollback truncate can never cover
        // bytes an INSERT later regrows to the recorded length
        // (reviewer case 3; this inner serves the replicated
        // TxCommit rollback at `sql/tx.rs` ~2382). `shrank_any`
        // alone would miss the extension-only shape, hence the
        // `actual != desired` test over every planned cut.
        if cuts.iter().any(|c| c.actual != c.desired) {
            writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
        }
        match cut_err {
            None => {
                if shrank_any && storage.join(crate::partition::CHECKSUMS_FILE).exists() {
                    crate::partition::write_partition_checksums_trusted(&storage, &self.schema)?;
                }
                Ok(())
            }
            Some(e) => Err(e),
        }
    }
}
