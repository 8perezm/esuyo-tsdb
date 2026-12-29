use super::*;

impl Table {
    /// Partitions an auto-seal round triggered by `before` would seal:
    /// unsealed, unclosed, unheld dates strictly older than `before`.
    /// Pure/plumbing only — no files are touched. Shared by the
    /// standalone `append` trigger and the replicated leader preflight
    /// (design §8.4.3 rule 2), so both pick exactly the same dates.
    pub(crate) fn auto_seal_targets(&self, before: Date) -> Vec<Date> {
        let Some(col) = self.cluster_by.clone() else {
            return Vec::new();
        };
        let Ok(dates) = self.partitions() else {
            return Vec::new();
        };
        // Held partitions (open in-place tx tails, in-flight
        // statements) must not be permuted: abort / rollback
        // truncation addresses rows positionally. An open DELETE
        // scan holds its partitions the same way (design §12:
        // auto-seal defers, never discards).
        let holds = crate::lock(&self.auto_seal_holds).clone();
        let delete_holds: HashSet<Date> = crate::lock(&self.delete_holds).keys().copied().collect();
        let mut out = Vec::new();
        for date in dates {
            if date >= before || holds.contains(&date) || delete_holds.contains(&date) {
                continue;
            }
            let Ok(root) = self.partition_path(date) else {
                continue;
            };
            if root.join(".closed").exists() {
                continue;
            }
            let storage = resolve_storage_dir(&root);
            if crate::attributes::PartedIndex::load(&storage, &col)
                .ok()
                .flatten()
                .is_some()
            {
                continue;
            }
            out.push(date);
        }
        out
    }

    /// Seal every unsealed, unclosed partition strictly older than
    /// `before` (best effort; see `append`).
    pub(crate) fn maybe_auto_seal_older(&self, before: Date) {
        if self.cluster_by.is_none() {
            return;
        }
        for date in self.auto_seal_targets(before) {
            // Background build: the rollover INSERT only captures a
            // cheap fence and enqueues; the streaming permutation and
            // rewrite run off the INSERT path (bg-seal module).
            crate::bg_seal::schedule_table(self, date);
        }
    }

    /// Leader-only preflight (design §8.4.3 rule 2): given the dates a
    /// replicated Append batch touches and the current Raft term,
    /// return the newest date that is "first for date" on this leader
    /// and should trigger one auto-seal round. The set is reset on a
    /// term change so a newly elected leader seals older partitions
    /// again instead of leaving them unsorted for ever. Mirrors the
    /// `first_for_date` test in `append` (which is disabled on
    /// replicated nodes) without touching files.
    pub(crate) fn leader_auto_seal_trigger(&self, dates: &[Date], term: u64) -> Option<Date> {
        if self.cluster_by.is_none() || dates.is_empty() {
            return None;
        }
        let mut seen = crate::lock(&self.auto_seal_seen);
        if self.auto_seal_seen_term.swap(term, Ordering::SeqCst) != term {
            seen.clear();
        }
        let mut trigger = None;
        for &date in dates {
            if seen.insert(date) {
                trigger = Some(trigger.map_or(date, |t: Date| t.max(date)));
            }
        }
        trigger
    }

    /// Seal the partition for `date` clustered by the configured
    /// `CLUSTER BY` column (or the column persisted in its `.attrs`
    /// by an earlier/offline seal): rewrites the body sorted by
    /// `(sym, ts)` with a parted index (see <https://tsdb.esuyo.com/docs/model/clustered-partitions/>).
    ///
    /// The partition stays open for appends afterwards — later rows
    /// form the tail segment. Errors if the table has no cluster
    /// column configured or persisted. Idempotent.
    pub fn seal_partition(&self, date: Date) -> Result<SealOutcome> {
        self.ensure_writable()?;
        // Fence the whole by-path seal (#250): the guard is held
        // across resolve + writer drop + generation rewrite, so a
        // MOVE finalization waits for the seal to publish and its
        // catch-up then mirrors the sealed tree into the target
        // tier. Acquired before the writers lock (lock order).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "seal");
        let Some(col) = self.seal_column_for(&root) else {
            return Err(Error::Unsupported(format!(
                "table {:?} has no CLUSTER BY column configured",
                self.name
            )));
        };
        // #307: sealing a date with no partition (or a partition
        // holding zero physical rows) is a no-op that creates
        // nothing — like VACUUM — instead of materialising a
        // skeleton partition for a date that holds no data.
        if !root.is_dir() || crate::partition::live_partition_rows(&root, &self.schema) == 0 {
            return Ok(SealOutcome {
                date: Some(date),
                rows: 0,
                symbols: 0,
                generation: String::new(),
                already_sealed: true,
                elapsed_ms: 0,
            });
        }
        // Flush + drop this date's writer so no handle points at the
        // superseded generation while files are rewritten.
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        fs::create_dir_all(&root)?;
        let schema_file = root.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file_with_header(
                &schema_file,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        let mut outcome = seal_partition_dir(&root, &self.schema, &col)?;
        outcome.date = Some(date);
        Ok(outcome)
    }

    /// Flush + drop `date`'s writer and return `(partition_root,
    /// schema)` for a lock-free compression build (COMPRESSION §6):
    /// the caller runs `compress_partition_dir` WITHOUT holding the
    /// table lock, passing the commit lock as the publish lock so
    /// INSERTs keep flowing during encoding.
    pub(crate) fn prepare_compress(&self, date: Date) -> Result<(PathBuf, Vec<ColumnDef>)> {
        self.ensure_writable()?;
        // Fence resolve + flush (#250). Callers that build on the
        // returned root must hold their own tier guard across the
        // build+publish (catalog `compress_partition_date`, the
        // leader prediction in `compress_entries`); standalone SQL
        // COMPRESS additionally holds layout guards.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "compress");
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        Ok((root, self.schema.clone()))
    }

    /// Source layout descriptor for a compress of `date`, or `None`
    /// when the live generation is already compressed. Eligibility
    /// failures (open partition, live tombstone) are errors.
    pub(crate) fn compress_source_desc(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        // Fence the by-path descriptor read (#250): a MOVE must not
        // switch/delete the source tree between resolve and read.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::compression::check_compressible(&root, &self.schema, true)
    }

    /// Flush + drop `date`'s writer and return `(partition_root,
    /// schema)` for a lock-free vacuum build/prediction.
    pub(crate) fn prepare_vacuum(&self, date: Date) -> Result<(PathBuf, Vec<ColumnDef>)> {
        self.ensure_writable()?;
        // Fence resolve + flush (#250), as in `prepare_compress`.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "vacuum");
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        Ok((root, self.schema.clone()))
    }

    /// Log-position fence for a replicated vacuum of `date`
    /// (#404 F1: source layout + overlay identities, no predicted
    /// post-state; `None` = nothing reclaimable, log nothing).
    pub(crate) fn vacuum_record_fence(
        &self,
        date: Date,
    ) -> Result<Option<crate::vacuum::VacuumRecordFence>> {
        // Fence the by-path descriptor read (#250).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::vacuum::vacuum_record_fence(&root, &self.schema)
    }

    /// Synchronously vacuum `date`: build lock-free, publish under
    /// the writers guard. No-op when nothing is reclaimable.
    pub fn vacuum_partition(&self, date: Date) -> Result<crate::vacuum::VacuumOutcome> {
        self.ensure_writable()?;
        // Fence the WHOLE synchronous vacuum (#250): prepare, fence
        // read, lock-free build and publish all run on the root
        // resolved here, so a MOVE finalization must wait for the
        // publish (its catch-up then mirrors the vacuumed tree).
        // `prepare_vacuum`'s own guard nests reentrantly.
        let _tier_guard = self.tier_write_guard(date)?;
        let (root, schema) = self.prepare_vacuum(date)?;
        for _ in 0..3 {
            let fence = crate::vacuum::vacuum_fence_of(&root, &schema, self.schema_version())?;
            let below = fence
                .deleted
                .as_ref()
                .map_or(0, |d| d.deleted_below(fence.rows));
            if below == 0 {
                return Ok(crate::vacuum::VacuumOutcome {
                    rows: fence.rows,
                    generation: fence.generation,
                    deleted_removed: 0,
                    elapsed_ms: 0,
                    already_vacuumed: true,
                    superseded_cleanup: Vec::new(),
                });
            }
            let built = crate::vacuum::build_vacuum_generation(&root, &schema, fence, true)?;
            let tmp_dir = built.tmp_dir.clone();
            let decoded_dir = built.decoded_dir.clone();
            let result = self.with_writers_for_seal(date, || {
                crate::vacuum::publish_built_vacuum(&root, &schema, built, true)
            });
            match result {
                Ok(mut o) => {
                    // Writers guard released: deferred superseded
                    // cleanup runs here, never under the guard.
                    crate::vacuum::run_superseded_cleanup(&root, &o.superseded_cleanup);
                    o.superseded_cleanup.clear();
                    return Ok(o);
                }
                Err(Error::SchemaChanged(_)) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    if let Some(d) = &decoded_dir {
                        let _ = std::fs::remove_dir_all(d);
                    }
                    continue;
                }
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    if let Some(d) = &decoded_dir {
                        let _ = std::fs::remove_dir_all(d);
                    }
                    return Err(e);
                }
            }
        }
        Err(Error::SchemaChanged(format!(
            "partition {} changed during vacuum; retry VACUUM",
            root.display()
        )))
    }

    /// Like [`Self::compress_source_desc`] but an *open* partition is
    /// not an error: the SQL `COMPRESS TABLE` preflight uses this for
    /// older-than-newest dates it will close itself as part of the
    /// command (the close is logged/replicated separately, exactly
    /// like `Engine::close_partition`). The tombstone refusal still
    /// applies here; callers that will seal-vacuum via the close
    /// consult [`Self::has_live_tombstone`] instead.
    pub(crate) fn compress_source_desc_maybe_open(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        // Fence the by-path descriptor read (#250).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::compression::check_compressible(&root, &self.schema, false)
    }

    /// Whether `date` carries a live tombstone pointer (see
    /// [`crate::compression::partition_has_live_tombstone`]).
    pub(crate) fn has_live_tombstone(&self, date: Date) -> Result<bool> {
        // Fence the by-path probe (#250): the descriptor must name
        // the live tree, not a tree a MOVE just deleted.
        let _tier_guard = self.tier_write_guard(date)?;
        crate::compression::partition_has_live_tombstone(&self.partition_path(date)?, &self.schema)
    }

    /// Current layout descriptor of `date`'s partition.
    pub(crate) fn layout_desc_for(&self, date: Date) -> Result<crate::partition::LayoutDesc> {
        let _tier_guard = self.tier_write_guard(date)?;
        crate::partition::current_layout_desc(&self.partition_path(date)?)
    }

    /// Seal the partition for `date`: flush+fsync and drop its writers, ensure
    /// the partition directory and `.schema` exist, then write the `.closed`
    /// marker. Later appends to `date` fail with
    /// [`crate::Error::PartitionClosed`], including after reopen.
    pub fn close_partition(&self, date: Date) -> Result<()> {
        self.close_partition_inner(date, true)
    }

    /// Close without the clustered seal: flush writers and write the
    /// `.closed` marker only. Replication replay of a `ClosePartition`
    /// record whose log position precedes tombstone/update commits
    /// already on disk (crash after those files landed but before
    /// their checkpoint persisted `applied_seq`) must reproduce the
    /// first apply — which sealed with no overlay live — instead of
    /// vacuum-filtering later records' rows into a new generation.
    pub(crate) fn close_partition_no_seal(&self, date: Date) -> Result<()> {
        self.close_partition_inner(date, false)
    }

    fn close_partition_inner(&self, date: Date, seal: bool) -> Result<()> {
        self.ensure_writable()?;
        // Fence the WHOLE close (#250): writer drop, dirty sync,
        // optional seal, `.attrs` persist and the `.closed` marker
        // all land by the resolved path. A MOVE finalization waits
        // for active guards, then its catch-up mirrors the closed
        // tree into the target tier — the marker can never be
        // written into a superseded tier. Acquired before the
        // writers lock (lock order: the mover's in-fence hook takes
        // that lock while finalization waits on this guard).
        let _tier_guard = self.tier_write_guard(date)?;
        let mut writer_state: Option<(String, bool)> = None;
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(writer) = writers.remove(date) {
                if let (Some(ts_name), sorted) = (writer.ts_col.clone(), writer.ts_sorted) {
                    writer_state = Some((ts_name, sorted));
                }
                drop(writers);
                let mut writer = writer;
                writer.sync_all()?;
                drop(writer);
            }
        }
        if was_dirty {
            // Evicted-and-unsynced appends must be durable before the
            // partition is sealed/closed (the cached-writer case
            // above already synced via `sync_all`).
            self.sync_partition_files(date)?;
        }
        let path = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "close");
        fs::create_dir_all(&path)?;
        let schema_file = path.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file_with_header(
                &schema_file,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        // Phase 7a: closing a clustered table's partition seals it
        // clustered first (the seal writes `.attrs` itself, with the
        // post-rewrite sorted flag, so the persist below is skipped).
        let mut sealed_now = false;
        if seal {
            if let Some(col) = self.seal_column_for(&path) {
                let rows =
                    Partition::new(path.clone(), date, self.name.clone(), self.schema.clone())
                        .row_count()
                        .unwrap_or(0);
                if rows > 0 {
                    seal_partition_dir(&path, &self.schema, &col)?;
                    sealed_now = true;
                }
            }
        }
        // Persist the sorted attribute: from the writer state when we
        // had the partition open, else computed once from the column
        // file (older partitions without `.attrs`).
        match (sealed_now, writer_state) {
            (true, _) => {}
            (false, writer_state) => match writer_state {
                Some((ts_name, sorted)) => {
                    let mut flags = crate::attributes::read_attrs(&path).unwrap_or_default();
                    flags.insert(ts_name, sorted);
                    let _ = crate::attributes::write_attrs_atomic(&path, &flags);
                }
                None => {
                    if crate::attributes::read_attrs(&path).is_none() {
                        // Compute lazily once and persist on close.
                        let partition = Partition::new(
                            path.clone(),
                            date,
                            self.name.clone(),
                            self.schema.clone(),
                        );
                        let _ = partition.persist_attrs();
                    }
                }
            },
        }
        crate::partition::write_closed_marker(&path)?;
        Ok(())
    }
}
