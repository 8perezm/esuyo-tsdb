use super::*;

impl TableHandle {
    /// Effective `CLUSTER BY` column for sealing `date`: the table
    /// config, else (disk only) the partition's persisted `.attrs`
    /// cluster line. `None` = not sealable. Unvalidated.
    pub(crate) fn seal_column_for_date(&self, date: Date) -> Option<String> {
        match &self.kind {
            TableKind::Mem(_) => self.cluster_by.clone(),
            TableKind::Disk(disk) => disk.lock().seal_column_for_date(date),
        }
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// on disk tables (in-memory tables never auto-seal: no-op).
    /// See `DiskTable::set_auto_seal_hold`.
    pub(crate) fn set_auto_seal_hold(&self, date: Date, held: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            // #553: never `disk.lock()` here — see
            // `DiskTable::set_auto_seal_hold`.
            disk.set_auto_seal_hold(date, held);
        }
    }

    /// Whether `date` is auto-seal-held (in-place COPY tail open).
    /// See `DiskTable::auto_seal_hold`. Lock-free w.r.t. the table
    /// mutex (#553): the bg-vacuum publish calls this under the
    /// writers lock, where taking the table mutex deadlocks
    /// against appends (table -> writers).
    pub(crate) fn auto_seal_hold(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.auto_seal_hold(date),
        }
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// for an in-flight standalone DELETE scan (design §12:
    /// auto-seal *defers* partitions with an open DELETE instead
    /// of discarding it like an explicit SEAL). Refcounted on the
    /// `Table`, so it composes with `auto_seal_holds`. Disk only.
    pub(crate) fn set_delete_hold(&self, date: Date, held: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.set_delete_hold(date, held);
        }
    }

    /// Leader-only auto-seal preflight (design §8.4.3 rule 2): the
    /// newest touched date that should trigger one logged seal round.
    pub(crate) fn leader_auto_seal_trigger(&self, dates: &[Date], term: u64) -> Option<Date> {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock().leader_auto_seal_trigger(dates, term)
        } else {
            None
        }
    }

    /// Dates an auto-seal round triggered by `before` would rewrite
    /// (unsealed, unclosed, unheld, strictly older than `before`).
    /// The internal schema-stamp sentinel (`1970.01.01`, created empty
    /// at `CREATE TABLE`) is not a data partition and must never
    /// consume an auto-seal round / `SealPartition` record.
    pub(crate) fn auto_seal_targets(&self, before: Date) -> Vec<Date> {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock()
                .auto_seal_targets(before)
                .into_iter()
                .filter(|d| !crate::tiering::is_schema_stamp_date(*d))
                .collect()
        } else {
            Vec::new()
        }
    }

    /// Background variant of `auto_seal_older` for the SQL INSERT/COPY
    /// paths: schedule `SealPartition` jobs on the handle so the worker
    /// can also fix the visible watermark when a seal vacuums
    /// tombstones. `Table::append` delegates here when a handle owns it.
    pub(crate) fn auto_seal_older_bg(self: &Arc<Self>, before: Date) {
        for date in self.auto_seal_targets(before) {
            let _ = crate::bg_seal::schedule_handle_auto(Arc::clone(self), date);
        }
    }

    /// Check that `col` names an existing `SYMBOL` column: the same
    /// requirement `seal_partition_date` apply enforces.
    pub(crate) fn validate_seal_column(&self, col: &str) -> Result<()> {
        match self.schema.iter().find(|c| c.name == col) {
            Some(def) if def.ty == ColumnType::Symbol => Ok(()),
            Some(def) => Err(Error::ColumnTypeMismatch {
                column: col.to_string(),
                expected: ColumnType::Symbol,
                found: def.ty,
            }),
            None => Err(Error::UnknownColumn(col.to_string())),
        }
    }

    /// Validate that sealing `date` can succeed cluster-wise,
    /// mirroring exactly what [`Self::seal_partition_date`] needs
    /// (a configured column, or a disk partition's own persisted
    /// cluster line, naming a symbol column). Leader paths run this
    /// BEFORE logging/proposing a `SealPartition`, and apply runs it
    /// to turn already-logged invalid records into warned no-ops.
    pub(crate) fn validate_sealable(&self, date: Date) -> Result<()> {
        let col = self.seal_column_for_date(date).ok_or_else(|| {
            Error::Unsupported(format!(
                "table {:?} has no CLUSTER BY column configured",
                self.name
            ))
        })?;
        self.validate_seal_column(&col)
    }

    /// Seal one partition clustered by the table's `CLUSTER BY`
    /// column (no-op outcome on in-memory tables without one).
    pub fn seal_partition_date(&self, date: Date) -> Result<crate::cluster::SealOutcome> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let col_idx = self.cluster_col_idx().ok_or_else(|| {
                    Error::Unsupported(format!(
                        "table {:?} has no CLUSTER BY column configured",
                        self.name
                    ))
                })?;
                // Missing partition: sealing an absent date is a
                // no-op success (mirrors disk behaviour for empty
                // partitions created by SEAL).
                if !mem.dates().contains(&date) {
                    return Ok(crate::cluster::SealOutcome {
                        date: Some(date),
                        rows: 0,
                        symbols: 0,
                        generation: "mem".to_string(),
                        already_sealed: true,
                        elapsed_ms: 0,
                    });
                }
                let already = mem.parted_index(date, col_idx).is_some_and(|pi| {
                    pi.body_rows()
                        == mem
                            .read()
                            .get(&date)
                            .and_then(|c| c.first())
                            .map_or(0, MemColumn::len)
                });
                let (rows, symbols) = mem.seal_partition(&self.schema, date, col_idx)?;
                Ok(crate::cluster::SealOutcome {
                    date: Some(date),
                    rows,
                    symbols,
                    generation: "mem".to_string(),
                    already_sealed: already,
                    elapsed_ms: 0,
                })
            }
            TableKind::Disk(disk) => {
                // #307: sealing a date with no partition (or zero
                // physical rows) is a no-op that creates nothing,
                // success with 0 rows — mirroring the in-memory
                // arm's missing-date no-op above.
                if self.physical_row_count_for_date(date)? == 0 {
                    return Ok(crate::cluster::SealOutcome {
                        date: Some(date),
                        rows: 0,
                        symbols: 0,
                        generation: String::new(),
                        already_sealed: true,
                        elapsed_ms: 0,
                    });
                }
                // Vacuum-on-seal accounting (design §9.1): capture
                // the tombstoned-below-visible count BEFORE the
                // seal filters those rows out of the body, so the
                // watermark can drop by exactly that many after.
                let (visible_before, deleted_below) = {
                    let snap = self.disk_snapshot(date)?;
                    let below = snap
                        .deleted
                        .as_ref()
                        .map_or(0, |s| s.deleted_below(snap.row_count));
                    (snap.row_count, below)
                };
                // Serialize against whole-statement writers: the seal
                // rewrites the partition under the writer, so no
                // standalone append may interleave with it. Sealing
                // permutes rows; with tombstones it also filters
                // them, which the watermark adjustment below owns.
                let _commit = self.commit_guard();
                // Phase 7f Bug #19: drop this partition's cached
                // template BEFORE sealing. A scan-warmed cache
                // holds every opened column mmap (plus grouped
                // indexes) resident; the seal then re-mmaps the
                // same source files column by column, double-
                // counting resident pages toward peak RSS (a bench host
                // @100M rows: 3.58 GB scan-warmed SQL seal vs
                // 1.16 GB offline). Dropping the cache entry first
                // bounds the seal to its own streaming mmaps (one
                // column at a time, dropped per column inside
                // `seal_partition_dir`), like `admin cluster`.
                // In-flight snapshots keep their own clones of the
                // old generation; the CURRENT flip remains the
                // single commit point.
                disk.invalidate_date(date);
                let outcome = {
                    let table = disk.lock();
                    table.seal_partition(date)?
                };
                disk.invalidate_date(date);
                if deleted_below > 0 {
                    self.set_visible_count(date, visible_before - deleted_below);
                }
                Ok(outcome)
            }
        }
    }

    /// Validate that `date` can be compressed (closed, no live
    /// tombstone) and return its source layout descriptor (`None`
    /// when already compressed). Leader paths run this BEFORE
    /// logging; in-memory tables are refused.
    pub(crate) fn validate_compressible(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().compress_source_desc(date),
        }
    }

    /// Like [`Self::validate_compressible`] but tolerates an open
    /// partition (`None` still means already compressed). SQL
    /// `COMPRESS TABLE` uses it for older-than-newest dates it closes
    /// itself as part of the command.
    pub(crate) fn validate_compressible_maybe_open(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().compress_source_desc_maybe_open(date),
        }
    }

    /// Whether `date`'s live generation is already column-compressed.
    pub(crate) fn partition_is_compressed(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.lock().partition_generation_is_compressed(date),
        }
    }

    /// Whether `date` carries a live tombstone pointer.
    pub(crate) fn partition_has_live_tombstone(&self, date: Date) -> Result<bool> {
        match &self.kind {
            TableKind::Mem(_) => Ok(false),
            TableKind::Disk(disk) => disk.lock().has_live_tombstone(date),
        }
    }

    /// Flush `date` and return its `(root, schema)` for a lock-free
    /// compression build/prediction (see `Table::prepare_compress`).
    pub(crate) fn prepare_compress_date(
        &self,
        date: Date,
    ) -> Result<(std::path::PathBuf, Vec<ColumnDef>)> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().prepare_compress(date),
        }
    }

    /// Current layout descriptor of `date` (replication fence checks).
    pub(crate) fn current_layout_desc_for_date(
        &self,
        date: Date,
    ) -> Result<crate::partition::LayoutDesc> {
        match &self.kind {
            TableKind::Mem(_) => Ok(crate::partition::LayoutDesc::default()),
            TableKind::Disk(disk) => disk.lock().layout_desc_for(date),
        }
    }

    /// Compress one partition (standalone SQL path): flushes under
    /// the table lock, encodes lock-free, publishes under the commit
    /// lock (via `opts.publish_lock`), then invalidates the cached
    /// partition handle so readers re-resolve the new generation.
    pub fn compress_partition_date(
        &self,
        date: Date,
        opts: &crate::compression::CompressOptions,
    ) -> Result<crate::compression::CompressOutcome> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => {
                // #307: compressing a date with no partition (or
                // zero physical rows) is a no-op that creates
                // nothing, success with 0 rows affected.
                if self.physical_row_count_for_date(date)? == 0 {
                    return Ok(crate::compression::CompressOutcome {
                        rows: 0,
                        generation: String::new(),
                        codec_crc: 0,
                        already_compressed: true,
                        elapsed_ms: 0,
                    });
                }
                // Fence the WHOLE compress (#250): prepare (flush),
                // the lock-free encode on the returned root and the
                // publish all run under this guard, so a MOVE can
                // only switch after the compressed generation has
                // published (its catch-up mirrors it). Standalone
                // SQL COMPRESS additionally holds layout guards
                // (guard order layout -> write -> commit at
                // publish); the guard is reentrant with
                // `prepare_compress`'s own.
                let _tier_guard = match self.tier_registry() {
                    Some(reg) if !reg.is_hot_only() => Some(reg.begin_write(date)?),
                    _ => None,
                };
                let (root, schema) = self.prepare_compress_date(date)?;
                // #480: hold the publish gate across the compress
                // publish phase so the flip cannot interleave with a
                // reader's snapshot pinning (bg seal/vacuum do the
                // same); the encode itself stays lock-free.
                let outcome = crate::compression::compress_partition_dir_gated(
                    &root,
                    &schema,
                    opts,
                    Some(&self.publish_gate),
                )?;
                disk.invalidate_date(date);
                Ok(outcome)
            }
        }
    }

    /// Log-position fence for a replicated vacuum of `date`
    /// (#404 F1; `None` = in-memory or nothing reclaimable).
    pub(crate) fn vacuum_record_fence_for_date(
        &self,
        date: Date,
    ) -> Result<Option<crate::vacuum::VacuumRecordFence>> {
        match &self.kind {
            TableKind::Mem(_) => Ok(None),
            TableKind::Disk(disk) => disk.lock().vacuum_record_fence(date),
        }
    }

    /// Flush `date` and return `(root, schema)` for a lock-free
    /// vacuum build/prediction.
    pub(crate) fn prepare_vacuum_date(
        &self,
        date: Date,
    ) -> Result<(std::path::PathBuf, Vec<ColumnDef>)> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "VACUUM requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().prepare_vacuum(date),
        }
    }

    /// Engine (hot) data root for this handle — the parent of the
    /// date directories, where the symbol dictionary (`sym`) lives.
    /// `None` for in-memory handles. Tiered partitions resolve
    /// their roots under tier roots instead, so callers that need
    /// the dictionary must use this root, not a partition root
    /// (#501 round 3).
    pub(crate) fn engine_root(&self) -> Option<std::path::PathBuf> {
        self.disk_table_clone().map(|t| t.bg_root())
    }

    /// Partition root + schema for `date` without flushing (sweep /
    /// prediction reads files directly).
    pub(crate) fn vacuum_root_schema(
        &self,
        date: Date,
    ) -> Option<(std::path::PathBuf, Vec<ColumnDef>)> {
        let table = self.disk_table_clone()?;
        Some((table.partition_path_bg(date).ok()?, self.schema.clone()))
    }

    /// Waste stats for the auto-vacuum sweep: `(physical, deleted, bytes)`.
    pub(crate) fn vacuum_waste_for_date(&self, date: Date) -> Option<Result<(usize, usize, u64)>> {
        match &self.kind {
            TableKind::Mem(_) => None,
            TableKind::Disk(_) => {
                let (root, schema) = self.vacuum_root_schema(date)?;
                if !root.is_dir() {
                    return None;
                }
                Some(crate::vacuum::vacuum_waste(&root, &schema))
            }
        }
    }

    /// Whether `date` carries a live UPDATE overlay (explicit
    /// VACUUM schedules a bake rewrite for it even when no rows
    /// were deleted; UPDATE design §4.5).
    pub(crate) fn partition_has_live_update(&self, date: Date) -> Result<bool> {
        match &self.kind {
            TableKind::Mem(_) => Ok(false),
            TableKind::Disk(_) => {
                let Some((root, schema)) = self.vacuum_root_schema(date) else {
                    return Ok(false);
                };
                if !root.is_dir() {
                    return Ok(false);
                }
                let rows = crate::partition::live_partition_rows(&root, &schema);
                Ok(crate::partition::load_updated_state(&root, rows as u64, &schema)?.is_some())
            }
        }
    }

    /// Synchronously vacuum one partition (standalone paths that do
    /// not go through the background worker). Adjusts the visible
    /// watermark by the tombstones removed.
    pub fn vacuum_partition_date(&self, date: Date) -> Result<crate::vacuum::VacuumOutcome> {
        match &self.kind {
            TableKind::Mem(_) => Ok(crate::vacuum::VacuumOutcome {
                rows: self.row_count_for_date(date).unwrap_or(0),
                generation: "mem".to_string(),
                deleted_removed: 0,
                elapsed_ms: 0,
                already_vacuumed: true,
                superseded_cleanup: Vec::new(),
            }),
            TableKind::Disk(disk) => {
                let _commit = self.commit_guard();
                let outcome = disk.lock().vacuum_partition(date)?;
                disk.invalidate_date(date);
                self.stats.note_vacuum(super::super::value::now_ns());
                if outcome.deleted_removed > 0 {
                    if let Ok(cur) = self.row_count_for_date_gated(date) {
                        self.set_visible_count_gated(
                            date,
                            cur.saturating_sub(outcome.deleted_removed),
                        );
                    }
                }
                Ok(outcome)
            }
        }
    }

    /// Reconcile watermarks after a `Table::append`-triggered
    /// auto-seal of partitions older than `before`. Auto-seal
    /// rewrites via `seal_partition_dir` below the catalog, so a
    /// vacuum-filtering seal leaves `visible > physical` stale.
    /// Auto-seal only targets held-free older partitions, whose
    /// visible watermark equals physical at seal time (an
    /// unpublished tail would be auto-seal-held), so resetting
    /// to the post-seal physical count is exact. The count comes
    /// from `stable_live_row_count`, so a concurrent background
    /// publish flipping the generation mid-read cannot make a
    /// healthy partition look empty (which would reset its
    /// watermark to 0 permanently). Seeded-absent entries
    /// lazy-load physical and need nothing.
    pub(super) fn reconcile_auto_sealed_visible(&self, before: Date) {
        if self.cluster_by.is_none() {
            return;
        }
        let TableKind::Disk(disk) = &self.kind else {
            return;
        };
        let Ok(dates) = disk.dates() else {
            return;
        };
        for date in dates {
            if date >= before {
                continue;
            }
            let Some(visible) = crate::lock(&disk.visible).get(&date).copied() else {
                continue;
            };
            let physical = match disk.stable_live_row_count(date) {
                Ok(rc) => rc,
                Err(_) => continue,
            };
            if visible > physical {
                self.set_visible_count(date, physical);
            }
        }
    }
}
