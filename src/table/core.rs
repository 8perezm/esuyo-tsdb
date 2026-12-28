use super::*;

/// A table with a fixed schema, appendable partition by partition.
#[derive(Debug, Clone)]
pub struct Table {
    pub(super) root: PathBuf,
    pub(super) name: String,
    pub(super) schema: Vec<ColumnDef>,
    pub(super) symbols: Arc<Mutex<SymbolDictionary>>,
    pub(super) writers: Arc<Mutex<WritersState>>,
    /// Partitions whose auto-seal is currently held off: an open
    /// in-place tx tail, or a standalone statement that may roll
    /// back by truncation. Sealing permutes physical rows, which
    /// would scramble positional tails / statement rows; only the
    /// `append`-triggered auto-seal consults this (explicit seals
    /// defer via the tx registry / commit lock separately).
    pub(super) auto_seal_holds: Arc<Mutex<HashSet<Date>>>,
    /// Refcounted auto-seal holds for in-flight standalone DELETE
    /// scans (design §12): auto-seal defers a partition whose
    /// DELETE is open (never discards a DELETE for a background
    /// decision). Refcounted — unlike `auto_seal_holds`' plain
    /// set — so releasing a DELETE's hold can never clear a COPY
    /// transaction's hold on the same date.
    pub(super) delete_holds: Arc<Mutex<HashMap<Date, usize>>>,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    pub(super) cluster_by: Option<String>,
    /// Shared with the owning [`crate::Database`]: true when the
    /// database was opened read-only (another process holds the
    /// writer lock). Every write path refuses before touching disk.
    pub(super) read_only: Arc<AtomicBool>,
    /// Shared with the owning [`crate::Database`]: whether this table
    /// may auto-seal older partitions from `append` (DELETE design
    /// §8.4.3 rule 1). False on replicated nodes: layout changes only
    /// through the log, with the leader proposing `SealPartition`.
    pub(super) auto_seal_allowed: Arc<AtomicBool>,
    /// Leader-preflight view of which dates have already triggered an
    /// auto-seal round (`first_for_date` in replicated mode, where the
    /// leader — not `Table::append` — owns the decision). Reset when
    /// the Raft term changes so a new leader seals older partitions
    /// again (§8.4.3: sealing must resume after a leader change).
    pub(super) auto_seal_seen: Arc<Mutex<HashSet<Date>>>,
    /// Raft term the `auto_seal_seen` set was built under.
    pub(super) auto_seal_seen_term: Arc<AtomicU64>,
    /// Set by the SQL catalog when this Table is wrapped in a
    /// `TableHandle`: the catalog owns auto-seal scheduling (it must
    /// also reconcile visible watermarks), so the storage-level
    /// `append` trigger delegates instead of scheduling directly.
    pub(super) bg_seal_delegated: Arc<AtomicBool>,
    /// Stable table id (`.schema` `#table` header, design §4.1),
    /// derived from the name unless a discovered header supplied one.
    pub(super) table_id: u64,
    /// Schema version (`.schema` `#version` header; 1 until ALTER).
    pub(super) schema_version: u64,
    /// Storage-tier registry (hot/warm/cold placement), shared with
    /// the owning [`crate::Database`]; `None` on handles built
    /// outside a Database (unit tests) — those resolve every
    /// partition under `root` exactly as before tiering existed.
    pub(super) tiers: Option<Arc<crate::tiering::TierRegistry>>,
    /// Partitions recovery skipped as damaged (#468), shared with
    /// the owning [`crate::Database`]; `None` on handles built
    /// outside a Database, which then perform no registry refusal
    /// (their partitions were never recovery-skipped in-process).
    pub(super) damaged: Option<Arc<crate::database::DamagedRegistry>>,
}

/// Tier-move flush hook for this table's writer cache: syncs + drops
/// the cached writer for the moving date before the copy starts.
struct WriterFlushHook {
    pub(super) writers: std::sync::Weak<Mutex<WritersState>>,
}

impl crate::tiering::FlushHook for WriterFlushHook {
    fn flush_date(&self, date: Date) -> Result<()> {
        let Some(writers) = self.writers.upgrade() else {
            return Ok(());
        };
        let mut state = crate::lock(&writers);
        if let Some(mut writer) = state.remove(date) {
            let r = writer.sync_all();
            if r.is_err() {
                state.mark_dirty(date);
            }
            return r;
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        self.writers.strong_count() > 0
    }
}

impl Table {
    pub(crate) fn new(
        root: PathBuf,
        name: String,
        mut schema: Vec<ColumnDef>,
        symbols: Arc<Mutex<SymbolDictionary>>,
        read_only: Arc<AtomicBool>,
        auto_seal_allowed: Arc<AtomicBool>,
    ) -> Self {
        // Unset column ids are assigned positionally (§4.1) so an
        // in-memory `ColumnDef::new` schema compares equal to the
        // v1/v2 `.schema` text parsed back from disk.
        normalize_column_ids(&mut schema);
        let table_id = stable_table_id(&name);
        Table {
            root,
            name,
            schema,
            symbols,
            writers: Arc::new(Mutex::new(WritersState::new())),
            auto_seal_holds: Arc::new(Mutex::new(HashSet::new())),
            delete_holds: Arc::new(Mutex::new(HashMap::new())),
            cluster_by: None,
            read_only,
            auto_seal_allowed,
            auto_seal_seen: Arc::new(Mutex::new(HashSet::new())),
            auto_seal_seen_term: Arc::new(AtomicU64::new(0)),
            bg_seal_delegated: Arc::new(AtomicBool::new(false)),
            table_id,
            schema_version: 1,
            tiers: None,
            damaged: None,
        }
    }

    /// Attach the database's storage-tier registry: partition paths
    /// resolve through the per-date placement map, appends fence on
    /// in-flight moves, reads pin their location, and the writer
    /// cache registers a flush hook for movers.
    pub(crate) fn set_tiers(&mut self, tiers: Arc<crate::tiering::TierRegistry>) {
        self.tiers = Some(Arc::clone(&tiers));
        tiers.register_flush_hook(Arc::new(WriterFlushHook {
            writers: Arc::downgrade(&self.writers),
        }));
    }

    /// Attach the owning database's damaged-partition registry
    /// (#468): every partition access on this handle refuses while
    /// the partition is registered damaged.
    pub(crate) fn set_damaged_registry(&mut self, registry: Arc<crate::database::DamagedRegistry>) {
        self.damaged = Some(registry);
    }

    /// The damaged-partition registry attached to this handle.
    pub(crate) fn damaged_registry(&self) -> Option<&Arc<crate::database::DamagedRegistry>> {
        self.damaged.as_ref()
    }

    /// Loud refusal for a partition recovery skipped as damaged.
    /// Healthy trees (registry empty / partition unregistered) pay
    /// one atomic-flag load in `error_for`.
    pub(super) fn refuse_if_damaged_path(&self, path: &Path) -> Result<()> {
        let Some(registry) = &self.damaged else {
            return Ok(());
        };
        match registry.error_for(path) {
            Some(msg) => Err(Error::CorruptColumnFile(format!(
                "partition {} is damaged (skipped by recovery): {msg} \
                 — restore it from a backup/snapshot or heal it from a \
                 peer, then reopen (admin verify-data reports the damage)",
                path.display()
            ))),
            None => Ok(()),
        }
    }

    /// The tier registry attached to this handle, if any.
    pub fn tier_registry(&self) -> Option<&Arc<crate::tiering::TierRegistry>> {
        self.tiers.as_ref()
    }

    /// Stable table id (design §4.1).
    pub fn table_id(&self) -> u64 {
        self.table_id
    }

    /// Schema version (design §4.1; 1 until ALTER lands).
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Adopt the `#table`/`#version` header identity discovered in
    /// a partition `.schema` file (discovery path only).
    pub(crate) fn set_schema_header(&mut self, table_id: u64, version: u64) {
        if table_id != 0 {
            self.table_id = table_id;
        }
        self.schema_version = version;
    }

    /// Whether this table's database is read-only (see the field).
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::SeqCst)
    }

    pub(super) fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only() {
            return Err(Error::ReadOnly(format!(
                "table {:?} at {} is read-only (another process holds the \
                 writer lock); writes are refused",
                self.name,
                self.root.display()
            )));
        }
        Ok(())
    }

    /// Configure (or clear) the `CLUSTER BY` symbol column: sealed
    /// partitions are rewritten sorted by `(cluster_col, ts)` (see
    /// `docs/CLUSTERING.md`). Validates the column exists and is a
    /// Symbol column.
    pub fn set_cluster_by(&mut self, column: Option<String>) -> Result<()> {
        if let Some(col) = &column {
            match self.column(col) {
                Some(def) if def.ty == ColumnType::Symbol => {}
                Some(def) => {
                    return Err(Error::ColumnTypeMismatch {
                        column: col.clone(),
                        expected: ColumnType::Symbol,
                        found: def.ty,
                    })
                }
                None => return Err(Error::UnknownColumn(col.clone())),
            }
        }
        self.cluster_by = column;
        Ok(())
    }

    /// The configured `CLUSTER BY` column, if any.
    pub fn cluster_by(&self) -> Option<&str> {
        self.cluster_by.as_deref()
    }

    /// Cluster column for sealing `date`: table config first, then
    /// the partition's persisted `.attrs` cluster line (offline-
    /// converted partitions stay sealable after reopen).
    pub(super) fn seal_column_for(&self, root: &Path) -> Option<String> {
        self.cluster_by
            .clone()
            .or_else(|| crate::attributes::read_cluster(root))
    }

    /// Effective cluster column for sealing `date` (table config
    /// first, then the partition's persisted `.attrs` cluster line),
    /// if any. Unvalidated: callers check it names a symbol column.
    pub(crate) fn seal_column_for_date(&self, date: Date) -> Option<String> {
        self.seal_column_for(&self.partition_path(date).ok()?)
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// (see the `auto_seal_holds` field). Idempotent: holding an
    /// already-held date or releasing an unheld one is a no-op.
    pub(crate) fn set_auto_seal_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.auto_seal_holds);
        if held {
            holds.insert(date);
        } else {
            holds.remove(&date);
        }
    }

    /// Whether `date` is currently auto-seal-held (an in-place COPY
    /// tail is open on it). Vacuum publish consults the same hold:
    /// flipping the generation would scramble the invisible tail's
    /// recorded coordinates exactly like a seal permutation would.
    pub(crate) fn auto_seal_hold(&self, date: Date) -> bool {
        crate::lock(&self.auto_seal_holds).contains(&date)
    }

    /// Hold (or release) the `append`-triggered auto-seal of
    /// `date` for one in-flight standalone DELETE scan (see the
    /// `delete_holds` field). Refcounted: balanced set/release
    /// pairs per scan; releasing past zero is a no-op.
    pub(crate) fn set_delete_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.delete_holds);
        if held {
            *holds.entry(date).or_insert(0) += 1;
        } else if let Some(count) = holds.get_mut(&date) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                holds.remove(&date);
            }
        }
    }

    /// Table name (its directory inside each date partition).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The table schema, in column order.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// Look up one column definition by name.
    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.schema.iter().find(|c| c.name == name)
    }

    /// Type of one column, if it exists.
    pub fn column_type(&self, name: &str) -> Option<ColumnType> {
        self.column(name).map(|c| c.ty)
    }

    pub(super) fn partition_path(&self, date: Date) -> Result<PathBuf> {
        match &self.tiers {
            // Hot-only registry: placement is always the hot root,
            // so skip the tier lookup (identical result, no locks).
            Some(registry) if !registry.is_hot_only() => {
                Ok(registry.date_root(date)?.join(&self.name))
            }
            Some(_) => Ok(self.root.join(date.to_string()).join(&self.name)),
            // No live registry (#339): resolve from the persisted tier
            // files under the hot root instead of assuming hot placement,
            // so a partition MOVEd to warm/cold stays reachable.
            // (#343: an unconfigured recorded tier fails closed here.)
            None => Ok(crate::tiering::date_root_on_disk(&self.root, date)?.join(&self.name)),
        }
    }

    /// Let the SQL catalog own background auto-seal for this table.
    pub(crate) fn delegate_bg_seal(&self) {
        self.bg_seal_delegated.store(true, Ordering::SeqCst);
    }

    /// Partition root for the background seal worker.
    pub(crate) fn partition_path_bg(&self, date: Date) -> Result<PathBuf> {
        self.partition_path(date)
    }

    /// Engine data root (parent of the date directories), for the
    /// bg-seal worker's handle registry.
    pub(crate) fn bg_root(&self) -> PathBuf {
        self.root.clone()
    }

    /// Whether the partition for `date` has been sealed (`.closed` marker present).
    pub fn is_closed(&self, date: Date) -> bool {
        // No cached-writer fast path: `Partition::close` seals
        // without dropping this table's writer, so the marker must
        // be statted to answer truthfully (one statx).
        self.partition_path(date)
            .map(|p| p.join(".closed").exists())
            .unwrap_or(false)
    }

    /// Whether the live generation for `date` is column-compressed
    /// (carries a `.compression` manifest). Independent of `.closed`:
    /// a compressed generation must refuse writers even if its
    /// `.closed` marker was lost, because creating raw column files
    /// beside `.cz` payloads would corrupt the generation (I7).
    pub(crate) fn partition_generation_is_compressed(&self, date: Date) -> bool {
        let Ok(part) = self.partition_path(date) else {
            return false;
        };
        let storage = resolve_storage_dir(&part);
        crate::compression::generation_is_compressed(&storage)
    }

    /// [`Self::refuse_if_compressed`] for the INSERT path, which must
    /// not make file system calls per statement: the disk is read
    /// again only after something in this process was compressed.
    pub(super) fn refuse_if_compressed_since_checked(&self, date: Date) -> Result<()> {
        // Read before looking, so a concurrent publish forces another
        // look next time.
        let count = crate::compression::compressions_published();
        if crate::lock(&self.writers).uncompressed_at.get(&date) == Some(&count) {
            return Ok(());
        }
        self.refuse_if_compressed(date)?;
        crate::lock(&self.writers)
            .uncompressed_at
            .insert(date, count);
        Ok(())
    }

    fn refuse_if_compressed(&self, date: Date) -> Result<()> {
        if self.partition_generation_is_compressed(date) {
            return Err(Error::PartitionClosed(date));
        }
        Ok(())
    }

    /// Dates that have a partition directory for this table, sorted ascending.
    pub fn partitions(&self) -> Result<Vec<Date>> {
        let mut dates = std::collections::BTreeSet::new();
        // Tier-aware: a date may live in any configured tier root.
        // Hot-only (or no registry): the plain hot-root sweep, with
        // no tier lock reads or placement-map clone per call.
        let tier_aware = matches!(&self.tiers, Some(registry) if !registry.is_hot_only());
        let roots: Vec<PathBuf> = if tier_aware {
            self.tiers.as_ref().expect("tier-aware").all_roots()
        } else {
            vec![self.root.clone()]
        };
        for root in roots {
            let entries = fs::read_dir(&root).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::TierUnavailable(format!(
                        "tier root {} is missing or unavailable while listing table {:?} \
                         partitions",
                        root.display(),
                        self.name
                    ))
                } else {
                    Error::Io(e)
                }
            })?;
            for entry in entries {
                let entry = entry?;
                if !entry.path().is_dir() {
                    continue;
                }
                let dir_name = match entry.file_name().into_string() {
                    Ok(name) => name,
                    Err(_) => continue,
                };
                if let Ok(date) = Date::parse(&dir_name) {
                    if root.join(dir_name).join(&self.name).is_dir() {
                        dates.insert(date);
                    }
                }
            }
        }
        // Dates recorded in the placement map whose directory lives
        // in a tier this handle's root sweep could not see (defensive:
        // the map is authoritative for where to look).
        if tier_aware {
            if let Some(registry) = &self.tiers {
                for date in registry.locations().keys() {
                    if self.partition_path(*date)?.is_dir() {
                        dates.insert(*date);
                    }
                }
            }
        }
        Ok(dates.into_iter().collect())
    }

    /// Row count of one partition (see [`Partition::row_count`]).
    pub fn row_count(&self, date: Date) -> Result<usize> {
        self.partition(date)?.row_count()
    }

    /// Flush buffered appends to the OS (without fsync) so memory-mapped
    /// readers, including readers through a different `Table` handle, observe
    /// rows appended so far. [`Table::flush`] additionally fsyncs.
    pub fn flush_buffers(&self) -> Result<()> {
        let mut writers = crate::lock(&self.writers);
        for writer in writers.values_mut() {
            writer.flush_buffers()?;
        }
        Ok(())
    }

    /// Flush+fsync the symbol dictionary and flush column buffers to
    /// the OS, **in that order**: the dictionary must be durable
    /// before the columns that reference it (a crash must never leave
    /// column indexes pointing past the persisted dictionary;
    /// replication apply relies on this ordering with the WAL).
    /// `append` already fsyncs the dictionary before writing column
    /// bytes, so this is normally a dirty-check no-op. Flush only
    /// `date`'s column buffers (Phase 7b): the append path flushes
    /// just the partition it appended to instead of every open
    /// writer. Each append flushes its own partition, so readers still
    /// observe every appended row. Symbol flushing is dirty-tracked by
    /// [`crate::SymbolDictionary::flush`].
    pub(crate) fn flush_partition_buffers_and_symbols(&self, date: Date) -> Result<()> {
        crate::lock(&self.symbols).flush()?;
        let mut writers = crate::lock(&self.writers);
        if let Some(writer) = writers.get_mut_touch(date) {
            writer.flush_buffers()?;
        }
        Ok(())
    }

    /// Flush and drop the cached writer for `date` (closing its
    /// files) so a zero-copy segment publish can rename new column
    /// files into place: a writer still holding the replaced inode
    /// open would append into an unlinked file and lose rows
    /// silently. The partition is marked dirty-evicted so the next
    /// `flush()` fsyncs the renamed files by path.
    pub(crate) fn drop_writer_for_date(&self, date: Date) -> Result<()> {
        let mut writers = crate::lock(&self.writers);
        if let Some(mut writer) = writers.remove(date) {
            writer.flush_buffers()?;
        }
        if self.partition_path(date)?.is_dir() {
            writers.mark_dirty(date);
        }
        Ok(())
    }

    /// Flush+fsync the symbol dictionary first, then flush buffered
    /// appends to disk and fsync every open column file (dictionary
    /// durability precedes the columns referencing it; see
    /// [`Table::flush_partition_buffers_and_symbols`]).
    ///
    /// #382 round 12: the per-writer syncs (and the dirty-evicted
    /// by-path syncs below) run side by side via
    /// [`crate::partition::fan_out`]. Serially, a snapshot build's
    /// phase-1 flush paid one saturated-device fsync per column
    /// file of every open writer while holding the repl write
    /// lock, freezing SM apply — and with it every DELETE/UPDATE
    /// marker waiting on apply under its table guard (rehearsal 4:
    /// node3 delete guard held 33,979 ms behind a snapshot build).
    /// Writers are independent files; each writer's blob-before-
    /// offsets order is preserved inside its group. The writers
    /// lock stays held across the cached-writer fan-out (the
    /// closure syncs fd clones only, never the cache), so the
    /// append exclusion is exactly the serial version's, only
    /// shorter. Every writer is attempted; the first error in
    /// group order is returned (the #382 fan-out contract).
    ///
    /// #382 round 13 (review blocker): `dirty_evicted` is drained
    /// only AFTER the cached-writer fan-out succeeds. Draining
    /// before it dropped the drained dates on any cached-sync
    /// error, and a retrying flush then returned `Ok` without
    /// ever fsyncing the evicted partitions. Every other early
    /// return keeps its retry contract: the dictionary flush and
    /// the per-writer clone build run before the drain, and a
    /// by-path sync error re-marks its dates dirty below.
    ///
    /// #382 round 13 (review lock-order risk): when the calling
    /// thread already holds tier write guards (standalone COPY
    /// commit across `flush_disk`), the by-path syncs run inline
    /// on that thread instead of fanning out. `begin_write`'s
    /// nested bypass is thread-local (`HELD_WRITE_GUARDS`): fan-out
    /// workers would queue behind a MOVE finalization while the
    /// mover waits for this caller's active count to drain — a
    /// circular wait until the mover's finalize timeout.
    ///
    /// #382 round 14 (review speed): the cached syncs are
    /// serial-first — writers sync in place until
    /// [`crate::partition::FAN_OUT_AFTER`] elapses, and only the
    /// remainder clones fds for the fan-out. Standalone autocommit
    /// flushes after every write, so on a fast device the round-12
    /// clone-everything-first shape paid ~30 fd clones per flush
    /// for zero parallelism (counter-verified: 200 DELETEs → 200
    /// flushes → 6,000 clones). The inline comment at the cached
    /// syncs carries the details; the stall behaviour is unchanged.
    pub fn flush(&self) -> Result<()> {
        crate::note_flush_call();
        if self.is_read_only() {
            return Ok(()); // read-only tables hold no writers/dictionary writer
        }
        crate::lock(&self.symbols).flush()?;
        let dirty: Vec<Date> = {
            let mut writers = crate::lock(&self.writers);
            // Serial-first (#382 round 14): standalone autocommit
            // calls flush after EVERY write (Engine::sync), and on a
            // fast device (tmpfs/page cache) every sync completes
            // inside fan_out's inline probe — cloning every fd and
            // building the groups first was pure per-statement
            // overhead (~30 try_clone + PathBuf clones per flush at
            // five partitions, counter-verified) with no parallelism
            // gained. Sync writers in place (sync_all, no clones)
            // until the same threshold fan_out uses is crossed; only
            // the remainder pays clone + fan-out via fan_out_now
            // (no second inline probe). On a slow device the first
            // writer still pays one serial sync — bounded by its own
            // column count — and the rest fan out as in round 12, so
            // the stall fix is unchanged. The writers lock is held
            // throughout; any error returns before the drain below,
            // keeping dirty_evicted intact for a retry.
            let started = std::time::Instant::now();
            let mut groups = Vec::new();
            for writer in writers.values_mut() {
                if groups.is_empty() && started.elapsed() < crate::partition::FAN_OUT_AFTER {
                    writer.sync_all()?;
                    continue;
                }
                groups.push(writer.sync_file_clones()?);
            }
            crate::partition::fan_out_now(crate::partition::PARTITION_WIDTH, groups, |group| {
                for (path, file) in &group.blobs {
                    crate::table::writer::sync_writer_file(file, path)?;
                }
                for (path, file) in &group.cols {
                    crate::table::writer::sync_writer_file(file, path)?;
                }
                Ok(())
            })?;
            // Partitions whose writers were evicted after appends were
            // flushed to the OS but never fsynced (snapshot creation and
            // WAL compaction rely on this reaching them). Drain only
            // after every cached sync succeeded (#382 round 13): on a
            // sync error above, `?` returns with
            // `dirty_evicted` intact, so a retrying flush still
            // reaches the evicted partitions. The writers lock was
            // held across the fan-out, so no eviction can have added
            // dates in between (eviction takes this lock).
            let mut dirty: Vec<Date> = writers.dirty_evicted.drain().collect();
            dirty.sort();
            dirty
        };
        // Sync dirty-evicted partitions by path WITHOUT holding the
        // writers-cache lock (#243): the by-path sync resolves the
        // tier path and fences on `begin_write`, and waiting on that
        // fence while holding the writers lock would wedge against
        // the mover's in-fence buffer-drop hook (which needs the
        // writers lock). Cached-writer syncs above stay under the
        // lock (fd clones, cannot hit a relocated path).
        if !dirty.is_empty() {
            let dirty_dates = dirty.clone();
            let caller_holds_tier_guards = match &self.tiers {
                Some(registry) if !registry.is_hot_only() => {
                    registry.holds_any_write_guard_on_thread()
                }
                _ => false,
            };
            if caller_holds_tier_guards {
                // #382 round 13: this thread already holds tier write
                // guards (standalone COPY commit across `flush_disk`),
                // so `begin_write` takes its nested bypass here and
                // never queues behind a MOVE finalization. Fan-out
                // workers have an empty thread-local guard table and
                // would queue while the mover waits for this caller's
                // active count — a circular wait to the mover timeout.
                // Run inline, exactly as before the fan-out existed;
                // dates this caller does not guard keep the ordinary
                // fence wait (the mover does not wait on this caller
                // for those dates, so no cycle is possible).
                for (i, date) in dirty.iter().enumerate() {
                    if let Err(e) = self.sync_partition_files(*date) {
                        // Keep the failed and not-yet-attempted dates
                        // dirty so a retrying flush still reaches them.
                        crate::lock(&self.writers)
                            .dirty_evicted
                            .extend(dirty[i..].iter().copied());
                        return Err(e);
                    }
                }
            } else if let Err(e) =
                crate::partition::fan_out(crate::partition::PARTITION_WIDTH, dirty, |date| {
                    self.sync_partition_files(date)
                })
            {
                // The fan-out attempted every date; re-mark them all
                // dirty so a retrying flush resyncs the failed ones
                // (resyncing a synced date is idempotent).
                crate::lock(&self.writers)
                    .dirty_evicted
                    .extend(dirty_dates.iter().copied());
                return Err(e);
            }
        }
        Ok(())
    }

    /// Make every append so far power-loss durable: flush + fsync
    /// the symbol dictionary, every open column file, and any
    /// evicted-but-unsynced partition (exactly [`Table::flush`]).
    ///
    /// Durability contract (audit F6): in library mode WITHOUT a
    /// WAL attached, [`Table::append`] alone does NOT fsync the
    /// column files — an acknowledged append can still be lost or
    /// torn by power loss (torn tails reconcile by length on
    /// reopen, i.e. silent loss of acked rows). Call `sync()`
    /// after appends whose survival matters. (With a WAL attached
    /// — server mode — acks ride the WAL fsync and replay
    /// reconstructs the columns, so this is not needed per append.)
    pub fn sync(&self) -> Result<()> {
        self.flush()
    }

    /// Flush and drop every cached partition writer (ALTER/RENAME
    /// publish flushes writers, then drops them before generation
    /// flips / directory renames so no stale writer can append into
    /// a superseded generation and no open handle blocks the rename
    /// on Windows).
    pub(crate) fn drop_all_writers(&self) {
        loop {
            let date = {
                let writers = crate::lock(&self.writers);
                writers.map.keys().next().copied()
            };
            let Some(date) = date else { break };
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                let _ = writer.flush_buffers();
            }
        }
    }

    /// Recover the partition for `date` from a torn append (dropping its
    /// writer first), returning what was repaired. After recovery the
    /// partition's columns agree on a common row count; a WAL replay on a
    /// replicated node then reproduces any torn batch positionally.
    pub fn recover_partition(&self, date: Date) -> Result<RecoveryReport> {
        // Recovery truncates files; a read-only handle must never run it.
        self.ensure_writable()?;
        // Fence the whole by-path recovery (#250): a MOVE must not
        // relocate/delete the tree between resolve and truncate.
        // Acquired before the writers lock (lock order).
        let _tier_guard = self.tier_write_guard(date)?;
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                let _ = writer.flush_buffers();
            }
            // Recovery truncates column files without syncing; the
            // next `flush()` owes this partition an fsync.
            if self.partition_path(date)?.is_dir() {
                writers.mark_dirty(date);
            }
        }
        let path = self.partition_path(date)?;
        let report = recover_partition_dir(&path, &self.schema)?;
        // #468: a successful explicit recovery is a way out of the
        // damaged registry for this partition.
        if let Some(registry) = &self.damaged {
            if report.skipped_error.is_none() {
                registry.clear(&path);
            }
        }
        Ok(report)
    }

    /// Open a lazy read view of the partition for `date`.
    ///
    /// No column file is mapped by this call. Any buffered rows for `date` in
    /// this table's writers are flushed to the OS first, so reads observe
    /// everything appended so far. A date with no directory yet yields an
    /// empty partition (zero rows, empty slices).
    pub fn partition(&self, date: Date) -> Result<Partition> {
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(writer) = writers.get_mut_touch(date) {
                writer.flush_buffers()?;
            }
        }
        // M8: resolve the tier path and pin that exact location
        // atomically BEFORE opening/reading the schema, so a move
        // cannot switch/delete between path resolution and pinning.
        let (path, tier_pin) = match &self.tiers {
            Some(registry) => {
                let (date_dir, pin) = registry.resolve_and_pin(date)?;
                (date_dir.join(&self.name), Some(pin))
            }
            None => (self.partition_path(date)?, None),
        };
        let schema_path = path.join(".schema");
        // Empty `.schema` = torn create; fall back to this handle's schema.
        let schema = if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            let on_disk = read_schema_file(&schema_path)?;
            if on_disk != self.schema {
                return Err(Error::SchemaMismatch(format!(
                    "table {:?} schema on disk at {} does not match this handle's schema",
                    self.name,
                    path.display()
                )));
            }
            on_disk
        } else {
            self.schema.clone()
        };
        let mut partition = Partition::new(path.clone(), date, self.name.clone(), schema);
        // #468: pin the damaged verdict (when recovery skipped this
        // partition) on the handle: `row_count`/`live_row_count`/
        // column reads then refuse loudly, while handle creation
        // itself keeps its pre-existing contract (schema errors
        // above, Ok otherwise) so discovery/other partitions
        // proceed. All SQL snapshot paths funnel through
        // `live_row_count`, so every read path refuses.
        if let Some(registry) = &self.damaged {
            if let Some(msg) = registry.error_for(&path) {
                partition.set_damaged_error(format!(
                    "partition {} is damaged (skipped by recovery): {msg} \
                     — restore it from a backup/snapshot or heal it from a \
                     peer, then reopen (admin verify-data reports the damage)",
                    path.display()
                ));
            }
        }
        // §5.2 step 4: a read-only handle exposes only the
        // manifest-certified rows (never an uncertified tail a
        // live writer appended). No file is touched.
        if self.is_read_only() {
            // #459: a strict manifest whose certified payload is
            // missing/corrupt refuses loudly here instead of
            // degrading to uncapped legacy reads.
            if let Some(view) = crate::manifest_recovery::read_only_manifest_view(
                &path,
                partition.storage_dir(),
                partition.schema(),
            )? {
                partition.set_manifest_row_cap(view.rows);
            }
        }
        // Pin the resolved tier location for this snapshot's whole
        // lifetime (snapshot clones share the pin): a concurrent
        // tier move must not delete the files under this read.
        if let Some(pin) = tier_pin {
            partition.set_tier_pin(pin);
        }
        Ok(partition)
    }
}
