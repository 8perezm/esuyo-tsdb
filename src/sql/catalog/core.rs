use super::*;

/// The storage kind behind a [`TableHandle`].
pub enum TableKind {
    /// Owned column vectors.
    Mem(Arc<MemTable>),
    /// Phase 1 mmap column files.
    Disk(Arc<DiskTable>),
}

/// A catalog entry: a table name, its schema and its storage.
pub struct TableHandle {
    pub(super) name: String,
    pub(super) schema: Vec<ColumnDef>,
    pub(super) kind: TableKind,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    pub(super) cluster_by: Option<String>,
    /// PRIMARY KEY column names, in key order (empty = unkeyed table).
    /// Keyed-table uniqueness/upsert design: see `src/sql/keyed.rs`
    /// and <https://tsdb.esuyo.com/docs/model/data-types/>. Persisted on disk as the stable
    /// column ids in the table-level `<root>/<table>.primarykey`
    /// file (beside `<table>.cluster`) and in the WAL `CreateTable`
    /// payload (trailing ids, keyed tables only); loaded at
    /// discovery/apply. Tables without a key pay only this
    /// empty-vec check on the append seam.
    pub(super) primary_key: Vec<String>,
    /// In-memory live-key index for keyed tables (canonical key
    /// encodings → membership), so enforcement costs O(batch)
    /// instead of a full scan per statement. Shared (`Arc`) across
    /// handle swaps: ALTER/RENAME publish hands this same index to
    /// the successor handle, so it stays exact without a rebuild.
    /// Unkeyed tables hold an always-empty index. See
    /// `super::keyed::PkIndex` for the maintenance seams and bounds.
    pub(super) pk_index: std::sync::Arc<super::super::keyed::PkIndex>,
    /// Schema version (design §4.1): 1 at CREATE, +1 per ALTER.
    /// Loaded from the `.schema` `#version` header at discovery;
    /// in-memory/virtual handles are version 1 until ALTER swaps
    /// the handle (B5).
    pub(super) schema_version: u64,
    /// Stable table id (design §4.1 `#table` header); `0` = unset
    /// (virtual handles). Advisory identity — names stay primary.
    pub(super) table_id: u64,
    /// Serializes whole-statement writers on this table (standalone
    /// appends, seal, close, direct `append_rows`): statement-level
    /// atomicity needs one writer at a time so publish targets are
    /// computed against a stable pre-statement watermark. Replicated
    /// apply is serialized by the engine repl write lock instead and
    /// does not take this lock (except seal/close apply, which keeps
    /// the standalone ordering identical in both modes). Reentrant
    /// because layered paths re-acquire it on the same thread
    /// (standalone `SEAL`/`ALTER` publish wrapping per-partition
    /// helpers that take it themselves), design §2.5.
    /// so the standalone COPY commit can hold it across segment
    /// allocation + journal + the apply-time merge (which re-takes
    /// it): INSERTs then wait only for that short commit window,
    /// never for streaming.
    pub(super) commit_lock: std::sync::Arc<parking_lot::ReentrantMutex<()>>,
    /// Serializes DELETE vs DELETE on this table (design §6.1/§12):
    /// held for the whole standalone DELETE statement (scan +
    /// commit). INSERT/COPY/SELECT never take it, so a long scan
    /// never stalls appends — their rows simply land beyond the
    /// DELETE's statement snapshot and survive (§2.2). Reentrant
    /// since keyed-table upserts (`ON CONFLICT DO UPDATE`) hold it
    /// across their internal UPDATE calls on the same thread; the
    /// lock order is always delete_lock before commit_lock.
    pub(super) delete_lock: parking_lot::ReentrantMutex<()>,
    /// Set when this handle is superseded in the catalog (ALTER /
    /// RENAME swap, design §2.5): snapshot acquisition on a retired
    /// handle fails `SchemaChanged` instead of reading the old
    /// generation under the new schema (or vice versa). In-flight
    /// snapshots already acquired keep reading the old generation.
    pub(super) retired: std::sync::atomic::AtomicBool,
    /// In-place layout generation (review N2): bumped by
    /// operations that replace the table's row contents without
    /// swapping the handle (TRUNCATE). Explicit transactions record
    /// this at statement/staging time and reject a COMMIT with
    /// `SchemaChanged` (40001) if it changed, rather than silently
    /// committing writes that no longer match the table contents.
    pub(super) layout_generation: std::sync::atomic::AtomicU64,
    /// Publish gate for the visible-row watermark (design §3.6):
    /// snapshot acquisition takes it read-shared (grouped, once per
    /// query, so a multi-partition query cannot straddle a publish);
    /// publishing takes it write-exclusive briefly to advance the
    /// watermark map. Held only for map/cache bookkeeping — never
    /// across appends, flushes or scans.
    ///
    /// F-08 / #414: the read hold ends when a `DiskSnapshot` is
    /// built, so a concurrent rollback truncate
    /// (`truncate_partition_date`, write hold) could shorten column
    /// files under mmaps an in-flight query still holds via
    /// `Arc<Mmap>` — the SIGBUS-class window the audit describes.
    /// Closed without copy-on-write by the #414 invariant: a live
    /// cut refuses `keep_rows < W` (the published watermark, see
    /// `check_live_cut_above_published`), and published readers
    /// only touch bytes below `W`; the one cut shape that goes
    /// below `W` (boot heal / torn-tail replay) runs only at node
    /// start, after the previous incarnation fully drained its
    /// in-flight applies (`RaftRuntime::shutdown`), so no mapping
    /// from that incarnation exists. Holding the read gate inside
    /// `DiskSnapshot` for its lifetime would instead serialize
    /// every publish/rollback behind long scans, violating
    /// live-INSERT priority.
    pub(super) publish_gate: PublishGate,
    /// Subscription cursor watermark (PUBSUB design §5.1). Advanced
    /// *inside* the publish gate write hold that makes rows visible,
    /// so a baseline captured under one gate read sees exactly the
    /// commits with `seq <= publish_seq`. `applied_seq` advances after
    /// the gate is released and must not be used as this cursor.
    pub(crate) publish_seq: std::sync::atomic::AtomicU64,
    /// Live subscription ring for this table (PUBSUB design §5.2).
    /// Server-only: subscriptions are a server feature; the engine
    /// library has no feed and leaves this uninitialised.
    #[cfg(feature = "server")]
    pub(crate) subscription_hub: Arc<super::super::subscription::SubscriptionHub>,
    /// Declared table constraints, as seen by the `information_schema`
    /// and `pg_constraint` views. Empty until the keyed-table branch
    /// calls `set_constraints` — never invented from column types.
    pub(super) constraints: ConstraintStore,
    /// Cumulative tuple counters behind `pg_stat_user_tables`. Lock-free:
    /// the INSERT path pays one relaxed atomic add per batch. Shared with
    /// the in-memory table so its DELETE/UPDATE publishes bump the same
    /// counters the catalog view reads.
    pub(super) stats: Arc<TableStats>,
}

impl TableHandle {
    /// Table name (as created; lookups are case-insensitive).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Table schema, in column order.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// Whether this is an in-memory table.
    pub fn is_in_memory(&self) -> bool {
        matches!(self.kind, TableKind::Mem(_))
    }

    /// The shared in-memory table behind this handle, if any
    /// (ALTER mem transform reads it; RENAME mem shares it under
    /// the new name, design §4.6/§4.8).
    pub(crate) fn mem_table_arc(&self) -> Option<Arc<MemTable>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(Arc::clone(mem)),
            TableKind::Disk(_) => None,
        }
    }

    /// Clone this in-memory table into a private session shadow
    /// (explicit-transaction staging for UPDATE/DELETE/INSERT).
    /// `None` for disk tables.
    pub(crate) fn clone_mem_shadow(&self) -> Option<Arc<TableHandle>> {
        let TableKind::Mem(mem) = &self.kind else {
            return None;
        };
        let partitions = mem.snapshot_partitions();
        let shadow_mem = Arc::new(MemTable::from_partitions(&self.schema, partitions));
        let stats = Arc::clone(shadow_mem.stats());
        Some(Arc::new(TableHandle {
            name: self.name.clone(),
            schema: self.schema.clone(),
            kind: TableKind::Mem(shadow_mem),
            cluster_by: self.cluster_by.clone(),
            primary_key: self.primary_key.clone(),
            pk_index: super::super::keyed::PkIndex::new(),
            schema_version: self.schema_version,
            table_id: self.table_id,
            commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            delete_lock: parking_lot::ReentrantMutex::new(()),
            retired: std::sync::atomic::AtomicBool::new(false),
            // Merge: main added `layout_generation` to TableHandle;
            // a shadow inherits the base table's generation at clone
            // time (commit prechecks use shadow_meta separately).
            layout_generation: std::sync::atomic::AtomicU64::new(self.layout_generation()),
            publish_gate: PublishGate::new(),
            publish_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "server")]
            subscription_hub: Arc::new(super::super::subscription::SubscriptionHub::new()),
            constraints: self.constraints.clone(),
            stats,
        }))
    }

    /// Snapshot every partition of an in-memory table (savepoints).
    pub(crate) fn mem_partitions_snapshot(&self) -> Option<BTreeMap<Date, Vec<MemColumn>>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.snapshot_partitions()),
            TableKind::Disk(_) => None,
        }
    }

    /// Structural rewrite generation of an in-memory table (conflict
    /// detection at COMMIT); `None` for disk tables.
    pub(crate) fn mem_rewrite_generation(&self) -> Option<u64> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.rewrite_generation()),
            TableKind::Disk(_) => None,
        }
    }

    /// Published row count per date of an in-memory table.
    pub(crate) fn mem_row_counts(&self) -> Option<BTreeMap<Date, usize>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Some(
                    guard
                        .iter()
                        .map(|(d, cols)| (*d, cols.first().map_or(0, MemColumn::len)))
                        .collect(),
                )
            }
            TableKind::Disk(_) => None,
        }
    }

    /// Restore an in-memory table's partitions (savepoint rollback).
    pub(crate) fn replace_mem_partitions(
        &self,
        partitions: BTreeMap<Date, Vec<MemColumn>>,
    ) -> bool {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.replace_partitions(&self.schema, partitions);
                true
            }
            TableKind::Disk(_) => false,
        }
    }

    /// The `CLUSTER BY` symbol column, when configured.
    pub fn cluster_by(&self) -> Option<&str> {
        self.cluster_by.as_deref()
    }

    /// PRIMARY KEY column names in key order (empty = unkeyed).
    pub fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    /// Whether this table carries a PRIMARY KEY.
    pub fn is_keyed(&self) -> bool {
        !self.primary_key.is_empty()
    }

    /// The PRIMARY KEY constraint name: the declared
    /// `CONSTRAINT <name>` when one was given, else PostgreSQL's
    /// default `<table>_pkey`. Used in duplicate-key error messages
    /// and ON CONFLICT ON CONSTRAINT resolution.
    pub fn pk_constraint_name(&self) -> String {
        self.enforcement()
            .pk_name
            .unwrap_or_else(|| super::super::keyed::pk_constraint_name(&self.name))
    }

    /// Schema indexes of the PRIMARY KEY columns, in key order.
    /// Columns missing from the schema (a stale handle across an
    /// ALTER that we refuse for keyed tables) are skipped, never
    /// panicked on.
    pub fn primary_key_indexes(&self) -> Vec<usize> {
        self.primary_key
            .iter()
            .filter_map(|name| self.schema.iter().position(|c| &c.name == name))
            .collect()
    }

    /// This keyed table's in-memory live-key index (empty for
    /// unkeyed tables, which never consult it).
    pub(crate) fn pk_index(&self) -> &std::sync::Arc<super::super::keyed::PkIndex> {
        &self.pk_index
    }

    /// Schema version (design §4.1): 1 at CREATE, +1 per ALTER.
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Stable table id (design §4.1); `0` when unset (virtual
    /// handles).
    pub fn table_id(&self) -> u64 {
        self.table_id
    }

    /// Declared constraints, as reported by `information_schema` and
    /// `pg_constraint`. Empty until the keyed-table branch populates them.
    pub fn constraints(&self) -> Vec<TableConstraint> {
        self.constraints.all()
    }

    /// Replace the declared constraints (called by the keyed-table
    /// branch at CREATE/ALTER time). One small change there is enough for
    /// every client-introspection view to report real PRIMARY KEYs.
    pub fn set_constraints(&self, constraints: Vec<TableConstraint>) {
        self.constraints.set_for_table(&self.name, constraints);
    }

    /// Enforced NOT NULL / CHECK / expression-default / generated
    /// state of this table (see `catalog_meta::EnforcementState`).
    pub fn enforcement(&self) -> EnforcementState {
        self.constraints.enforcement()
    }

    /// Whether this table carries any enforced constraints or
    /// expression defaults (the insert/COPY fast-path gate).
    pub fn has_enforcement(&self) -> bool {
        self.constraints.has_enforcement()
    }

    /// Replace the enforcement state (CREATE/ALTER publish, WAL
    /// apply of kind 37, discovery load from `<table>.constraints`).
    pub fn set_enforcement_state(&self, state: EnforcementState) {
        self.constraints.set_enforcement(state);
    }

    /// Cumulative tuple counters behind `pg_stat_user_tables`.
    pub fn table_stats(&self) -> &TableStats {
        self.stats.as_ref()
    }

    /// Number of date partitions currently holding data.
    ///
    /// Uses `list_dates_with_rows` (not `list_dates`) so the internal
    /// empty `1970.01.01` partition materialised at CREATE is not
    /// reported to clients as if it held data: the user-facing count
    /// must match the dates a query can actually return rows for.
    pub fn partition_count(&self) -> usize {
        self.list_dates_with_rows().map_or(0, |d| d.len())
    }

    /// Clone of the underlying disk `Table` for the background seal
    /// worker (shares the writers mutex, dictionary and holds). `None`
    /// for in-memory handles.
    pub(crate) fn disk_table_clone(&self) -> Option<Table> {
        match &self.kind {
            TableKind::Disk(disk) => Some(disk.lock().clone()),
            TableKind::Mem(_) => None,
        }
    }

    /// The storage-tier registry backing this handle (`None` for
    /// in-memory tables or non-tiered databases).
    pub(crate) fn tier_registry(&self) -> Option<Arc<crate::tiering::TierRegistry>> {
        // R5: the wrap-time capture on `DiskTable` — avoids cloning
        // the whole `Table` (lock + schema clone) per lookup.
        match &self.kind {
            TableKind::Disk(disk) => disk.tiers.clone(),
            TableKind::Mem(_) => None,
        }
    }

    /// Drop cached partition state after a background seal flip so the
    /// next reader resolves the new generation (mirrors the inline path's
    /// `disk.invalidate_date`).
    pub(crate) fn invalidate_date_bg(&self, date: Date) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.invalidate_date(date);
        }
    }

    /// Index of the cluster column in the schema, when configured.
    pub fn cluster_col_idx(&self) -> Option<usize> {
        let col = self.cluster_by.as_ref()?;
        self.schema.iter().position(|c| &c.name == col)
    }

    /// Parted index of a sealed partition (cluster column), in
    /// memory or on disk. `None` = partition not (yet) clustered.
    pub fn parted_index_for(
        &self,
        date: Date,
    ) -> Result<Option<Arc<crate::attributes::PartedIndex>>> {
        let Some(col_idx) = self.cluster_col_idx() else {
            // Offline-converted partitions: detect via `.attrs`
            // cluster line on disk even without table config.
            return match &self.kind {
                TableKind::Disk(_) => {
                    let snap = self.disk_snapshot(date)?;
                    Ok(snap.partition.cluster_parted_index()?.map(|(_, pi)| pi))
                }
                TableKind::Mem(_) => Ok(None),
            };
        };
        match &self.kind {
            TableKind::Mem(mem) => Ok(mem.parted_index(date, col_idx)),
            TableKind::Disk(_) => {
                let col = self.cluster_by.clone().expect("checked above");
                let snap = self.disk_snapshot(date)?;
                Ok(snap.partition.parted_index(&col)?)
            }
        }
    }

    /// Index of the designated timestamp column: the table's first
    /// `TIMESTAMP` column, which keys the daily partitions.
    pub fn designated_ts_index(&self) -> Option<usize> {
        self.schema.iter().position(|c| c.is_timestamp_column())
    }

    /// Existing partition dates, ascending.
    pub fn list_dates(&self) -> Result<Vec<Date>> {
        match &self.kind {
            TableKind::Mem(mem) => Ok(mem.dates()),
            TableKind::Disk(disk) => disk.dates(),
        }
    }

    /// Partition dates holding at least one row, ascending. Unlike
    /// [`Self::list_dates`] this leaves out the empty `1970.01.01`
    /// partition materialised at CREATE (and any other zero-row
    /// partition). Use this for counts/lists shown to users; scans,
    /// snapshots and recovery must keep using `list_dates` so an
    /// empty table is still durable.
    pub fn list_dates_with_rows(&self) -> Result<Vec<Date>> {
        let mut dates = Vec::new();
        for date in self.list_dates()? {
            if self.row_count_for_date(date)? > 0 {
                dates.push(date);
            }
        }
        Ok(dates)
    }

    /// Hold the in-memory partitions read lock for a whole query scan
    /// (in-memory tables only). The guard borrows the table's partitions;
    /// writers block until the scan finishes, giving snapshot reads.
    pub(crate) fn mem_guard(
        &self,
    ) -> Option<std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<MemColumn>>>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.read()),
            TableKind::Disk(_) => None,
        }
    }

    /// Materialized-view watermark for one partition date:
    /// `(visible rows, generation fingerprint)`. The fingerprint
    /// moves on every non-append structural change (in-memory:
    /// the rewrite generation bumped by DELETE/UPDATE/seal/truncate
    /// publishes; on disk: a hash of the live generation name +
    /// layout descriptor + tombstone/update-overlay presence, so a
    /// seal flip, a DELETE publish or an UPDATE publish all move
    /// it while plain appends to the tail do not). Both arms also
    /// hash the schema identity (schema version + column layout):
    /// an ALTER swaps in a fresh physical handle / MemTable whose
    /// rewrite generation resets, so without it an ADD/DROP COLUMN
    /// that preserved row count would look append-only and an
    /// explicit REFRESH could republish stale results. Incremental
    /// matview refresh compares fingerprints and falls back to a
    /// full refresh on any mismatch.
    pub(crate) fn matview_watermark(&self, date: Date) -> Result<Option<(u64, u64)>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(match guard.get(&date) {
                    Some(cols) => {
                        let rows = cols.first().map_or(0, MemColumn::len) as u64;
                        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                        watermark_mix_bytes(&mut h, self.name.as_bytes());
                        watermark_mix_schema(&mut h, &self.schema, self.schema_version);
                        watermark_mix(
                            &mut h,
                            mem.rewrite_generation().wrapping_add(0x9e37_79b9_7f4a_7c15),
                        );
                        Some((rows, h))
                    }
                    None => None,
                })
            }
            TableKind::Disk(_) => {
                let snaps = self.disk_snapshots_grouped(&[date]);
                let Some(snap) = snaps.into_iter().next() else {
                    return Ok(None);
                };
                let snap = snap?;
                let root = snap.partition.path();
                let gen_name = crate::partition::live_generation_name(root);
                let layout = crate::partition::current_layout_desc(root)?;
                let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                // The physical handle name identifies the generation a
                // matview-over-matview source was republished from.
                watermark_mix_bytes(&mut h, self.name.as_bytes());
                watermark_mix_schema(&mut h, &self.schema, self.schema_version);
                watermark_mix_bytes(&mut h, gen_name.as_bytes());
                watermark_mix(&mut h, layout.epoch);
                watermark_mix(&mut h, layout.body_rows);
                watermark_mix(&mut h, u64::from(layout.parted_crc));
                watermark_mix(&mut h, u64::from(layout.body_crc));
                watermark_mix(&mut h, u64::from(layout.codec_crc));
                watermark_mix(&mut h, snap.row_count as u64);
                // Overlay identity + content, not just presence: a
                // second UPDATE/DELETE over an already-overlaid
                // partition must move the fingerprint (otherwise an
                // incremental refresh would append only the new tail
                // and silently serve stale rows for rewritten ones).
                if let Some(del) = &snap.deleted {
                    watermark_mix(&mut h, 0xdcc1_0001);
                    watermark_mix(&mut h, del.txid);
                    watermark_mix(&mut h, del.snapshot_end as u64);
                    watermark_mix(&mut h, del.deleted_count as u64);
                    watermark_mix(&mut h, del.deleted_below(snap.row_count) as u64);
                    watermark_mix_bytes(&mut h, &del.bitmap);
                }
                if let Some(upd) = &snap.updated {
                    watermark_mix(&mut h, 0xdcc1_0002);
                    watermark_mix(&mut h, upd.txid);
                    watermark_mix(&mut h, upd.snapshot_end as u64);
                    watermark_mix(&mut h, upd.file_len);
                    watermark_mix(&mut h, u64::from(upd.file_crc32c));
                }
                let visible_rows = snap
                    .deleted
                    .as_ref()
                    .map_or(snap.row_count, |d| d.live_below(snap.row_count));
                Ok(Some((visible_rows as u64, h)))
            }
        }
    }

    /// Raw designated-timestamp values for rows `[from_row, ..)` of
    /// one partition (materialized-view incremental tail scan).
    /// Rows are in physical storage order — the same order the
    /// watermark row counts address. Callers gate on fingerprint
    /// equality, which excludes tombstone/update/seal rewrites.
    pub(crate) fn matview_tail_timestamps(
        &self,
        date: Date,
        from_row: usize,
        ts_idx: usize,
    ) -> Result<Vec<i64>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                let Some(cols) = guard.get(&date) else {
                    return Ok(Vec::new());
                };
                Ok(match cols.get(ts_idx) {
                    Some(MemColumn::Timestamp(v)) if from_row < v.len() => v[from_row..].to_vec(),
                    _ => Vec::new(),
                })
            }
            TableKind::Disk(_) => {
                let snaps = self.disk_snapshots_grouped(&[date]);
                let Some(snap) = snaps.into_iter().next() else {
                    return Ok(Vec::new());
                };
                let snap = snap?;
                let source = PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                };
                Ok(match source.column_slice(&self.schema, ts_idx)? {
                    ColumnSlice::Timestamp(v) if from_row < v.len() => v[from_row..].to_vec(),
                    _ => Vec::new(),
                })
            }
        }
    }

    /// Whether this handle has been superseded in the catalog
    /// (design §2.5 stale-handle rule).
    pub(crate) fn is_retired(&self) -> bool {
        self.retired.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Mark this handle superseded (catalog swap, design §2.5).
    /// Takes the publish gate exclusively so a reader that already
    /// passed the retired check (under the read gate) finishes or
    /// sees a consistent pre/post state, and no snapshot can slip
    /// between retirement and a concurrent file cleanup.
    ///
    /// Callers that already hold this handle's [`PublishWriteGuard`]
    /// (disk ALTER publish) must use [`Self::mark_retired_gate_held`]
    /// instead: [`PublishGate`] is non-reentrant, so re-acquiring the
    /// write hold deadlocks the writer against itself.
    pub(crate) fn mark_retired(&self) {
        let _gate = self.publish_gate.write();
        self.mark_retired_gate_held();
    }

    /// [`Self::mark_retired`] for callers that already hold this
    /// handle's publish write guard (the guard already excludes and
    /// drains snapshot readers, so no second acquisition is needed).
    pub(super) fn mark_retired_gate_held(&self) {
        self.retired
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Monotonic layout generation for in-place rewrites (TRUNCATE).
    pub(crate) fn layout_generation(&self) -> u64 {
        self.layout_generation
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Record an in-place rewrite of the table's contents (TRUNCATE).
    pub(crate) fn bump_layout_generation(&self) {
        self.layout_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Snapshot-acquisition guard for the retired-handle rule:
    /// retired handles fail `SchemaChanged` (40001) so a reader
    /// holding a pre-swap handle never mixes schemas.
    pub(super) fn check_not_retired(&self) -> Result<()> {
        if self.is_retired() {
            return Err(Error::SchemaChanged(format!(
                "table {:?} schema changed (stale handle); retry the statement",
                self.name
            )));
        }
        Ok(())
    }

    /// [`Self::row_count_for_date`] for callers already holding the
    /// publish-write gate (the bg-seal publish adjustment).
    pub(crate) fn row_count_for_date_gated(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => disk.visible_count(date),
        }
    }

    /// In-memory `sorted` attribute for `date` (designated ts column).
    /// On-disk handles report via `Partition::sorted_attr` instead.
    pub fn mem_sorted_flag(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(mem) => mem.sorted_flag(date),
            TableKind::Disk(_) => true,
        }
    }

    /// Grouped index over an in-memory symbol column slice (cached).
    pub fn mem_group_index(
        &self,
        date: Date,
        col_idx: usize,
        symbols: &[u32],
    ) -> Option<Arc<crate::attributes::GroupIndex>> {
        match &self.kind {
            TableKind::Mem(mem) => mem.group_index_cached(date, col_idx, symbols),
            TableKind::Disk(_) => None,
        }
    }

    /// Whether the partition for `date` is sealed (on-disk only; in-memory
    /// partitions are never closed).
    pub fn is_closed(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.lock().is_closed(date),
        }
    }

    /// Build a virtual in-memory table (used for `pg_catalog` /
    /// `information_schema` compatibility views). `rows` are
    /// schema-ordered [`Value`] rows; text/symbol values are interned
    /// through `intern` so indexes match the active query dictionary.
    pub fn virtual_mem<F>(
        name: String,
        mut schema: Vec<ColumnDef>,
        rows: Vec<Vec<Value>>,
        intern: F,
    ) -> Result<Arc<TableHandle>>
    where
        F: Fn(&str) -> Result<u32>,
    {
        crate::types::normalize_column_ids(&mut schema);
        let columns = build_mem_columns_interner(&schema, &rows, &intern)?;
        let mem = Arc::new(MemTable::new());
        if !rows.is_empty() || !columns.is_empty() {
            let date = Date::new(2026, 1, 1)?;
            mem.append(&schema, date, columns);
        }
        let stats = Arc::clone(mem.stats());
        Ok(Arc::new(TableHandle {
            name,
            schema,
            kind: TableKind::Mem(mem),
            cluster_by: None,
            primary_key: Vec::new(),
            pk_index: super::super::keyed::PkIndex::new(),
            schema_version: 1,
            table_id: 0,
            commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            delete_lock: parking_lot::ReentrantMutex::new(()),
            retired: std::sync::atomic::AtomicBool::new(false),
            layout_generation: std::sync::atomic::AtomicU64::new(0),
            publish_gate: PublishGate::new(),
            publish_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "server")]
            subscription_hub: Arc::new(super::super::subscription::SubscriptionHub::new()),
            constraints: ConstraintStore::default(),
            stats,
        }))
    }

    /// Best-effort total row count across partitions (0 on error).
    pub fn row_count_total(&self) -> usize {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                guard
                    .values()
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .sum()
            }
            TableKind::Disk(disk) => {
                let dates = match disk.dates() {
                    Ok(d) => d,
                    Err(_) => return 0,
                };
                let mut total = 0usize;
                for snap in self.disk_snapshots_grouped(&dates).into_iter().flatten() {
                    // User-facing total: live rows (§4.4), not the
                    // physical watermark (snapshot manifests use
                    // `row_count_for_date` directly and stay physical).
                    let live = match &snap.deleted {
                        Some(state) => state.live_below(snap.row_count),
                        None => snap.row_count,
                    };
                    total = total.saturating_add(live);
                }
                total
            }
        }
    }

    /// Visible-watermark map of a disk handle (empty for mem).
    pub(crate) fn visible_map_snapshot(&self) -> HashMap<Date, usize> {
        match &self.kind {
            TableKind::Mem(_) => HashMap::new(),
            TableKind::Disk(disk) => disk.visible_map_snapshot(),
        }
    }

    /// Overwrite a disk handle's visible-watermark map with the
    /// carried-over map from the superseded handle (ALTER swap).
    pub(crate) fn seed_visible_map(&self, map: HashMap<Date, usize>) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_visible_map(map);
        }
    }

    /// Seeded tombstone-state map of a disk handle (empty for mem).
    pub(crate) fn deleted_map_snapshot(&self) -> HashMap<Date, Option<Arc<DeletedState>>> {
        match &self.kind {
            TableKind::Mem(_) => HashMap::new(),
            TableKind::Disk(disk) => disk.deleted_map_snapshot(),
        }
    }

    /// Overwrite a disk handle's seeded tombstone-state map with the
    /// carried-over map from the superseded handle (ALTER swap), so
    /// `live_row_count_fast` stays exact across the swap.
    pub(crate) fn seed_deleted_map(&self, map: HashMap<Date, Option<Arc<DeletedState>>>) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_deleted_map(map);
        }
    }

    /// Set individual visible-watermark entries absolutely (disk
    /// tables only; no-op for mem tables). Used by snapshot install
    /// to apply the manifest's `visible` section (design §5.4).
    pub(crate) fn seed_visible_entries(&self, entries: &[(Date, usize)]) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_visible_entries(entries);
        }
    }

    pub(crate) fn clear_disk_cache(&self) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.clear_cache();
        }
    }
}
