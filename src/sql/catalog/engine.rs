use super::*;

impl crate::Engine {
    pub(crate) fn lookup_table(&self, name: &str) -> Result<Arc<TableHandle>> {
        if let Some(shadow) = super::super::explicit_tx::shadow_table_lookup(name) {
            return Ok(shadow);
        }
        self.lookup_table_real(name)
    }

    /// Resolve the catalog handle, bypassing the calling session's
    /// explicit-transaction shadow (used by commit/rollback internals).
    pub(crate) fn lookup_table_real(&self, name: &str) -> Result<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let catalog = match self.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog
            .get(&key)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(name.to_string()))
    }

    pub(crate) fn table_exists(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        let catalog = match self.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog.contains_key(&key)
    }

    /// Register a freshly built handle unless the name is taken.
    /// Returns `false` when the table already existed.
    pub(crate) fn register_table(&self, handle: Arc<TableHandle>) -> bool {
        let key = handle.name().to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if catalog.contains_key(&key) {
            return false;
        }
        catalog.insert(key, handle);
        true
    }

    /// Prepare a same-name CREATE after a DROP whose physical
    /// removal was deferred (issue #240): retry the deferred trash
    /// sweep, and if a DROP marker for `name` is still pending,
    /// resolve it (detach leftovers, remove configs + marker) so the
    /// CREATE gets a fresh directory and never reuses the dropped
    /// generation's files. Fails (retryable) only when the pending
    /// DROP still cannot be detached — creating over the leftover
    /// files would resurrect the old generation's rows/config.
    pub(crate) fn resolve_pending_drop_for_create(&self, name: &str) -> Result<()> {
        if let Some(root) = self.root() {
            let root = root.to_path_buf();
            let _ = crate::database::sweep_drop_trash(&root);
            if crate::database::drop_marker_path(&root, name).exists()
                && !crate::database::resolve_pending_drop(&root, name)
            {
                return Err(Error::SchemaChanged(format!(
                    "pending DROP of table {name:?} is not resolved yet; retry CREATE"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn remove_table(&self, name: &str) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let removed = {
            let mut catalog = match self.catalog().write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            catalog.remove(&key)
        };
        if let Some(h) = &removed {
            // A removed table is gone for new snapshot acquisitions
            // (review N2): in-flight statements racing DROP /
            // CREATE OR REPLACE see a retired handle and fail with
            // retryable SchemaChanged (40001) instead of a schema or
            // lookup error.
            h.mark_retired();
            #[cfg(feature = "server")]
            h.publish_invalidated_live();
        }
        // Secondary indexes die with their table (PostgreSQL
        // semantics): definitions, persisted files and caches go.
        // RENAME paths retarget definitions to the new name BEFORE
        // their handle swap reaches this function, so a rename never
        // trips this cleanup.
        if removed.is_some() {
            self.remove_indexes_for_table(name);
        }
        removed
    }

    /// Remove only the catalog *name mapping* for `name`, leaving the
    /// handle it pointed at untouched (not retired, not invalidated).
    ///
    /// This is for the materialized-view publish path: the staging
    /// table's `Arc` is promoted into the catalog under the logical
    /// view name by [`Self::swap_table_handle`] immediately before this
    /// call. The staging key must disappear so no racing statement can
    /// still resolve the rows under a junk name, but the very same
    /// `Arc` is now the live view — calling [`Self::remove_table`]
    /// here would `mark_retired()` it and make every subsequent read
    /// fail with `40001 schema changed (stale handle)` (round-2 R2-H1).
    /// Only handles that genuinely leave service are retired; a handle
    /// that merely changes name keeps serving.
    pub(crate) fn remove_table_name_only(&self, name: &str) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog.remove(&key)
    }

    /// Atomically supersede the handle registered under `name`
    /// (ALTER/RENAME publish, design §4.3 step 5/§4.8): the old
    /// handle is retired first (new snapshot acquisitions on it
    /// fail `SchemaChanged`), then the new handle is inserted under
    /// the catalog write lock. Returns the retired handle.
    pub(crate) fn swap_table_handle(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
    ) -> Option<Arc<TableHandle>> {
        self.swap_table_handle_inner(name, new_handle, None)
    }

    /// [`Self::swap_table_handle`] for callers that already hold the
    /// superseded handle's publish write guard (disk ALTER publish):
    /// retiring that exact handle must not re-acquire its non-reentrant
    /// gate. If the catalog entry is some other handle than the
    /// pre-gated one, fall back to the normal gated retirement.
    pub(crate) fn swap_table_handle_pregated(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
        pre_gated: &Arc<TableHandle>,
    ) -> Option<Arc<TableHandle>> {
        self.swap_table_handle_inner(name, new_handle, Some(pre_gated))
    }

    fn swap_table_handle_inner(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
        pre_gated: Option<&Arc<TableHandle>>,
    ) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        // The subscription cursor horizon carries over the swap: a
        // fresh handle's publish_seq is 0, which would make a LIVE
        // resubscribe replay the whole WAL (duplicates) or trip the
        // retention check. Seed from the retired handle; the apply
        // path then advances to the alter record's own seq.
        if let Some(old) = catalog.get(&key) {
            // Re-publishing the exact handle already registered is a
            // no-op (Raft restart / replicated publish fallback can
            // resolve the logical name back to the same Arc). Retiring
            // it here would poison the live handle for every reader.
            if Arc::ptr_eq(old, &new_handle) {
                return None;
            }
            new_handle.advance_publish_seq(old.publish_seq());
        }
        let old = catalog.insert(key, new_handle);
        if let Some(old) = &old {
            if pre_gated.is_some_and(|p| Arc::ptr_eq(p, old)) {
                old.mark_retired_gate_held();
            } else {
                old.mark_retired();
            }
            #[cfg(feature = "server")]
            old.publish_invalidated_live();
        }
        old
    }

    /// Build a handle over an existing in-memory table (ALTER mem
    /// transform / RENAME mem: the transformed/shared `MemTable`
    /// replaces the constructor's empty one). Disk backends fall
    /// back to the standard constructor (the mem table is unused).
    #[allow(dead_code)] // kept as the unkeyed convenience constructor
    pub(crate) fn make_table_handle_with_mem(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_with_mem_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            mem,
        )
    }

    /// [`Self::make_table_handle_with_mem`] with an explicit PRIMARY
    /// KEY (ALTER/RENAME publish of a keyed table preserves the key).
    pub(crate) fn make_table_handle_with_mem_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_with_mem_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            mem,
            None,
        )
    }

    /// [`Self::make_table_handle_with_mem_pk`] with an explicit
    /// prebuilt PRIMARY KEY index (ALTER/RENAME publish transfers
    /// the predecessor handle's index so enforcement stays exact
    /// across the swap).
    pub(crate) fn make_table_handle_with_mem_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
        pk_index: Option<std::sync::Arc<super::super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        match self.backend() {
            Backend::Mem { .. } => {
                let mut schema = schema;
                crate::types::normalize_column_ids(&mut schema);
                let stats = Arc::clone(mem.stats());
                Ok(Arc::new(TableHandle {
                    name,
                    schema,
                    kind: TableKind::Mem(mem),
                    cluster_by,
                    primary_key,
                    pk_index: pk_index.unwrap_or_else(super::super::keyed::PkIndex::new),
                    schema_version,
                    table_id,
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
            Backend::Disk { .. } => self.make_table_handle_cluster_versioned_pk_index(
                name,
                schema,
                cluster_by,
                primary_key,
                table_id,
                schema_version,
                true,
                pk_index,
            ),
        }
    }

    #[allow(dead_code)] // kept as the unclustered convenience constructor
    pub(crate) fn make_table_handle(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster(name, schema, None)
    }

    pub(crate) fn make_table_handle_cluster(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
    ) -> Result<Arc<TableHandle>> {
        let table_id = crate::types::stable_table_id(&name);
        self.make_table_handle_cluster_versioned(name, schema, cluster_by, table_id, 1)
    }

    /// Like [`Self::make_table_handle_cluster`] with an explicit
    /// schema identity (discovery from a v2 `.schema` header,
    /// design §4.1). `table_id == 0` means unset (name-derived on
    /// disk, `0` in memory).
    pub(crate) fn make_table_handle_cluster_versioned(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            true,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned`] with an explicit
    /// PRIMARY KEY (CREATE/apply/discovery of a keyed table).
    pub(crate) fn make_table_handle_cluster_versioned_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            persist_cluster,
            None,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_pk`] with an
    /// explicit prebuilt PRIMARY KEY index (ALTER/RENAME publish).
    pub(crate) fn make_table_handle_cluster_versioned_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
        pk_index: Option<std::sync::Arc<super::super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_inner(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            persist_cluster,
            pk_index,
        )
    }

    /// [`Self::make_table_handle_cluster`] with an explicit PRIMARY
    /// KEY (replicated CREATE apply).
    pub(crate) fn make_table_handle_cluster_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
    ) -> Result<Arc<TableHandle>> {
        let table_id = crate::types::stable_table_id(&name);
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            1,
            true,
        )
    }

    /// Like [`Self::make_table_handle_cluster_versioned`] but does
    /// not persist the `<table>.cluster` file (disk): ALTER/RENAME
    /// publish owns that file with an atomic rewrite of its own, and
    /// a second non-atomic write here could tear it in a crash
    /// window after the flips (design §4.3 step 5).
    #[allow(dead_code)] // kept as the unkeyed convenience constructor
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            false,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_unpersisted`]
    /// with an explicit PRIMARY KEY (ALTER/RENAME publish).
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_unpersisted_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            None,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_unpersisted_pk`]
    /// with an explicit prebuilt PRIMARY KEY index.
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        pk_index: Option<std::sync::Arc<super::super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            false,
            pk_index,
        )
    }

    fn make_table_handle_inner(
        &self,
        name: String,
        mut schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
        pk_index: Option<std::sync::Arc<super::super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        crate::types::normalize_column_ids(&mut schema);
        let (kind, stats) = match self.backend() {
            Backend::Mem { .. } => {
                let mem = Arc::new(MemTable::new());
                let stats = Arc::clone(mem.stats());
                (TableKind::Mem(mem), stats)
            }
            Backend::Disk { db } => {
                let mut table = if persist_cluster {
                    db.create_table_with_options(&name, schema.clone(), cluster_by.clone())?
                } else {
                    let mut t = db.create_table(&name, schema.clone())?;
                    t.set_cluster_by(cluster_by.clone())?;
                    t
                };
                table.set_schema_header(table_id, schema_version);
                // Seed the visible watermark from physical lengths
                // (open runs after torn-append recovery, so physical
                // = published for every healthy partition). A damaged
                // partition is skipped with a warning — its error
                // re-surfaces on access via the lazy-load path, the
                // same contract as recovery/discovery skipping.
                let mut visible: HashMap<Date, usize> = HashMap::new();
                // Seed tombstone states in the same pass (§4.3):
                // pointers are validated exactly as recovery does
                // (§18 step 4). Unlike a damaged column file (warn +
                // resurface on access), a corrupt LIVE pointer
                // propagates: silently seeding "absent" would
                // resurrect acked deletions.
                let mut deleted: HashMap<Date, Option<Arc<DeletedState>>> = HashMap::new();
                let read_only = db.is_read_only();
                // Replacement handles (ALTER/RENAME: the unpersisted
                // callers) copy the old handle's counts, and until publish
                // the partitions do not match the new schema: scanning
                // them would only log false "damaged partition" warnings.
                let listed = if persist_cluster {
                    table.partitions()
                } else {
                    Ok(Vec::new())
                };
                match listed {
                    Ok(dates) => {
                        for date in dates {
                            match table.partition(date) {
                                Ok(partition) => {
                                    let physical = partition.physical_min_row_count();
                                    visible.insert(date, physical);
                                    // F7 deferral twin: recovery may have
                                    // deferred this pointer to WAL replay
                                    // (snapshot_end past physical rows
                                    // after a crash mid-DROP). Don't
                                    // re-raise it here — skipping the seed
                                    // leaves the lazy load to fence loudly
                                    // on access if replay never resolves it.
                                    // §5.2 step 4: a read-only handle
                                    // seeds the certified manifest
                                    // overlay, never the on-disk pointer.
                                    let view = if read_only {
                                        // #459: strict-manifest payload
                                        // damage is a load error (the
                                        // Err arm below propagates it,
                                        // refusing this table's seeding
                                        // instead of trusting on-disk
                                        // pointers).
                                        crate::manifest_recovery::read_only_manifest_view(
                                            partition.path(),
                                            partition.storage_dir(),
                                            partition.schema(),
                                        )
                                    } else {
                                        Ok(None)
                                    };
                                    let load_result = match view {
                                        Ok(Some(v)) => Ok(v.deleted.clone()),
                                        Ok(None) => crate::partition::load_deleted_state(
                                            partition.path(),
                                            physical as u64,
                                        ),
                                        Err(e) => Err(e),
                                    };
                                    match load_result {
                                        Ok(state) => {
                                            deleted.insert(date, state);
                                        }
                                        Err(e)
                                            if crate::partition::deleted_pointer_deferred(
                                                partition.path(),
                                                physical as u64,
                                                // #509 review: the
                                                // engine's real WAL
                                                // location (hot root),
                                                // never guessed from
                                                // this partition's
                                                // tier root.
                                                self.replication()
                                                    .map(|s| s.wal_dir().is_dir())
                                                    .unwrap_or_else(|| {
                                                        db.root().join("wal").is_dir()
                                                    }),
                                            ) =>
                                        {
                                            crate::log_line!(
                                                "warning: deferring tombstone validation for \
                                                 partition {date} of table {name:?} to WAL \
                                                 replay: {e}"
                                            );
                                        }
                                        Err(e) => return Err(e),
                                    }
                                }
                                Err(e) => {
                                    crate::log_line!(
                                        "warning: skipping damaged partition {date} of \
                                         table {name:?} when loading visible rows: {e}"
                                    );
                                }
                            }
                        }
                    }
                    Err(e) => {
                        crate::log_line!(
                            "warning: could not list partitions of table {name:?} when \
                             loading visible rows: {e}"
                        );
                    }
                }
                table.delegate_bg_seal();
                let tier_registry = table.tier_registry().cloned();
                let damaged_registry = table.damaged_registry().cloned();
                let writers_state = table.writers_state();
                let auto_seal_holds = table.auto_seal_holds_state();
                let delete_holds = table.delete_holds_state();
                let disk = Arc::new(DiskTable {
                    tiers: tier_registry.clone(),
                    table: std::sync::Mutex::new(table),
                    auto_seal_holds,
                    delete_holds,
                    cache: std::sync::Mutex::new(PartitionCacheState::default()),
                    capacity: self.options.partition_cache_capacity,
                    visible: std::sync::Mutex::new(visible),
                    deleted: std::sync::Mutex::new(deleted),
                    updated: std::sync::Mutex::new(HashMap::new()),
                    read_only,
                    damaged: damaged_registry,
                });
                // R1: a MOVE's short finalization fence flushes this
                // handle's cached writer via `Table::drop_writer_for_date`
                // (userspace buffers only, no source fsync); the legacy
                // sync hook then finds no writer for the date.
                if let Some(reg) = tier_registry {
                    reg.register_move_buffer_hook(Arc::new(DiskMoveBufferHook {
                        writers: std::sync::Arc::downgrade(&writers_state),
                    }));
                }
                (TableKind::Disk(disk), Arc::new(TableStats::default()))
            }
        };
        let handle = Arc::new(TableHandle {
            name,
            schema,
            kind,
            cluster_by,
            primary_key,
            pk_index: pk_index.unwrap_or_else(super::super::keyed::PkIndex::new),
            schema_version,
            table_id,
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
        });
        // Let standalone (Table-target) vacuum publishes adjust this
        // handle's visible watermark (see `bg_seal::register_handle`).
        crate::bg_seal::register_handle(&handle);
        Ok(handle)
    }

    /// Symbol dictionary snapshot for one query.
    pub(crate) fn symbol_snapshot(&self) -> Arc<SymSnapshot> {
        match self.backend() {
            Backend::Mem { symbols } => symbols.snapshot(),
            Backend::Disk { db } => {
                let (shared, len) = db.symbol_snapshot_parts();
                Arc::new(SymSnapshot::from_shared(shared, len))
            }
        }
    }

    /// O(1) snapshot ingredients for one query: the shared append-only
    /// arena plus the current length watermark.
    pub(crate) fn symbol_snapshot_parts(
        &self,
    ) -> (std::sync::Arc<crate::symbol::SharedSymbols>, usize) {
        match self.backend() {
            Backend::Mem { symbols } => symbols.parts(),
            Backend::Disk { db } => db.symbol_snapshot_parts(),
        }
    }

    /// Snapshot plus a detached overlay carrying the `extra` strings
    /// that do not yet resolve in the live dictionary. The overlay is
    /// node-local and never interned into the live dictionary, so a
    /// replicated leader can resolve execution-time strings (staged
    /// explicit-transaction rows, staged RETURNING captures) without
    /// assigning them live dictionary ids ahead of their log position
    /// — followers intern in log order at apply, and any leader-side
    /// early interning would make the two dictionaries diverge (the
    /// COMPRESS layout-CRC fail-stop). Strings already in the live
    /// dictionary keep their database ids; overlay-only strings get
    /// tagged detached ids (`ARENA_TAG | overlay_index` in a dual
    /// snapshot), meaningful only inside the returned snapshot
    /// (or a statement overlay extended append-only from it).
    pub(crate) fn symbol_snapshot_with_overlay(
        &self,
        extra: &[String],
    ) -> std::sync::Arc<SymSnapshot> {
        let (shared, len) = self.symbol_snapshot_parts();
        let mut overlay_strings: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        for s in extra {
            if shared.resolve_within(s, len).is_none() && seen.insert(s.as_str()) {
                overlay_strings.push(s.clone());
            }
        }
        if overlay_strings.is_empty() {
            return std::sync::Arc::new(SymSnapshot::from_shared(shared, len));
        }
        let overlay =
            std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&overlay_strings));
        std::sync::Arc::new(SymSnapshot::dual_merged(shared, len, overlay))
    }

    pub(crate) fn mem_symbols(&self) -> Option<Arc<MemSymbols>> {
        match self.backend() {
            Backend::Mem { symbols } => Some(Arc::clone(symbols)),
            Backend::Disk { .. } => None,
        }
    }
}
