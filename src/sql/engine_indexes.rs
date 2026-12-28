use super::*;

impl Engine {
    /// Directory holding persisted index definitions
    /// (`<root>/.indexes/`), `None` on in-memory engines.
    pub(crate) fn indexes_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".indexes"))
    }

    /// Load persisted indexes (`<root>/.indexes/<name>.sql`) into
    /// the registry. Unreadable/unparseable entries are skipped
    /// with a warning (discovery must not brick on a stray file,
    /// mirroring table/view discovery); a definition whose table
    /// no longer exists loads inert (its planner path skips it).
    pub(crate) fn load_indexes(&self) {
        let Some(dir) = self.indexes_dir() else {
            return;
        };
        // Clear first (snapshot-swap reload): a tree without an
        // `.indexes/` dir means zero indexes, not stale ones.
        self.indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let mut registry = self.indexes.write().unwrap_or_else(|p| p.into_inner());
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("sql") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(sql) => match indexes::IndexDef::parse_definition(&sql) {
                    Ok(def) => {
                        registry.insert(
                            def.name.clone(),
                            Arc::new(indexes::SecondaryIndex::new(def)),
                        );
                    }
                    Err(e) => {
                        crate::log_line!(
                            "warning: skipping malformed index definition {}: {e}",
                            path.display()
                        );
                    }
                },
                Err(e) => {
                    crate::log_line!("warning: skipping unreadable index {}: {e}", path.display());
                }
            }
        }
        drop(registry);
        // Schedule background (re)builds: partitions with a valid
        // sidecar load it in the builder thread; missing/stale
        // sidecars rebuild from partition data. Never blocks open.
        for arc in self.all_indexes() {
            if let Ok(handle) = self.lookup_table(&arc.def.table) {
                arc.spawn_build_all(&handle, self.symbol_snapshot());
            }
        }
    }

    /// Whether an index named `name` (normalized) exists.
    pub(crate) fn index_exists(&self, name: &str) -> bool {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(name)
    }

    /// All registered indexes, sorted by name.
    pub(crate) fn all_indexes(&self) -> Vec<Arc<indexes::SecondaryIndex>> {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Registered indexes on `table` (case-insensitive), sorted by
    /// name (registry order).
    pub(crate) fn indexes_for_table(&self, table: &str) -> Vec<Arc<indexes::SecondaryIndex>> {
        self.indexes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|i| i.def.table.eq_ignore_ascii_case(table))
            .cloned()
            .collect()
    }

    /// Create or replace the registration of `def`, persisting it
    /// to `<root>/.indexes/<name>.sql` on disk engines first
    /// (atomic temp-file + rename + fsync, like views). The
    /// rename is the durable publish point: a crash before it
    /// leaves no trace, after it the index exists even if the
    /// client never saw the acknowledgement. Returns the fresh
    /// registry entry (empty caches).
    pub(crate) fn store_index(
        &self,
        def: &indexes::IndexDef,
    ) -> Result<Arc<indexes::SecondaryIndex>> {
        if let Some(dir) = self.indexes_dir() {
            crate::partition::create_dir_all_synced(&dir)?;
            let path = dir.join(format!("{}.sql", def.name));
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                f.write_all(def.definition_sql().as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(&dir)?;
        }
        let arc = Arc::new(indexes::SecondaryIndex::new(def.clone()));
        self.indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(def.name.clone(), Arc::clone(&arc));
        // Background-build derived structures (sidecars / `.gidx`)
        // per partition; queries scan individual partitions until
        // theirs is ready. Best-effort: a missing table (inert
        // definition) simply never schedules.
        if let Ok(handle) = self.lookup_table(&def.table) {
            arc.spawn_build_all(&handle, self.symbol_snapshot());
        }
        Ok(arc)
    }

    /// Drop index `name` (normalized) if present, removing its
    /// persisted file on disk engines. Returns whether it existed.
    pub(crate) fn remove_index(&self, name: &str) -> bool {
        let removed = self
            .indexes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name)
            .is_some();
        if let Some(dir) = self.indexes_dir() {
            let path = dir.join(format!("{name}.sql"));
            let _ = std::fs::remove_file(&path);
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
            crate::partition::sync_dir_best_effort(&dir);
        }
        removed
    }

    /// Drop every index on `table` (DROP TABLE cleanup; the index
    /// definitions die with their table, PostgreSQL-style).
    pub(crate) fn remove_indexes_for_table(&self, table: &str) {
        let names: Vec<String> = self
            .indexes_for_table(table)
            .iter()
            .map(|i| i.def.name.clone())
            .collect();
        for name in names {
            self.remove_index(&name);
        }
    }

    /// Retarget every index on `old` to `new` (table RENAME):
    /// definitions are rewritten (persisted file + fresh registry
    /// entry with empty caches); index names are unchanged.
    /// Best-effort on IO failure (the in-memory registry still
    /// updates; a stale file is rewritten at next rename/create).
    pub(crate) fn rename_indexes_for_table(&self, old: &str, new: &str) {
        let arcs = self.indexes_for_table(old);
        for arc in arcs {
            let mut def = arc.def.clone();
            def.table = new.to_string();
            if let Err(e) = self.store_index(&def) {
                crate::log_line!(
                    "warning: failed to persist renamed index {:?} for table {new:?}: {e}",
                    def.name
                );
                self.indexes
                    .write()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(
                        def.name.clone(),
                        Arc::new(indexes::SecondaryIndex::new(def)),
                    );
            }
        }
    }

    /// Reconcile index definitions on `table` with an ALTER TABLE
    /// schema change (DROP COLUMN / RENAME COLUMN / ALTER TYPE),
    /// driven by stable column ids: a dropped column drops every
    /// index that references it (PostgreSQL semantics), a retyped
    /// column (`retyped_ids`) likewise drops its indexes, and a
    /// renamed column rewrites the definition (persisted file via
    /// `store_index`, which also schedules a background rebuild).
    /// Idempotent: safe to re-run on WAL replay of the same alter.
    /// Called from `schema_alter::apply_alter_table_record` before
    /// the handle swap publishes, on standalone and replicated
    /// nodes alike, so definition changes travel with the alter
    /// record on every node.
    pub(crate) fn adjust_indexes_for_alter(
        &self,
        table: &str,
        old_schema: &mut [crate::types::ColumnDef],
        final_schema: &[crate::types::ColumnDef],
        retyped_ids: &[u32],
    ) {
        crate::types::normalize_column_ids(old_schema);
        for arc in self.indexes_for_table(table) {
            let def = arc.def.clone();
            let mut new_columns: Vec<String> = Vec::with_capacity(def.columns.len());
            let mut drop = false;
            for col_name in &def.columns {
                let Some(old) = old_schema
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(col_name))
                else {
                    drop = true;
                    break;
                };
                if retyped_ids.contains(&old.id) {
                    drop = true;
                    break;
                }
                match final_schema.iter().find(|c| c.id == old.id) {
                    Some(fin) => new_columns.push(fin.name.clone()),
                    None => {
                        drop = true;
                        break;
                    }
                }
            }
            if drop {
                self.remove_index(&def.name);
            } else if new_columns != def.columns {
                let mut new_def = def.clone();
                new_def.columns = new_columns;
                if let Err(e) = self.store_index(&new_def) {
                    crate::log_line!(
                        "warning: failed to persist altered index {:?}: {e}",
                        def.name
                    );
                }
            }
        }
    }
}
