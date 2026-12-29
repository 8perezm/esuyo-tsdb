use super::*;

impl crate::Engine {
    // -----------------------------------------------------------------------
    // Discard / abort cleanup
    // -----------------------------------------------------------------------

    /// Whether every partition already shows the rows this commit would
    /// publish. A restart replays the log over newer state, where the
    /// transaction was merged long ago and later writes added rows after
    /// it. A first apply has at most the rows before the transaction
    /// visible, so it never matches; neither does a half-done merge,
    /// which leaves some column short.
    pub(super) fn tx_already_merged(
        &self,
        handle: &TableHandle,
        partitions: &[TxPartitionCommit],
    ) -> Result<bool> {
        for part in partitions {
            let end = part.start_row.saturating_add(part.row_count);
            let Some(part_root) = self.tx_partition_root(handle.name(), part.date)? else {
                return Ok(false);
            };
            let storage = partition::resolve_storage_dir(&part_root);
            for def in handle.schema() {
                let file = storage.join(crate::types::column_file_name(&def.name));
                let want = if def.is_var_blob_storage() {
                    // Offsets carry rows+1 entries (design §5.4).
                    end.saturating_add(1).saturating_mul(8)
                } else {
                    end.saturating_mul(def.require_fixed_width()? as u64)
                };
                if !std::fs::metadata(&file).is_ok_and(|m| m.len() >= want) {
                    return Ok(false);
                }
                if def.is_var_blob_storage() {
                    let blob =
                        PathBuf::from(crate::types::var_blob_file_name(&file.to_string_lossy()));
                    if !blob.exists() {
                        return Ok(false);
                    }
                }
            }
            if part.row_count == 0 || (handle.row_count_for_date(part.date)? as u64) < end {
                return Ok(false);
            }
        }
        Ok(!partitions.is_empty())
    }

    pub(super) fn delete_staging_files_for(&self, handle: &TableHandle, txid: u64, date: Date) {
        if let Ok(Some(root)) = self.tx_partition_root(handle.name(), date) {
            partition::delete_tx_staging_in_partition(&root, txid);
        }
    }

    /// Remove a registered tx's staging: truncate in-place tails to
    /// their recorded starts, delete segment/staging files, drop
    /// registry state. Caller holds NO registry lock. The tail is
    /// truncated and staging deleted BEFORE the registry entry is
    /// removed (and the blocked watermark rebuilt), so no
    /// concurrent observer can see the tx gone while its bytes are
    /// still physically present. The table-gone branch deletes
    /// staging under the (missing) table's partition roots the
    /// same way.
    pub(super) fn tx_discard_registered(&self, txid: u64) -> Result<()> {
        #[allow(clippy::type_complexity)]
        let snapshot: Option<(String, Vec<(Date, TxPlacement, u64)>)> = {
            let reg = self.tx_registry_lock();
            reg.txs.get(&txid).map(|tx| {
                (
                    tx.table.clone(),
                    tx.partitions
                        .iter()
                        .map(|(d, st)| (*d, st.placement, st.start_row))
                        .collect(),
                )
            })
        };
        let Some((table, partitions)) = snapshot else {
            return Ok(());
        };
        // N2: truncating in-place tails / deleting staging is a direct
        // partition write; exclude concurrent MOVE for those dates and
        // acquire the guards before the commit guard (total lock order).
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|(d, _, _)| *d))?;
        // #414 review residual (tx.rs discard): a failing live cut
        // (or a dropped-table root resolution) must NOT skip the
        // remaining partitions' cleanup or the registry removal
        // below — the error is collected and returned only AFTER
        // every partition was attempted and the registry entry was
        // dropped + the blocked watermark rebuilt. In serialized
        // operation `start_row` is the pre-tx watermark so the cut
        // cannot be refused; if it ever were, the tx is still fully
        // discarded and the caller sees the loud error.
        let mut first_err: Option<Error> = None;
        let mut note_err = |e: Error| {
            if first_err.is_none() {
                first_err = Some(e);
            }
        };
        if let Ok(handle) = self.lookup_table(&table) {
            let _commit = handle.commit_guard();
            for (date, placement, start_row) in &partitions {
                if *placement == TxPlacement::InPlace && !handle.is_in_memory() {
                    // Truncate first, then release the auto-seal hold
                    // taken at chunk land, even if the truncate fails.
                    let discarded = handle.truncate_partition_date(*date, *start_row);
                    handle.set_auto_seal_hold(*date, false);
                    if let Err(e) = discarded {
                        note_err(e);
                    }
                }
                self.delete_staging_files_for(&handle, txid, *date);
            }
        } else if let Some(root) = self.root() {
            for (date, _, _) in &partitions {
                // M10: tier-aware root cleanup for a dropped table.
                let date_root = match self.tier_registry() {
                    Some(tiers) => tiers.date_root(*date),
                    None => crate::tiering::date_root_on_disk(root, *date),
                };
                match date_root {
                    Ok(date_root) => {
                        let part_root = date_root.join(&table);
                        partition::delete_tx_staging_in_partition(&part_root, txid);
                    }
                    Err(e) => note_err(e),
                }
            }
        }
        self.tx_registry_lock().txs.remove(&txid);
        self.tx_rebuild_blocked();
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Best-effort removal of same-txid staging files anywhere under
    /// the root (abort of an unknown tx, §5.2).
    pub(super) fn tx_delete_staging_anywhere(&self, txid: u64) {
        let Some(root) = self.root() else { return };
        // M10: sweep every tier root (hot + warm/cold), not just hot.
        let mut roots = vec![root.to_path_buf()];
        let _layouts = if let Some(tiers) = self.tier_registry() {
            roots = tiers.all_roots();
            let dates: Vec<Date> = tiers.live_date_dirs().into_keys().collect();
            // Best-effort staging GC: do not block a MOVE (and never
            // deadlock under an outer TierWriteGuard); a date whose
            // MOVE is in flight is skipped and its orphan staging is
            // collected by startup recovery.
            Some(
                dates
                    .into_iter()
                    .filter_map(|d| tiers.try_begin_layout(d))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        for root in roots {
            let Ok(dates) = std::fs::read_dir(&root) else {
                continue;
            };
            for date_dir in dates.flatten() {
                if !date_dir.path().is_dir() {
                    continue;
                }
                // Skip tiering state dirs (`.tier-staging`, etc.).
                if date_dir.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let Ok(tables) = std::fs::read_dir(date_dir.path()) else {
                    continue;
                };
                for table in tables.flatten() {
                    if table.path().is_dir() {
                        partition::delete_tx_staging_in_partition(&table.path(), txid);
                    }
                }
            }
        }
    }

    pub(crate) fn apply_tx_abort(&self, txid: u64) -> Result<()> {
        if self.tx_outcome_peek(txid).is_some() {
            return Ok(());
        }
        let known = self.tx_registry_lock().txs.contains_key(&txid);
        if known {
            self.tx_discard_registered(txid)?;
        } else {
            self.tx_delete_staging_anywhere(txid);
        }
        self.tx_record_outcome(txid, TxOutcome::Aborted);
        self.tx_rebuild_blocked();
        self.tx_drain_pending()?;
        Ok(())
    }

    /// Standalone (journal-mode) abort.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_abort_local(&self, txid: u64) -> Result<()> {
        self.apply_tx_abort(txid)
    }
}
