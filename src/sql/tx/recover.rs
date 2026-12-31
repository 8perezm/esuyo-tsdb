use super::*;

impl crate::Engine {
    // -----------------------------------------------------------------------
    // Recovery: open txs after restart or promotion (§2.4 step 4)
    // -----------------------------------------------------------------------

    /// Log `TX_ABORT` for every open transaction, so this node and its
    /// followers discard them. Only for a node that takes writes and
    /// whose clients for those transactions are gone (restart,
    /// promotion). The caller holds the replication write lock.
    pub(crate) fn abort_open_txs(&self) -> Result<()> {
        let mut open: Vec<u64> = self.tx_registry_lock().txs.keys().copied().collect();
        open.sort_unstable();
        for txid in open {
            self.log_and_apply_locked(crate::repl::record::RecordKind::TxAbort { txid })?;
        }
        // Chunked DELETEs left open by a dead client/leader discard the
        // same way: a logged DeleteAbort so followers drop staging too.
        for txid in self.open_delete_ids_snapshot() {
            self.log_and_apply_locked(crate::repl::record::RecordKind::DeleteAbort { txid })?;
        }
        if let Some(root) = self.root() {
            partition::cleanup_tx_staging(root, &self.open_tx_ids())?;
        }
        Ok(())
    }

    fn open_tx_ids(&self) -> HashSet<u64> {
        self.tx_registry_lock().txs.keys().copied().collect()
    }

    /// Resolve the base-record CRC to restore for a snapshot-base
    /// adoption at `(base_seq, base_term)` (#669), cross-checking
    /// the installed `snapshot.manifest` against the `wal/BASE`
    /// header the adoption trusts:
    ///
    /// - Manifest agrees on `(seq, term)`: its `base_record_crc`
    ///   (maybe `None` when the snapshot creator no longer held
    ///   the base record) is the identity to restore — the exact
    ///   shape an interrupted install leaves, since the install
    ///   resets the WAL from the manifest itself.
    /// - Manifest disagrees, but the persisted snapshot-base
    ///   identity is exactly that manifest's `(seq, term)`: the
    ///   manifest is the stale record of an earlier completed
    ///   install and the base has legitimately advanced past it
    ///   since (compaction). Adoption proceeds with no CRC from
    ///   the manifest — refusing here would brick a healthy node.
    /// - Manifest disagrees and no persisted identity explains
    ///   it: refuse loudly instead of adopting an uncertified
    ///   base and skipping the records between the manifest seq
    ///   and the claimed base.
    /// - No manifest at all (backup-restored trees carry their
    ///   base identity only in `.repl_state`/BASE): no CRC
    ///   source, adoption proceeds exactly as before. The
    ///   pre-reset window (manifest present, BASE still genesis)
    ///   never reaches this helper — it adopts nothing and the
    ///   node simply asks the leader for the snapshot again.
    fn adopted_snapshot_base_crc(
        &self,
        state: &crate::repl::state::ReplState,
        base_seq: u64,
        base_term: u64,
    ) -> Result<Option<u32>> {
        let Some(root) = self.root() else {
            return Ok(None);
        };
        let root = root.to_path_buf();
        match crate::repl::snapshot::read_manifest_file(&root) {
            Ok(manifest) => {
                if manifest.seq == base_seq && manifest.term == base_term {
                    Ok(manifest.base_record_crc)
                } else if matches!(
                    state.snapshot_base(),
                    Some((seq, term, _)) if seq == manifest.seq && term == manifest.term
                ) {
                    Ok(None)
                } else {
                    Err(Error::CorruptLog(format!(
                        "snapshot base adoption refused: snapshot.manifest \
                         (seq={}, term={}) disagrees with the wal/BASE header \
                         (base_seq={base_seq}, base_term={base_term}); the \
                         persisted snapshot-base identity does not explain \
                         the difference",
                        manifest.seq, manifest.term
                    )))
                }
            }
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Persist the adopted snapshot-base identity (#669): set it
    /// unless this exact base is already identified — an existing
    /// CRC for the base is never overwritten, and a missing CRC
    /// is only filled in when the manifest supplied one.
    fn restore_snapshot_base_identity(
        &self,
        state: &crate::repl::state::ReplState,
        base_seq: u64,
        base_term: u64,
        crc: Option<u32>,
    ) -> Result<()> {
        let needs = match state.snapshot_base() {
            Some((seq, _, current_crc)) if seq == base_seq => {
                current_crc.is_none() && crc.is_some()
            }
            _ => true,
        };
        if needs {
            state.set_snapshot_base(base_seq, base_term, crc)?;
        }
        Ok(())
    }

    /// Startup scan, before replay (design §2.4 step 4): decode
    /// (but do not apply) TX records above the persisted blocked
    /// `applied_seq`, truncate still-open txs' in-place tails and
    /// delete their staging so visible seeding cannot leak them,
    /// then pin the blocked watermark at `applied_seq + 1` until
    /// the state machine's re-apply rebuilds the registry.
    /// Resolved-by-commit/abort txs are left entirely to SM
    /// re-apply (chunk redo re-lands bytes positionally).
    pub(crate) fn recover_open_txs_from_wal(&self) -> Result<()> {
        let Some(state) = self.replication() else {
            return Ok(());
        };
        let Some(wal) = state.wal() else {
            return Ok(());
        };
        let from = state.applied_seq().saturating_add(1);
        let last = wal.last_seq();
        // #666: a kill -9 during a snapshot install's post-swap WAL
        // reset (`wal.reset_to`'s BASE commit point landed, the
        // `.repl_state` persist of the snapshot seq did not) leaves
        // exactly this shape: the WAL rests EMPTY at the snapshot
        // base (`first_seq == base_seq + 1 == last_seq + 1`) while
        // the persisted `applied_seq` is still the pre-install
        // value. The retained-range scan below must not run here:
        // `scan_from` (the WAL head) sits past `last_seq`, and the
        // old visited check `last - scan_from + 1` underflowed —
        // a panic in debug builds, a wrapping mismatch turned
        // `LogGap` in release — so the node could not restart at
        // all. The base is authoritative coverage here (the same
        // adoption `replay_wal` makes for a compacted/snapshot
        // head, and the install synced the whole installed tree
        // before `reset_to`): adopt it in memory AND on disk so
        // `.repl_state` and `wal/BASE` agree again, and restore
        // the snapshot-base identity the manual overlap probe
        // verifies against. #669: the record CRC is restored
        // from `snapshot.manifest` (cross-checked against the
        // BASE header) instead of being dropped to `None`, and a
        // manifest/BASE disagreement the persisted identity
        // cannot explain refuses the adoption before anything is
        // persisted. A WAL that is NOT empty at its base keeps
        // the scan — and its visited-count gap check — untouched
        // below, so real holes still fail loudly.
        let (base_seq, base_term, _base_leader) = wal.wal_base();
        let empty_at_base = wal.first_seq() == base_seq.saturating_add(1) && last == base_seq;
        if empty_at_base && state.applied_seq() < base_seq {
            // Resolve (and cross-check) the manifest identity
            // BEFORE persisting the adoption, so a refusal leaves
            // `.repl_state` untouched. An already fully identified
            // base (exact seq/term plus CRC) needs no manifest.
            let already_identified = matches!(
                state.snapshot_base(),
                Some((seq, term, Some(_))) if seq == base_seq && term == base_term
            );
            let base_crc = if already_identified {
                None
            } else {
                Some(self.adopted_snapshot_base_crc(&state, base_seq, base_term)?)
            };
            crate::log_line!(
                "[repl] startup tx scan: WAL empty at base seq {base_seq} above persisted \
                 applied_seq {}; adopting the WAL base \
                 (interrupted snapshot install, #666)",
                state.applied_seq()
            );
            state.set_applied(base_seq)?;
            state.persist_state()?;
            if let Some(crc) = base_crc {
                self.restore_snapshot_base_identity(&state, base_seq, base_term, crc)?;
            }
            return Ok(());
        }
        if from > last {
            // Already at the base (the completed-install half of
            // the same window: `applied_seq` persisted, the
            // snapshot-base identity persist did not land): restore
            // the probe identity (BASE header `(seq, term)` plus
            // the manifest CRC, #669); nothing to scan.
            if empty_at_base && base_seq > 0 && state.applied_seq() == base_seq {
                let already_identified = matches!(
                    state.snapshot_base(),
                    Some((seq, term, Some(_))) if seq == base_seq && term == base_term
                );
                if !already_identified {
                    let crc = self.adopted_snapshot_base_crc(&state, base_seq, base_term)?;
                    self.restore_snapshot_base_identity(&state, base_seq, base_term, crc)?;
                }
            }
            return Ok(());
        }
        // #213: the retained WAL may start above `from` when an
        // older binary (or a Raft purge / snapshot base) compacted
        // past the lazily-persisted `applied_seq`. `replay_wal`
        // already adopts the retained head in exactly this shape
        // (`first > applied + 1` -> `applied = first - 1`, because
        // replay is positional/idempotent against the column
        // files); refusing to open here stranded such a data dir
        // forever even though every record below `first` had
        // already landed on disk. Adopt the same head: scan from
        // the first retained seq. Records still needed for
        // open-tx cleanup cannot be below `first` under correct
        // retention — the blocked-before clamp (earliest open tx
        // seq) keeps the segment carrying every open tx's begin —
        // and a torn mid-range hole still fails below on the
        // visited-count check.
        let scan_from = from.max(wal.first_seq());
        if scan_from > from {
            crate::log_line!(
                "[repl] startup tx scan: WAL head truncated above persisted applied_seq {} \
                 (first={}, last={last}); adopting retained head at seq {scan_from}",
                from.saturating_sub(1),
                wal.first_seq()
            );
        }
        // #666 boundary: `scan_from == last + 1` is the empty-at-
        // base shape handled above; anything further past the end
        // breaks the WAL invariant (`first_seq - 1 == base_seq`,
        // empty means `first_seq == last_seq + 1`) and is a real
        // gap, reported loudly instead of being adopted.
        if scan_from > last.saturating_add(1) {
            return Err(Error::LogGap(format!(
                "raft startup tx scan head seq {scan_from} is past WAL end {last} + 1 \
                 (first={}, base={base_seq}); refusing to adopt a broken WAL head",
                wal.first_seq()
            )));
        }
        // txid → scan state (table, touched dates, in-place first-touch starts)
        let mut open: HashMap<u64, WalScanOpenTx> = HashMap::new();
        let mut saw_tx = false;
        let replay_floor = state.replay_floor();
        let mut visited: u64 = 0;
        // Batched scan: `for_each_in_range` reads each WAL segment once
        // instead of reopening it per record (`read_at`). The tail
        // above the persisted applied watermark can be thousands of
        // records after a hard stop, and the per-record open+seek+
        // read dominated restart-to-listening on a loaded host (the
        // same cost `scan_membership` was batched for). The visitor
        // only folds scan state, so holding the WAL lock for the
        // visit is safe; all file surgery below runs after the scan.
        wal.for_each_in_range(scan_from, last, |record| {
            visited += 1;
            let mut kinds: Vec<&crate::repl::record::RecordKind> = Vec::new();
            match &record.kind {
                crate::repl::record::RecordKind::Batch { entries } => {
                    kinds.extend(entries.iter());
                }
                other => kinds.push(other),
            }
            for kind in kinds {
                // A table dropped or renamed away before the on-disk
                // floor took its transactions' rows with it; the name
                // may now be another table's.
                if record.seq <= replay_floor {
                    if let Some(name) = crate::repl::apply::removed_table_name(kind) {
                        open.retain(|_, tx| tx.table != name);
                    }
                }
                match kind {
                    crate::repl::record::RecordKind::TxBegin { txid, table, .. } => {
                        saw_tx = true;
                        open.entry(*txid).or_insert_with(|| WalScanOpenTx {
                            table: table.clone(),
                            dates: Vec::new(),
                            inplace: Vec::new(),
                        });
                    }
                    crate::repl::record::RecordKind::TxChunk {
                        txid, partitions, ..
                    } => {
                        saw_tx = true;
                        if let Some(entry) = open.get_mut(txid) {
                            for part in partitions {
                                if !entry.dates.contains(&part.date) {
                                    entry.dates.push(part.date);
                                }
                                if part.placement == TxPlacement::InPlace
                                    && !entry.inplace.iter().any(|(d, _)| *d == part.date)
                                {
                                    entry.inplace.push((part.date, part.start_row));
                                }
                            }
                        }
                    }
                    crate::repl::record::RecordKind::TxCommit { txid, .. }
                    | crate::repl::record::RecordKind::TxAbort { txid } => {
                        saw_tx = true;
                        open.remove(txid);
                    }
                    // Chunked DELETEs need no file surgery (staging is
                    // in-memory and invisible), but they pin the same
                    // watermark: saw_tx stops durable-applied from
                    // advancing until replay rebuilds their staging.
                    crate::repl::record::RecordKind::DeleteBegin { txid, table, .. } => {
                        saw_tx = true;
                        open.entry(*txid).or_insert_with(|| WalScanOpenTx {
                            table: table.clone(),
                            dates: Vec::new(),
                            inplace: Vec::new(),
                        });
                    }
                    crate::repl::record::RecordKind::DeleteChunk { .. } => {
                        saw_tx = true;
                    }
                    crate::repl::record::RecordKind::DeleteCommitMarker { txid, .. }
                    | crate::repl::record::RecordKind::DeleteAbort { txid } => {
                        saw_tx = true;
                        open.remove(txid);
                    }
                    _ => {}
                }
            }
        })?;
        // #666: checked arithmetic, never bare subtraction — an
        // empty scan range expects zero visited records in every
        // build mode (debug must not panic, release must not wrap
        // into a huge count). A real hole in a non-empty range
        // still fails this check loudly.
        let expected = if scan_from > last {
            0
        } else {
            last - scan_from + 1
        };
        if visited != expected {
            return Err(Error::LogGap(format!(
                "raft startup tx scan missing seq {} (first={}, last={last})",
                scan_from + visited,
                wal.first_seq()
            )));
        }
        for (txid, scan) in &open {
            if let Ok(handle) = self.lookup_table(&scan.table) {
                let _commit = handle.commit_guard();
                for (date, start) in &scan.inplace {
                    if !handle.is_in_memory() {
                        // Startup tx scan (#414 boot-shaped): runs
                        // at engine open before this incarnation
                        // serves readers; the visible map may have
                        // seeded from physical lengths including
                        // the open tx's tail, so cutting to the
                        // tx start goes through the boot variant.
                        handle.truncate_partition_date_at_boot(*date, *start)?;
                    }
                }
                for date in &scan.dates {
                    self.delete_staging_files_for(&handle, *txid, *date);
                }
            } else {
                self.tx_delete_staging_anywhere(*txid);
            }
        }
        if saw_tx {
            // Pin: nothing may advance applied_seq until SM
            // re-apply rebuilds the registry and recomputes the
            // watermark from live open txs.
            state.set_blocked_before(state.applied_seq().saturating_add(1));
        }
        if let Some(root) = self.root() {
            partition::cleanup_tx_staging(root, &HashSet::new())?;
        }
        Ok(())
    }
}
