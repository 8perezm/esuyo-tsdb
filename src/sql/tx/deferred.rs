use super::*;

impl crate::Engine {
    // -----------------------------------------------------------------------
    // Deferred seals/closes (in-place tail vs seal permutation)
    // -----------------------------------------------------------------------

    /// Whether a disk seal/close of `(table, date)` must defer: an
    /// open tx holds an `InPlace` tail on that partition, and a seal
    /// permuting physical rows would scramble the invisible tail
    /// (abort-truncate would then cut the wrong rows). Mem tables
    /// never defer (staging is separate from live vectors).
    pub(crate) fn tx_must_defer_seal(&self, handle: &TableHandle, date: Date) -> bool {
        !handle.is_in_memory() && self.tx_registry_lock().inplace_open_on(handle.name(), date)
    }

    pub(crate) fn tx_defer_seal(
        &self,
        table: &str,
        date: Date,
        target_rows: Option<u64>,
        expected_epoch: Option<u64>,
        record_seq: u64,
    ) {
        self.tx_registry_lock().pending_seals.push(PendingSeal {
            table: table.to_string(),
            date,
            target_rows,
            expected_epoch,
            record_seq,
        });
        // Hold the seal watermark below this record until the
        // drained publish lands (or settles as a no-op).
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    pub(crate) fn tx_defer_close(&self, table: &str, date: Date, record_seq: u64) {
        self.tx_registry_lock()
            .pending_closes
            .push((table.to_string(), date, record_seq));
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    pub(crate) fn tx_defer_vacuum(&self, table: &str, date: Date, record_seq: u64) {
        self.tx_registry_lock()
            .pending_vacuums
            .push((table.to_string(), date, record_seq));
        if let Some(state) = self.replication() {
            state.note_seal_pending(record_seq);
        }
    }

    /// Execute deferred seals/closes whose partition no longer has
    /// an open in-place tx. Seals run first (a close may itself
    /// seal), then closes, repeating until no progress. Errors
    /// propagate (fail-stop: a seal IO error mid-drain is damage,
    /// and the records are durable in the log for redo). Deferred
    /// seals drain through the background-seal path carrying the
    /// record's fence — never an inline seal over whatever rows
    /// are live now, which would sort a later tail into the body
    /// on this node only.
    pub(crate) fn tx_drain_pending(&self) -> Result<()> {
        // Lock order: layout guard (needed by close/schedule below)
        // must never be acquired while this thread already holds a
        // TierWriteGuard — a concurrent MOVE finalization would wait
        // on our active count while we wait on its move fence. Callers
        // holding write guards re-invoke drain after releasing them.
        if self.tier_write_guard_held_any() {
            return Ok(());
        }
        // Release the seal-watermark clamp for entries that settle
        // here (close ran, or a deterministic no-op). Seal/vacuum
        // entries stay clamped until their bg publish lands: the
        // drain TRANSFERS the defer registration to the schedule
        // registration (#492 counted clamp — the defer counted one
        // job, the schedule counts it again, so the drain releases
        // the defer's share once the schedule call succeeded; the
        // worker then releases the schedule's share on settle).
        let unpend = |seq: u64| {
            if let Some(state) = self.replication() {
                state.note_seal_published(seq);
            }
        };
        loop {
            // (kind, table, date, target_rows, expected_epoch, seq,
            //  vacuum_seq); seal entries carry the record fence.
            let next = {
                let mut reg = self.tx_registry_lock();
                let seal = reg.pending_seals.iter().position(|s| {
                    !reg.txs.values().any(|tx| {
                        tx.table == s.table
                            && tx
                                .partitions
                                .get(&s.date)
                                .is_some_and(|p| p.placement == TxPlacement::InPlace)
                    })
                });
                // kind: 2 = seal, 1 = close, 0 = vacuum.
                match seal {
                    Some(i) => {
                        let s = reg.pending_seals.remove(i);
                        Some((
                            2u8,
                            s.table,
                            s.date,
                            s.target_rows,
                            s.expected_epoch,
                            s.record_seq,
                            0,
                        ))
                    }
                    None => {
                        let close =
                            reg.pending_closes
                                .iter()
                                .position(|(t, d, _)| {
                                    !reg.txs.values().any(|tx| {
                                        tx.table == *t
                                            && tx.partitions.get(d).is_some_and(|p| {
                                                p.placement == TxPlacement::InPlace
                                            })
                                    })
                                })
                                .map(|i| {
                                    let (t, d, s) = reg.pending_closes.remove(i);
                                    (1u8, t, d, None, None, s, 0)
                                });
                        match close {
                            Some(c) => Some(c),
                            None => reg
                                .pending_vacuums
                                .iter()
                                .position(|(t, d, _)| {
                                    !reg.txs.values().any(|tx| {
                                        tx.table == *t
                                            && tx.partitions.get(d).is_some_and(|p| {
                                                p.placement == TxPlacement::InPlace
                                            })
                                    })
                                })
                                .map(|i| {
                                    let (t, d, s) = reg.pending_vacuums.remove(i);
                                    (0u8, t, d, None, None, 0, s)
                                }),
                        }
                    }
                }
            };
            let Some((kind, table, date, target_rows, expected_epoch, record_seq, vac_seq)) = next
            else {
                return Ok(());
            };
            let Ok(handle) = self.lookup_table(&table) else {
                unpend(if kind == 0 { vac_seq } else { record_seq });
                continue; // table dropped meanwhile: seal/close is moot
            };
            if kind == 0 {
                // Transfer (#492): on a successful schedule call the
                // defer's share is released — an enqueued job counted
                // its own share at schedule time (its worker releases
                // it on settle), a mem/no-clone/duplicate schedule
                // scheduled nothing and the defer share WAS the
                // registration. On schedule error the clamp stays
                // (leak-safe, as the seal arm's `?` below).
                if crate::bg_vacuum::schedule_handle_at(Arc::clone(&handle), date, false, vac_seq)
                    .is_ok()
                {
                    unpend(vac_seq);
                }
                continue;
            }
            if kind == 2 {
                match handle.validate_sealable(date) {
                    Ok(()) => {
                        crate::bg_seal::schedule_handle_at(
                            std::sync::Arc::clone(&handle),
                            date,
                            false,
                            record_seq,
                            target_rows,
                            expected_epoch,
                        )?;
                        // Transfer (#492): release the defer's
                        // share now that the schedule call succeeded.
                        // Mem seals ran synchronously inside it (no
                        // worker registration exists); a disk job
                        // counted its own share at schedule time and
                        // its worker releases that on settle; a
                        // duplicate/no-column schedule scheduled
                        // nothing, so the defer share was the only
                        // registration. Schedule errors propagate
                        // above with the clamp still held.
                        unpend(record_seq);
                    }
                    Err(e) => {
                        crate::log_line!(
                            "[repl] skipping deferred SealPartition for {table:?} at {date}: {e}"
                        );
                        unpend(record_seq);
                    }
                }
            } else {
                let invalid_seal = !handle.is_in_memory()
                    && handle
                        .seal_column_for_date(date)
                        .is_some_and(|col| handle.validate_seal_column(&col).is_err());
                if invalid_seal {
                    crate::log_line!(
                        "[repl] skipping deferred ClosePartition for {table:?} at {date}: \
                         invalid cluster column"
                    );
                    unpend(record_seq);
                } else {
                    // Layout guard: close writes `.closed`/seal state
                    // into the partition directory; exclude MOVE.
                    let _layout = self.tier_registry().map(|t| t.begin_layout(date));
                    handle.close_partition_date(date)?;
                    unpend(record_seq);
                }
            }
        }
    }
}
