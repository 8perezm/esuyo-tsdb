use super::*;

impl TierRegistry {
    fn persist_locations(&self, locations: &BTreeMap<Date, String>) -> Result<()> {
        let mut body = String::from("# esuyo partition tiers (<date><TAB><tier>)\n");
        for (date, tier) in locations {
            body.push_str(&format!("{date}\t{tier}\n"));
        }
        atomic_write_file(&self.hot_root.join(LOCATIONS_FILE), body.as_bytes())?;
        DISK_TIER_GEN.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// Atomically switch the durable + in-memory placement of `date`.
    pub(super) fn switch_location(&self, date: Date, tier: &str) -> Result<()> {
        {
            let mut locations = self
                .locations
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let previous = locations.insert(date, tier.to_string());
            // Durable first; on failure restore the PREVIOUS placement
            // (M7: never drop a prior warm/cold placement and fall back
            // to hot while disk may still record the old tier).
            let persisted = tier_fault_checkpoint(TIER_FAULT_PERSIST_LOCATIONS)
                .and_then(|_| self.persist_locations(&locations));
            if let Err(e) = persisted {
                match previous {
                    Some(prev) => {
                        locations.insert(date, prev);
                    }
                    None => {
                        locations.remove(&date);
                    }
                }
                return Err(e);
            }
        }
        let mut epochs = self
            .epochs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *epochs.entry(date).or_insert(0) += 1;
        Ok(())
    }

    /// Forget all placements (snapshot install collapsed every
    /// partition onto the hot root): the in-memory map clears and the
    /// durable record is rewritten empty.
    pub fn collapse_to_hot(&self) {
        let had_locations = {
            let mut locations = self
                .locations
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let had = !locations.is_empty();
            locations.clear();
            had
        };
        {
            let mut epochs = self
                .epochs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for v in epochs.values_mut() {
                *v += 1;
            }
        }
        // Persist the empty record only when placements (or an
        // existing record file) are being forgotten. A plain
        // non-tiered node installing a snapshot must not gain a
        // `.tier-locations` file its leader lacks — node file sets
        // stay byte-identical when tiering is unused.
        let file = self.hot_root.join(LOCATIONS_FILE);
        if had_locations || file.exists() {
            let empty = BTreeMap::new();
            let _ = self.persist_locations(&empty);
        }
    }

    fn write_journal(
        &self,
        journal: &Path,
        date: Date,
        from: &str,
        to: &str,
        staging_name: &str,
        phase: &str,
    ) -> Result<()> {
        let body = format!("v1\n{date}\n{from}\n{to}\n{staging_name}\n{phase}\n");
        atomic_write_file(journal, body.as_bytes())
    }

    fn remove_journal_file(&self, journal: &Path) -> Result<()> {
        remove_file_if_exists(journal)?;
        crate::partition::sync_dir_best_effort(&self.hot_root);
        Ok(())
    }

    /// Process one move journal (unique per move; body carries the
    /// authoritative date/from/to/staging/phase). `at_open` means no
    /// reader pins exist yet; otherwise a committed source still
    /// pinned by readers returns a clear retryable error and keeps the
    /// journal for the next settle/cleanup pass.
    fn process_journal(
        &self,
        path: &Path,
        fields: &JournalFields,
        at_open: bool,
        pin_wait: Duration,
    ) -> Result<()> {
        let date = fields.date;
        let Some(src_root) = self.tier_root(&fields.from) else {
            return Err(tier_error(format!(
                "tier move journal for {date} references unknown source tier {:?}; \
                 configure that tier and retry",
                fields.from
            )));
        };
        let Some(dst_root) = self.tier_root(&fields.to) else {
            return Err(tier_error(format!(
                "tier move journal for {date} references unknown target tier {:?}; \
                 configure that tier and retry",
                fields.to
            )));
        };
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        let staging_root = dst_root.join(STAGING_DIR);
        let staging_dir = staging_root.join(&fields.staging);
        // #514 round 3: never roll a move forward/back across a
        // locked nested root inside a tier root (locked source or
        // target date dir, or a locked staging dir). Preserve the
        // journal and refuse loudly instead of renaming/removing
        // another server's tree.
        if crate::partition::has_locked_intermediate_below(&src_dir, &src_root)
            || crate::partition::has_locked_intermediate_below(&dst_dir, &dst_root)
            || crate::partition::dir_has_own_lock(&staging_dir)
        {
            return Err(tier_error(format!(
                "tier move journal for {date} touches a locked nested root \
                 (source {}, target {}, staging {}); journal preserved for \
                 its rightful owner",
                src_dir.display(),
                dst_dir.display(),
                staging_dir.display()
            )));
        }
        if fields.phase == "COMMIT" {
            // Roll forward: complete the target, switch (again,
            // idempotent), delete the source once unpinned.
            if !dst_dir.is_dir() {
                if staging_dir.is_dir() {
                    if !dst_root.is_dir() {
                        return Err(tier_unavailable(format!(
                            "tier {:?} root {} is missing or unavailable (recovering committed \
                             move of {date})",
                            fields.to,
                            dst_root.display()
                        )));
                    }
                    fs::rename(&staging_dir, &dst_dir)?;
                    crate::partition::sync_dir(&dst_root)?;
                } else {
                    return Err(tier_error(format!(
                        "committed tier move of {date} to {:?} lost its target copy \
                         (neither {} nor staging {} exists); manual repair required \
                         (source copy still at {} if present)",
                        fields.to,
                        dst_dir.display(),
                        staging_dir.display(),
                        src_dir.display()
                    )));
                }
            }
            self.switch_location(date, &fields.to)?;
            if src_root != dst_root && src_dir.exists() {
                if !at_open && self.pin_count(date, &fields.from) > 0 {
                    let drained =
                        !pin_wait.is_zero() && self.wait_pins_zero(date, &fields.from, pin_wait);
                    if !drained && self.pin_count(date, &fields.from) > 0 {
                        return Err(tier_error(format!(
                            "committed tier move of {date} from {:?} still has readers pinning \
                             the old copy at {}; retry after they finish",
                            fields.from,
                            src_dir.display()
                        )));
                    }
                }
                remove_dir_all_if_exists(&src_dir)?;
                crate::partition::sync_dir(&src_root)?;
            }
            let _ = fs::remove_dir(&staging_root);
            self.remove_journal_file(path)?;
        } else {
            // No COMMIT: roll back. The source was never switched
            // away, so it stays live; drop staging and any target
            // copy this move created.
            if staging_dir.exists() {
                remove_dir_all_if_exists(&staging_dir)?;
                crate::partition::sync_dir_best_effort(&staging_root);
            }
            let _ = fs::remove_dir(&staging_root);
            if self.tier_of(date) == fields.from && dst_dir.exists() && src_root != dst_root {
                remove_dir_all_if_exists(&dst_dir)?;
                crate::partition::sync_dir(&dst_root)?;
            }
            self.remove_journal_file(path)?;
        }
        Ok(())
    }

    /// Settle any existing move journal for `date` before starting a
    /// new move (M6: per-date serialization; never overwrite a prior
    /// move's journal / lose a pending-delete source).
    fn settle_journals_for_date(&self, date: Date, pin_wait: Duration) -> Result<()> {
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return Ok(());
        };
        let mut paths: Vec<PathBuf> = rd
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (name.starts_with(".tier-move-") && name.ends_with(".journal")).then(|| e.path())
            })
            .collect();
        paths.sort();
        for path in paths {
            if !path.exists() {
                continue;
            }
            let fields = parse_journal_file(&path)?;
            if fields.date == date {
                self.process_journal(&path, &fields, false, pin_wait)?;
            }
        }
        Ok(())
    }

    /// Recover interrupted moves at open (writer mode only — at open
    /// no reader pins exist yet, so roll-forward may delete at once).
    ///
    /// #515: `hot_fresh` / `fresh_roots` (canonical keys) say which
    /// roots this open took its owner lock fresh. Journal
    /// roll-forward and the `.tmp-tier` sweep run only for a fresh
    /// hot root (and journal work only when every tier root is also
    /// fresh); the `.tier-staging` orphan sweep runs per fresh
    /// root. A same-process second open sharing a live writer's
    /// lock therefore cleans up nothing under that writer; the
    /// leftovers are settled by the next fresh open.
    pub fn recover_moves(self: &Arc<Self>, hot_fresh: bool, fresh_roots: &[PathBuf]) -> Result<()> {
        let root_fresh = |root: &Path| -> bool {
            if root == self.hot_root.as_path()
                || canonical_or_absolute(root) == canonical_or_absolute(&self.hot_root)
            {
                return hot_fresh;
            }
            let canon = canonical_or_absolute(root);
            fresh_roots.contains(&canon)
        };
        let all_fresh = hot_fresh
            && self
                .tiers()
                .iter()
                .filter(|(n, _)| n != HOT_TIER)
                .all(|(_, r)| root_fresh(r));
        let mut entries: Vec<(PathBuf, JournalFields)> = Vec::new();
        if all_fresh {
            if let Ok(rd) = fs::read_dir(&self.hot_root) {
                for entry in rd.flatten() {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if name.starts_with(".tier-move-") && name.ends_with(".journal") {
                        let path = entry.path();
                        let fields = parse_journal_file(&path)?;
                        entries.push((path, fields));
                    }
                }
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (path, fields) in entries {
            if !path.exists() {
                continue;
            }
            self.process_journal(&path, &fields, true, Duration::ZERO)?;
        }
        // Atomic journal/placement writes leave `<name>.tmp-tier` siblings
        // when a hard kill lands between the temp write and rename. They
        // are never live state; sweep them so the tier root stays clean
        // and the harness's stray-state invariant holds after every crash
        // point. #515: only under a fresh hot-root guard.
        let mut removed_tmp = false;
        if hot_fresh {
            if let Ok(rd) = fs::read_dir(&self.hot_root) {
                for entry in rd.flatten() {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    // #514 round 3: a locked `.tmp-tier` entry is a
                    // nested root, never a torn atomic-write temp.
                    if name.ends_with(".tmp-tier")
                        && !crate::partition::dir_has_own_lock(&entry.path())
                        && fs::remove_file(entry.path()).is_ok()
                    {
                        removed_tmp = true;
                    }
                }
            }
        }
        if removed_tmp {
            crate::partition::sync_dir_best_effort(&self.hot_root);
        }
        // Orphan staging sweep: with no live mover at open, every
        // remaining staging tree is garbage from a torn move. #515:
        // per root, only when this open took that root fresh.
        for (_, root) in self.tiers() {
            if !root_fresh(&root) {
                continue;
            }
            let staging_root = root.join(STAGING_DIR);
            // #514 round 3: if the staging dir itself carries a
            // `.lock`, it is a nested inner root — sweep nothing.
            if crate::partition::dir_has_own_lock(&staging_root) {
                continue;
            }
            if let Ok(rd) = fs::read_dir(&staging_root) {
                for entry in rd.flatten() {
                    let p = entry.path();
                    // #514 round 3: never remove a locked entry.
                    if crate::partition::dir_has_own_lock(&p) {
                        continue;
                    }
                    if p.is_dir() {
                        let _ = fs::remove_dir_all(&p);
                    } else {
                        let _ = fs::remove_file(&p);
                    }
                }
                let _ = fs::remove_dir(&staging_root);
                crate::partition::sync_dir_best_effort(&root);
            }
        }
        Ok(())
    }

    /// Move one date's whole tree to `target_tier` (see the module
    /// docs for the two-phase protocol). Node-local: never logged.
    pub fn move_date(
        self: &Arc<Self>,
        date: Date,
        target: &str,
        opts: MoveOptions<'_>,
    ) -> Result<MoveOutcome> {
        let target = target.to_ascii_lowercase();
        if !self.is_writable() {
            return Err(Error::ReadOnly(
                "tier moves are refused on a read-only database open".to_string(),
            ));
        }
        if is_schema_stamp_date(date) {
            return Err(tier_error(
                "1970.01.01 is the internal schema-stamp sentinel, not a partition; \
                 refusing to move it",
            ));
        }
        let target = self.require_tier(&target)?;
        // Serialize per date: the fence keeps writers out, waits for
        // in-flight appends/snapshots, and prevents two movers of the
        // same date from clobbering each other's journal (M6/H1).
        let mut fence = self.begin_move(date)?;
        let outcome = self
            .move_date_fenced(date, &target, opts, &mut fence)
            .map_err(|e| map_move_permission_error(e, &target, date));
        match outcome {
            Ok(outcome) => {
                fence.release();
                Ok(outcome)
            }
            Err(e) => {
                fence.release();
                if !is_injected_fault(&e) {
                    self.note_error(&e.to_string());
                }
                Err(e)
            }
        }
    }

    fn move_date_fenced(
        self: &Arc<Self>,
        date: Date,
        target: &str,
        opts: MoveOptions<'_>,
        fence: &mut MoveGuard<'_>,
    ) -> Result<MoveOutcome> {
        // Settle any previous move journal for this date first (M6):
        // roll a committed move forward (removing its pending source
        // if unpinned), or roll a torn BEGIN back.
        self.settle_journals_for_date(date, opts.pin_wait)?;
        let Some(dst_root) = self.tier_root(target) else {
            return Err(tier_error(format!("unknown tier {target:?}")));
        };
        let src_tier = self.tier_of(date);
        if src_tier == target {
            return Ok(MoveOutcome {
                already_there: true,
                bytes_copied: 0,
                source_pending_delete: false,
            });
        }
        let Some(src_root) = self.tier_root(&src_tier) else {
            return Err(tier_unavailable(format!(
                "tier {src_tier:?} root is not configured (partition {date})"
            )));
        };
        // H4: a missing/unmounted target root is a hard error — never
        // recreate it (or copy data under the underlying mountpoint).
        if !dst_root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {target:?} root {} is missing or unavailable; refusing to move {date}",
                dst_root.display()
            )));
        }
        if !src_root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {src_tier:?} root {} is missing or unavailable (partition {date})",
                src_root.display()
            )));
        }
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        if !src_dir.is_dir() {
            return Err(tier_error(format!(
                "partition {date} has no directory in tier {src_tier:?} ({})",
                src_dir.display()
            )));
        }
        if dst_dir.exists() {
            // A journalled pending-delete copy was settled above; any
            // leftover destination is not ours to overwrite.
            return Err(tier_error(format!(
                "destination {} already exists; refusing to overwrite (move failed/retryable)",
                dst_dir.display()
            )));
        }
        let total_bytes = dir_bytes(&src_dir);
        // Per-tier disk-full guard, BEFORE any journal or copy: the
        // target filesystem must hold the full copy (plus margin).
        let needed = total_bytes.saturating_add(1024 * 1024);
        let free = free_bytes(&dst_root)?;
        if free < needed {
            let e = storage_full(format!(
                "tier {target:?} at {} has {free} bytes free; moving partition {date} \
                 needs {needed} bytes ({} to copy + margin)",
                dst_root.display(),
                total_bytes
            ));
            self.note_error(&e.to_string());
            return Err(e);
        }
        self.move_date_inner(date, &src_tier, target, &src_root, &dst_root, opts, fence)
    }

    fn move_date_inner(
        self: &Arc<Self>,
        date: Date,
        src_tier: &str,
        target: &str,
        src_root: &Path,
        dst_root: &Path,
        opts: MoveOptions<'_>,
        fence: &mut MoveGuard<'_>,
    ) -> Result<MoveOutcome> {
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        // Flush buffers + drop cached writers so the prefix copy starts
        // from a consistent view; writers are NOT blocked while copying
        // (R1) and no fsync runs under the writer lock at move start
        // (that stalled a concurrent INSERT for the full 54-file sync).
        self.flush_writers_for_move(date)?;
        let seq = self.move_seq.fetch_add(1, Ordering::SeqCst);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let staging_name = format!("{date}-{}-{now_ms}-{seq}", std::process::id());
        let journal_path = self
            .hot_root
            .join(format!(".tier-move-{staging_name}.journal"));
        let staging_root = dst_root.join(STAGING_DIR);
        let staging_dir = staging_root.join(&staging_name);
        let mut published = false;
        let mut committed = false;
        let inner = (|| -> Result<(u64, bool)> {
            self.write_journal(
                &journal_path,
                date,
                src_tier,
                target,
                &staging_name,
                "BEGIN",
            )?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_BEGIN)?;
            // R1: copy the bulk while writers keep appending. Any writes
            // that land after the copy passed their file are caught up
            // below inside the short finalization fence.
            let mut copied =
                copy_tree_rate_limited(&src_dir, &staging_dir, opts.rate_bytes_per_sec)?;
            // Short finalization phase: queue new writers, wait for the
            // in-flight ones to drain, then stop writers only for catch-up
            // + rename + location switch.
            fence.begin_finalize()?;
            // Authorization re-check inside the fence (see
            // `MoveOptions::finalize_check`): writers are drained
            // and new writers queued, so the set of tables holding
            // this date cannot change under the check. A denial
            // aborts before catch-up/switch; cleanup below removes
            // staging + journal (pre-commit failure path).
            if let Some(check) = opts.finalize_check {
                check(date)?;
            }
            // R1: flush writers' userspace buffers + drop the cached
            // writer without fsyncing source files (destination tail
            // copies are fsynced below); the legacy sync hook then sees
            // no writer to fsync. Tables without a buffer-only hook
            // still sync through `run_flush_hooks`.
            self.flush_writers_for_move(date)?;
            let catch_up = sync_tree_incremental(&src_dir, &staging_dir, target, date)?;
            copied = copied.saturating_add(catch_up);
            tier_fault_checkpoint(TIER_FAULT_AFTER_COPY)?;
            // Publish the copy inside the target tier (same-filesystem
            // rename), then fsync the tier root's directory.
            fs::rename(&staging_dir, &dst_dir)?;
            published = true;
            crate::partition::sync_dir(&staging_root).ok();
            let _ = fs::remove_dir(&staging_root);
            crate::partition::sync_dir(dst_root)?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_DST_RENAME)?;
            // COMMIT point.
            self.write_journal(
                &journal_path,
                date,
                src_tier,
                target,
                &staging_name,
                "COMMIT",
            )?;
            committed = true;
            tier_fault_checkpoint(TIER_FAULT_AFTER_COMMIT)?;
            // Atomic location switch (durable record first, then memory).
            self.switch_location(date, target)?;
            // Writers may resume on the new location now; the source copy
            // is no longer live and its deletion/pin wait must not hold
            // the writer fence (R1 latency).
            fence.open_writer_fence();
            tier_fault_checkpoint(TIER_FAULT_AFTER_SWITCH)?;
            // Delete the source once readers pinning it have drained.
            let mut pending = false;
            if src_root != dst_root {
                if self.wait_pins_zero(date, src_tier, opts.pin_wait)
                    && self.pin_count(date, src_tier) == 0
                {
                    if src_dir.exists() {
                        remove_dir_all_if_exists(&src_dir)?;
                        crate::partition::sync_dir(src_root)?;
                    }
                    tier_fault_checkpoint(TIER_FAULT_AFTER_SRC_DELETE)?;
                    let _ = fs::remove_dir(src_root.join(STAGING_DIR));
                } else {
                    pending = true;
                }
            }
            if !pending {
                self.remove_journal_file(&journal_path)?;
            }
            Ok((copied, pending))
        })();
        let (copied, pending) = match inner {
            Ok(v) => v,
            Err(e) => {
                // M5: a real (non-crash-injected) failure before COMMIT
                // removes its partial staging, target copy and journal
                // synchronously so a retry starts clean. Injected faults
                // deliberately leave the crash state for recovery tests.
                if !committed && !is_injected_fault(&e) {
                    if staging_dir.exists() {
                        let _ = remove_dir_all_if_exists(&staging_dir);
                        let _ = fs::remove_dir(&staging_root);
                    }
                    if published {
                        let _ = remove_dir_all_if_exists(&dst_dir);
                        crate::partition::sync_dir_best_effort(dst_root);
                    }
                    let _ = remove_file_if_exists(&journal_path);
                    crate::partition::sync_dir_best_effort(&self.hot_root);
                }
                return Err(e);
            }
        };
        {
            let mut metrics = crate::lock(&self.metrics);
            metrics.moves_completed += 1;
            metrics.bytes_moved = metrics.bytes_moved.saturating_add(copied);
        }
        Ok(MoveOutcome {
            already_there: false,
            bytes_copied: copied,
            source_pending_delete: pending,
        })
    }

    /// Complete a deferred source deletion when the last reader pin
    /// on the superseded copy drains: delete the stale tree and its
    /// COMMIT journal. Best-effort (drop context): failures leave the
    /// journal for recovery / the next cleanup to settle.
    pub(super) fn try_complete_pending_delete(&self, date: Date, from_tier: &str) {
        if !self.is_writable() || self.tier_of(date) == from_tier {
            return;
        }
        if self.pin_count(date, from_tier) != 0 {
            return;
        }
        let live_to = self.tier_of(date);
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return;
        };
        for entry in rd.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !(name.starts_with(".tier-move-") && name.ends_with(".journal")) {
                continue;
            }
            let path = entry.path();
            let Ok(fields) = parse_journal_file(&path) else {
                continue;
            };
            if fields.date != date
                || fields.phase != "COMMIT"
                || fields.from != from_tier
                || fields.to != live_to
            {
                continue;
            }
            let Some(src_root) = self.tier_root(from_tier) else {
                continue;
            };
            let src_dir = src_root.join(date.to_string());
            // #514 round 3: a locked source date dir is a nested
            // inner root; never delete its tree from here.
            if crate::partition::dir_has_own_lock(&src_dir) {
                continue;
            }
            if src_dir.exists() && remove_dir_all_if_exists(&src_dir).is_err() {
                continue;
            }
            crate::partition::sync_dir_best_effort(&src_root);
            let _ = self.remove_journal_file(&path);
        }
    }

    /// Delete a source copy left pending by an earlier move whose
    /// readers have since drained (no-op when pins remain). M6/M14:
    /// journal-verified — only removes a source copy named by a
    /// matching COMMIT journal (never an operator-placed copy).
    pub fn cleanup_pending_source(&self, date: Date) -> Result<bool> {
        if !self.is_writable() {
            return Ok(false);
        }
        let live = self.tier_of(date);
        let mut removed = false;
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return Ok(false);
        };
        let mut paths: Vec<PathBuf> = rd
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (name.starts_with(".tier-move-") && name.ends_with(".journal")).then(|| e.path())
            })
            .collect();
        paths.sort();
        for path in paths {
            if !path.exists() {
                continue;
            }
            let Ok(fields) = parse_journal_file(&path) else {
                continue;
            };
            if fields.date != date || fields.phase != "COMMIT" || fields.to != live {
                continue;
            }
            if fields.from == live {
                continue;
            }
            if self.pin_count(date, &fields.from) != 0 {
                continue;
            }
            if let Some(src_root) = self.tier_root(&fields.from) {
                let dir = src_root.join(date.to_string());
                // #514 round 3: never delete a locked nested root;
                // preserve its journal for the rightful owner.
                if crate::partition::dir_has_own_lock(&dir) {
                    continue;
                }
                if dir.is_dir() {
                    remove_dir_all_if_exists(&dir)?;
                    crate::partition::sync_dir(&src_root)?;
                    removed = true;
                }
            }
            self.remove_journal_file(&path)?;
        }
        Ok(removed)
    }

    /// Install a tier policy: each (tier, days) sends partitions older
    /// than `days` (strictly: date < today - days) to that tier.
    /// Validated (tiers exist, days strictly ascending, never `hot`),
    /// persisted, and the background mover is started.
    pub fn set_policy(&self, policy: Vec<(String, u64)>) -> Result<()> {
        if !self.is_writable() {
            return Err(Error::ReadOnly(
                "tier policy is refused on a read-only database open".to_string(),
            ));
        }
        let mut normalized: Vec<(String, u64)> = Vec::new();
        for (tier, days) in policy {
            let tier = normalize_tier_name(&tier)?;
            if tier == HOT_TIER {
                return Err(tier_error(
                    "tier policy cannot target the hot tier (it is the default placement)",
                ));
            }
            if self.tier_root(&tier).is_none() {
                return Err(tier_error(format!("unknown tier {tier:?} in tier policy")));
            }
            if normalized.iter().any(|(t, _)| *t == tier) {
                return Err(tier_error(format!(
                    "tier {tier:?} appears twice in tier policy"
                )));
            }
            normalized.push((tier, days));
        }
        normalized.sort_by_key(|(_, d)| *d);
        for w in normalized.windows(2) {
            if w[0].1 >= w[1].1 {
                return Err(tier_error(
                    "tier policy ages must be strictly ascending per tier",
                ));
            }
        }
        {
            let mut body = String::from("# esuyo tier policy (<tier><TAB><max_age_days>)\n");
            for (tier, days) in &normalized {
                body.push_str(&format!("{tier}\t{days}\n"));
            }
            atomic_write_file(&self.hot_root.join(POLICY_FILE), body.as_bytes())?;
        }
        *self
            .policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = normalized;
        Ok(())
    }

    /// Start the background policy mover thread (once). It scans every
    /// `scan_secs`, moving partitions that aged into a colder tier at
    /// the registry's configured rate, yielding to INSERTs (the copy
    /// loop checks `inserts_active` and the append fence never blocks
    /// dates other than the one moving).
    pub fn ensure_mover_started(self: &Arc<Self>, scan_secs: u64, rate: u64) {
        let mut ctl = crate::lock(&self.mover_ctl);
        // #438: a stop that has begun (shutdown settle) is terminal
        // for this registry instance. `SET TIER POLICY` has already
        // persisted the policy and returns its usual `SET` result
        // (see the `SetPolicy` arm in `sql`); it simply does not
        // start a mover here. A re-open loads a fresh registry
        // (new `MoverCtl`), whose mover starts normally.
        if ctl.shutdown_started {
            return;
        }
        if ctl.handle.is_some() && ctl.finished_generation < ctl.generation {
            return; // mover thread alive
        }
        // Previous mover exited: join it (returns at once). Note a
        // finished mover can only exist here when no stop is in
        // flight, because a stop sets `shutdown_started` under this
        // same lock before the thread can record its exit for it.
        if let Some(handle) = ctl.handle.take() {
            let _ = handle.join();
        }
        ctl.generation += 1;
        let generation = ctl.generation;
        let registry = Arc::clone(self);
        let spawned = std::thread::Builder::new()
            .name("esuyo-tier-mover".to_string())
            .spawn(move || {
                let scan = Duration::from_secs(scan_secs.max(1));
                loop {
                    // Interruptible scan sleep (#433): slice it so a
                    // shutdown stop is noticed within ~50 ms instead
                    // of after a whole scan interval.
                    let mut remaining = scan;
                    while remaining > Duration::ZERO && !registry.mover_stop_requested(generation) {
                        let slice = remaining.min(Duration::from_millis(50));
                        std::thread::sleep(slice);
                        remaining -= slice;
                    }
                    if registry.mover_stop_requested(generation) {
                        break;
                    }
                    if registry.policy().is_empty() {
                        continue;
                    }
                    registry.mover_pass_active.store(true, Ordering::SeqCst);
                    let _ = registry.run_policy_pass(today_date(), rate);
                    registry.mover_pass_active.store(false, Ordering::SeqCst);
                }
                let mut ctl = crate::lock(&registry.mover_ctl);
                if ctl.generation == generation {
                    ctl.finished_generation = generation;
                }
            });
        match spawned {
            Ok(handle) => ctl.handle = Some(handle),
            Err(_) => {
                // No thread will ever record its exit; mark this
                // generation finished so a later stop reports the
                // mover as down instead of waiting out its bound
                // for a thread that does not exist.
                ctl.finished_generation = generation;
            }
        }
    }

    /// #438: whether a stop was requested for mover `generation`.
    fn mover_stop_requested(&self, generation: u64) -> bool {
        crate::lock(&self.mover_ctl).stop_generation == generation
    }

    /// #433: ask the background mover to stop and wait (bounded) for
    /// the thread to finish its current pass and exit. Returns
    /// `true` when no mover thread remains (never started, already
    /// stopped, or stopped within `bound`); `false` when the bound
    /// elapsed with the thread still alive/passing — the caller
    /// (Raft shutdown) must surface that loudly, never as silent
    /// success. A pass in flight is never interrupted mid-MOVE; it
    /// finishes, then the loop notices the stop for its generation.
    /// #438: beginning a stop is terminal for this registry
    /// instance (`shutdown_started`, set under the same lock start
    /// takes, even when no mover was ever started): a concurrent
    /// or later `ensure_mover_started` on this instance does
    /// nothing, so it cannot revive a mover the shutdown settle
    /// has already decided to stop. A fresh registry from a
    /// re-open starts its mover normally.
    pub fn stop_mover_bounded(&self, bound: Duration) -> bool {
        let generation = {
            let mut ctl = crate::lock(&self.mover_ctl);
            ctl.shutdown_started = true;
            ctl.stop_generation = ctl.generation;
            ctl.generation
        };
        if generation == 0 {
            return true; // never started: nothing to wait for
        }
        let deadline = std::time::Instant::now() + bound;
        loop {
            if crate::lock(&self.mover_ctl).finished_generation >= generation {
                let handle = crate::lock(&self.mover_ctl).handle.take();
                if let Some(handle) = handle {
                    let _ = handle.join();
                }
                return true;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            std::thread::sleep(
                Duration::from_millis(10).min(deadline.saturating_duration_since(now)),
            );
        }
    }

    /// #433: whether a tier policy pass is executing right now.
    pub fn mover_pass_in_progress(&self) -> bool {
        self.mover_pass_active.load(Ordering::SeqCst)
    }

    /// #433: whether the background mover thread is currently alive.
    pub fn mover_running(&self) -> bool {
        let ctl = crate::lock(&self.mover_ctl);
        ctl.handle.is_some() && ctl.finished_generation < ctl.generation
    }

    /// Install the apply-poison probe the background mover (and
    /// direct `run_policy_pass` calls) consult before moving
    /// anything (#505). `check` returns `true` while the owning
    /// node is apply-poisoned.
    pub fn set_apply_poison_check(&self, check: Arc<dyn Fn() -> bool + Send + Sync>) {
        *self
            .poison_check
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(check);
    }

    /// Whether a poison probe is installed and currently reports
    /// this node poisoned (#505).
    pub(super) fn apply_poisoned(&self) -> bool {
        let guard = self
            .poison_check
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().is_some_and(|f| f())
    }

    /// One policy sweep against reference date `today`: every known
    /// partition older than a tier's threshold (and not already in a
    /// tier at least as cold) moves to the coldest applicable tier.
    /// Returns the number of partitions moved. Errors per partition
    /// are recorded in metrics and never abort the sweep.
    pub fn run_policy_pass(
        self: &Arc<Self>,
        today: Date,
        rate_bytes_per_sec: u64,
    ) -> Result<usize> {
        let policy = self.policy();
        if policy.is_empty() || !self.is_writable() {
            return Ok(0);
        }
        // #505: a policy pass initiates new node-local moves, like
        // MOVE statements; on an apply-poisoned node those moves
        // are refused (restart clears the poison, then passes run
        // again). Checked per pass and per partition below so a
        // poison landing mid-pass stops the sweep too.
        if self.apply_poisoned() {
            return Ok(0);
        }
        let today_days = date_to_days(today);
        // Coldness order: index in tiers map is alphabetical, so use
        // policy order (ascending age = ascending coldness) + hot=0.
        let coldness = |tier: &str| -> usize {
            if tier == HOT_TIER {
                0
            } else {
                policy
                    .iter()
                    .position(|(t, _)| t == tier)
                    .map(|i| i + 1)
                    .unwrap_or(0)
            }
        };
        let mut moved = 0usize;
        for info in self.list_partitions() {
            if is_schema_stamp_date(info.date) {
                continue;
            }
            let age = today_days - date_to_days(info.date);
            if age < 0 {
                continue;
            }
            let mut desired: Option<&str> = None;
            for (tier, days) in &policy {
                if (age as u64) > *days {
                    desired = Some(tier.as_str());
                }
            }
            let Some(desired) = desired else { continue };
            if coldness(desired) <= coldness(&info.tier) {
                continue;
            }
            if self.apply_poisoned() {
                break;
            }
            let opts = MoveOptions {
                rate_bytes_per_sec,
                pin_wait: Duration::from_secs(10),
                finalize_check: None,
            };
            match self.move_date(info.date, desired, opts) {
                Ok(_) => moved += 1,
                Err(e) => {
                    crate::log_line!(
                        "warning: tier policy move of {} to {desired} failed: {e}",
                        info.date
                    );
                }
            }
        }
        Ok(moved)
    }
}
