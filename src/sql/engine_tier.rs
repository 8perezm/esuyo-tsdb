use super::*;

impl Engine {
    /// Wire this engine's replication poison state into the tier
    /// registry so the background policy mover skips its passes
    /// while the node is apply-poisoned (#505: the mover initiates
    /// new node-local moves, exactly like a MOVE statement, and
    /// must refuse them on the same terms). No-op without
    /// replication (standalone nodes cannot be poisoned).
    pub(crate) fn install_tier_poison_gate(&self, tiers: &Arc<crate::tiering::TierRegistry>) {
        let Some(state) = self.replication() else {
            return;
        };
        tiers.set_apply_poison_check(Arc::new(move || state.apply_poison().is_some()));
    }

    /// Whether a storage-tier move is in flight (R1: the throttled
    /// periodic checkpoint defers its filesystem-wide sync while a
    /// large MOVE copy has page cache filled).
    pub(crate) fn tier_move_in_progress(&self) -> bool {
        match self.backend() {
            crate::sql::catalog::Backend::Disk { db } => db.tiers().any_move_in_progress(),
            crate::sql::catalog::Backend::Mem { .. } => false,
        }
    }

    /// The storage-tier registry of a disk engine (`None` in memory).
    pub fn tier_registry(&self) -> Option<std::sync::Arc<crate::tiering::TierRegistry>> {
        match self.backend() {
            Backend::Disk { db } => Some(db.tiers().clone()),
            Backend::Mem { .. } => None,
        }
    }

    /// Acquire per-date layout guards for every live partition of
    /// `table` (sorted by date), excluding concurrent MOVE of those
    /// dates while a layout-mutating operation runs. No-op in memory.
    pub(crate) fn layout_guards_for_table(
        &self,
        table: &str,
    ) -> Vec<crate::tiering::TierLayoutGuard> {
        let Some(tiers) = self.tier_registry() else {
            return Vec::new();
        };
        // R5: hot-only (no tier to move to) — no layout fence can
        // ever be contended, so hand out no guards.
        if tiers.is_hot_only() {
            return Vec::new();
        }
        let dates: Vec<crate::types::Date> = tiers
            .live_table_partition_dirs(table)
            .into_iter()
            .map(|(d, _)| d)
            .collect();
        tiers.begin_layout_dates(&dates)
    }

    /// Whether the calling thread holds any tier write guard for this
    /// engine's registry (used to defer layout-touching drains).
    pub(crate) fn tier_write_guard_held_any(&self) -> bool {
        self.tier_registry()
            .is_some_and(|t| t.holds_any_write_guard_on_thread())
    }

    /// Acquire tier write guards for a set of dates in ascending order
    /// (deduped). No-op in memory. Used by explicit transaction and
    /// DELETE/UPDATE commit paths that write partitions directly.
    pub(crate) fn tier_write_guards(
        &self,
        dates: impl IntoIterator<Item = crate::types::Date>,
    ) -> Result<Vec<crate::tiering::TierWriteGuard>> {
        let Some(tiers) = self.tier_registry() else {
            return Ok(Vec::new());
        };
        // R5: hot-only registries fence nothing (`begin_write`
        // guards there are inert), so skip the sort/dedup and the
        // per-date guard construction entirely.
        if tiers.is_hot_only() {
            return Ok(Vec::new());
        }
        let mut unique: Vec<crate::types::Date> = dates.into_iter().collect();
        unique.sort();
        unique.dedup();
        let mut guards = Vec::with_capacity(unique.len());
        for date in unique {
            guards.push(tiers.begin_write(date)?);
        }
        Ok(guards)
    }

    /// Tier introspection rows `(partition, tier, bytes, rows)` for
    /// `SHOW TIERS` and the `pg_tier_partitions` view: one row per
    /// date, bytes from the live date tree, rows summed over tables.
    pub(crate) fn tier_rows(&self) -> Result<Vec<(String, String, i64, i64)>> {
        let Some(tiers) = self.tier_registry() else {
            return Ok(Vec::new());
        };
        let catalog = self
            .catalog()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = Vec::new();
        for info in tiers.list_partitions() {
            let mut rows: i64 = 0;
            for handle in catalog.values() {
                if handle.is_in_memory() {
                    continue;
                }
                if handle.list_dates()?.contains(&info.date) {
                    rows += handle.row_count_for_date(info.date)? as i64;
                }
            }
            out.push((
                info.date.to_string(),
                info.tier,
                info.bytes.min(i64::MAX as u64) as i64,
                rows,
            ));
        }
        Ok(out)
    }

    /// Storage-tiering statements (`MOVE PARTITION(S) …`,
    /// `SET TIER POLICY …`, `SHOW TIERS`) at the engine level,
    /// before the general parser: moves are NODE-LOCAL and must
    /// never enter the WAL/Raft log, so they are handled here and
    /// never reach `execute_parsed`.
    /// Require ownership of every (disk) table holding `date` — the
    /// authorization one whole-date move needs. Superuser when no
    /// table holds the date. Caller handles the superuser fast path
    /// identically; `require_owner` itself also passes superusers.
    fn require_owner_of_every_table_on_date(
        &self,
        ident: &roles::IdentitySnapshot,
        date: &crate::types::Date,
    ) -> Result<()> {
        let mut tables: Vec<String> = Vec::new();
        {
            let catalog = self
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for handle in catalog.values() {
                if handle.is_in_memory() {
                    continue;
                }
                if handle.list_dates()?.contains(date) {
                    tables.push(handle.name().to_string());
                }
            }
        }
        if tables.is_empty() {
            return self.require_superuser(ident, "move partition");
        }
        for t in &tables {
            self.require_owner(ident, t, t)?;
        }
        Ok(())
    }

    /// Privilege gate for tier statements, which are handled ahead of
    /// the planner and therefore never pass through `authorize()`.
    /// `SHOW TIERS` and `SET TIER POLICY` are superuser-only (they
    /// disclose or change global placement); `MOVE PARTITION` needs
    /// the owner of every table holding that date (superuser when no
    /// table does); `MOVE PARTITIONS ... TABLE t` selects dates via
    /// `t` but placement still moves the whole date, so it needs the
    /// owner of `t` AND the owner of every table holding each
    /// selected date (superuser escape hatch kept); the unfiltered
    /// age form is superuser-only. Denials are
    /// `Error::PermissionDenied` (42501), checked before any layout
    /// change. Unregistered embedded callers keep the historical
    /// bootstrap-superuser semantics (enforcement inactive), exactly
    /// as for planner-checked statements.
    fn require_tier_statement_privileges(
        &self,
        stmt: &crate::tiering::TierStatement,
    ) -> Result<()> {
        let ident = roles::current_identity();
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
        match stmt {
            crate::tiering::TierStatement::ShowTiers => {
                self.require_superuser(&ident, "show tiers")
            }
            crate::tiering::TierStatement::SetPolicy(_) => {
                self.require_superuser(&ident, "set tier policy")
            }
            crate::tiering::TierStatement::MovePartition { date, .. } => {
                if ident.superuser {
                    Ok(())
                } else {
                    self.require_owner_of_every_table_on_date(&ident, date)
                }
            }
            crate::tiering::TierStatement::MoveOlderThan {
                days,
                tier: target,
                table: Some(t),
            } => {
                if ident.superuser {
                    return Ok(());
                }
                let canonical = {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    catalog
                        .get(t)
                        .or_else(|| catalog.get(&t.to_ascii_lowercase()))
                        .map(|h| h.name().to_string())
                };
                let tname = canonical.as_deref().unwrap_or(t);
                self.require_owner(&ident, tname, tname)?;
                // The executor uses `t` only to SELECT dates and then
                // moves the WHOLE date directory (documented
                // whole-date placement), so every date this statement
                // would move needs the same authorization as
                // MOVE PARTITION — checked up front, before any
                // layout change. Selection mirrors the executor:
                // non-stamp dates older than the cutoff, not already
                // on the target tier, holding rows for `t`.
                let Some(tiers) = self.tier_registry() else {
                    return Ok(());
                };
                let handle = {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    catalog.get(tname).cloned()
                };
                // Missing table: the executor errors TableNotFound
                // before moving anything; nothing to authorize here.
                let Some(handle) = handle else {
                    return Ok(());
                };
                let cutoff =
                    crate::tiering::date_to_days(crate::tiering::today_date_local()) - *days as i64;
                for info in tiers.list_partitions() {
                    if crate::tiering::is_schema_stamp_date(info.date) {
                        continue;
                    }
                    if crate::tiering::date_to_days(info.date) >= cutoff {
                        continue;
                    }
                    if info.tier == *target {
                        continue;
                    }
                    if !(handle.list_dates()?.contains(&info.date)
                        && handle.row_count_for_date(info.date)? > 0)
                    {
                        continue;
                    }
                    self.require_owner_of_every_table_on_date(&ident, &info.date)?;
                }
                Ok(())
            }
            crate::tiering::TierStatement::MoveOlderThan { table: None, .. } => {
                self.require_superuser(&ident, "move partitions without a TABLE filter")
            }
        }
    }

    pub(super) fn try_tier_statement(&self, sql: &str) -> Result<Option<QueryResult>> {
        let Some(stmt) = crate::tiering::parse_tier_statement(sql) else {
            return Ok(None);
        };
        let stmt = stmt?;
        self.require_tier_statement_privileges(&stmt)?;
        // Tier moves are node-local multi-file layout changes that
        // never enter the WAL, so they cannot be staged, published
        // or rolled back with an explicit transaction: executing
        // one mid-block would move files under the transaction's
        // staged rows and could poison commit/replay against the
        // old layout. Refuse with a clear error (SQLSTATE 25001
        // on the wire) instead of the publish-first treatment DDL
        // gets. SHOW TIERS is a pure read and stays allowed.
        let layout_statement = matches!(
            stmt,
            crate::tiering::TierStatement::MovePartition { .. }
                | crate::tiering::TierStatement::MoveOlderThan { .. }
                | crate::tiering::TierStatement::SetPolicy(_)
        );
        // #505: tier layout statements are handled here, ahead of
        // the planner gate, and never enter the log — so the
        // poison refusal every logged writer gets must be applied
        // explicitly. On a poisoned node the live tree may not
        // match the applied watermark; moving files (or starting
        // the policy mover) under it would diverge further.
        // Poison-only: a healthy follower keeps its node-local move.
        if layout_statement {
            if let Some(e) = self.apply_poison_error() {
                return Err(e);
            }
        }
        if layout_statement && self.explicit_tx_is_active_current() {
            return Err(Error::TypeError(
                "tier layout statement (MOVE PARTITION / SET TIER POLICY) cannot run \
                 inside an explicit transaction; commit or roll back first, then \
                 issue it outside the transaction"
                    .to_string(),
            ));
        }
        let cmd = |tag: &str, rows: u64| {
            Ok(Some(QueryResult::Command {
                tag: tag.to_string(),
                rows_affected: rows,
            }))
        };
        let db = match self.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => {
                return Err(Error::Unsupported(
                    "storage tiering requires an on-disk engine".to_string(),
                ));
            }
        };
        let tiers = db.tiers().clone();
        // Inside-fence authorization re-check for moves (TOCTOU):
        // the gate above ran before the copy, during which a
        // foreign table could gain rows on the date and be
        // relocated by the catch-up. Re-running the per-date owner
        // requirement inside the finalization fence (writers
        // drained/queued, so the date's table set is stable)
        // aborts the move before catch-up/switch on a denial.
        // Superuser and enforcement-inactive callers pass, exactly
        // as in the gate.
        let tier_ident = roles::current_identity();
        let finalize_check: &(dyn Fn(crate::types::Date) -> Result<()> + Send + Sync) = &|date| {
            if !self.enforcement_active(&tier_ident) || tier_ident.superuser {
                return Ok(());
            }
            self.require_owner_of_every_table_on_date(&tier_ident, &date)
        };
        match stmt {
            crate::tiering::TierStatement::ShowTiers => {
                let rows = self.tier_rows()?;
                let rs = ResultSet::from_rows(
                    vec![
                        "partition".to_string(),
                        "tier".to_string(),
                        "bytes".to_string(),
                        "rows".to_string(),
                    ],
                    &[SqlType::Text, SqlType::Text, SqlType::Long, SqlType::Long],
                    rows.into_iter()
                        .map(|(p, t, b, r)| {
                            vec![
                                Value::Text(p),
                                Value::Text(t),
                                Value::Long(b),
                                Value::Long(r),
                            ]
                        })
                        .collect(),
                )?;
                Ok(Some(QueryResult::Rows(rs)))
            }
            crate::tiering::TierStatement::MovePartition { date, tier } => {
                // #307: moving a date with no partition directory in
                // any tier is a no-op success (0), creating nothing —
                // the target tier is still validated first, and the
                // schema-stamp sentinel keeps its loud refusal in
                // `move_date` below.
                let _ = tiers.require_tier(&tier)?;
                if !crate::tiering::is_schema_stamp_date(date)
                    && !tiers
                        .all_roots()
                        .iter()
                        .any(|r| r.join(date.to_string()).is_dir())
                {
                    return cmd("MOVE", 0);
                }
                // Drop cached partition templates first: they hold
                // reader pins on the source location, which would
                // defer the source deletion for the cache's lifetime.
                // In-flight snapshots keep their own clones/pins.
                {
                    let catalog = self
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    for handle in catalog.values() {
                        handle.invalidate_date_bg(date);
                    }
                }
                let opts = crate::tiering::MoveOptions {
                    rate_bytes_per_sec: self.options.tier_move_rate_bytes_per_sec,
                    finalize_check: Some(finalize_check),
                    ..Default::default()
                };
                // #476 barrier: moving finalizes/seals the date's
                // partitions locally (no WAL record), materializing
                // live overlays into the moved body. Certify first
                // when overlays are live, so a kill after the move
                // cannot replay pre-move appends into the sealed
                // body on restart. Overlay-free moves stay deferred.
                // The risk probe is the cheap file-state pair
                // (live UPDATE overlay / tombstone waste): a full
                // snapshot here would pin partition templates and
                // block writers ahead of the move fence.
                if self.replication().is_some() {
                    let risky = {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        catalog.values().any(|h| {
                            h.partition_has_live_update(date).unwrap_or(false)
                                || h.vacuum_waste_for_date(date)
                                    .and_then(Result::ok)
                                    .is_some_and(|(_, deleted, _)| deleted > 0)
                        })
                    };
                    if risky {
                        self.checkpoint_applied()?;
                    }
                }
                let outcome = db.move_partition(date, &tier, opts)?;
                cmd("MOVE", if outcome.already_there { 0 } else { 1 })
            }
            crate::tiering::TierStatement::MoveOlderThan { days, tier, table } => {
                // M13: validate the target tier before selecting dates
                // (an empty match must not silently accept a bad tier).
                let tier = tiers.require_tier(&tier)?;
                // M14: cutoff follows the session time zone, not UTC.
                let cutoff =
                    crate::tiering::date_to_days(crate::tiering::today_date_local()) - days as i64;
                let opts = crate::tiering::MoveOptions {
                    rate_bytes_per_sec: self.options.tier_move_rate_bytes_per_sec,
                    finalize_check: Some(finalize_check),
                    ..Default::default()
                };
                // TABLE filter: only dates that actually hold rows for
                // the named table (creation stamps an empty schema dir
                // into every date, so mere directory presence would
                // match partitions the table never wrote to).
                let table_handle = match &table {
                    Some(t) => {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        let handle = catalog
                            .get(t)
                            .or_else(|| catalog.get(&t.to_lowercase()))
                            .cloned();
                        match handle {
                            Some(h) => Some(h),
                            None => return Err(Error::TableNotFound(t.clone())),
                        }
                    }
                    None => None,
                };
                let mut moved = 0u64;
                for info in tiers.list_partitions() {
                    if crate::tiering::is_schema_stamp_date(info.date) {
                        continue;
                    }
                    if crate::tiering::date_to_days(info.date) >= cutoff {
                        continue;
                    }
                    if info.tier == tier {
                        continue;
                    }
                    if let Some(handle) = &table_handle {
                        let has_rows = handle.list_dates()?.contains(&info.date)
                            && handle.row_count_for_date(info.date)? > 0;
                        if !has_rows {
                            continue;
                        }
                    }
                    {
                        let catalog = self
                            .catalog()
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        for handle in catalog.values() {
                            handle.invalidate_date_bg(info.date);
                        }
                    }
                    // #476 barrier (see MovePartition arm): certify
                    // overlay-carrying partitions before the move.
                    if self.replication().is_some() {
                        let risky = {
                            let catalog = self
                                .catalog()
                                .read()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            catalog.values().any(|h| {
                                h.partition_has_live_update(info.date).unwrap_or(false)
                                    || h.vacuum_waste_for_date(info.date)
                                        .and_then(Result::ok)
                                        .is_some_and(|(_, deleted, _)| deleted > 0)
                            })
                        };
                        if risky {
                            self.checkpoint_applied()?;
                        }
                    }
                    let outcome = tiers.move_date(info.date, &tier, opts)?;
                    if !outcome.already_there {
                        moved += 1;
                    }
                }
                cmd("MOVE", moved)
            }
            crate::tiering::TierStatement::SetPolicy(policy) => {
                self.install_tier_poison_gate(&tiers);
                tiers.set_policy(policy)?;
                tiers.ensure_mover_started(
                    self.options.tier_policy_scan_secs,
                    self.options.tier_move_rate_bytes_per_sec,
                );
                cmd("SET", 0)
            }
        }
    }

    /// `VERIFY TABLE <name>` (F3, durability audit): check every
    /// partition's column files against its `.checksums` sidecar,
    /// returning one `(partition, column, status)` row per column
    /// file. Statuses: `ok`, `ok-prefix` (recorded prefix matches,
    /// uncheckpointed tail present), `mismatch` (bit rot in
    /// checkpointed bytes), `shorter-than-recorded`,
    /// `missing-file`, `unverified` (no sidecar/entry yet),
    /// `sidecar-corrupt`, and `in-memory` for mem tables.
    /// Read-only; any other shape falls through to the real parser.
    pub(super) fn try_verify_table(&self, sql: &str) -> Result<Option<QueryResult>> {
        // #238: slice the original text and compare keywords
        // case-insensitively instead of lowercasing the whole
        // statement. Only the table-name token is lowercased,
        // exactly as the old whole-text version passed it on.
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let Some(rest) = super::engine_dispatch::strip_prefix_ci(trimmed, "verify") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let Some(rest) = super::engine_dispatch::strip_prefix_ci(rest.trim_start(), "table") else {
            return Ok(None);
        };
        if !rest.starts_with(|c: char| c.is_whitespace()) {
            return Ok(None);
        }
        let name = rest.trim().trim_matches('"').to_ascii_lowercase();
        if name.is_empty() || name.contains(|c: char| c.is_whitespace() || c == ';') {
            return Ok(None);
        }
        let handle = self.lookup_table(&name)?;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        for date in handle.list_dates()? {
            let partition = date.to_string();
            if handle.is_in_memory() {
                rows.push(vec![
                    Value::Text(partition),
                    Value::Text(String::new()),
                    Value::Text("in-memory".to_string()),
                ]);
                continue;
            }
            let Some(root) = self.root() else {
                // Disk handle without a root: nothing on disk to check.
                continue;
            };
            // Tier-aware: the live copy may sit in a warm/cold root.
            let part_root = match self.tier_registry() {
                Some(tiers) => tiers.date_root(date)?.join(handle.name()),
                None => crate::tiering::date_root_on_disk(root, date)?.join(handle.name()),
            };
            let storage = crate::partition::resolve_storage_dir(&part_root);
            let report =
                crate::partition::verify_partition_checksums_report(&storage, handle.schema())?;
            if let crate::partition::ChecksumsSidecarState::Corrupt(detail) = &report.sidecar {
                rows.push(vec![
                    Value::Text(partition),
                    Value::Text(String::new()),
                    Value::Text(format!("sidecar-corrupt: {detail}")),
                ]);
                continue;
            }
            for (column, status) in &report.columns {
                rows.push(vec![
                    Value::Text(partition.clone()),
                    Value::Text(column.as_str().to_string()),
                    Value::Text(status.label().to_string()),
                ]);
            }
        }
        let rs = ResultSet::from_rows(
            vec![
                "partition".to_string(),
                "column".to_string(),
                "status".to_string(),
            ],
            &[SqlType::Text, SqlType::Text, SqlType::Text],
            rows,
        )?;
        Ok(Some(QueryResult::Rows(rs)))
    }
}
