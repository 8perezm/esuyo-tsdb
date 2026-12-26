use super::*;

pub(super) fn alter_tmp_dir(part_root: &Path, txid: u64) -> PathBuf {
    part_root.join(format!(".alter-tmp-{txid}"))
}

// ---------------------------------------------------------------------------
// Publish rollback (review fix 1): capture each partition's mutable
// pre-publish state so a failure partway through publish (disk
// full, I/O error on partition k of n) can undo every already-
// converted partition while the commit lock is still held — the
// ALTER then fails cleanly and INSERTs continue against the old
// catalog handle instead of writing old-shape rows into converted
// partitions. If undo itself fails, publish is retried
// (roll-forward; `publish_partition` is idempotent per partition).
// ---------------------------------------------------------------------------

/// Pre-publish snapshot of one partition's mutable publish targets:
/// `.schema`/`.attrs` bytes, the `CURRENT` target, the generation
/// directories present, and the grouped-index sidecars in the live
/// generation.
pub(super) struct PartitionRollback {
    pub(super) part_root: PathBuf,
    pub(super) live_dir: PathBuf,
    pub(super) schema: Option<Vec<u8>>,
    pub(super) attrs: Option<Vec<u8>>,
    /// Raw pre-ALTER `.deleted` pointer bytes. ALTER carry-forward
    /// rewrites this in place after the flip; rollback restores the
    /// original so the pointer binds the generation `CURRENT` is
    /// flipped back to (never a stranded, now-deleted generation).
    pub(super) deleted_pointer: Option<Vec<u8>>,
    /// Raw pre-ALTER `.updated` pointer bytes (ALTER carry-forward
    /// twin of `deleted_pointer`).
    pub(super) updated_pointer: Option<Vec<u8>>,
    /// Raw pre-ALTER `.layout` bytes (codec_crc fence state for a
    /// compressed source generation).
    pub(super) layout: Option<Vec<u8>>,
    pub(super) current: Option<String>,
    pub(super) gens: Vec<PathBuf>,
    pub(super) gidx: Vec<(PathBuf, Vec<u8>)>,
}

/// Atomically replace `path` with `bytes` (temp + fsync + rename +
/// dir sync), or remove `path` when `bytes` is `None`.
pub(super) fn restore_file_bytes(path: &Path, bytes: Option<&[u8]>) -> Result<()> {
    match bytes {
        None => {
            let _ = fs::remove_file(path);
            if let Some(parent) = path.parent() {
                crate::partition::sync_dir(parent)?;
            }
            Ok(())
        }
        Some(bytes) => {
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".rollback-tmp");
            let tmp = PathBuf::from(tmp_os);
            {
                let mut f = File::create(&tmp)?;
                f.write_all(bytes)?;
                f.sync_all()?;
            }
            fs::rename(&tmp, path)?;
            if let Some(parent) = path.parent() {
                crate::partition::sync_dir(parent)?;
            }
            Ok(())
        }
    }
}

pub(super) fn capture_partition_rollback(part_root: &Path) -> PartitionRollback {
    let live_dir = resolve_storage_dir(part_root);
    let mut gens = Vec::new();
    if let Ok(rd) = fs::read_dir(part_root) {
        for entry in rd.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(crate::partition::is_generation_name)
            {
                gens.push(entry.path());
            }
        }
    }
    let mut gidx = Vec::new();
    if let Ok(rd) = fs::read_dir(&live_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "gidx") {
                if let Ok(bytes) = fs::read(&path) {
                    gidx.push((path, bytes));
                }
            }
        }
    }
    let current = fs::read_to_string(part_root.join(crate::partition::CURRENT_FILE))
        .ok()
        .and_then(|text| {
            let name = text.trim();
            crate::partition::is_generation_name(name).then(|| name.to_string())
        });
    PartitionRollback {
        part_root: part_root.to_path_buf(),
        live_dir,
        schema: fs::read(part_root.join(".schema")).ok(),
        attrs: fs::read(part_root.join(".attrs")).ok(),
        deleted_pointer: fs::read(part_root.join(crate::partition::DELETED_POINTER_FILE)).ok(),
        updated_pointer: fs::read(part_root.join(crate::partition::UPDATED_POINTER_FILE)).ok(),
        layout: fs::read(part_root.join(crate::partition::LAYOUT_FILE)).ok(),
        current,
        gens,
        gidx,
    }
}

/// Restore the captured `.gidx` sidecars in the live generation
/// and remove any the failed publish created there (metadata-only
/// SET/DROP GROUPED path).
pub(super) fn restore_gidx_sidecars(snap: &PartitionRollback) -> Result<()> {
    for (path, bytes) in &snap.gidx {
        restore_file_bytes(path, Some(bytes))?;
    }
    if let Ok(rd) = fs::read_dir(&snap.live_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "gidx")
                && !snap.gidx.iter().any(|(p, _)| p == &path)
            {
                let _ = fs::remove_file(&path);
            }
        }
    }
    Ok(())
}

/// Delete generation dirs the failed publish created (never the
/// generation `CURRENT` was flipped back to, never one that
/// existed at capture time).
pub(super) fn remove_new_generations(snap: &PartitionRollback) -> Result<()> {
    if let Ok(rd) = fs::read_dir(&snap.part_root) {
        for entry in rd.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str().map(str::to_owned)) else {
                continue;
            };
            if !crate::partition::is_generation_name(&name) {
                continue;
            }
            if snap.current.as_deref() == Some(name.as_str()) {
                continue;
            }
            if !snap.gens.contains(&path) {
                let _ = fs::remove_dir_all(&path);
            }
        }
    }
    sync_dir_best_effort(&snap.part_root);
    Ok(())
}

/// Undo a whole publish: partitions in reverse order, then the
/// table `.cluster` config.
pub(super) fn rollback_all(
    snaps: &[PartitionRollback],
    cluster_path: &Path,
    cluster_before: Option<&[u8]>,
) -> Result<()> {
    let mut first_err: Option<Error> = None;
    for snap in snaps.iter().rev() {
        if let Err(e) = rollback_partition(snap) {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    if let Err(e) = restore_file_bytes(cluster_path, cluster_before) {
        if first_err.is_none() {
            first_err = Some(e);
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Whether `part_root` carries a LIVE tombstone pointer at the
/// pre-ALTER generation (validated load — a corrupt live pointer is
/// a hard error, never read as "no tombstones"). Called before the
/// flip so the decision is recorded in the `.alter-complete` marker
/// that travels with the new generation; an inert pointer (left by
/// an intervening seal) is never resurrected.
pub(super) fn tombstone_live_before_alter(
    part_root: &Path,
    basis_schema: &[ColumnDef],
) -> Result<bool> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    Ok(crate::partition::load_deleted_state(part_root, rows)?.is_some())
}

/// Carry a committed tombstone pointer into the generation an ALTER
/// just published (the delete design notes §22.2). The bitmap bytes, `txid`,
/// `snapshot_end`, `deleted_count` and CRC are unchanged — ALTER
/// preserves row order/count — so only the generation binding and
/// the layout descriptor are rebound. Gated on this ALTER's
/// `.alter-complete` marker in the *live* generation: a crash at
/// any fault point replays publish idempotently and still finds the
/// marker, while a stale marker from an earlier ALTER (different
/// txid) is ignored.
pub(super) fn carry_forward_alter_tombstones(part_root: &Path, txid: u64) -> Result<()> {
    let live_dir = resolve_storage_dir(part_root);
    let Some(marker) = fs::read_to_string(live_dir.join(".alter-complete")).ok() else {
        return Ok(());
    };
    if !marker.lines().any(|l| {
        l.strip_prefix("txid=")
            .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(txid))
    }) || !marker.lines().any(|l| l.trim() == "carry_deleted=1")
    {
        return Ok(());
    }
    let Some(mut ptr) = crate::partition::DeletedPointer::read_from(part_root)? else {
        return Ok(());
    };
    ptr.gen_name = crate::partition::live_generation_name(part_root);
    ptr.layout = crate::partition::current_layout_desc(part_root)?;
    ptr.write_atomic(part_root)
}

/// Whether `part_root` carries a LIVE UPDATE overlay at the
/// pre-ALTER generation (UPDATE twin of
/// [`tombstone_live_before_alter`]).
pub(super) fn updated_live_before_alter(
    part_root: &Path,
    basis_schema: &[ColumnDef],
) -> Result<bool> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    Ok(crate::partition::load_updated_state(part_root, rows, basis_schema)?.is_some())
}

/// Refuse an ALTER that would strand a live UPDATE overlay (UPDATE
/// design §4.6): a patched column that is dropped, retyped, copied
/// over (`COPY... TO` it), copied FROM (`COPY... FROM` it — the
/// build reads raw base bytes, so the copy would resurrect stale
/// values), renamed, or referenced by a retype `USING` expression
/// (same raw-read problem) cannot keep its sparse cells meaningful
/// in the new generation. Unchanged surviving columns carry
/// forward (raw bytes are preserved by the build and the pointer
/// is rebound). Checked pre-log on the leader and again at publish
/// on every node; sealing first bakes the overlay and makes any
/// ALTER legal.
pub(super) fn validate_alter_against_updated(
    planner: &crate::Engine,
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[crate::repl::record::AlterOp],
) -> Result<()> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    let Some(state) = crate::partition::load_updated_state(part_root, rows, basis_schema)? else {
        return Ok(());
    };
    let refuse = |what: String| {
        Error::Unsupported(format!(
            "ALTER TABLE over partition {} with live UPDATE patches: {what}; \
             seal the partition first to bake the updates",
            part_root.display()
        ))
    };
    for patch in &state.patches {
        let Some(basis_def) = basis_schema.iter().find(|d| d.name == patch.name) else {
            continue;
        };
        for op in ops {
            match op {
                crate::repl::record::AlterOp::DropColumn { id } if *id == basis_def.id => {
                    return Err(refuse(format!(
                        "patched column {:?} is dropped",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::RetypeColumn { id, .. } if *id == basis_def.id => {
                    return Err(refuse(format!(
                        "patched column {:?} is retyped",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::CopyColumn { dst_id, .. }
                    if *dst_id == basis_def.id =>
                {
                    return Err(refuse(format!(
                        "patched column {:?} is overwritten by COPY COLUMN",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::CopyColumn { src_id, .. }
                    if *src_id == basis_def.id =>
                {
                    return Err(refuse(format!(
                        "patched column {:?} is copied from by COPY COLUMN (the build \
                         reads raw base values, not the patched image)",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::RetypeColumn {
                    using_sql: Some(text),
                    ..
                } if using_sql_references_column(planner, basis_schema, text, basis_def) => {
                    return Err(refuse(format!(
                        "patched column {:?} is referenced by a retype USING expression \
                         (the build reads raw base values, not the patched image)",
                        patch.name
                    )));
                }
                _ => {}
            }
        }
        match final_schema.iter().find(|d| d.id == basis_def.id) {
            None => {
                return Err(refuse(format!(
                    "patched column {:?} does not survive the ALTER",
                    patch.name
                )));
            }
            Some(final_def)
                if final_def.name != basis_def.name
                    || final_def.ty != basis_def.ty
                    || final_def.typmod != basis_def.typmod =>
            {
                return Err(refuse(format!(
                    "patched column {:?} changes shape in the ALTER",
                    patch.name
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Carry a committed UPDATE overlay into the generation an ALTER
/// just published (twin of [`carry_forward_alter_tombstones`]): the
/// patch file, positions and `snapshot_end` are unchanged (ALTER
/// preserves row order/count for surviving columns); only the
/// generation binding and layout descriptor are rebound.
pub(super) fn carry_forward_alter_updated(part_root: &Path, txid: u64) -> Result<()> {
    let live_dir = resolve_storage_dir(part_root);
    let Some(marker) = fs::read_to_string(live_dir.join(".alter-complete")).ok() else {
        return Ok(());
    };
    if !marker.lines().any(|l| {
        l.strip_prefix("txid=")
            .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(txid))
    }) || !marker.lines().any(|l| l.trim() == "carry_updated=1")
    {
        return Ok(());
    }
    let Some(mut ptr) = crate::partition::UpdatedPointer::read_from(part_root)? else {
        return Ok(());
    };
    ptr.gen_name = crate::partition::live_generation_name(part_root);
    ptr.layout = crate::partition::current_layout_desc(part_root)?;
    ptr.write_atomic(part_root)
}

// ---------------------------------------------------------------------------
// Standalone journals (.tx/alter-<txid>,.tx/rename-<txid>) + recovery
// ---------------------------------------------------------------------------

pub(super) fn journal_path(root: &Path, prefix: &str, txid: u64) -> PathBuf {
    root.join(".tx").join(format!("{prefix}-{txid}"))
}

// ---------------------------------------------------------------------------
// Tombstone carry-forward unit tests (design §22.2). The integration
// suite exercises live ALTER through every mode; these pin the
// fs-level recovery publish directly, including the crash-after-flip
// case where the pre-ALTER generation is already gone from `CURRENT`.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tombstone_carry_tests {
    use super::super::*;
    use crate::repl::record::AlterOp;
    use crate::types::{ColumnDef, ColumnType};

    fn col(name: &str, ty: ColumnType, id: u32) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default: None,
            typmod: -1,
        }
    }

    #[test]
    fn publish_fs_rebinds_live_pointer_after_flip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                     ('2026-12-11 11:00:00', 'B', 2)",
                )
                .expect("insert");
            engine.execute("DELETE FROM t WHERE n = 1").expect("delete");
        }
        let part_root = root.join("2026.12.11").join("t");
        let before = crate::partition::DeletedPointer::read_from(&part_root)
            .expect("read pointer")
            .expect("live pointer");
        let old_gen = crate::partition::live_generation_name(&part_root);
        assert_eq!(before.gen_name, old_gen, "pointer was live before ALTER");

        let db = crate::Database::open(&root).expect("reopen db");
        let planner = crate::Engine::in_memory();
        let ctx = AlterCtx::for_database(&db, &planner);
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("sym", ColumnType::Symbol, 2),
            col("n", ColumnType::Long, 3),
            col("qty", ColumnType::Long, 4),
        ];
        let spec = AlterSpec {
            txid: 999_999,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: final_schema.clone(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 4 }],
            target_version: None,
        };
        publish_fs(&root, &ctx, &spec).expect("recovery publish");

        let after = crate::partition::DeletedPointer::read_from(&part_root)
            .expect("read pointer")
            .expect("pointer survived recovery");
        assert_ne!(after.gen_name, old_gen, "a new generation was published");
        assert_eq!(
            after.gen_name,
            crate::partition::live_generation_name(&part_root),
            "pointer rebound to live generation"
        );
        assert_eq!(
            after.layout,
            crate::partition::current_layout_desc(&part_root).expect("layout"),
            "pointer rebound to live layout"
        );
        assert_eq!(after.txid, before.txid, "bitmap identity unchanged");
        assert_eq!(
            after.bitmap_len, before.bitmap_len,
            "bitmap bytes unchanged"
        );
        assert_eq!(after.crc32c, before.crc32c, "bitmap CRC unchanged");

        let state = crate::partition::load_deleted_state(&part_root, 2)
            .expect("load state")
            .expect("state still live");
        assert!(state.is_deleted(0), "deleted row must stay deleted");
        assert!(!state.is_deleted(1), "live row must stay live");
    }

    fn col_default(
        name: &str,
        ty: ColumnType,
        id: u32,
        default: Option<ColumnDefault>,
    ) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default,
            typmod: -1,
        }
    }

    fn text_rows(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("{sql}: unexpected {other:?}"),
        }
    }

    /// H12: a standalone ALTER journal carrying both the schema change
    /// and the companion `SetTableConstraints` record rolls forward
    /// both the added column (with its default fill) and the new
    /// constraint sidecar when the engine reopens.
    #[test]
    fn standalone_alter_journal_recovers_schema_and_constraints() {
        use crate::sql::catalog_meta::{CheckDef, EnforcementState};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                .expect("insert");
        }
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("n", ColumnType::Long, 2),
            col_default("c", ColumnType::Long, 3, Some(ColumnDefault::Long(7))),
        ];
        let mut state = EnforcementState::default();
        state.not_null.push(3);
        state.checks.push(CheckDef {
            name: "t_n_check".to_string(),
            expr_sql: "n > 0".to_string(),
            columns: vec!["n".to_string()],
        });
        let path = write_alter_journal(
            &root,
            &[
                RecordKind::AlterTable {
                    txid: 424_242,
                    table: "t".to_string(),
                    expected_version: 1,
                    final_schema,
                    final_cluster_by: None,
                    ops: vec![AlterOp::AddColumn { id: 3 }],
                },
                RecordKind::SetTableConstraints {
                    table: "t".to_string(),
                    payload: state.to_text(),
                },
            ],
        )
        .expect("write journal");
        assert_eq!(path, journal_path(&root, "alter", 424_242));
        assert!(path.exists(), "journal written before reopen");

        {
            let engine = crate::Engine::open(&root).expect("reopen");
            assert!(!path.exists(), "journal deleted after recovery");
            assert_eq!(
                text_rows(&engine, "SELECT c FROM t"),
                vec![vec![Some("7".into())]],
                "added column backfilled from its default"
            );
            assert!(matches!(
                engine.execute("INSERT INTO t (ts, n, c) VALUES ('2026-12-11 11:00:00', 2, NULL)"),
                Err(Error::NotNull(_))
            ));
            assert!(matches!(
                engine.execute("INSERT INTO t (ts, n, c) VALUES ('2026-12-11 11:00:00', -1, 1)"),
                Err(Error::CheckViolation(_))
            ));
            engine
                .execute("INSERT INTO t (ts, n) VALUES ('2026-12-11 11:00:00', 2)")
                .expect("valid insert with default");
            assert_eq!(
                text_rows(&engine, "SELECT c FROM t WHERE n = 2"),
                vec![vec![Some("7".into())]]
            );
        }
    }

    /// #402: an ALTER publish must not re-fsync linked column
    /// files the build already synced when no rows were appended
    /// since the build snapshot (delta empty). Under disk
    /// saturation each such sync under the commit guard costs a
    /// journal commit; seed 1144's retype held the guard >90 s.
    /// Counts recorded syncs of the tmp generation's linked
    /// files across the whole ALTER (prebuild + publish): the
    /// build-end sync is the only one they may need. On the
    /// pre-fix code each linked file is synced twice (build end
    /// + publish segment) and the tmp dir three times.
    #[test]
    fn alter_publish_skips_linked_resync_when_no_delta() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2, 2)",
            )
            .expect("insert");

        crate::table::set_sync_recording(true);
        let _ = crate::table::take_synced_files();
        engine
            .execute("ALTER TABLE t ALTER COLUMN qty SET DATA TYPE DOUBLE")
            .expect("retype");
        crate::table::set_sync_recording(false);
        let synced = crate::table::take_synced_files();

        // Keyed by full path: the same column name in two
        // partitions is two files, each synced at its own build.
        let mut per_file: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut tmp_dir_syncs: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for p in &synced {
            let s = p.to_string_lossy();
            if !s.contains(".alter-tmp-") {
                continue;
            }
            let base = p
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if base.starts_with(".alter-tmp-") {
                // The tmp directory itself (recorded by sync_dir
                // with the pre-rename path).
                *tmp_dir_syncs.entry(s.into_owned()).or_insert(0) += 1;
            } else {
                *per_file.entry(s.into_owned()).or_insert(0) += 1;
            }
        }
        eprintln!(
            "alter402 sync counts per tmp file: {per_file:?} tmp_dir_syncs={tmp_dir_syncs:?} \
             (recorded N={})",
            synced.len()
        );
        for linked in ["ts", "sym", "px", "rid"] {
            for (path, n) in &per_file {
                if path.ends_with(&format!("/{linked}")) {
                    assert!(
                        *n <= 1,
                        "linked file {path} synced {n} times in one ALTER with no \
                         delta (expected <= 1)"
                    );
                }
            }
        }
        for (dir, n) in &tmp_dir_syncs {
            assert!(
                *n <= 2,
                "tmp dir {dir} synced {n} times (expected <= 2 per partition: \
                 build end + completion marker)"
            );
        }
        assert_eq!(
            text_rows(&engine, "SELECT sym, rid FROM t ORDER BY rid"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
            ],
            "rows intact across the retype"
        );
    }

    /// H12: a torn standalone ALTER journal (bad trailing frame) is
    /// discarded as absent: neither the schema change nor its
    /// constraint sidecar is published.
    #[test]
    fn torn_alter_journal_is_discarded_without_publishing() {
        use crate::sql::catalog_meta::EnforcementState;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                .expect("insert");
        }
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("n", ColumnType::Long, 2),
            col_default("c", ColumnType::Long, 3, Some(ColumnDefault::Long(7))),
        ];
        let mut state = EnforcementState::default();
        state.not_null.push(3);
        let path = write_alter_journal(
            &root,
            &[
                RecordKind::AlterTable {
                    txid: 424_243,
                    table: "t".to_string(),
                    expected_version: 1,
                    final_schema,
                    final_cluster_by: None,
                    ops: vec![AlterOp::AddColumn { id: 3 }],
                },
                RecordKind::SetTableConstraints {
                    table: "t".to_string(),
                    payload: state.to_text(),
                },
            ],
        )
        .expect("write journal");
        let mut bytes = std::fs::read(&path).expect("read journal");
        bytes.truncate(bytes.len() - 3);
        std::fs::write(&path, &bytes).expect("truncate journal");

        {
            let engine = crate::Engine::open(&root).expect("reopen");
            assert!(!path.exists(), "torn journal discarded");
            assert!(
                engine.execute("SELECT c FROM t").is_err(),
                "new column must not be published from a torn journal"
            );
            assert_eq!(
                text_rows(&engine, "SELECT n FROM t"),
                vec![vec![Some("1".into())]],
                "original rows preserved"
            );
            assert!(
                !root.join("t.constraints").exists(),
                "no constraint sidecar written from a torn journal"
            );
        }
    }

    /// Regression: an ALTER publish (commit lock + publish gate held,
    /// catalog write lock taken last for the handle swap) must not
    /// deadlock against a concurrent BEGIN whose live-count snapshot
    /// needs the publish gate (read). The BEGIN side used to hold the
    /// catalog read lock across `row_count_total`, inverting the
    /// publish -> catalog order: publish waited for the catalog write
    /// lock, BEGIN waited for the publish gate, forever. Deterministic
    /// via the publish pause hook: N = catalog `try_write` polls while
    /// the BEGIN thread sits at its blocking point.
    #[test]
    fn alter_publish_vs_begin_catalog_publish_order_no_deadlock() {
        use std::sync::Arc;

        let _serialize = crate::lock(&ALTER_PUBLISH_PAUSE_TEST_LOCK);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
            .expect("insert");

        arm_alter_publish_pause_for("t");
        let alter_engine = Arc::clone(&engine);
        let (alter_tx, alter_rx) = std::sync::mpsc::channel();
        let alter_thread = std::thread::spawn(move || {
            let r = alter_engine.execute("ALTER TABLE t ADD COLUMN c LONG");
            let _ = alter_tx.send(r.map(|_| ()));
        });
        // Wait (bounded) until the publish holds commit + publish gate.
        let waited = std::time::Instant::now();
        while !alter_publish_pause_reached() {
            assert!(
                waited.elapsed() < std::time::Duration::from_secs(20),
                "ALTER publish pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }

        let begin_engine = Arc::clone(&engine);
        let (begin_tx, begin_rx) = std::sync::mpsc::channel();
        let begin_thread = std::thread::spawn(move || {
            begin_engine.explicit_tx_begin(424_242);
            let _ = begin_tx.send(());
        });
        // Let the BEGIN thread reach its blocking point, then probe the
        // catalog lock: with the inversion it holds the catalog read
        // lock for the whole probe window; fixed, it dropped the lock
        // before counting and `try_write` succeeds at once.
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut polls: u64 = 0;
        let mut catalog_free = false;
        let probe_start = std::time::Instant::now();
        while probe_start.elapsed() < std::time::Duration::from_secs(2) {
            polls += 1;
            match engine.catalog().try_write() {
                Ok(_guard) => {
                    catalog_free = true;
                    break;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
        eprintln!(
            "alter_publish_vs_begin: catalog try_write polls N={polls} catalog_free={catalog_free}"
        );

        release_alter_publish_pause();
        let alter_result = alter_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("ALTER publish deadlocked against BEGIN (catalog/publish lock inversion)");
        alter_result.expect("ALTER executes after release");
        begin_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("BEGIN deadlocked against ALTER publish (catalog/publish lock inversion)");
        let _ = alter_thread.join();
        let _ = begin_thread.join();
        assert!(
            catalog_free,
            "BEGIN held the catalog lock across the publish-gate wait (N={polls} polls)"
        );
        engine.explicit_tx_rollback(424_242);
        assert_eq!(
            text_rows(&engine, "SELECT n, c FROM t ORDER BY n"),
            vec![vec![Some("1".into()), None], vec![Some("2".into()), None],],
            "ALTER published exactly once, rows intact"
        );
    }

    /// Round-2 regression: the catalog-view gather behind
    /// `SELECT ... FROM esuyo_table_info` used to hold the catalog
    /// read lock across `row_count_total()` / `partition_count()`,
    /// which take the publish gate (read) — the same inversion as
    /// BEGIN, reachable from any client catalog query while an ALTER
    /// publishes. Same paused publish as the BEGIN test above; N =
    /// catalog `try_write` polls while the gather thread is at its
    /// blocking point. Fixed: clone handles, drop the guard, count
    /// (re-resolving a handle retired by the swap), so the catalog
    /// stays free and the count comes from the live handle.
    #[test]
    fn alter_publish_vs_gather_table_info_catalog_publish_order_no_deadlock() {
        use std::sync::Arc;

        let _serialize = crate::lock(&ALTER_PUBLISH_PAUSE_TEST_LOCK);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE tg (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO tg VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
            .expect("insert");
        let before = crate::sql::catalog_meta::gather_table_info(&engine);
        assert_eq!(
            before.iter().find(|r| r.table == "tg").map(|r| r.row_count),
            Some(2),
            "sanity count before the paused publish"
        );

        arm_alter_publish_pause_for("tg");
        let alter_engine = Arc::clone(&engine);
        let (alter_tx, alter_rx) = std::sync::mpsc::channel();
        let alter_thread = std::thread::spawn(move || {
            let r = alter_engine.execute("ALTER TABLE tg ADD COLUMN c LONG");
            let _ = alter_tx.send(r.map(|_| ()));
        });
        let waited = std::time::Instant::now();
        while !alter_publish_pause_reached() {
            assert!(
                waited.elapsed() < std::time::Duration::from_secs(20),
                "ALTER publish pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }

        let gather_engine = Arc::clone(&engine);
        let (gather_tx, gather_rx) = std::sync::mpsc::channel();
        let gather_thread = std::thread::spawn(move || {
            let rows = crate::sql::catalog_meta::gather_table_info(&gather_engine);
            let got = rows
                .iter()
                .find(|r| r.table == "tg")
                .map(|r| (r.row_count, r.partition_count));
            let _ = gather_tx.send(got);
        });
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut polls: u64 = 0;
        let mut catalog_free = false;
        let probe_start = std::time::Instant::now();
        while probe_start.elapsed() < std::time::Duration::from_secs(2) {
            polls += 1;
            match engine.catalog().try_write() {
                Ok(_guard) => {
                    catalog_free = true;
                    break;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
        eprintln!(
            "alter_publish_vs_gather: catalog try_write polls N={polls} catalog_free={catalog_free}"
        );

        release_alter_publish_pause();
        let alter_result = alter_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect(
                "ALTER publish deadlocked against catalog gather (catalog/publish lock inversion)",
            );
        alter_result.expect("ALTER executes after release");
        let gathered = gather_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect(
                "catalog gather deadlocked against ALTER publish (catalog/publish lock inversion)",
            );
        let _ = alter_thread.join();
        let _ = gather_thread.join();
        assert!(
            catalog_free,
            "gather held the catalog lock across the publish-gate wait (N={polls} polls)"
        );
        assert_eq!(
            gathered.map(|(n, _)| n),
            Some(2),
            "gather must count the live handle after the swap, not 0 off the retired clone"
        );
    }

    /// #200 race, named direction: a COMPRESS that publishes
    /// between the DROP's leader-prebuild check and its publish
    /// must turn that partition into a rebuild (#192), not a
    /// metadata-only publish over a fresh compression manifest.
    /// Serialised deterministically: prebuild (builds nothing on
    /// the raw generation) -> COMPRESS TABLE -> apply the ALTER
    /// record (publish path only, no second prebuild).
    #[test]
    fn drop_prebuild_then_compress_then_apply_rebuilds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2), ('2026-12-11 12:00:00', 'A', 3.5, 3)",
            )
            .expect("insert");
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        let part_root = root.join("2026.12.11").join("t");
        let storage = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&storage),
            "setup: partition starts raw"
        );

        let handle = engine.lookup_table("t").expect("handle");
        let expected_version = handle.schema_version();
        let final_schema: Vec<ColumnDef> = handle
            .schema()
            .iter()
            .filter(|c| c.name != "px")
            .cloned()
            .collect();
        let ops = vec![AlterOp::DropColumn { id: 3 }];
        let txid = 777_001;
        leader_prebuild_alter(
            &engine,
            txid,
            "t",
            expected_version,
            &final_schema,
            None,
            &ops,
        )
        .expect("prebuild");
        assert!(
            !alter_tmp_dir(&part_root, txid).exists(),
            "uncompressed DROP prebuild must build nothing (#200)"
        );

        // COMPRESS publishes in the window between check and publish.
        engine
            .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
            .expect("compress");
        let compressed_storage = resolve_storage_dir(&part_root);
        assert!(
            crate::compression::generation_is_compressed(&compressed_storage),
            "setup: COMPRESS published a manifest"
        );
        let compressed_gen = crate::partition::live_generation_name(&part_root);

        apply_alter_table_record(
            &engine,
            txid,
            "t",
            expected_version,
            &final_schema,
            None,
            &ops,
            1,
        )
        .expect("apply DROP after racing COMPRESS");

        let live = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&live),
            "raced COMPRESS + DROP must publish a raw rebuilt generation"
        );
        assert_ne!(
            crate::partition::live_generation_name(&part_root),
            compressed_gen,
            "DROP must rebuild (flip) the generation COMPRESS published"
        );
        assert_eq!(
            text_rows(&engine, "SELECT sym, n FROM t ORDER BY n"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
                vec![Some("A".into()), Some("3".into())],
            ],
            "rows survive the raced COMPRESS + DROP"
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            text_rows(&engine, "SELECT count(*) FROM t"),
            vec![vec![Some("3".into())]],
            "reopen reads the rebuilt generation"
        );
    }

    /// #200 race, reverse order: a COMPRESS build that encoded the
    /// pre-DROP schema must not publish over a metadata-only DROP
    /// (which flipped no generation and rewrote no layout, so the
    /// gen/layout fences cannot see it). The publish-time schema
    /// identity recheck discards it with a retryable
    /// `SchemaChanged` instead of stranding a stale manifest.
    #[test]
    fn stale_compress_publish_after_metadata_drop_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2)",
            )
            .expect("insert");
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        let old_schema = engine.lookup_table("t").expect("handle").schema().to_vec();
        let gen_before = crate::partition::live_generation_name(&root.join("2026.12.11").join("t"));

        engine
            .execute("ALTER TABLE t DROP COLUMN px")
            .expect("metadata-only DROP on the raw generation");
        let part_root = root.join("2026.12.11").join("t");
        assert_eq!(
            crate::partition::live_generation_name(&part_root),
            gen_before,
            "raw DROP stays metadata-only: same live generation"
        );

        // The stale compress (pre-DROP schema) publishes now.
        let err = crate::compression::compress_partition_dir(
            &part_root,
            &old_schema,
            &crate::compression::CompressOptions::default(),
        )
        .expect_err("stale-schema COMPRESS publish must be refused");
        assert!(
            err.to_string()
                .contains("schema changed during compression"),
            "expected the schema-identity refusal, got: {err}"
        );
        let live = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&live),
            "refused COMPRESS must not strand a manifest over the new schema"
        );
        assert_eq!(
            text_rows(&engine, "SELECT sym, n FROM t ORDER BY n"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
            ]
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            text_rows(&engine, "SELECT count(*) FROM t"),
            vec![vec![Some("2".into())]]
        );
    }
}
