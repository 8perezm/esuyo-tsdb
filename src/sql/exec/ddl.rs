use super::*;

/// Tables a DDL plan must ACCESS EXCLUSIVE-lock before executing
/// (review N6), deduplicated, restricted to tables that exist
/// right now (missing targets keep the executor's own error and
/// never gain a lock row).
pub(super) fn ddl_lock_tables(engine: &crate::Engine, plan: &LogicalPlan) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let push_existing = |name: &str, out: &mut Vec<String>| {
        if engine.lookup_table(name).is_ok() && !out.iter().any(|t| t == name) {
            out.push(name.to_string());
        }
    };
    match plan {
        LogicalPlan::Drop { names, .. } => {
            for n in names {
                push_existing(n, &mut out);
            }
        }
        // Review N6: CREATE OR REPLACE replaces/drops an
        // existing table (same effect as DROP TABLE) and SEAL /
        // COMPRESS rewrite the table's partition layout; all take
        // ACCESS EXCLUSIVE against explicit FOR UPDATE/SHARE holders.
        LogicalPlan::Create {
            name,
            or_replace: true,
            ..
        }
        | LogicalPlan::CreateTableAs {
            name,
            or_replace: true,
            ..
        } => push_existing(name, &mut out),
        // #447: COMPRESS deliberately takes NO AccessExclusive lock:
        // it held one for the whole statement, so same-table INSERTs
        // to OTHER partitions waited the full encode (other tables'
        // writes already flowed). The encode is lock-free and the
        // publish revalidates fence/schema/rows under the commit
        // lock (concurrent changes discard the build with a
        // retryable SchemaChanged, which the standalone executor
        // retries); a racing DROP/ALTER still serializes on the
        // catalog/commit locks at publish. SEAL keeps its lock.
        LogicalPlan::Seal { table, .. } => push_existing(table, &mut out),
        LogicalPlan::Truncate { tables, .. } => {
            for t in tables {
                push_existing(t, &mut out);
            }
        }
        LogicalPlan::Alter(ap) => push_existing(&ap.table, &mut out),
        LogicalPlan::RenameTable { old, .. } => push_existing(old, &mut out),
        LogicalPlan::Vacuum { tables, full, .. } if *full => {
            if tables.is_empty() {
                for t in super::super::pg_compat::user_table_names(engine) {
                    push_existing(&t, &mut out);
                }
            } else {
                for t in tables {
                    push_existing(t, &mut out);
                }
            }
        }
        LogicalPlan::DropIndex { names, .. } => {
            let targets: Vec<String> = engine
                .all_indexes()
                .iter()
                .filter(|idx| names.iter().any(|n| n == &idx.def.name))
                .map(|idx| idx.def.table.clone())
                .collect();
            for t in &targets {
                push_existing(t, &mut out);
            }
        }
        _ => {}
    }
    // Canonical lock order (lockaudit-2, candidate k6): the caller
    // acquires ACCESS EXCLUSIVE locks in exactly this vector's order,
    // so multi-table DDL (TRUNCATE/DROP/VACUUM FULL) must take them in
    // table-name order regardless of statement order. Without this,
    // concurrent `TRUNCATE (a, b)` and `TRUNCATE (b, a)` form an AB-BA
    // cycle in the session lock manager and the deadlock detector
    // aborts a victim with 40P01 (proven live on a 3-node cluster).
    out.sort();
    out
}

pub(super) fn repl_create(
    engine: &crate::Engine,
    name: &str,
    schema: &[crate::types::ColumnDef],
    if_not_exists: bool,
    or_replace: bool,
    cluster_by: Option<&str>,
    primary_key: &[String],
    enforcement: &super::super::catalog_meta::EnforcementState,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    // Stable column ids for the WAL payload (empty for unkeyed
    // tables: the encoded record stays byte-identical to pre-keyed
    // builds — see `repl::record`).
    let pk_ids: Vec<u32> =
        super::super::keyed::primary_key_ids(schema, primary_key).ok_or_else(|| {
            Error::TypeError(format!(
                "PRIMARY KEY columns {primary_key:?} do not exist on table {name:?}"
            ))
        })?;
    // Declared UNIQUE constraints ride the same batch as secondary
    // unique-index records, so every node registers (and persists)
    // the identical enforcement definition atomically with the table.
    let unique_defs = unique_constraint_index_defs(name, enforcement);
    check_unique_constraint_names(
        engine,
        &unique_defs,
        if or_replace && engine.table_exists(name) {
            Some(name)
        } else {
            None
        },
    )?;
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        // Raft path: serialize plan->propose->ack on the write gate
        // (NOT repl_write_lock, which the state-machine apply task
        // needs; holding it across the async propose would deadlock).
        // The pipeline barrier additionally drains pipelined appends
        // (which do not take the write gate) and clears their
        // positional counters before the DDL proposes.
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
        rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
        let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
        if engine.table_exists(name) {
            if or_replace {
                let handle = engine.lookup_table(name)?;
                let tname = handle.name().to_string();
                entries.push(crate::repl::RecordKind::DropTable { name: tname });
            } else if if_not_exists {
                return Ok(QueryResult::Command {
                    tag: "CREATE TABLE".to_string(),
                    rows_affected: 0,
                });
            } else {
                return Err(Error::TableExists(name.to_string()));
            }
        }
        entries.push(crate::repl::RecordKind::CreateTable {
            name: name.to_string(),
            schema: schema.to_vec(),
            cluster_by: cluster_by.map(str::to_string),
            primary_key: pk_ids.clone(),
        });
        if let Some(rec) = engine.object_created_record(name) {
            entries.push(rec);
        }
        if !enforcement.is_empty() {
            entries.push(crate::repl::RecordKind::SetTableConstraints {
                table: name.to_string(),
                payload: enforcement.to_text(),
            });
        }
        for def in &unique_defs {
            entries.push(crate::repl::RecordKind::CreateIndex {
                name: def.name.clone(),
                definition: def.definition_sql(),
            });
        }
        check_token(cancel)?;
        rt.propose_blocking(entries)?;
        return Ok(QueryResult::Command {
            tag: "CREATE TABLE".to_string(),
            rows_affected: 0,
        });
    }
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    // One statement = one log record: OR REPLACE is Drop+Create in a
    // single Batch frame so a crash cannot leave the table dropped
    // without its replacement (or vice versa).
    let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
    if engine.table_exists(name) {
        if or_replace {
            let handle = engine.lookup_table(name)?;
            let tname = handle.name().to_string();
            entries.push(crate::repl::RecordKind::DropTable { name: tname });
        } else if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        } else {
            return Err(Error::TableExists(name.to_string()));
        }
    }
    // Canonical (catalog) name: the planner already lowercases unquoted
    // names; apply resolves case-insensitively either way.
    entries.push(crate::repl::RecordKind::CreateTable {
        name: name.to_string(),
        schema: schema.to_vec(),
        cluster_by: cluster_by.map(str::to_string),
        primary_key: pk_ids,
    });
    if let Some(rec) = engine.object_created_record(name) {
        entries.push(rec);
    }
    if !enforcement.is_empty() {
        entries.push(crate::repl::RecordKind::SetTableConstraints {
            table: name.to_string(),
            payload: enforcement.to_text(),
        });
    }
    for def in &unique_defs {
        entries.push(crate::repl::RecordKind::CreateIndex {
            name: def.name.clone(),
            definition: def.definition_sql(),
        });
    }
    let rec = engine.log_and_apply_batch_locked(entries)?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(QueryResult::Command {
        tag: "CREATE TABLE".to_string(),
        rows_affected: 0,
    })
}

/// Unique-index definitions registered on `table` (cloned out of
/// the registry so scans never hold its lock).
pub(super) fn unique_index_defs(
    engine: &crate::Engine,
    table: &str,
) -> Vec<super::super::indexes::IndexDef> {
    engine
        .indexes_for_table(table)
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect()
}

/// `ALTER TABLE` command result (rows_affected is not meaningful
/// for DDL; mirrors CREATE/DROP tags).
pub(super) fn alter_command() -> QueryResult {
    QueryResult::Command {
        tag: "ALTER TABLE".to_string(),
        rows_affected: 0,
    }
}

/// Optimistic-concurrency recheck (design §5.2): the catalog must
/// still be at the version the plan/pre-build was made against.
fn check_alter_version(engine: &crate::Engine, table: &str, expected: u64) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    if handle.schema_version() != expected {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} is at schema version {} (expected {expected}); retry the statement",
            handle.schema_version()
        )));
    }
    Ok(())
}

/// Execute a planned `ALTER TABLE` (design §§4.3/5.4, task B5).
/// The leader pre-builds unlocked first (INSERTs keep flowing;
/// build/conversion errors abort before any marker), then:
///
/// - manual WAL: `repl_write_lock` + version recheck +
///   `log_and_apply_batch_locked([AlterTable])` + ack wait;
/// - Raft: write gate + pipeline barrier + applied-through-log +
///   version recheck + `propose_blocking([AlterTable])` (SM apply
///   errors surface through the propose reply, as for CREATE/SEAL);
/// - standalone: `repl_write_lock` held whole-op (does not block
///   standalone INSERTs, which take only `commit_lock`), journal
///   marker fsynced before publish, deleted after.
pub(super) fn execute_alter(
    engine: &crate::Engine,
    plan: &AlterPlan,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if engine.matview_exists(&plan.table) {
        return Err(Error::WrongObjectType(format!(
            "{:?} is a materialized view; ALTER MATERIALIZED VIEW … RENAME TO is the only supported alteration",
            plan.table
        )));
    }
    if plan.repair_only {
        return execute_repair(engine, plan, cancel);
    }
    if plan.noop {
        // IF EXISTS on a missing table, identity retype, self-
        // rename column: nothing logged, no version bump (§4.2).
        return Ok(alter_command());
    }
    let handle = engine.lookup_table(&plan.table)?;
    // DELETE md §22.2: ALTER preserves row order/count, so committed
    // tombstones are carried into the rewritten generation by the
    // publish path (schema_alter.rs) — no refusal needed here.
    check_alter_version(engine, &plan.table, plan.expected_version)?;
    let old_enforcement = handle.enforcement();
    let enforcement_changed = plan.enforcement != old_enforcement;
    let txid = crate::schema_alter::next_alter_txid();
    let final_cluster_by = plan
        .final_cluster_by
        .map(|i| plan.final_schema[i as usize].name.clone());
    let kind = crate::repl::RecordKind::AlterTable {
        txid,
        table: plan.table.clone(),
        expected_version: plan.expected_version,
        final_schema: plan.final_schema.clone(),
        final_cluster_by: final_cluster_by.clone(),
        ops: plan.ops.clone(),
    };
    let prebuild = |engine: &crate::Engine| {
        crate::schema_alter::leader_prebuild_alter(
            engine,
            txid,
            &plan.table,
            plan.expected_version,
            &plan.final_schema,
            final_cluster_by.as_deref(),
            &plan.ops,
        )
    };
    let apply_now = |engine: &crate::Engine| {
        crate::schema_alter::apply_alter_table_record(
            engine,
            txid,
            &plan.table,
            plan.expected_version,
            &plan.final_schema,
            final_cluster_by.as_deref(),
            &plan.ops,
            u64::MAX, // leader/standalone: preflight already proved the table exists
        )
    };
    // Constraint changes ride the SAME batch as the schema change so
    // they apply atomically on the leader, on replay, and on followers.
    let mut entries = vec![kind.clone()];
    if enforcement_changed {
        entries.push(crate::repl::RecordKind::SetTableConstraints {
            table: plan.table.clone(),
            payload: plan.enforcement.to_text(),
        });
    }

    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        // The leader pre-build STAGES materialised symbols
        // (DEFAULT / USING outputs) at provisional ids
        // (base + position) without touching the live dictionary;
        // the tmp generations it bakes record those ids in a
        // `.alter-symbols` marker. Every node flushes its staged
        // symbols into the live dictionary at publish — after the
        // AlterTable record commits — verifying each lands on its
        // provisional id and fsyncing the dictionary before the
        // publish completes. It must therefore run with the write
        // path quiesced (gate + barrier on Raft, barrier + repl
        // write lock on manual replication): an unlocked pre-build
        // lets a concurrent new-symbol write take the next live
        // id on the leader between the pre-build's base snapshot
        // and publish, so the flush verification would (rightly)
        // fail instead of converging — and on followers, whose
        // base is their own live dictionary length, a drift the
        // leader did not take would diverge permanently. Build
        // errors still abort BEFORE the marker is logged/proposed,
        // just under the locks; the tradeoff is that writes wait
        // out the build.
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_alter_version(engine, &plan.table, plan.expected_version)?;
            // H1: validate under the write gate + barrier so no
            // concurrent writer can commit a violating row between
            // validation and enforcement becoming visible.
            super::super::constraints::validate_existing_alter(engine, &handle, plan)?;
            check_token(cancel)?;
            prebuild(engine)?;
            rt.propose_blocking(entries)?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_alter_version(engine, &plan.table, plan.expected_version)?;
        // H1: barrier + repl_write_lock drain all pipelined INSERTs and
        // hold new submissions until the ALTER's SetTableConstraints
        // has applied, so validating here is serialized with writes.
        super::super::constraints::validate_existing_alter(engine, &handle, plan)?;
        check_token(cancel)?;
        prebuild(engine)?;
        let rec = engine.log_and_apply_batch_locked(entries)?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }

    // Standalone: serialize vs other ALTERs/the apply layer with
    // the repl write lock held whole-op; the build runs under it
    // but NOT under commit_lock, so INSERTs keep flowing until
    // the brief publish.
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    check_alter_version(engine, &plan.table, plan.expected_version)?;
    prebuild(engine)?;
    // H1: hold the table's commit lock across validation, enforcement
    // publication and the handle swap. Concurrent standalone INSERTs
    // hold the same lock for their whole statement; one that validated
    // before the swap wakes up to a retired handle and fails
    // SchemaChanged, while a new statement sees either the new
    // enforcement on the old handle or the swapped handle that already
    // carries it.
    let _commit = handle.commit_guard();
    if handle.is_retired() {
        return Err(Error::SchemaChanged(format!(
            "table {:?} schema changed; retry the statement",
            handle.name()
        )));
    }
    check_alter_version(engine, &plan.table, plan.expected_version)?;
    super::super::constraints::validate_existing_alter(engine, &handle, plan)?;
    check_token(cancel)?;
    if handle.is_in_memory() {
        if enforcement_changed {
            super::super::constraints::publish_enforcement(
                engine,
                &plan.table,
                plan.enforcement.clone(),
            )?;
        }
        if let Err(e) = apply_now(engine) {
            if enforcement_changed {
                let _ = super::super::constraints::publish_enforcement(
                    engine,
                    &plan.table,
                    old_enforcement.clone(),
                );
            }
            return Err(e);
        }
        return Ok(alter_command());
    }
    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("disk ALTER without a database root".into()))?;
    let journal = crate::schema_alter::write_alter_journal(&root, &entries)?;
    // Apply the constraint state to the old handle (and its sidecar)
    // BEFORE the swap so the replacement handle inherits it atomically;
    // any failure restores the sidecar and removes the journal.
    if enforcement_changed {
        if let Err(e) = super::super::constraints::publish_enforcement(
            engine,
            &plan.table,
            plan.enforcement.clone(),
        ) {
            let restored = if enforcement_changed {
                super::super::constraints::publish_enforcement(
                    engine,
                    &plan.table,
                    old_enforcement.clone(),
                )
                .is_ok()
            } else {
                true
            };
            if restored {
                let _ = crate::schema_alter::delete_alter_journal(&journal);
            }
            return Err(e);
        }
    }
    // The journal is for crashes. A statement that REPORTS failure must
    // not take effect at the next open (a failed DROP COLUMN would
    // discard data written since), so once the publish rollback is
    // verified the journal goes too. A partly converted table keeps it
    // and is rolled forward at open.
    if let Err(e) = apply_now(engine) {
        if crate::schema_alter::alter_partitions_at_version(
            &root,
            &plan.table,
            plan.expected_version,
        ) {
            if let Err(je) = crate::schema_alter::delete_alter_journal(&journal) {
                engine.ban_writes(format!(
                    "failed ALTER rollback: journal delete failed: {je}"
                ));
            }
        }
        return Err(e);
    }
    if let Err(je) = crate::schema_alter::delete_alter_journal(&journal) {
        engine.ban_writes(format!("ALTER journal delete failed: {je}"));
    }
    Ok(alter_command())
}

/// Execute `ALTER TABLE <old> RENAME TO <new>` (design §4.8,
/// task B5): same three-mode marker flows as ALTER, with the
/// both-names preflight before any marker is written.
pub(super) fn execute_rename(
    engine: &crate::Engine,
    old: &str,
    new: &str,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if old.eq_ignore_ascii_case(new) {
        return Ok(alter_command());
    }
    if engine.matview_exists(old) {
        return execute_rename_matview(engine, old, new, cancel);
    }
    crate::types::validate_name(new)?;
    let handle = engine.lookup_table(old)?;
    if engine.table_exists(new) {
        return Err(Error::TableExists(new.to_string()));
    }
    let txid = crate::schema_alter::next_alter_txid();
    let kind = crate::repl::RecordKind::RenameTable {
        txid,
        table_id: handle.table_id(),
        old_name: handle.name().to_string(),
        new_name: new.to_string(),
    };
    let canonical_old = handle.name().to_string();
    let recheck = |engine: &crate::Engine| -> Result<()> {
        if engine.table_exists(new) {
            return Err(Error::TableExists(new.to_string()));
        }
        if !engine.table_exists(old) {
            return Err(Error::SchemaChanged(format!(
                "table {old:?} changed during RENAME; retry the statement"
            )));
        }
        if let Some(root) = engine_disk_root(engine) {
            crate::schema_alter::rename_preflight_fs(&root, &canonical_old, new)?;
        }
        Ok(())
    };

    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            recheck(engine)?;
            check_token(cancel)?;
            rt.propose_blocking(vec![kind])?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        recheck(engine)?;
        check_token(cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![kind])?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }

    // Standalone: repl lock whole-op, preflight, journal, apply.
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    recheck(engine)?;
    if handle.is_in_memory() {
        // Retarget index definitions BEFORE the rename apply: it
        // swaps handles via `remove_table(old)`, whose index cleanup
        // must find the definitions already pointing at `new`.
        engine.rename_indexes_for_table(&canonical_old, new);
        crate::schema_alter::apply_rename_table_record(
            engine,
            txid,
            kind_table_id(&kind),
            &canonical_old,
            new,
            u64::MAX, // standalone: preflight already proved the table exists
        )?;
        engine.matview_on_source_renamed(&canonical_old, new);
        engine.catalog_object_renamed(&canonical_old, new)?;
        engine.record_direct_schema_epochs(&kind)?;
        return Ok(alter_command());
    }
    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("disk RENAME without a database root".into()))?;
    let journal = crate::schema_alter::write_alter_journal(&root, std::slice::from_ref(&kind))?;
    // Retarget index definitions before the rename apply (see the
    // in-memory branch above for why the order matters).
    engine.rename_indexes_for_table(&canonical_old, new);
    match &kind {
        crate::repl::RecordKind::RenameTable {
            txid,
            table_id,
            old_name,
            new_name,
        } => {
            if let Err(e) = crate::schema_alter::apply_rename_table_record(
                engine,
                *txid,
                *table_id,
                old_name,
                new_name,
                u64::MAX, // standalone: preflight already proved the table exists
            ) {
                // As for ALTER: a reported failure must not replay.
                if crate::schema_alter::rename_fully_undone(&root, new_name) {
                    if let Err(je) = crate::schema_alter::delete_alter_journal(&journal) {
                        engine.ban_writes(format!(
                            "failed RENAME rollback: journal delete failed: {je}"
                        ));
                    }
                }
                return Err(e);
            }
        }
        _ => unreachable!("rename kind by construction"),
    }
    engine.matview_on_source_renamed(&canonical_old, new);
    engine.catalog_object_renamed(&canonical_old, new)?;
    engine.record_direct_schema_epochs(&kind)?;
    if let Err(je) = crate::schema_alter::delete_alter_journal(&journal) {
        engine.ban_writes(format!("RENAME journal delete failed: {je}"));
    }
    Ok(alter_command())
}

/// Build the replicated records for one `DROP TABLE` statement:
/// transitive dependent views/matviews first (leaves-first), then the
/// target tables. Validation runs before any record is created.
fn repl_drop_entries(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cascade: bool,
) -> Result<Vec<crate::repl::RecordKind>> {
    let mut handles: Vec<(String, Option<std::sync::Arc<TableHandle>>)> = Vec::new();
    for name in names {
        if engine.matview_exists(name) {
            return Err(Error::WrongObjectType(format!(
                "{name:?} is a materialized view; use DROP MATERIALIZED VIEW"
            )));
        }
        match engine.lookup_table(name) {
            Ok(handle) => handles.push((name.clone(), Some(handle))),
            Err(Error::TableNotFound(_)) if if_exists => handles.push((name.clone(), None)),
            Err(e) => return Err(e),
        }
    }
    let roots: Vec<String> = handles
        .iter()
        .filter_map(|(_, h)| h.as_ref().map(|h| h.name().to_string()))
        .collect();
    let dependents = engine.dependents_leaves_first(&roots);
    if !dependents.is_empty() && !cascade {
        return Err(Error::DependentObjects(format!(
            "cannot drop table {:?} because {} depend(s) on it; drop them first or use DROP TABLE … CASCADE",
            names.first().map(String::as_str).unwrap_or(""),
            dependents
                .iter()
                .map(super::super::matview::DependentRel::describe)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
    for dep in &dependents {
        match dep.kind {
            super::super::matview::DependentKind::View => {
                entries.push(crate::repl::RecordKind::DropView {
                    name: dep.name.clone(),
                });
            }
            super::super::matview::DependentKind::MatView => {
                entries.push(crate::repl::RecordKind::DropMatView {
                    name: dep.name.clone(),
                });
            }
        }
    }
    for (_, handle) in handles {
        if let Some(handle) = handle {
            entries.push(crate::repl::RecordKind::DropTable {
                name: handle.name().to_string(),
            });
        }
    }
    Ok(entries)
}

pub(super) fn repl_drop(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cascade: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
        rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
        let entries = repl_drop_entries(engine, names, if_exists, cascade)?;
        if !entries.is_empty() {
            check_token(cancel)?;
            rt.propose_blocking(entries)?;
        }
        return Ok(QueryResult::Command {
            tag: "DROP TABLE".to_string(),
            rows_affected: 0,
        });
    }
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    // Collect every drop first, then log the whole statement as one
    // Batch record (atomic: all tables or none after a crash).
    let entries = repl_drop_entries(engine, names, if_exists, cascade)?;
    if !entries.is_empty() {
        let rec = engine.log_and_apply_batch_locked(entries)?;
        engine.wait_ack_mode(rec.seq)?;
    }
    Ok(QueryResult::Command {
        tag: "DROP TABLE".to_string(),
        rows_affected: 0,
    })
}

pub(super) fn execute_create(
    engine: &crate::Engine,
    name: &str,
    schema: &[crate::types::ColumnDef],
    if_not_exists: bool,
    or_replace: bool,
    cluster_by: Option<&str>,
    primary_key: &[String],
    enforcement: &super::super::catalog_meta::EnforcementState,
) -> Result<QueryResult> {
    if engine.table_exists(name) {
        if or_replace {
            let handle = engine.lookup_table(name)?;
            remove_table_everywhere(engine, &handle)?;
        } else if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        } else {
            return Err(Error::TableExists(name.to_string()));
        }
    }
    // A prior DROP of this name may have deferred physical removal
    // (issue #240): resolve it (and retry the trash sweep) so this
    // CREATE starts from a fresh directory, never the old files.
    engine.resolve_pending_drop_for_create(name)?;
    let handle = engine.make_table_handle_cluster_pk(
        name.to_string(),
        schema.to_vec(),
        cluster_by.map(str::to_string),
        primary_key.to_vec(),
    )?;
    if !engine.register_table(handle) {
        if if_not_exists || or_replace {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        }
        return Err(Error::TableExists(name.to_string()));
    }
    // Durability ack point (mirrors replicated `CreateTable` apply in
    // `repl/apply.rs`): materialise the empty epoch partition before
    // reporting success, so an acknowledged CREATE with zero rows is
    // discoverable after reopen/snapshot/backup. On failure roll back
    // catalog + partial partitions + `.cluster` so a failed CREATE is
    // never acked and leaves no half-created table behind.
    let handle = match engine.lookup_table(name) {
        Ok(h) => h,
        Err(e) => {
            engine.remove_table(name);
            return Err(e);
        }
    };
    if let Err(e) = handle.ensure_epoch_partition() {
        let _ = remove_table_everywhere(engine, &handle);
        return Err(e);
    }
    // Persist the PRIMARY KEY config (`<root>/<table>.primarykey`,
    // stable column ids) with the same durability point as the
    // epoch partition: a failed write rolls the CREATE back so an
    // acknowledged keyed CREATE always reopens keyed.
    let pk_ids: Vec<u32> = super::super::keyed::primary_key_ids(handle.schema(), primary_key)
        .ok_or_else(|| {
            Error::TypeError(format!("PRIMARY KEY columns {primary_key:?} do not exist"))
        })?;
    if !pk_ids.is_empty() {
        if let Some(root) = engine.root() {
            if let Err(e) = super::super::keyed::write_primary_key_file(root, name, &pk_ids) {
                let _ = remove_table_everywhere(engine, &handle);
                return Err(e);
            }
        }
    }
    // Standalone DDL never goes through `apply_log_record`, so persist the
    // generation it established explicitly. OR REPLACE first wiped the old
    // generation, which must be recorded too.
    if or_replace {
        engine.record_direct_schema_epochs(&crate::repl::RecordKind::DropTable {
            name: name.to_string(),
        })?;
    }
    // Publish the enforcement state (live handle + `<table>.constraints`
    // sidecar) before acknowledging the CREATE, with the same rollback
    // discipline as the PK file write.
    if !enforcement.is_empty() {
        if let Err(e) =
            super::super::constraints::publish_enforcement(engine, name, enforcement.clone())
        {
            let _ = remove_table_everywhere(engine, &handle);
            return Err(e);
        }
    }
    // Register the declared UNIQUE constraints as secondary unique
    // indexes (persisted under `.indexes/`, rebuilt/validated from
    // the data like any CREATE UNIQUE INDEX). A failure rolls the
    // whole CREATE back so an acknowledged table never silently
    // lacks a declared constraint.
    {
        let unique_defs = unique_constraint_index_defs(name, enforcement);
        if let Err(e) = check_unique_constraint_names(engine, &unique_defs, None) {
            let _ = remove_table_everywhere(engine, &handle);
            return Err(e);
        }
        let mut registered: Vec<String> = Vec::new();
        for def in &unique_defs {
            match engine.store_index(def) {
                Ok(_) => registered.push(def.name.clone()),
                Err(e) => {
                    for n in &registered {
                        engine.remove_index(n);
                    }
                    let _ = remove_table_everywhere(engine, &handle);
                    return Err(e);
                }
            }
        }
    }
    engine.record_direct_schema_epochs(&crate::repl::RecordKind::CreateTable {
        name: name.to_string(),
        schema: schema.to_vec(),
        cluster_by: cluster_by.map(str::to_string),
        primary_key: pk_ids,
    })?;
    engine.note_object_created(name)?;
    Ok(QueryResult::Command {
        tag: "CREATE TABLE".to_string(),
        rows_affected: 0,
    })
}

fn remove_table_everywhere(engine: &crate::Engine, handle: &TableHandle) -> Result<()> {
    if !handle.is_in_memory() {
        if let Some(root) = engine.backend().root() {
            let root = root.to_path_buf();
            handle.remove_disk_partitions(&root)?;
        }
    }
    if let Some(root) = engine.root() {
        super::super::constraints::remove_constraints_file(root, handle.name());
    }
    engine.remove_table(handle.name());
    Ok(())
}

pub(super) fn execute_drop(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cascade: bool,
) -> Result<QueryResult> {
    // Validate everything before mutating anything (2BP01 refusal
    // and matview-name refusal must leave the catalog untouched).
    let mut handles: Vec<(String, Option<std::sync::Arc<TableHandle>>)> = Vec::new();
    for name in names {
        if engine.matview_exists(name) {
            return Err(Error::WrongObjectType(format!(
                "{name:?} is a materialized view; use DROP MATERIALIZED VIEW"
            )));
        }
        match engine.lookup_table(name) {
            Ok(handle) => handles.push((name.clone(), Some(handle))),
            Err(Error::TableNotFound(_)) if if_exists => handles.push((name.clone(), None)),
            Err(e) => return Err(e),
        }
    }
    let roots: Vec<String> = handles
        .iter()
        .filter_map(|(_, h)| h.as_ref().map(|h| h.name().to_string()))
        .collect();
    let dependents = engine.dependents_leaves_first(&roots);
    if !dependents.is_empty() && !cascade {
        return Err(Error::DependentObjects(format!(
            "cannot drop table {:?} because {} depend(s) on it; drop them first or use DROP TABLE … CASCADE",
            names.first().map(String::as_str).unwrap_or(""),
            dependents
                .iter()
                .map(super::super::matview::DependentRel::describe)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    if cascade {
        // Leaves-first: dependent views/matviews go before anything
        // they depend on (registry + catalog + physical files).
        for dep in &dependents {
            match dep.kind {
                super::super::matview::DependentKind::View => {
                    engine.remove_view(&dep.name);
                }
                super::super::matview::DependentKind::MatView => {
                    engine.apply_drop_matview(&dep.name)?;
                }
            }
        }
    }
    for (_name, handle) in handles {
        if let Some(handle) = handle {
            // Fence (#382 follow-up): removal/retirement waits out
            // a DELETE/UPDATE commit closure holding
            // seal_publish (recheck -> flips), so the parked writer
            // commits Ok and the DROP then removes the published
            // state serially. Held only across the removal itself,
            // which takes no delete/commit/seal locks — no lock
            // order inversion, no deadlock.
            {
                let _seal_pub = crate::cluster::seal_publish_guard();
                remove_table_everywhere(engine, &handle)?;
            }
            engine.catalog_object_dropped(handle.name())?;
            engine.record_direct_schema_epochs(&crate::repl::RecordKind::DropTable {
                name: handle.name().to_string(),
            })?;
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP TABLE".to_string(),
        rows_affected: 0,
    })
}

/// CREATE TABLE AS execution: evaluate the source query, derive the
/// storage schema from its output names/types (explicit column names
/// rename positionally), load the rows into a staging table
/// (`__ctas_<pid>_<n>`), then publish by renaming the staging table
/// into place — the rename is the commit point, so a crash at any
/// earlier boundary leaves the final name untouched (an OR REPLACE
/// target keeps its old contents) and the staging orphan is removed
/// by discovery at next open. On replicated nodes the publish
/// (`DropTable`/`DropView` of the replaced name, when replacing,
/// plus the `RenameTable`) rides ONE Batch frame/entry, so it is
/// atomic on the leader, after restart replay, and on followers.
/// Residual window (standalone OR REPLACE only): the old table is
/// dropped immediately before the rename; a crash exactly between
/// the two loses the old table rather than publishing a partial
/// new one (see USER-GUIDE).
pub(super) fn execute_create_table_as(
    engine: &crate::Engine,
    name: &str,
    if_not_exists: bool,
    or_replace: bool,
    cluster_by: Option<&str>,
    explicit_columns: Option<&[String]>,
    query: &QueryPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let final_table: Option<String> = engine.lookup_table(name).ok().map(|h| h.name().to_string());
    let final_view = engine.view_exists(name);
    if (final_table.is_some() || final_view) && !or_replace {
        if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE AS".to_string(),
                rows_affected: 0,
            });
        }
        return Err(Error::TableExists(name.to_string()));
    }
    let rs = execute_query(engine, query, dict, now_ns, stats)?;
    if rs.column_types.len() != rs.column_names.len() {
        return Err(Error::TypeError(
            "CREATE TABLE AS: source query has no result types".into(),
        ));
    }
    let mut col_names = rs.column_names.clone();
    if let Some(explicit) = explicit_columns {
        if explicit.len() != col_names.len() {
            return Err(Error::TypeError(format!(
                "CREATE TABLE AS specifies {} column names for {} query columns",
                explicit.len(),
                col_names.len()
            )));
        }
        col_names = explicit.to_vec();
    }
    let mut schema: Vec<ColumnDef> = Vec::with_capacity(col_names.len());
    for (i, (col_name, ty)) in col_names.iter().zip(rs.column_types.iter()).enumerate() {
        let storage_ty = ty.to_column_type().ok_or_else(|| {
            Error::TypeError(format!(
                "CREATE TABLE AS: cannot derive a storage type for column {col_name:?} ({ty})"
            ))
        })?;
        let typmod = matview_column_typmod(*ty, storage_ty);
        schema.push(ColumnDef {
            name: col_name.clone(),
            ty: storage_ty,
            id: i as u32 + 1,
            default: None,
            typmod,
        });
    }
    crate::types::validate_schema(&schema)?;
    let replicated = repl_wal_ready(engine)?;
    let staging = format!(
        "{}_{}_{}",
        super::super::keyed::CTAS_STAGING_PREFIX,
        std::process::id(),
        CTAS_STAGING_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    if replicated {
        repl_create(
            engine,
            &staging,
            &schema,
            false,
            false,
            cluster_by,
            &[],
            &super::super::catalog_meta::EnforcementState::default(),
            stats.cancel_token(),
        )?;
    } else {
        execute_create(
            engine,
            &staging,
            &schema,
            false,
            false,
            cluster_by,
            &[],
            &super::super::catalog_meta::EnforcementState::default(),
        )?;
    }
    let handle = engine.lookup_table(&staging)?;
    let target_indexes: Vec<usize> = (0..schema.len()).collect();
    let mut builder = PartitionedColumns::new_with_sequences(
        handle.schema().to_vec(),
        &target_indexes,
        handle.designated_ts_index(),
        Some(engine.sequences()),
    );
    let rows = rs.rows();
    let inserted = rows.len() as u64;
    let load_step = (|| -> Result<()> {
        for row in &rows {
            let scalars: Vec<RawScalar<'_>> = row
                .iter()
                .enumerate()
                .map(|(j, v)| RawScalar::from_value_for_def(v, &schema[j]))
                .collect();
            builder.push_row(&scalars)?;
        }
        append_partitioned(
            engine,
            &handle,
            builder.take_partitions(),
            stats.cancel_token(),
        )?;
        Ok(())
    })();
    if let Err(e) = load_step {
        // Best effort: remove the staging table now; anything left
        // is a discovery-cleaned orphan after restart.
        if replicated {
            let _ = repl_drop(
                engine,
                std::slice::from_ref(&staging),
                true,
                false,
                stats.cancel_token(),
            );
        } else {
            let _ = execute_drop(engine, std::slice::from_ref(&staging), true, false);
        }
        return Err(e);
    }
    // Publish: rename staging into place (the commit point).
    if replicated {
        let staging_handle = engine.lookup_table(&staging)?;
        super::super::keyed::capture_begin();
        if or_replace {
            if let Some(final_name) = &final_table {
                super::super::keyed::capture_push(crate::repl::RecordKind::DropTable {
                    name: final_name.clone(),
                });
            }
            if final_view {
                super::super::keyed::capture_push(crate::repl::RecordKind::DropView {
                    name: name.to_string(),
                });
            }
        }
        super::super::keyed::capture_push(crate::repl::RecordKind::RenameTable {
            txid: crate::schema_alter::next_alter_txid(),
            table_id: staging_handle.table_id(),
            old_name: staging.clone(),
            new_name: name.to_string(),
        });
        flush_record_capture(engine, stats.cancel_token())?;
    } else {
        batch_fault_checkpoint(BATCH_FAULT_BEFORE_LOG)?;
        if or_replace {
            if final_view {
                engine.remove_view(name);
            }
            if final_table.is_some() {
                execute_drop(engine, &[name.to_string()], false, false)?;
            }
        }
        execute_rename(engine, &staging, name, stats.cancel_token())?;
        batch_fault_after_log()?;
    }
    Ok(QueryResult::Command {
        tag: "CREATE TABLE AS".to_string(),
        rows_affected: inserted,
    })
}

/// TRUNCATE execution: the ordinary whole-table DELETE machinery
/// (tombstones on disk, filtered publish in memory — physical rows
/// are reclaimed by VACUUM), per table, plus `RESTART IDENTITY`
/// serial resets. On replicated nodes the DELETE commits replicate
/// normally; the sequence reset is a local `setval` whose `SeqOp`
/// rides the next leader commit (see USER-GUIDE).
pub(super) fn execute_truncate(
    engine: &crate::Engine,
    tables: &[String],
    restart_identity: bool,
    if_exists: bool,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let mut total: u64 = 0;
    // #688 F5 (same shape): tables truncated earlier in this
    // statement stay truncated, so a retry-safe failure on a later
    // table reports 40003, never a retry-inviting code.
    let wrap_truncate_failure = |done: usize, e: Error| -> Error {
        if done > 0
            && matches!(
                e,
                Error::SchemaChanged(_)
                    | Error::Cancelled(_)
                    | Error::NotLeader(_)
                    | Error::ReadOnlyReplica(_)
                    | Error::LockNotAvailable(_)
                    | Error::DeadlockDetected(_)
            )
        {
            Error::OutcomeUnknown(format!(
                "{done} table(s) already truncated by this statement before it \
                 failed ({e}); check the tables before retrying"
            ))
        } else {
            e
        }
    };
    for (done, name) in tables.iter().enumerate() {
        truncate_pause_checkpoint(done as u64);
        let handle = match engine.lookup_table(name) {
            Ok(h) => h,
            Err(Error::TableNotFound(_)) if if_exists => continue,
            Err(e) => return Err(wrap_truncate_failure(done, e)),
        };
        let schema = handle.schema().to_vec();
        // Signal in-flight writers that the table contents are being
        // replaced (review N2): their commit recheck observes
        // the generation bump and aborts with retryable 40001.
        // Fence (#382 follow-up): the bump itself takes
        // `seal_publish_guard`, which a DELETE/UPDATE commit closure
        // holds from its recheck through its flips — so the bump
        // either lands before that recheck (writer fails
        // pre-marker, correctly retryable) or waits out the whole
        // publication (writer commits; the bump is serial-after).
        // The guard is held only across the bump counter write —
        // never while waiting on delete/commit locks — so the
        // lock order (delete -> commit -> seal_publish) cannot
        // invert or deadlock; the inner whole-table DELETE below
        // takes seal_publish itself in its closure.
        {
            let _seal_pub = crate::cluster::seal_publish_guard();
            handle.bump_layout_generation();
        }
        let result = execute_delete(
            engine,
            name,
            None,
            &BTreeSet::new(),
            &[],
            dict,
            now_ns,
            stats,
            true,
        )
        .map_err(|e| wrap_truncate_failure(done, e))?;
        if let QueryResult::Command { rows_affected, .. } = result {
            total += rows_affected;
        }
        // The keyed index was rebuilt from the post-delete rows under
        // the delete lock inside execute_delete (standalone) or by the
        // delete apply path (replicated); no post-return clear is
        // needed and clearing here would race concurrent keyed appends.
        // In-place content replacement (review N2): an
        // explicit block that wrote this table before the TRUNCATE
        // must not COMMIT silently against the truncated state, so the
        // layout generation is bumped again now that the contents have
        // really been replaced (merge of fix/owndata2 with main: main's
        // post-delete bump kept, main's pk_index().clear() dropped).
        // Same seal_publish fence as the pre-bump above.
        {
            let _seal_pub = crate::cluster::seal_publish_guard();
            handle.bump_layout_generation();
        }
        if restart_identity {
            for def in &schema {
                if let Some(ColumnDefault::NextVal(seq_id)) = def.default {
                    engine
                        .sequences()
                        .set_value(seq_id, 1, false, def.ty)
                        .map_err(|e| wrap_truncate_failure(done + 1, e))?;
                }
            }
        }
    }
    Ok(QueryResult::Command {
        tag: "TRUNCATE TABLE".to_string(),
        rows_affected: total,
    })
}

/// CREATE VIEW execution: standalone stores the definition locally;
/// replicated nodes propose one `CreateView` record (kinds 27/28 —
/// older binaries refuse them as `CorruptLog`, see USER-GUIDE) and
/// apply stores it on every node.
pub(super) fn execute_create_view(
    engine: &crate::Engine,
    name: &str,
    query_sql: &str,
    columns: &[String],
    or_replace: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if engine.table_exists(name) {
        return Err(Error::TableExists(name.to_string()));
    }
    if engine.view_exists(name) && !or_replace {
        return Err(Error::TableExists(name.to_string()));
    }
    // R5-3: the explicit column list rides along as a leading
    // comment header in the stored/replicated SQL text.
    let stored_sql = crate::Engine::encode_view_columns_sql(columns, query_sql);
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = crate::repl::RecordKind::CreateView {
            name: name.to_string(),
            query: stored_sql.clone(),
        };
        let mut records = vec![record];
        if let Some(rec) = engine.object_created_record(name) {
            records.push(rec);
        }
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "CREATE VIEW".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        engine.store_view(name, &stored_sql)?;
        engine.note_object_created(name)?;
    }
    Ok(QueryResult::Command {
        tag: "CREATE VIEW".to_string(),
        rows_affected: 0,
    })
}

/// DROP VIEW execution (see [`execute_create_view`] for the
/// replication shape). Missing views error unless `IF EXISTS`.
pub(super) fn execute_drop_view(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let existing: Vec<String> = names
        .iter()
        .filter(|n| engine.view_exists(n))
        .cloned()
        .collect();
    if existing.len() != names.len() && !if_exists {
        let missing = names
            .iter()
            .find(|n| !engine.view_exists(n))
            .expect("lengths differ");
        return Err(Error::TableNotFound(format!(
            "view {missing:?} does not exist"
        )));
    }
    if repl_wal_ready(engine)? && !existing.is_empty() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let records: Vec<crate::repl::RecordKind> = existing
            .iter()
            .map(|n| crate::repl::RecordKind::DropView { name: n.clone() })
            .collect();
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "DROP VIEW".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        for name in &existing {
            engine.remove_view(name);
            engine.catalog_object_dropped(name)?;
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP VIEW".to_string(),
        rows_affected: 0,
    })
}

/// CREATE FUNCTION execution: standalone stores the definition
/// locally; replicated nodes propose one `CreateFunction` record
/// (kind 29 — older binaries refuse it as `CorruptLog`, see
/// USER-GUIDE) and apply stores it on every node. Mirrors
/// [`execute_create_view`].
pub(super) fn execute_create_function(
    engine: &crate::Engine,
    func: &super::super::udf::UserFunction,
    or_replace: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if let Some(existing) = engine.user_function_by_signature(&func.name, &func.arg_types()) {
        if !or_replace {
            return Err(Error::TableExists(format!(
                "function {} already exists",
                func.signature()
            )));
        }
        if !existing.ret.same_identity(&func.ret) {
            return Err(Error::TypeError(format!(
                "cannot change return type of existing function {}",
                existing.signature()
            )));
        }
    }
    // Never log (or persist) a definition that does not
    // round-trip: apply re-parses the rendered text on every
    // node, and an un-replayable kind-29 record poisons the
    // leader and bricks the data directory at open (review F1).
    // `plan_create_function` already checks via `from_ast`; this
    // is the defence-in-depth gate immediately before logging.
    func.check_roundtrip()?;
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = crate::repl::RecordKind::CreateFunction {
            name: func.name.clone(),
            definition: func.definition_sql.clone(),
        };
        let mut records = vec![record];
        if let Some(rec) = engine.object_created_record(&format!("func:{}", func.name)) {
            records.push(rec);
        }
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "CREATE FUNCTION".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        engine.store_user_function(func)?;
        engine.note_object_created(&format!("func:{}", func.name))?;
    }
    Ok(QueryResult::Command {
        tag: "CREATE FUNCTION".to_string(),
        rows_affected: 0,
    })
}

/// DROP FUNCTION execution (see [`execute_create_function`] for
/// the replication shape). Targets are resolved to concrete
/// overloads first (a signature-less target resolves only when
/// the overload is unique, as in PostgreSQL) and *all*
/// existence/dependency checks run before anything is dropped:
/// dropping a function a view (or another function body)
/// mentions is refused, with or without CASCADE.
pub(super) fn execute_drop_function(
    engine: &crate::Engine,
    targets: &[(String, Option<Vec<SqlType>>)],
    if_exists: bool,
    cascade: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let mut resolved: Vec<super::super::udf::UserFunction> = Vec::new();
    for (name, arg_types) in targets {
        match arg_types {
            Some(tys) => match engine.user_function_by_signature(name, tys) {
                Some(f) => resolved.push(f),
                None => {
                    if !if_exists {
                        let sig_types: Vec<String> = tys
                            .iter()
                            .map(|t| super::super::udf::sql_type_name(*t))
                            .collect();
                        return Err(Error::UndefinedFunction(format!(
                            "function {name}({}) does not exist",
                            sig_types.join(", ")
                        )));
                    }
                }
            },
            None => {
                let overloads = engine.user_functions_named(name);
                match overloads.len() {
                    0 => {
                        if !if_exists {
                            return Err(Error::UndefinedFunction(format!(
                                "function {name} does not exist"
                            )));
                        }
                    }
                    1 => resolved.push(overloads.into_iter().next().expect("len 1")),
                    _ => {
                        return Err(Error::TypeError(format!(
                            "function {name} is not unique (specify the argument types to drop \
                             one overload, or drop each overload by signature)"
                        )));
                    }
                }
            }
        }
    }
    for func in &resolved {
        if let Some(dep) = engine.function_dependent(func, &resolved) {
            let cascade_note = if cascade {
                " (CASCADE cannot drop dependents automatically; drop the dependent first)"
            } else {
                " (hint: drop the dependent object first)"
            };
            return Err(Error::DependentColumn(format!(
                "cannot drop function {} because {dep} depends on it{cascade_note}",
                func.signature()
            )));
        }
    }
    if repl_wal_ready(engine)? && !resolved.is_empty() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let records: Vec<crate::repl::RecordKind> = resolved
            .iter()
            .map(|f| crate::repl::RecordKind::DropFunction {
                name: f.name.clone(),
                signature: f.signature_types(),
            })
            .collect();
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "DROP FUNCTION".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        for func in &resolved {
            engine.remove_user_function(&func.name, &func.arg_types());
            engine.catalog_object_dropped(&format!("func:{}", func.name))?;
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP FUNCTION".to_string(),
        rows_affected: 0,
    })
}

/// CREATE INDEX execution: mirrors [`execute_create_view`]
/// (standalone stores the definition locally; replicated nodes
/// propose one kind-31 `CreateIndex` record and apply stores it on
/// every node). UNIQUE definitions are validated against live
/// data *before* anything is logged or stored, under the table's
/// delete+commit locks (the same pair INSERT/UPDATE take), so a
/// violating dataset can never enter the log. Derived structures
/// build after the definition is durable: single-column SYMBOL
/// indexes eagerly build `.gidx` per partition (background-style
/// for standalone; the table stays readable — no table lock is
/// taken during the build scan itself, and `.gidx` builds are
/// idempotent), other indexes build their entry caches lazily on
/// first use (see `super::indexes`).
pub(super) fn execute_create_index(
    engine: &crate::Engine,
    def: &super::super::indexes::IndexDef,
    if_not_exists: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let tag = || QueryResult::Command {
        tag: "CREATE INDEX".to_string(),
        rows_affected: 0,
    };
    if engine.index_exists(&def.name)
        || engine.table_exists(&def.name)
        || engine.view_exists(&def.name)
    {
        if if_not_exists {
            return Ok(tag());
        }
        return Err(Error::TableExists(def.name.clone()));
    }
    // Round-trip gate (mirrors CREATE FUNCTION): never log or
    // persist a definition apply cannot re-parse.
    let rendered = def.definition_sql();
    let parsed = super::super::indexes::IndexDef::parse_definition(&rendered)?;
    if parsed != *def {
        return Err(Error::TypeError(format!(
            "index definition {rendered:?} does not round-trip"
        )));
    }
    let handle = engine.lookup_table(&def.table)?;
    let _delete_guard = handle.delete_guard(cancel)?;
    let _commit_guard = handle.commit_guard();
    check_token(cancel)?;
    if def.unique {
        super::super::indexes::validate_existing_unique(engine, def)?;
    }
    if repl_wal_ready(engine)? {
        // The apply of CreateIndex is non-append and therefore waits
        // for background seals to settle; the seal worker's publish
        // needs this commit guard, so holding it across the log apply
        // (or Raft proposal) would deadlock (seal publish <-> settle
        // wait). The delete guard stays held, fencing writers.
        drop(_commit_guard);
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let record = crate::repl::RecordKind::CreateIndex {
            name: def.name.clone(),
            definition: rendered,
        };
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(vec![record])?;
            return Ok(tag());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![record])?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        // `store_index` schedules the background build (sidecar /
        // `.gidx` per partition); the table stays readable and
        // writable while it runs.
        engine.store_index(def)?;
    }
    Ok(tag())
}

/// DROP INDEX execution (see [`execute_create_index`] for the
/// replication shape). Missing indexes error unless `IF EXISTS`;
/// all existence checks run before anything is dropped.
pub(super) fn execute_drop_index(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let existing: Vec<String> = names
        .iter()
        .filter(|n| engine.index_exists(n))
        .cloned()
        .collect();
    if existing.len() != names.len() && !if_exists {
        let missing = names
            .iter()
            .find(|n| !engine.index_exists(n))
            .expect("lengths differ");
        return Err(Error::TableNotFound(format!(
            "index {missing:?} does not exist"
        )));
    }
    if repl_wal_ready(engine)? && !existing.is_empty() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let records: Vec<crate::repl::RecordKind> = existing
            .iter()
            .map(|n| crate::repl::RecordKind::DropIndex { name: n.clone() })
            .collect();
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier =
                rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
            rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
            check_token(cancel)?;
            rt.propose_blocking(records)?;
            return Ok(QueryResult::Command {
                tag: "DROP INDEX".to_string(),
                rows_affected: 0,
            });
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        let rec = engine.log_and_apply_batch_locked(records)?;
        engine.wait_ack_mode(rec.seq)?;
    } else {
        for name in &existing {
            engine.remove_index(name);
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP INDEX".to_string(),
        rows_affected: 0,
    })
}

pub(crate) fn truncate_column(col: &mut ColumnData, len: usize) {
    match col {
        ColumnData::Bool(v) => v.truncate(len),
        ColumnData::Short(v) => v.truncate(len),
        ColumnData::Int(v) => v.truncate(len),
        ColumnData::Long(v) => v.truncate(len),
        ColumnData::Real(v) => v.truncate(len),
        ColumnData::Float(v) => v.truncate(len),
        ColumnData::SymbolStr(v) => v.truncate(len),
        ColumnData::Symbol(v) => v.truncate(len),
        ColumnData::Timestamp(v) => v.truncate(len),
        ColumnData::Numeric8(v) => v.truncate(len),
        ColumnData::Numeric16(v) => v.truncate(len),
        ColumnData::NumericVar(v) => v.truncate(len),
        ColumnData::Uuid(v) => v.truncate(len),
    }
}

/// Resolve INSERT target columns against a schema (shared by the old
/// planner path and the fast literal path).
pub(crate) fn resolve_target_indexes(
    schema: &[ColumnDef],
    target_columns: Option<&[String]>,
) -> Result<Vec<usize>> {
    match target_columns {
        Some(columns) => {
            let mut indexes = Vec::with_capacity(columns.len());
            let mut seen = HashSet::new();
            for name in columns {
                let idx = schema
                    .iter()
                    .position(|c| c.name == *name || c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| Error::UnknownColumn(name.clone()))?;
                if !seen.insert(idx) {
                    return Err(Error::TypeError(format!(
                        "column {name:?} listed twice in INSERT"
                    )));
                }
                indexes.push(idx);
            }
            Ok(indexes)
        }
        None => Ok((0..schema.len()).collect()),
    }
}

pub(super) fn rename_output_columns(cols: &mut [CombinedColumn], aliases: &[String]) -> Result<()> {
    if aliases.len() > cols.len() {
        return Err(Error::TypeError(format!(
            "table alias has {} column names for {} columns",
            aliases.len(),
            cols.len()
        )));
    }
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.name = alias.clone();
    }
    Ok(())
}
