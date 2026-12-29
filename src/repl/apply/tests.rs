use std::sync::mpsc;
use std::time::Duration;

use super::*;
use crate::repl::state::{ReplConfig, ReplMode, ReplState};
use crate::{Engine, EngineOptions};

/// Serializes the checkpoint tests below that arm process-global
/// fault/hook state (`CHECKPOINT_PAUSE_HOOK`, the epoch-marker
/// fault, the deferred-sync fault): two of them failed once each
/// in the same gate run (`checkpoint_worker_certifies_only_sampled_prefix`
/// timing out waiting for its worker to park, and
/// `checkpointed_bit_rot_detected_by_verify_table_and_reopen`
/// failing at open) while a sibling checkpoint test held one of
/// those globals. The hook itself is root-keyed, but the fault
/// switches are plain statics, so the tests that arm any of them
/// (or checkpoint while another arms one) must not overlap.
/// `chunked_delete_marker_replay_survives_split_watermark` is in
/// the set for the same reason: with the epoch-marker fault armed
/// by a sibling, its marker checkpoint persists nothing.
static CHECKPOINT_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Regression test for the finisher/barrier deadlock that hung
/// `backup_snapshot` under snapshot load (traced cycle: a
/// chunked-DELETE shipper finished its first ticket, its
/// finisher wrapper blocked re-acquiring the submit lock to
/// clear idle counters, and the snapshot barrier — holding the
/// submit lock while draining `in_flight` to zero — waited on
/// the shipper's remaining tickets, finishable only by the
/// blocked shipper thread). The interleaving is forced
/// deterministically: the shipper submits three tickets, then
/// finishes them (via the production `pipeline_finish_insert`)
/// while this thread holds the submit lock exactly as a
/// draining barrier does. With the fix the finishes complete
/// under the held lock; without it the first finish blocks and
/// the test fails on timeout (loudly, without hanging).
#[test]
fn pipeline_finisher_never_blocks_on_submit_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "finisher-deadlock-test".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let wal = state.wal().expect("leader WAL open");

    let (submitted_tx, submitted_rx) = mpsc::channel::<Vec<u64>>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (finished_tx, finished_rx) = mpsc::channel::<u64>();
    let shipper = {
        let engine = Arc::clone(&engine);
        let state = Arc::clone(&state);
        let wal = Arc::clone(&wal);
        std::thread::Builder::new()
            .name("finisher-test-shipper".to_string())
            .spawn(move || {
                // Submit three tickets the way the chunked-DELETE
                // shipper does: submit lock held across the submit
                // loop, released before finishing.
                let mut records = Vec::new();
                {
                    let _submit = state.pipeline_submit_lock();
                    for _ in 0..3 {
                        state.pipeline_reserve_slot();
                        let record = wal
                            .append_no_wait(RecordKind::Noop, state.term())
                            .expect("append ticket");
                        state.pipeline_note_submitted(record.seq);
                        records.push(record);
                    }
                }
                let seqs: Vec<u64> = records.iter().map(|r| r.seq).collect();
                submitted_tx.send(seqs).expect("report submitted");
                // Wait until the test thread holds the submit lock
                // (exactly what a draining barrier holds), so the
                // interleaving is deterministic.
                go_rx.recv().expect("go signal");
                for record in records {
                    let seq = engine
                        .pipeline_finish_insert(record)
                        .expect("finish ticket");
                    finished_tx.send(seq).expect("report finished");
                }
            })
            .expect("spawn shipper")
    };

    let seqs = submitted_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shipper submitted its tickets");
    assert_eq!(seqs.len(), 3);

    // Hold the submit lock the way `pipeline_barrier_begin` does
    // while draining in-flight tickets to zero.
    let submit = state.pipeline_submit_lock();
    go_tx.send(()).expect("release shipper to finish");

    let mut finished = Vec::new();
    let mut blocked = false;
    while finished.len() < seqs.len() {
        match finished_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(seq) => finished.push(seq),
            Err(_) => {
                blocked = true;
                break;
            }
        }
    }
    let finished_before_release = finished.len();
    drop(submit);
    if blocked {
        // Release the stranded shipper so the test process can
        // exit cleanly, then fail loudly instead of hanging.
        while finished.len() < seqs.len() {
            match finished_rx.recv_timeout(Duration::from_secs(10)) {
                Ok(seq) => finished.push(seq),
                Err(_) => break,
            }
        }
        let _ = shipper.join();
        panic!(
            "deadlock regression: finisher blocked on the submit lock \
                 while a barrier held it draining in_flight \
                 (finished {finished_before_release} of {} tickets before release)",
            seqs.len()
        );
    }
    shipper.join().expect("shipper thread");
    assert_eq!(finished, seqs, "every ticket finished in order");

    // The production barrier now drains immediately.
    let (barrier_tx, barrier_rx) = mpsc::channel::<()>();
    let barrier = {
        let state = Arc::clone(&state);
        std::thread::Builder::new()
            .name("finisher-test-barrier".to_string())
            .spawn(move || {
                let _barrier = state.pipeline_barrier_begin().expect("barrier");
                barrier_tx.send(()).expect("report barrier");
            })
            .expect("spawn barrier")
    };
    barrier_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("barrier drained promptly after finishes");
    barrier.join().expect("barrier thread");
    assert!(
        state.applied_seq() >= *seqs.last().expect("last seq"),
        "all tickets applied"
    );
}

/// F4 (durability audit): startup replay must not refuse to
/// boot when an uncheckpointed Append's column tail was torn
/// by a crash (WAL record durable, stored overlap diverged).
/// Replay truncates the partition back to the record's start
/// row and re-lands the record from the WAL, so the node boots
/// with the WAL's rows. The same divergence on a live stream
/// (`apply_log_record` outside `replay_wal`) stays a loud
/// `CorruptLog` — healing is startup-replay-only — and a
/// record at/below the checkpoint floor is never rewritten
/// from the log (checkpointed bytes are F3's checksums'
/// territory, not replay's).
#[test]
fn torn_append_tail_healed_by_startup_replay_only() {
    use std::io::{Seek, SeekFrom, Write as _};
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "f4-torn-tail".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    };
    // Phase 1 (the pre-crash process): WAL-append Create+Append
    // and apply both. `mark` checkpoints (raises the persisted
    // replay floor past the Append) before the "crash" drop.
    let build = |root: &Path, mark: bool| -> LogRecord {
        let (engine, state) = open(root);
        let wal = state.wal().expect("wal open");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let append = wal
            .append_no_wait(
                RecordKind::Append {
                    table: "trades".to_string(),
                    date,
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![
                            1_765_440_000_000_000_000,
                            1_765_440_000_000_000_001,
                        ]),
                        ColumnData::SymbolStr(vec![
                            Some("AAPL".to_string()),
                            Some("MSFT".to_string()),
                        ]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                },
                1,
            )
            .expect("append rows");
        engine.apply_log_record(&append).expect("apply append");
        if mark {
            state.mark_synced().expect("mark synced");
        }
        append
    };
    // Simulate the torn tail: row 0 of `px` holds garbage bytes
    // where the WAL says 1.5 (same length — a torn page, not a
    // torn length).
    let flip_px = |root: &Path| {
        let px = root.join("2026.12.11").join("trades").join("px");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&px)
            .expect("open px");
        f.seek(SeekFrom::Start(0)).expect("seek px");
        f.write_all(&999.0f64.to_le_bytes()).expect("flip px row 0");
    };
    let px_texts = |engine: &Engine| -> Vec<Option<String>> {
        match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query px")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let original = vec![Some("1.5".to_string()), Some("2.5".to_string())];

    // Happy path: uncheckpointed torn tail healed at startup.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let _ = build(dir.path(), false);
        flip_px(dir.path());
        let (engine, state) = open(dir.path());
        // Force the crash-before-any-checkpoint startup floors
        // (a clean phase-1 drop may have persisted a checkpoint;
        // the real F4 crash persisted none).
        state.set_replay_scope(0, 0, 0, std::collections::HashSet::new());
        engine
            .replay_wal()
            .expect("startup replay must heal the torn tail, not refuse boot");
        assert_eq!(
            px_texts(&engine),
            original,
            "healed rows must come from the WAL record"
        );
    }

    // Negative: the same divergence on a live stream is never
    // healed — it stays a loud CorruptLog. The flip lands AFTER
    // open (whose startup replay would legitimately heal), so
    // the divergence is only ever seen by `apply_log_record`.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let append_rec = build(dir.path(), false);
        let (engine, _state) = open(dir.path());
        flip_px(dir.path());
        let err = engine
            .apply_log_record(&append_rec)
            .expect_err("live-stream divergence must be refused");
        // Refusal is the property: either the divergent-overlap
        // comparison or F3's checksum verdict (its visible
        // snapshot probe surfaces first on this path) — both
        // loud, neither heals on a live stream.
        assert!(
            matches!(&err, Error::CorruptLog(m) if m.contains("divergent"))
                || matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "expected divergent-overlap/refusal error, got {err:?}"
        );
    }

    // Negative: a checkpointed (at/below-floor) record's bytes
    // are never rewritten by replay — the flipped row survives
    // (detecting it is F3's checksum job, not F4 healing).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let append_rec = build(dir.path(), true);
        flip_px(dir.path());
        let (engine, state) = open(dir.path());
        // Checkpointed at startup: replay floor covers the
        // Append (seq 2 was applied + mark_synced in phase 1).
        state.set_replay_scope(
            append_rec.seq,
            append_rec.seq,
            append_rec.seq,
            std::collections::HashSet::new(),
        );
        engine
            .replay_wal()
            .expect("replay skips below-floor record");
        let texts = px_texts(&engine);
        assert_eq!(texts.len(), 2, "rows still served: {texts:?}");
        assert_ne!(
            texts[0],
            Some("1.5".to_string()),
            "below-floor bytes must NOT be healed from the WAL: {texts:?}"
        );
    }
}

/// #459 §5.2 step 3: a manifest-certified heal cut must restore
/// the certified `.deleted` pointer bytes (or remove the pointer
/// when the manifest certifies none). A newer uncertified
/// whole-partition pointer with `snapshot_end` equal to the
/// certified rows must not survive the cut — on the pre-fix tree
/// it deletes every certified row (fresh-boot live rows 0).
/// Two cases: certified overlay present / absent (N=2).
#[test]
fn heal_manifest_cut_restores_certified_deleted_pointer_468() {
    use std::io::Write as _;

    use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let mut cases_run = 0usize;
    for certified_overlay in [false, true] {
        cases_run += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "heal-468-overlay".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let wal = state.wal().expect("wal");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("create");
        engine.apply_log_record(&create).expect("apply create");
        let append = |start_row: u64, base: i64| RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(vec![base, base + 1]),
                ColumnData::Float(vec![base as f64, (base + 1) as f64]),
            ],
        };
        for rec in [
            wal.append_no_wait(append(0, 10), 1).expect("append 1"),
            wal.append_no_wait(append(2, 12), 1).expect("append 2"),
        ] {
            engine.apply_log_record(&rec).expect("apply append");
        }
        if certified_overlay {
            engine
                .execute("DELETE FROM trades WHERE px = 10")
                .expect("certified delete row 0");
        }
        engine.checkpoint_applied().expect("checkpoint");
        let part_root = root.join("2026.12.11").join("trades");
        let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
            .expect("read manifest")
            .expect("manifest");
        assert_eq!(manifest.rows, 4, "certified rows");
        if certified_overlay {
            assert!(manifest.deleted.is_some(), "certified overlay present");
        } else {
            assert!(manifest.deleted.is_none(), "no certified overlay");
        }
        // Poison the fold after certification, then forge a
        // surplus row and a rogue whole-partition `.deleted`.
        wal.append_no_wait(
            RecordKind::VacuumPartition {
                table: "trades".to_string(),
                date,
                source_desc: crate::partition::LayoutDesc::default(),
                deleted_txid: None,
                deleted_count: 0,
                updated_txid: None,
                deleted_crc32c: 0,
                updated_crc32c: 0,
                post_body_rows: 0,
                post_parted_crc: 0,
                deleted_min_pos: None,
            },
            1,
        )
        .expect("vacuum record");
        drop(wal);
        let storage = crate::partition::resolve_storage_dir(&part_root);
        for col in ["ts", "px"] {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(storage.join(col))
                .expect("open col");
            f.write_all(&99i64.to_le_bytes()).expect("forge row");
        }
        let rogue = crate::partition::DeletedPointer::for_whole_partition(
            99,
            "-".to_string(),
            Default::default(),
            4,
        );
        rogue.write_atomic(&part_root).expect("write rogue pointer");
        engine
            .lookup_table("trades")
            .expect("lookup trades")
            .drop_disk_writers();
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        let px_len = std::fs::metadata(storage.join("px")).expect("meta").len();
        assert_eq!(px_len, 32, "manifest cut to 4 certified rows");
        let on_disk_deleted = crate::partition::load_deleted_state(&part_root, 4)
            .ok()
            .flatten();
        let want_live = if certified_overlay { 3 } else { 4 };
        let live_after_fresh_boot = on_disk_deleted
            .as_ref()
            .map_or(4, |d| (0..4usize).filter(|r| !d.is_deleted(*r)).count());
        assert_eq!(
            live_after_fresh_boot, want_live,
            "certified pointer restored (certified_overlay={certified_overlay})"
        );
        let rows_now = match engine
            .execute("SELECT px FROM trades ORDER BY px")
            .expect("query")
        {
            QueryResult::Rows(rs) => rs.to_text_rows().len(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(rows_now, want_live, "in-process rows after heal");
    }
    eprintln!(
        "heal_manifest_cut_restores_certified_deleted_pointer_468 cases examined: N={cases_run}"
    );
}

/// Regression (raft_powerloss cut 28): column files ahead of
/// the surviving WAL must be cut back to the log-proven end at
/// startup. Phase 1 applies Create + two Appends (4 physical
/// rows); the "power cut" is simulated by truncating the WAL
/// back to seq 2, so only the first Append (2 rows) is proven.
/// `heal_excess_rows_beyond_log` must truncate the partition to
/// 2 rows. Negative: a VACUUM record after the Appends poisons
/// the proof (whole-partition rewrite the fold cannot model),
/// so the same surplus is left untouched.
#[test]
fn startup_heal_truncates_rows_beyond_log_proven_end() {
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "excess-heal".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    };
    let rows = |engine: &Engine| -> Vec<Option<String>> {
        match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let append = |start_row: u64, base: i64| RecordKind::Append {
        table: "trades".to_string(),
        date,
        start_row,
        columns: vec![
            ColumnData::Timestamp(vec![base, base + 1]),
            ColumnData::Float(vec![base as f64, (base + 1) as f64]),
        ],
    };
    // Phase 1: Create + Append(0..2) + Append(2..4), all applied.
    // Optionally append a VACUUM record (never applied — the
    // fold only reads it) to poison the proof.
    let build = |root: &Path, vacuum_after: bool, keep_seq: u64| {
        let (engine, state) = open(root);
        let wal = state.wal().expect("wal open");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        for rec in [
            wal.append_no_wait(append(0, 10), 1).expect("append 1"),
            wal.append_no_wait(append(2, 12), 1).expect("append 2"),
        ] {
            engine.apply_log_record(&rec).expect("apply append");
        }
        if vacuum_after {
            wal.append_no_wait(
                // Source desc equal to the live (unsealed,
                // epoch-0) layout with no overlay identities:
                // replay treats this record as an
                // already-published no-op instead of fencing.
                RecordKind::VacuumPartition {
                    table: "trades".to_string(),
                    date,
                    source_desc: crate::partition::LayoutDesc::default(),
                    deleted_txid: None,
                    deleted_count: 0,
                    updated_txid: None,
                    deleted_crc32c: 0,
                    updated_crc32c: 0,
                    post_body_rows: 0,
                    post_parted_crc: 0,
                    deleted_min_pos: None,
                },
                1,
            )
            .expect("append vacuum");
        }
        // The cut: WAL tail beyond `keep_seq` is lost, the
        // column files keep all 4 applied rows.
        wal.truncate_after(keep_seq).expect("truncate wal tail");
        drop(wal);
        drop(engine);
    };

    // Happy path: unproven surplus rows (2) are cut at startup.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 2);
        // Pre-cut sidecar over all 4 rows: the heal must
        // refresh it to the truncated bytes.
        let storage0 =
            crate::partition::resolve_storage_dir(&dir.path().join("2026.12.11").join("trades"));
        crate::partition::write_partition_checksums(&storage0, &schema).expect("pre-cut sidecar");
        let (engine, state) = open(dir.path());
        // Deterministic applied floor: applied through seq 2
        // (the surviving Append), coverage 0.
        state.force_set_applied_persisted(2).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine),
            vec![Some("10".to_string()), Some("11".to_string())],
            "only the log-proven rows may remain"
        );
        // Idempotent: a second heal is a no-op.
        engine.heal_excess_rows_beyond_log(0).expect("heal again");
        assert_eq!(rows(&engine).len(), 2);
        // F3: provenance marker + refreshed sidecar landed.
        let proof = crate::partition::read_heal_proof(dir.path());
        assert_eq!(
            proof.get(&("trades".to_string(), "2026.12.11".to_string())),
            Some(&(2, 2, 2)),
            "heal marker must record (floor=2, proven_end=2): {proof:?}"
        );
        let storage =
            crate::partition::resolve_storage_dir(&dir.path().join("2026.12.11").join("trades"));
        let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
            .expect("verify sidecar");
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
            "post-heal sidecar must verify Ok (no ShorterThanRecorded): {report:?}"
        );
    }

    // Absent-sidecar path: with no pre-existing `.checksums`
    // the heal must NOT create one (a heal-only sidecar would
    // diverge this node's file tree from peers — the
    // raft_cluster byte-identical invariant), and the
    // truncated partition still verifies clean (Unverified).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 2);
        let storage =
            crate::partition::resolve_storage_dir(&dir.path().join("2026.12.11").join("trades"));
        let _ = std::fs::remove_file(storage.join(crate::partition::CHECKSUMS_FILE));
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        let had_sidecar = storage.join(crate::partition::CHECKSUMS_FILE).exists();
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine),
            vec![Some("10".to_string()), Some("11".to_string())],
            "only the log-proven rows may remain"
        );
        assert_eq!(
            storage.join(crate::partition::CHECKSUMS_FILE).exists(),
            had_sidecar,
            "heal must not create a sidecar where none existed"
        );
        if !had_sidecar {
            let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
                .expect("verify sidecar");
            assert!(
                report.is_clean(),
                "no-sidecar healed partition must verify clean: {report:?}"
            );
        }
    }

    // F4 crash phases (round 2): kill after the marker but
    // before/during the cut must be completed idempotently by
    // the next startup heal — rows cut, columns equal, sidecar
    // refreshed. Phase C: all columns already cut, sidecar
    // still records the pre-cut length.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 2);
        let part = dir.path().join("2026.12.11").join("trades");
        let storage = crate::partition::resolve_storage_dir(&part);
        crate::partition::write_partition_checksums(&storage, &schema).expect("pre-cut sidecar");
        crate::partition::write_heal_proof(
            dir.path(),
            &[("trades".to_string(), "2026.12.11".to_string(), 2, 2, 2)],
        )
        .expect("marker");
        for col in ["ts", "px"] {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(storage.join(col))
                .expect("open col");
            f.set_len(16).expect("cut col"); // 2 rows * 8 bytes
        }
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        engine
            .heal_excess_rows_beyond_log(0)
            .expect("heal completes");
        assert_eq!(rows(&engine).len(), 2, "rows already at proven end");
        let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
            .expect("verify sidecar");
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
            "crash-completed heal must refresh the stale sidecar: {report:?}"
        );
    }

    // F4 phase B: kill between columns (only `ts` cut). Open
    // recovery equalizes column lengths before the heal (the
    // production order); the heal then completes the sidecar.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 2);
        let part = dir.path().join("2026.12.11").join("trades");
        let storage = crate::partition::resolve_storage_dir(&part);
        crate::partition::write_partition_checksums(&storage, &schema).expect("pre-cut sidecar");
        crate::partition::write_heal_proof(
            dir.path(),
            &[("trades".to_string(), "2026.12.11".to_string(), 2, 2, 2)],
        )
        .expect("marker");
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(storage.join("ts"))
            .expect("open ts");
        f.set_len(16).expect("cut ts only");
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        engine
            .heal_excess_rows_beyond_log(0)
            .expect("heal completes");
        assert_eq!(
            rows(&engine),
            vec![Some("10".to_string()), Some("11".to_string())],
            "between-columns kill must converge to the proven rows"
        );
        let report = crate::partition::verify_partition_checksums_report(&storage, &schema)
            .expect("verify sidecar");
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == crate::ColumnChecksumStatus::Ok),
            "between-columns heal must refresh the sidecar: {report:?}"
        );
    }

    // marker lifecycle: heal with the second Append
    // still in the surviving WAL (keep_seq=3, horizon=3,
    // floor=2). #371: the seq-3 append is modelled as TORN
    // here (partition cut to 3 physical rows, below its
    // absolute end 4) so the heal still cuts to the floor
    // proof 2 — a fully landed seq-3 append at/below the heal
    // floor (applied or synced watermark) is proven exactly
    // and kept (see `startup_heal_synced_floor_proof_383`).
    // Catch-up
    // apply of seq 3 ADVANCES the marker
    // to (3, 4, 3); the first fresh append (seq 4 > horizon)
    // CLEARS it — full checks from then on.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 3);
        // Torn BEFORE open (visible watermark seeds from the
        // truncated lengths), with the persisted applied at 3
        // so open-replay does not repair seq 3 back to 4 rows
        // before the heal sees it; the heal floor is then
        // rewound to 2.
        let storage =
            crate::partition::resolve_storage_dir(&dir.path().join("2026.12.11").join("trades"));
        for col in ["ts", "px"] {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(storage.join(col))
                .expect("open col");
            f.set_len(24).expect("torn cut col"); // 3 rows * 8 bytes
        }
        let pre = ReplState::new(
            dir.path().to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "excess-heal".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        pre.set_applied(3).expect("applied 3");
        pre.mark_synced_to(3).expect("synced 3");
        drop(pre);
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(rows(&engine).len(), 2, "heal cuts to proven 2");
        let proof = crate::partition::read_heal_proof(dir.path());
        assert_eq!(
            proof.get(&("trades".to_string(), "2026.12.11".to_string())),
            Some(&(2, 2, 3)),
            "marker must record (floor=2, proven=2, horizon=3): {proof:?}"
        );
        let catchup = crate::repl::LogRecord::new(3, 1, append(2, 12));
        engine.apply_log_record(&catchup).expect("catch-up apply");
        assert_eq!(rows(&engine).len(), 4);
        let proof = crate::partition::read_heal_proof(dir.path());
        assert_eq!(
            proof.get(&("trades".to_string(), "2026.12.11".to_string())),
            Some(&(3, 4, 3)),
            "catch-up append must advance the marker: {proof:?}"
        );
        let fresh = crate::repl::LogRecord::new(4, 1, append(4, 14));
        engine.apply_log_record(&fresh).expect("fresh apply");
        assert_eq!(rows(&engine).len(), 6);
        let proof = crate::partition::read_heal_proof(dir.path());
        assert!(
            proof.is_empty(),
            "first post-horizon append must clear the marker: {proof:?}"
        );
    }

    // Zero-proof (cut-54 shape): the cut keeps only the CREATE
    // (seq 1) — no Append survives, so the table created above
    // coverage is proven to 0 rows and every surplus row goes.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path(), false, 1);
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(1).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine).len(),
            0,
            "no surviving Append may keep surplus rows visible"
        );
    }

    // Negative: VACUUM after the Appends poisons the proof, so
    // the surplus rows are left untouched (never guessed).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        // Keep seqs 1..=4 (Create, both Appends, VACUUM): the
        // proof is poisoned, so no truncation may happen.
        build(dir.path(), true, 4);
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(rows(&engine).len(), 4, "unknown proof must never truncate");
    }
}

/// #397 Step 2a first part: a manifest-certified partition the
/// fold cannot prove (a VACUUM record in the surviving WAL
/// poisons its proof to unknown) is still cut to the certified
/// row count at startup heal — by the §5.2 manifest rule, with
/// no `.healproof` marker. Pre-2a the fold alone retains the
/// forged surplus rows.
#[test]
fn startup_heal_manifest_cut_poisoned_fold_partition_397() {
    use std::io::Write;

    use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "manifest-heal-397".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let wal = state.wal().expect("wal");
    let create = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("create");
    engine.apply_log_record(&create).expect("apply create");
    let append = |start_row: u64, base: i64| RecordKind::Append {
        table: "trades".to_string(),
        date,
        start_row,
        columns: vec![
            ColumnData::Timestamp(vec![base, base + 1]),
            ColumnData::Float(vec![base as f64, (base + 1) as f64]),
        ],
    };
    for rec in [
        wal.append_no_wait(append(0, 10), 1).expect("append 1"),
        wal.append_no_wait(append(2, 12), 1).expect("append 2"),
    ] {
        engine.apply_log_record(&rec).expect("apply append");
    }
    // Certify: manifest rows=4, lsn=applied=3.
    engine.checkpoint_applied().expect("checkpoint");
    let part_root = root.join("2026.12.11").join("trades");
    let manifest = crate::manifest::PartitionManifest::read_from(&part_root)
        .expect("read manifest")
        .expect("manifest certified");
    assert_eq!(manifest.rows, 4, "certified rows");
    assert_eq!(manifest.lsn, 3, "certified lsn == applied");
    // Poison the fold: a VACUUM record after the appends.
    wal.append_no_wait(
        RecordKind::VacuumPartition {
            table: "trades".to_string(),
            date,
            source_desc: crate::partition::LayoutDesc::default(),
            deleted_txid: None,
            deleted_count: 0,
            updated_txid: None,
            deleted_crc32c: 0,
            updated_crc32c: 0,
            post_body_rows: 0,
            post_parted_crc: 0,
            deleted_min_pos: None,
        },
        1,
    )
    .expect("vacuum record");
    drop(wal);
    // Forge surplus rows directly in the column files (a
    // foreign tail no WAL record proves).
    let storage = crate::partition::resolve_storage_dir(&part_root);
    for col in ["ts", "px"] {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(storage.join(col))
            .expect("open col");
        f.write_all(&99i64.to_le_bytes()).expect("forge row");
        f.write_all(&99i64.to_le_bytes()).expect("forge row");
    }
    // Drop the cached writer so the heal measures physical
    // file lengths (the startup shape: no writer exists yet),
    // not the writer's in-memory count.
    engine
        .lookup_table("trades")
        .expect("lookup trades")
        .drop_disk_writers();
    engine.heal_excess_rows_beyond_log(0).expect("heal");
    for col in ["ts", "px"] {
        assert_eq!(
            std::fs::metadata(storage.join(col)).expect("meta").len(),
            32,
            "{col} cut to the certified 4 rows"
        );
    }
    match engine
        .execute("SELECT px FROM trades ORDER BY ts")
        .expect("query")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows().len(), 4, "4 live rows"),
        other => panic!("expected rows, got {other:?}"),
    }
    let proof = crate::partition::read_heal_proof(root);
    assert!(
        !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
        "manifest cut writes no healproof marker: {proof:?}"
    );
    eprintln!(
        "manifest-heal-397 cases examined: N=1 (poisoned fold, manifest cut exact, no healproof)"
    );
}

/// #362: rows landed ONLY by a chunked-tx COPY commit
/// (`TxBegin`/`TxChunk`/`TxCommit`, Segment placement) are
/// log-proven at their committed absolute end. The startup
/// heal must NOT truncate them to the zero-proof (0) on
/// restart — that silently dropped acked COPY rows on the
/// restarted node (seeds 10/22) and, under a live `.updated`
/// overlay, left a pointer beyond the recovered physical
/// rows (seed 13). Edge (#371/#383): with persisted applied
/// BELOW the commit seq but the persisted SYNCED watermark
/// covering it, the rows are proven at their absolute end and
/// kept; only a TORN land (physical below the committed end,
/// floor below the commit) is still cut to the first-seen
/// start.
#[test]
fn startup_heal_keeps_copy_committed_rows() {
    use std::path::Path;

    use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
    use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "copy-heal".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    };
    let rows = |engine: &Engine| -> Vec<Option<String>> {
        match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    // Build: Create(1) + TxBegin(2) + TxChunk(3) + TxCommit(4),
    // all applied through the normal apply path.
    let build = |root: &Path| {
        let (engine, state) = open(root);
        let wal = state.wal().expect("wal open");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let begin = wal
            .append_no_wait(
                RecordKind::TxBegin {
                    txid: 77,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
                1,
            )
            .expect("append begin");
        engine.apply_log_record(&begin).expect("apply begin");
        let chunk = wal
            .append_no_wait(
                RecordKind::TxChunk {
                    txid: 77,
                    chunk_seq: 0,
                    partitions: vec![TxPartitionChunk {
                        date,
                        placement: TxPlacement::Segment,
                        start_row: 0,
                        columns: vec![
                            ColumnData::Timestamp(vec![100, 101]),
                            ColumnData::Float(vec![1.5, 2.5]),
                        ],
                    }],
                },
                1,
            )
            .expect("append chunk");
        engine.apply_log_record(&chunk).expect("apply chunk");
        let commit = wal
            .append_no_wait(
                RecordKind::TxCommit {
                    txid: 77,
                    table: "trades".to_string(),
                    schema_version: 1,
                    partitions: vec![TxPartitionCommit {
                        date,
                        placement: TxPlacement::Segment,
                        start_row: 0,
                        row_count: 2,
                    }],
                },
                1,
            )
            .expect("append commit");
        engine.apply_log_record(&commit).expect("apply commit");
        assert_eq!(rows(&engine).len(), 2, "COPY rows live before restart");
        drop(wal);
        drop(engine);
    };

    // Applied floor covers the commit: COPY rows are proven
    // and survive the startup heal untouched.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path());
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(4).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine),
            vec![Some("1.5".to_string()), Some("2.5".to_string())],
            "COPY-committed rows must survive the startup heal (#362)"
        );
    }

    // Edge (#371/#383), REACHABLE shape (#392 round 4): the COPY
    // commit lands, then a SECOND tx begins and stays open. A
    // checkpoint during that tx persists durable applied
    // clamped below the open begin with synced at the applied
    // tip — the heal floor's synced term covers the commit, so
    // the rows are proven and kept with no marker. Written by
    // the real `checkpoint_applied` during real applies, no
    // hand-set watermarks; assertions pin the blocked-clamp
    // shape (synced > applied, synced >= commit seq). (The old (applied=2,
    // synced=4) fixture needed blocked_before=3 over a WAL
    // whose only tx began at 2 — no execution writes that
    // file.)
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, state) = open(dir.path());
        let wal = state.wal().expect("wal open");
        let rec = |kind: RecordKind| {
            let r = wal.append_no_wait(kind, 1).expect("append");
            engine.apply_log_record(&r).expect("apply");
            r
        };
        rec(RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: Vec::new(),
        });
        rec(RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![100]),
                ColumnData::Float(vec![1.0]),
            ],
        });
        rec(RecordKind::TxBegin {
            txid: 77,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        });
        rec(RecordKind::TxChunk {
            txid: 77,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date,
                placement: TxPlacement::Segment,
                start_row: 1,
                columns: vec![
                    ColumnData::Timestamp(vec![102, 103]),
                    ColumnData::Float(vec![1.5, 2.5]),
                ],
            }],
        });
        let commit_rec = rec(RecordKind::TxCommit {
            txid: 77,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![TxPartitionCommit {
                date,
                placement: TxPlacement::Segment,
                start_row: 1,
                row_count: 2,
            }],
        });
        // Second tx opens and stays open across the checkpoint.
        rec(RecordKind::TxBegin {
            txid: 78,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        });
        engine
            .checkpoint_applied()
            .expect("checkpoint during open tx");
        // Pin the SHAPE on the persisted mirrors the checkpoint
        // just wrote, before any reopen replay can move them:
        // synced strictly above applied (the durable clamp
        // below the open tx's begin), synced covering the
        // COPY commit.
        let pre_applied = state.persisted_applied_seq();
        let pre_synced = state.persisted_synced_seq();
        assert!(
            pre_synced > pre_applied,
            "checkpoint during open tx must persist the blocked-clamp \
                 shape: synced {pre_synced} vs applied {pre_applied}"
        );
        assert!(
            pre_synced >= commit_rec.seq,
            "synced {pre_synced} must cover the COPY commit at seq {}",
            commit_rec.seq
        );
        drop(wal);
        drop(engine);
        drop(state);
        let (engine, state) = open(dir.path());
        assert!(
            state.persisted_synced_seq() >= commit_rec.seq,
            "synced {} must cover the COPY commit at seq {}",
            state.persisted_synced_seq(),
            commit_rec.seq
        );
        // (The clamp itself was asserted on the pre-drop
        // mirrors above; the Manual reopen replays and
        // re-persists, so the loaded pair may have converged.)
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine),
            vec![
                Some("1".to_string()),
                Some("1.5".to_string()),
                Some("2.5".to_string())
            ],
            "synced-covered COPY rows must survive the heal (#371/#383)"
        );
        let proof = crate::partition::read_heal_proof(dir.path());
        assert!(
            !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
            "no heal marker may be written for exactly-proven rows: {proof:?}"
        );
    }

    // Torn edge (#371): floor below the commit AND the
    // partition holds only 1 of the commit's 2 rows (torn
    // land). The chain entry (end 2) is beyond the physical
    // count, so the proof stays at the first-seen start (0)
    // and the torn row is still cut; SM re-apply re-lands
    // the whole commit in Raft mode.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path());
        // Torn BEFORE open (visible seeds from truncated
        // lengths), persisted applied pre-forced to the
        // commit seq so open-replay does not repair the tear;
        // heal floor rewound to 2 below.
        let storage =
            crate::partition::resolve_storage_dir(&dir.path().join("2026.12.11").join("trades"));
        for col in ["ts", "px"] {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(storage.join(col))
                .expect("open col");
            f.set_len(8).expect("torn cut col"); // 1 row * 8 bytes
        }
        let pre = ReplState::new(
            dir.path().to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "copy-heal".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        pre.set_applied(4).expect("applied 4");
        pre.mark_synced_to(4).expect("synced 4");
        drop(pre);
        let (engine, state) = open(dir.path());
        state.force_set_applied_persisted(2).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine).len(),
            0,
            "torn above-floor COPY rows must still be cut by the heal"
        );
    }

    // Overlay edge (#371/#383, the veto-firing shape): COPY rows
    // whose commit is at the persisted applied floor (4,
    // ordinary persist — round 4: the synced-covered variant is
    // the reachable edge above), under a live `.updated`
    // overlay (snapshot_end=2). The heal floor proves the end
    // exactly (2), so the heal keeps rows AND writes no marker
    // — the pass-2 veto is not needed. Pre-fix this proved 0,
    // fired the veto, and still wrote a marker.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build(dir.path());
        // Live overlay over both COPY rows, applied through
        // the normal path (records seq 5.. in the WAL).
        let (engine0, _state0) = open(dir.path());
        engine0
            .execute("UPDATE trades SET px = 9.5 WHERE px = 1.5")
            .expect("overlay update");
        drop(engine0);
        drop(_state0);
        // Ordinary persist at the commit: applied floor (4)
        // covers it, synced need not (force zeroes synced).
        {
            let pre = ReplState::new(
                dir.path().to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Manual,
                    node_id: "copy-heal".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("repl state");
            pre.force_set_applied_persisted(4).expect("floor");
            drop(pre);
        }
        let (engine, state) = open(dir.path());
        // The Manual reopen replays the UPDATE record and
        // re-persists, so assert the covering property rather
        // than the exact forced pair: the applied floor covers
        // the commit (seq 4) either way.
        assert!(
            state.persisted_applied_seq() >= 4,
            "applied floor must cover commit: {}",
            state.persisted_applied_seq()
        );
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows(&engine),
            vec![Some("9.5".to_string()), Some("2.5".to_string())],
            "overlaid synced-covered COPY rows must survive exactly (#371/#383)"
        );
        let proof = crate::partition::read_heal_proof(dir.path());
        assert!(
            !proof.contains_key(&("trades".to_string(), "2026.12.11".to_string())),
            "overlay veto shape must not write a heal marker post-fix: {proof:?}"
        );
    }
}

/// `fold_proven_rows`: appends at/below the applied floor set
/// absolute ends; tombstone deletes keep the proof; rewrites
/// poison it and only a later at-or-below-floor append
/// re-establishes it; appends above the floor never extend
/// the proof (the first one for a partition proves only its
/// `start_row`); chunked txs poison only their table (or
/// everything when the txid is unknown); a post-coverage
/// CREATE is tracked for the zero-proof rule.
#[test]
fn fold_proven_rows_absolute_ends_poison_and_reestablish() {
    use crate::repl::record::{TxDmlCommit, TxDmlTableCommit, TxPurpose};

    const FLOOR: u64 = 10;
    let date = Date::new(2026, 12, 11).expect("date");
    let key = ("trades".to_string(), date);
    let mut proven: HashMap<(String, Date), Option<u64>> = HashMap::new();
    let mut tx_tables: HashMap<u64, String> = HashMap::new();
    let mut created: std::collections::HashSet<String> = Default::default();
    let app = |start_row: u64, n: usize| RecordKind::Append {
        table: "trades".to_string(),
        date,
        start_row,
        columns: vec![ColumnData::Long(vec![0; n])],
    };

    fold_proven_rows(
        &app(0, 2),
        1,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(2)));
    fold_proven_rows(
        &app(2, 3),
        2,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(5)));

    // Tombstone delete: physical end unchanged, proof kept.
    fold_proven_rows(
        &RecordKind::DeleteCommit {
            txid: 1,
            table: "trades".to_string(),
            schema_version: 1,
            now_ns: 0,
            partitions: vec![],
        },
        3,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(5)));

    // Vacuum poisons; a later at-or-below-floor Append
    // re-establishes the absolute end.
    fold_proven_rows(
        &RecordKind::VacuumPartition {
            table: "trades".to_string(),
            date,
            source_desc: crate::partition::LayoutDesc {
                epoch: 0,
                body_rows: 5,
                parted_crc: 0,
                body_crc: 0,
                codec_crc: 0,
            },
            deleted_txid: Some(9),
            deleted_count: 1,
            updated_txid: None,
            deleted_crc32c: 0xabcd,
            updated_crc32c: 0,
            post_body_rows: 4,
            post_parted_crc: 0x1234,
            deleted_min_pos: Some(0),
        },
        4,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&None));
    fold_proven_rows(
        &app(5, 1),
        5,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(6)));

    // TxDmlCommit insert proof is absolute too.
    fold_proven_rows(
        &RecordKind::TxDmlCommit(TxDmlCommit {
            txid: 2,
            now_ns: 0,
            tables: vec![TxDmlTableCommit {
                table: "trades".to_string(),
                schema_version: 1,
                deletes: vec![],
                updates: vec![],
                inserts: vec![crate::repl::record::TxDmlInsertPartition {
                    date,
                    start_row: 6,
                    columns: vec![ColumnData::Long(vec![0; 4])],
                }],
            }],
        }),
        6,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(10)));

    // An append above the floor never extends the proof.
    fold_proven_rows(
        &app(10, 2),
        11,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&Some(10)));

    // Known-txid chunk poisons only its table; a Batch append
    // above the floor inside the poisoned window does NOT
    // re-establish the proof.
    fold_proven_rows(
        &RecordKind::TxBegin {
            txid: 7,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        },
        12,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    fold_proven_rows(
        &RecordKind::TxChunk {
            txid: 7,
            chunk_seq: 0,
            partitions: vec![],
        },
        13,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&None));
    fold_proven_rows(
        &RecordKind::Batch {
            entries: vec![app(10, 2)],
        },
        14,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&None));

    // Unknown-txid abort poisons everything (conservative).
    fold_proven_rows(
        &RecordKind::TxAbort { txid: 999 },
        15,
        FLOOR,
        0,
        &mut proven,
        &mut tx_tables,
        &mut created,
    );
    assert_eq!(proven.get(&key), Some(&None));

    // First append for a partition above the floor proves
    // only its start_row (the applied prefix ends there), and
    // a CREATE above coverage is tracked for zero-proof.
    let mut proven2: HashMap<(String, Date), Option<u64>> = HashMap::new();
    let mut tx2: HashMap<u64, String> = HashMap::new();
    let mut created2: std::collections::HashSet<String> = Default::default();
    fold_proven_rows(
        &app(30, 5),
        20,
        FLOOR,
        0,
        &mut proven2,
        &mut tx2,
        &mut created2,
    );
    assert_eq!(proven2.get(&key), Some(&Some(30)));
    fold_proven_rows(
        &RecordKind::CreateTable {
            name: "newt".to_string(),
            schema: vec![],
            cluster_by: None,
            primary_key: vec![],
        },
        21,
        FLOOR,
        0,
        &mut proven2,
        &mut tx2,
        &mut created2,
    );
    assert!(
        created2.contains("newt"),
        "post-coverage CREATE must be tracked for zero-proof"
    );
    assert!(
        proven2.keys().all(|(t, _)| t != "newt"),
        "no append proof may exist for the just-created table"
    );

    // #362: a chunked-tx (COPY) commit lands at the absolute
    // end start_row + row_count per partition. Chunks poison,
    // the commit re-establishes — a COPY-only partition must
    // end proven to its committed rows, never zero-proof.
    let mut proven3: HashMap<(String, Date), Option<u64>> = HashMap::new();
    let mut tx3: HashMap<u64, String> = HashMap::new();
    let mut created3: std::collections::HashSet<String> = Default::default();
    let tx_commit = |start_row: u64, row_count: u64| RecordKind::TxCommit {
        txid: 42,
        table: "trades".to_string(),
        schema_version: 1,
        partitions: vec![crate::repl::record::TxPartitionCommit {
            date,
            placement: crate::repl::record::TxPlacement::Segment,
            start_row,
            row_count,
        }],
    };
    fold_proven_rows(
        &RecordKind::TxBegin {
            txid: 42,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        },
        1,
        FLOOR,
        0,
        &mut proven3,
        &mut tx3,
        &mut created3,
    );
    fold_proven_rows(
        &RecordKind::TxChunk {
            txid: 42,
            chunk_seq: 0,
            partitions: vec![],
        },
        2,
        FLOOR,
        0,
        &mut proven3,
        &mut tx3,
        &mut created3,
    );
    fold_proven_rows(
        &tx_commit(0, 3),
        3,
        FLOOR,
        0,
        &mut proven3,
        &mut tx3,
        &mut created3,
    );
    assert_eq!(
        proven3.get(&key),
        Some(&Some(3)),
        "COPY commit at/below floor proves start_row + row_count"
    );
    // A later COPY commit for the same partition extends the
    // absolute end; a commit above the floor does not.
    fold_proven_rows(
        &tx_commit(3, 2),
        4,
        FLOOR,
        0,
        &mut proven3,
        &mut tx3,
        &mut created3,
    );
    assert_eq!(proven3.get(&key), Some(&Some(5)));
    fold_proven_rows(
        &tx_commit(5, 7),
        20, // above FLOOR
        FLOOR,
        0,
        &mut proven3,
        &mut tx3,
        &mut created3,
    );
    assert_eq!(
        proven3.get(&key),
        Some(&Some(5)),
        "commit above the floor must not extend the proof"
    );
    // First-seen commit above the floor proves only its start.
    let mut proven4: HashMap<(String, Date), Option<u64>> = HashMap::new();
    let mut tx4: HashMap<u64, String> = HashMap::new();
    let mut created4: std::collections::HashSet<String> = Default::default();
    fold_proven_rows(
        &tx_commit(4, 2),
        20,
        FLOOR,
        0,
        &mut proven4,
        &mut tx4,
        &mut created4,
    );
    assert_eq!(proven4.get(&key), Some(&Some(4)));
}

/// #383 round 3: the heal floor is the strongest PERSISTED proof
/// — `max(applied_seq, coverage, persisted_synced_seq)`. Rows at
/// or below the floor are proven at their absolute ends (the
/// synced watermark certifies landed + fsynced applies above a
/// blocked-clamped persisted `applied_seq` — exactly the rows
/// main's applied-only floor cut and then never re-landed,
/// because replay skips them as on-disk). Rows ABOVE every
/// persisted watermark are cut even when their payload matches
/// or a leader applied them locally: payload/length matching
/// cannot prove commit (P1b/P2a/P2b below), and their seqs
/// exceed the replay floor, so committed entries re-land via
/// SM re-apply. Shapes ported from rev371_attack.rs (A1–A7)
/// and review-heal-proof-371-r2.md (P1b/P2a/P2b).
#[test]
fn startup_heal_synced_floor_proof_383() {
    use crate::{ColumnDef, ColumnType, QueryResult};

    const D1: &str = "2026.12.11";
    const D2: &str = "2026.12.12";
    const D3: &str = "2026.12.13";

    fn open383(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Raft,
                node_id: "heal383".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    }
    fn app383(date: &str, start: u64, px: Vec<f64>, ts0: i64) -> RecordKind {
        let dt = Date::parse(date).expect("date");
        let n = px.len() as u64;
        RecordKind::Append {
            table: "trades".to_string(),
            date: dt,
            start_row: start,
            columns: vec![
                ColumnData::Timestamp((0..n).map(|i| ts0 + i as i64).collect()),
                ColumnData::Float(px),
            ],
        }
    }
    fn appn383(date: &str, start: u64, n: u64, px0: i64, ts0: i64) -> RecordKind {
        app383(
            date,
            start,
            (0..n).map(|i| (px0 + i as i64) as f64).collect(),
            ts0,
        )
    }
    fn create383() -> RecordKind {
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
                ColumnDef::new("px", ColumnType::Float).expect("c"),
            ],
            cluster_by: None,
            primary_key: Vec::new(),
        }
    }
    fn build383(root: &std::path::Path, recs: Vec<(RecordKind, bool)>, persist: u64) {
        let (engine, state) = open383(root);
        let wal = state.wal().expect("wal");
        for (kind, apply) in recs {
            let rec = wal.append_no_wait(kind, 1).expect("append");
            if apply {
                engine.apply_log_record(&rec).expect("apply");
            }
        }
        state.set_applied(persist).expect("set applied");
        state.mark_synced_to(persist).expect("mark synced");
        drop(wal);
        drop(engine);
        drop(state);
    }
    fn dup_last383(root: &std::path::Path, date: &str, copies: usize) {
        let dir = crate::partition::resolve_storage_dir(&root.join(date).join("trades"));
        for col in ["ts", "px"] {
            let p = dir.join(col);
            let bytes = std::fs::read(&p).expect("read col");
            let tail = bytes[bytes.len() - 8..].to_vec();
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&p)
                .expect("open col append");
            use std::io::Write as _;
            for _ in 0..copies {
                f.write_all(&tail).expect("write dup");
            }
        }
    }
    fn rows383(engine: &Engine) -> Vec<Option<String>> {
        match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }
    fn clean383(root: &std::path::Path) -> bool {
        crate::verify_data_dir(root)
            .map(|rs| rs.iter().all(|(_, r)| r.is_clean()))
            .unwrap_or(false)
    }
    fn marker383(root: &std::path::Path) -> String {
        crate::partition::read_heal_proof(root)
            .iter()
            .map(|((t, d), e)| format!("{t} {d} {e:?}"))
            .collect::<Vec<_>>()
            .join(";")
    }
    /// Heal with NO synced coverage (force zeroes synced): only
    /// records at/below `floor` are proven.
    fn heal383_force(root: &std::path::Path, floor: u64) -> (Vec<Option<String>>, String) {
        let (engine, state) = open383(root);
        state.force_set_applied_persisted(floor).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        let rows = rows383(&engine);
        let marker = marker383(root);
        drop(engine);
        drop(state);
        (rows, marker)
    }
    /// Heal in a production-shaped persist: `low==high` is the
    /// ordinary (applied=synced) checkpoint file; `low<high` is
    /// the open-tx blocked-clamp crash shape (persisted applied
    /// clamped to `low` while persisted synced covers `high`),
    /// used only with a TxBegin at `low+1` in the WAL. Writes
    /// that exact `.repl_state`, then reopens fresh so the
    /// watermarks are the loaded persisted ones.
    fn heal383_synced(
        root: &std::path::Path,
        low: u64,
        high: u64,
    ) -> (Vec<Option<String>>, String) {
        {
            let pre = ReplState::new(
                root.to_path_buf(),
                ReplConfig {
                    mode: ReplMode::Raft,
                    node_id: "heal383".to_string(),
                    initial_role: Some(Role::Leader),
                    ..Default::default()
                },
            )
            .expect("pre state");
            pre.force_set_applied_persisted(low).expect("force low");
            pre.set_applied(high).expect("set applied high");
            // low==high: ordinary persist (blocked=0, the file
            // any checkpoint writes). low<high: the blocked-clamp
            // crash shape — callers guarantee an open tx began at
            // low+1 in the WAL (its registry pins blocked there,
            // tx.rs `tx_rebuild_blocked`), so this is exactly the
            // file real execution persists at a checkpoint during
            // that tx. Round 4 (#392): shapes with no such record
            // in the WAL (S1/S2/S3) cannot be produced and are no
            // longer fixtured here.
            pre.set_blocked_before(if low < high { low + 1 } else { 0 });
            pre.mark_synced_to(high).expect("mark synced high");
            drop(pre);
        }
        let (engine, state) = open383(root);
        assert_eq!(
            state.persisted_applied_seq(),
            low,
            "construction: persisted applied clamped to low"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            high,
            "construction: persisted synced covers high"
        );
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        let rows = rows383(&engine);
        let marker = marker383(root);
        drop(engine);
        drop(state);
        (rows, marker)
    }

    // A1: never-applied append above every watermark; torn
    // full-length dup tail reaches its end but is cut.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 3, 30, 100), false),
            ],
            2,
        );
        dup_last383(dir.path(), D1, 3);
        let (rows, marker) = heal383_force(dir.path(), 2);
        assert_eq!(
            rows,
            vec![Some("1".to_string()), Some("2".to_string())],
            "A1: uncommitted full-length tail must be cut: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "A1 verify-data clean");
    }
    // A2: same with TermStart (conflicting tail after term change).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (RecordKind::TermStart { term: 2 }, true),
                (appn383(D1, 2, 3, 30, 100), false),
            ],
            2,
        );
        dup_last383(dir.path(), D1, 3);
        let (rows, marker) = heal383_force(dir.path(), 2);
        assert_eq!(
            rows,
            vec![Some("1".to_string()), Some("2".to_string())],
            "A2: conflicting-term dirty tail must be cut: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "A2 verify-data clean");
    }
    // P1b (#383): a leader locally applied its own UNCOMMITTED
    // append (payload matches exactly) — above every persisted
    // watermark it must still be cut. Round-2 payload
    // corroboration kept these rows.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 3, 30, 100), true), // locally applied, uncommitted
            ],
            2,
        );
        let (rows, marker) = heal383_force(dir.path(), 2);
        assert_eq!(
            rows,
            vec![Some("1".to_string()), Some("2".to_string())],
            "P1b: locally-applied uncommitted append must be cut: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "P1b verify-data clean");
    }
    // P2a (#383): uncommitted -0.0 record; foreign +0.0 tail
    // (canonical CellKey equality collapses the sign).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (app383(D1, 2, vec![-0.0; 3], 100), false),
            ],
            2,
        );
        dup_last383(dir.path(), D1, 3); // ts tail; px replaced below
                                        // Overwrite the px tail rows with +0.0 bits.
        let dirp = crate::partition::resolve_storage_dir(&dir.path().join(D1).join("trades"));
        let mut pxbytes = std::fs::read(dirp.join("px")).expect("read px");
        for i in 0..3 {
            let off = (2 + i) * 8;
            pxbytes[off..off + 8].copy_from_slice(&0.0f64.to_le_bytes());
        }
        std::fs::write(dirp.join("px"), &pxbytes).expect("write px");
        let (rows, marker) = heal383_force(dir.path(), 2);
        assert_eq!(
            rows,
            vec![Some("1".to_string()), Some("2".to_string())],
            "P2a: -0.0/+0.0 uncommitted tail must be cut: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "P2a verify-data clean");
    }
    // P2b (#383): uncommitted NaN record; foreign non-canonical
    // NaN-bit tail (canonical CellKey equality collapses NaN bits).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (app383(D1, 2, vec![f64::NAN; 3], 100), false),
            ],
            2,
        );
        dup_last383(dir.path(), D1, 3);
        let dirp = crate::partition::resolve_storage_dir(&dir.path().join(D1).join("trades"));
        let mut pxbytes = std::fs::read(dirp.join("px")).expect("read px");
        for i in 0..3 {
            let off = (2 + i) * 8;
            pxbytes[off..off + 8]
                .copy_from_slice(&f64::from_bits(0x7ff0_0000_0000_0001).to_le_bytes());
        }
        std::fs::write(dirp.join("px"), &pxbytes).expect("write px");
        let (rows, marker) = heal383_force(dir.path(), 2);
        assert_eq!(
            rows,
            vec![Some("1".to_string()), Some("2".to_string())],
            "P2b: NaN-bit uncommitted tail must be cut: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "P2b verify-data clean");
    }
    // A3: landed chain across 3 partitions / 5 records, all at
    // or below the persisted watermarks ((6,6) ordinary persist
    // — round 4: no open tx in this WAL, so (1,6) could never
    // be written) — kept exactly, no marker.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 2, 10, 200), true),
                (appn383(D2, 0, 3, 20, 300), true),
                (appn383(D2, 3, 1, 30, 400), true),
                (appn383(D3, 0, 5, 40, 500), true),
            ],
            1,
        );
        let (rows, marker) = heal383_synced(dir.path(), 6, 6);
        assert_eq!(
            rows.len(),
            13,
            "A3 landed rows kept: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "A3 verify-data clean");
        assert!(marker.is_empty(), "A3 no marker: {marker:?}");
    }
    // A4: A3 shape (watermarks (6,6) cover all) + one torn
    // surplus row on D2: surplus cut, acked kept.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 2, 10, 200), true),
                (appn383(D2, 0, 3, 20, 300), true),
                (appn383(D2, 3, 1, 30, 400), true),
                (appn383(D3, 0, 5, 40, 500), true),
            ],
            6,
        );
        dup_last383(dir.path(), D2, 1);
        let (rows, _marker) = heal383_synced(dir.path(), 6, 6);
        assert_eq!(rows.len(), 13, "A4 torn row cut, acked kept: {rows:?}");
        assert!(clean383(dir.path()), "A4 verify-data clean");
    }
    // A7: live overlay + landed appends (watermarks (4,4)) +
    // surplus row: surplus cut, overlay rows kept.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 2, 10, 200), true),
            ],
            3,
        );
        {
            let (engine, _state) = open383(dir.path());
            engine
                .execute("UPDATE trades SET px = 9.5 WHERE px = 1.0")
                .expect("overlay update");
        }
        dup_last383(dir.path(), D1, 1);
        let (rows, _marker) = heal383_synced(dir.path(), 4, 4);
        assert_eq!(rows.len(), 4, "A7 surplus cut, overlay rows kept: {rows:?}");
        assert!(
            rows.contains(&Some("9.5".to_string())),
            "A7 overlay visible: {rows:?}"
        );
        assert!(clean383(dir.path()), "A7 verify-data clean");
    }
    // B1: content-identical twin records at the same window;
    // the watermarks (3,3) cover the committed twin (seq 3)
    // only. Physical rows are the committed twin's; kept
    // exactly. The uncommitted twin (seq 4) adds nothing above
    // the floor.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (appn383(D1, 2, 3, 30, 200), true),
                (appn383(D1, 2, 3, 30, 200), false),
            ],
            2,
        );
        let (rows, marker) = heal383_synced(dir.path(), 3, 3);
        let mut px: Vec<f64> = rows
            .iter()
            .map(|r| r.as_ref().expect("px").parse::<f64>().expect("f64"))
            .collect();
        px.sort_by(|a, b| a.partial_cmp(b).expect("f64 order"));
        assert_eq!(
            px,
            vec![1.0, 2.0, 30.0, 31.0, 32.0],
            "B1 twin rows exact: {rows:?} marker={marker:?}"
        );
        assert!(clean383(dir.path()), "B1 verify-data clean");
        assert!(marker.is_empty(), "B1 no marker: {marker:?}");
    }
    // Synced-window proof (what main loses), REACHABLE shape
    // (#392 round 4): Create(1), Append(2), TxBegin(3) left OPEN
    // (its registry pins blocked_before=3), committed Append(4)
    // and Append(5) land after it. A checkpoint persist during
    // the open tx writes applied=2 (durable clamp) with
    // synced=5 — build383's mark_synced_to(5) does exactly that
    // persist, no hand-written watermarks. Seq-4/5 rows landed
    // + fsynced + certified. Main's applied-only floor (2) cut
    // them, and replay then SKIPPED their re-delivery (seq <=
    // replay_floor = synced, `is_on_disk`) — acked rows lost
    // permanently. The synced heal floor proves them.
    {
        use crate::repl::record::TxPurpose;
        let dir = tempfile::tempdir().expect("tempdir");
        let begin383 = |txid: u64| RecordKind::TxBegin {
            txid,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        };
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (begin383(77), true),
                (appn383(D1, 2, 2, 10, 200), true),
                (appn383(D1, 4, 2, 20, 300), true),
            ],
            5,
        );
        let (engine, state) = open383(dir.path());
        assert_eq!(state.persisted_applied_seq(), 2, "blocked-clamped applied");
        assert_eq!(state.persisted_synced_seq(), 5, "synced covers seqs 4-5");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows383(&engine),
            vec![
                Some("1".to_string()),
                Some("2".to_string()),
                Some("10".to_string()),
                Some("11".to_string()),
                Some("20".to_string()),
                Some("21".to_string()),
            ],
            "synced-window acked rows must survive the heal"
        );
        assert!(
            marker383(dir.path()).is_empty(),
            "synced-window heal must write no marker"
        );
        // Why cutting them (main) loses them forever: replay
        // regards seq <= synced as already on disk and skips
        // re-delivery; only seqs above the replay floor land.
        let kind4 = appn383(D1, 2, 2, 10, 200);
        assert!(
            state.is_on_disk(4, &kind4),
            "seq 4 <= synced replay floor: re-delivery would be skipped"
        );
        let kind6 = appn383(D1, 6, 2, 30, 400);
        assert!(
            !state.is_on_disk(6, &kind6),
            "seq 6 > synced replay floor: re-delivery lands"
        );
        drop(engine);
        drop(state);
    }
    // Above-synced landed rows are cut, then RE-LANDED by
    // re-apply (seq > replay floor, never skipped): the safe
    // direction, exercised end-to-end here.
    {
        use crate::repl::record::TxPurpose;
        let dir = tempfile::tempdir().expect("tempdir");
        // Same reachable shape as the synced-window case, but
        // the checkpoint only certified up to seq 3: build383's
        // mark_synced_to(3) persists (applied=2 clamped by the
        // open TxBegin(3), synced=3) directly.
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (appn383(D1, 0, 2, 1, 100), true),
                (
                    RecordKind::TxBegin {
                        txid: 77,
                        table: "trades".to_string(),
                        schema_version: 1,
                        purpose: TxPurpose::Copy,
                    },
                    true,
                ),
                (appn383(D1, 2, 2, 10, 200), true),
                (appn383(D1, 4, 2, 20, 300), true),
            ],
            3,
        );
        let (engine, state) = open383(dir.path());
        assert_eq!(state.persisted_applied_seq(), 2, "blocked-clamped applied");
        assert_eq!(state.persisted_synced_seq(), 3);
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows383(&engine),
            vec![Some("1".to_string()), Some("2".to_string())],
            "seq-4/5 rows above synced floor are cut at heal"
        );
        for (seq, kind) in [
            (4u64, appn383(D1, 2, 2, 10, 200)),
            (5u64, appn383(D1, 4, 2, 20, 300)),
        ] {
            let redeliver = crate::repl::LogRecord::new(seq, 1, kind);
            engine
                .apply_log_record(&redeliver)
                .expect("re-land above-synced seq");
        }
        assert_eq!(
            rows383(&engine),
            vec![
                Some("1".to_string()),
                Some("2".to_string()),
                Some("10".to_string()),
                Some("11".to_string()),
                Some("20".to_string()),
                Some("21".to_string()),
            ],
            "re-delivered seq 4 must re-land exactly"
        );
        drop(engine);
        drop(state);
    }
    // TxCommit marker advance (#383): a COPY-only partition
    // healed to the understated proof 0 (floor below the tx
    // begin, no synced coverage) writes marker (1, 0, 4);
    // catch-up re-apply of the TxCommit must ADVANCE it to
    // (4, 2, 4) exactly like an Append land. Before this fix
    // TxCommit land never advanced heal provenance, so the
    // stale proven-0 marker survived convergence.
    {
        use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
        let dir = tempfile::tempdir().expect("tempdir");
        let dt = Date::parse(D1).expect("date");
        let begin = RecordKind::TxBegin {
            txid: 77,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        };
        let chunk = RecordKind::TxChunk {
            txid: 77,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: dt,
                placement: TxPlacement::Segment,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![100, 101]),
                    ColumnData::Float(vec![1.5, 2.5]),
                ],
            }],
        };
        let commit = RecordKind::TxCommit {
            txid: 77,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![TxPartitionCommit {
                date: dt,
                placement: TxPlacement::Segment,
                start_row: 0,
                row_count: 2,
            }],
        };
        build383(
            dir.path(),
            vec![
                (create383(), true),
                (begin.clone(), true),
                (chunk.clone(), true),
                (commit.clone(), true),
            ],
            4,
        );
        let (engine, state) = open383(dir.path());
        state.force_set_applied_persisted(1).expect("floor");
        engine.heal_excess_rows_beyond_log(0).expect("heal");
        assert_eq!(
            rows383(&engine).len(),
            0,
            "heal cuts COPY rows to proven 0 below the floor"
        );
        let proof = crate::partition::read_heal_proof(dir.path());
        assert_eq!(
            proof.get(&("trades".to_string(), D1.to_string())),
            Some(&(1, 0, 4)),
            "marker must record (floor=1, proven=0, horizon=4): {proof:?}"
        );
        for (seq, kind) in [(2u64, begin), (3u64, chunk), (4u64, commit)] {
            let rec = crate::repl::LogRecord::new(seq, 1, kind);
            engine.apply_log_record(&rec).expect("catch-up apply");
        }
        assert_eq!(
            rows383(&engine),
            vec![Some("1.5".to_string()), Some("2.5".to_string())],
            "catch-up TxCommit must re-land the COPY rows"
        );
        let proof = crate::partition::read_heal_proof(dir.path());
        assert_eq!(
            proof.get(&("trades".to_string(), D1.to_string())),
            Some(&(4, 2, 4)),
            "TxCommit land must advance the heal marker to (4, 2, 4): {proof:?}"
        );
        drop(engine);
        drop(state);
    }
}

/// F3 (durability audit): after a checkpoint writes the
/// `.checksums` sidecar, a flipped byte in a checkpointed raw
/// column file is detected instead of served silently:
/// `VERIFY TABLE` reports the mismatch, and after reopen the
/// partition is refused with `CorruptColumnFile` (SQLSTATE
/// XX001 at the pgwire layer) rather than serving wrong rows.
/// Before F3 the reopen served the corrupted double forever.
#[test]
fn checkpointed_bit_rot_detected_by_verify_table_and_reopen() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use std::io::{Seek, SeekFrom, Write as _};
    use std::path::Path;

    use crate::{ColumnData, ColumnDef, ColumnType, Error, QueryResult};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let open = |root: &Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "f3-bitrot".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        (engine, state)
    };

    // Phase 1: create + append via WAL, apply, checkpoint.
    {
        let (engine, state) = open(&root);
        let wal = state.wal().expect("wal open");
        let create = wal
            .append_no_wait(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
            )
            .expect("append create");
        engine.apply_log_record(&create).expect("apply create");
        let append = wal
            .append_no_wait(
                RecordKind::Append {
                    table: "trades".to_string(),
                    date,
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![
                            1_765_440_000_000_000_000,
                            1_765_440_000_000_000_001,
                        ]),
                        ColumnData::SymbolStr(vec![
                            Some("AAPL".to_string()),
                            Some("MSFT".to_string()),
                        ]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                },
                1,
            )
            .expect("append rows");
        engine.apply_log_record(&append).expect("apply append");
        engine.checkpoint_applied().expect("checkpoint");
    }
    let sidecar = root.join("2026.12.11").join("trades").join(".checksums");
    assert!(sidecar.exists(), "checkpoint must write the sidecar");

    // Bit rot lands while the server is down.
    {
        let px = root.join("2026.12.11").join("trades").join("px");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&px)
            .expect("open px");
        f.seek(SeekFrom::Start(0)).expect("seek px");
        let mut byte = [0u8; 1];
        use std::io::Read as _;
        f.read_exact(&mut byte).expect("read px byte");
        f.seek(SeekFrom::Start(0)).expect("seek px back");
        f.write_all(&[byte[0] ^ 0xFF]).expect("flip px byte");
    }

    // Reopen: recovery refuses the partition; VERIFY TABLE
    // reports the mismatch; SELECT surfaces CorruptColumnFile
    // instead of the wrong double.
    let (engine, _state) = open(&root);
    match engine.execute("VERIFY TABLE trades").expect("verify table") {
        QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            assert!(
                rows.iter().any(|r| r
                    == &vec![
                        Some("2026.12.11".to_string()),
                        Some("px".to_string()),
                        Some("mismatch".to_string()),
                    ]),
                "VERIFY TABLE must report px mismatch, got {rows:?}"
            );
        }
        other => panic!("VERIFY TABLE must return rows, got {other:?}"),
    }
    let err = engine
        .execute("SELECT px FROM trades")
        .expect_err("query on bit-rotted partition must fail");
    assert!(
        matches!(&err, Error::CorruptColumnFile(_)),
        "expected CorruptColumnFile (XX001), got {err:?}"
    );
}

/// F7 ordering (powerloss monotonic cuts): a tombstone/update
/// pointer must not become durable before the column bytes it
/// indexes. With the deferred-sync fault armed (the primitive
/// `sync_live_partition` fails), standalone DELETE/UPDATE must
/// fail BEFORE publishing any pointer. Previously they
/// published fsynced bitmaps/pointers while column tails could
/// still tear short of snapshot_end on power loss — the next
/// boot then hard-refused (`snapshot_end exceeds recovered
/// physical rows`) on a directory whose acked work was intact
/// in the WAL-less journal sense.
#[test]
fn delete_update_sync_columns_before_publishing_pointer() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("disk engine"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00','AAA',1.5), \
                 ('2026-12-11 10:00:01','BBB',2.5), \
                 ('2026-12-11 10:00:02','CCC',3.5)",
        )
        .expect("seed");
    let part = dir.path().join("2026.12.11").join("t");
    let syms = |engine: &Engine| -> Vec<String> {
        match engine
            .execute("SELECT sym FROM t ORDER BY ts")
            .expect("select")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    };

    crate::partition::set_deferred_sync_fault(true);
    let res = engine.execute("DELETE FROM t WHERE sym = 'BBB'");
    let ures = engine.execute("UPDATE t SET px = 9.5 WHERE sym = 'AAA'");
    crate::partition::set_deferred_sync_fault(false);
    assert!(
        res.is_err(),
        "DELETE must fail when pre-publish column sync fails: {res:?}"
    );
    assert!(
        ures.is_err(),
        "UPDATE must fail when pre-publish column sync fails: {ures:?}"
    );
    assert_eq!(syms(&engine), ["AAA", "BBB", "CCC"], "nothing published");
    assert!(
        !part.join(".deleted").exists(),
        "tombstone pointer must not be published"
    );
    assert!(
        !part.join(".updated").exists(),
        "update pointer must not be published"
    );

    // Clean retry works once the fault clears.
    engine
        .execute("DELETE FROM t WHERE sym = 'BBB'")
        .expect("delete after disarm");
    assert_eq!(syms(&engine), ["AAA", "CCC"]);
    engine
        .execute("UPDATE t SET px = 9.5 WHERE sym = 'AAA'")
        .expect("update after disarm");
    match engine
        .execute("SELECT px FROM t WHERE sym = 'AAA'")
        .expect("px")
    {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("9.5"));
        }
        other => panic!("select must return rows, got {other:?}"),
    }
}

/// Perf fix (durability round 2): the throttled periodic
/// checkpoint must run OFF the writer path. Claiming it returns
/// immediately, and a detached worker then (a) refreshes the
/// `.checksums` sidecar and (b) advances the persisted
/// `synced_seq` watermark to at most the seq sampled at spawn.
/// Before the fix the claiming INSERT thread itself ran the
/// O(tree) checksum sweep + whole-filesystem `syncfs` under
/// the repl write lock.
#[test]
fn throttled_checkpoint_runs_detached_and_advances_watermark() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use crate::{ColumnData, ColumnDef, ColumnType};
    use std::path::Path;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "async-ckpt".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let wal = state.wal().expect("wal open");
    let create = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("append create");
    engine.apply_log_record(&create).expect("apply create");
    let append = wal
        .append_no_wait(
            RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![1_765_440_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                    ColumnData::Float(vec![1.5]),
                ],
            },
            1,
        )
        .expect("append rows");
    engine.apply_log_record(&append).expect("apply append");
    // Push applied progress past the claim floor (1024) so the
    // throttled checkpoint is due on the next writer call.
    let mut last_seq = append.seq;
    for _ in 0..1030 {
        let r = wal
            .append_no_wait(RecordKind::Noop, 1)
            .expect("append noop");
        engine.apply_log_record(&r).expect("apply noop");
        last_seq = r.seq;
    }
    let sidecar: &Path = &root.join("2026.12.11").join("trades").join(".checksums");
    assert!(!sidecar.exists(), "no checkpoint yet: no sidecar");

    // The claim itself must not block on the checkpoint proper.
    let t0 = std::time::Instant::now();
    engine.maybe_checkpoint_applied_locked();
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(5),
        "throttled checkpoint claim blocked the writer: {:?}",
        t0.elapsed()
    );

    // The detached worker refreshes the sidecar and certifies
    // the sampled seq. Wait for the worker to *finish* — the
    // in-flight post clears only at worker exit, after certify,
    // sync and mark — instead of polling for the effects within a
    // wall-clock deadline: under host load the worker's certify
    // sweep + whole-filesystem sync can take longer than any
    // fixed seconds while still progressing (the #30 flake
    // failed 1/20 at load 24 on the old 15 s poll). The 60 s
    // bound is only a hang guard (the sibling checkpoint tests'
    // drain bound); a worker that finishes without certifying
    // still fails the effect assertions below.
    let state_path = root.join(".repl_state");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(
        !state.checkpoint_in_flight_for_test(),
        "detached checkpoint worker did not finish within 60s"
    );
    assert!(
        sidecar.exists(),
        "detached checkpoint must write the sidecar"
    );
    let state_text = std::fs::read_to_string(&state_path).unwrap_or_default();
    assert!(
        state_text.contains(&format!("synced_seq={last_seq}")),
        "detached checkpoint must advance synced_seq to {last_seq}; state file: {state_text}"
    );
}

/// Regression (#209): a pure-insert `TxDmlCommit` must NOT run
/// the synchronous apply-time checkpoint (O(tree bytes) sidecar
/// CRC sweep + whole-tree sync on every COMMIT, and the sidecar
/// rewrite invalidated the checksum-verdict memo so the next
/// BEGIN re-read every column file). It lands through the same
/// idempotent `apply_append` as a plain Append, which never
/// checkpoints at apply time; the WAL owns durability and
/// startup replay checkpoints once at the end. Deterministic
/// counter assertion, not timing: the persisted `synced_seq`
/// watermark must not advance and no `.checksums` sidecar may
/// appear across pure-insert commits, while an explicit
/// checkpoint (the replay-end form) still certifies them.
/// Pre-fix this fails: the first TxDmlCommit checkpoints
/// synchronously, advancing `synced_seq` and writing the sidecar.
#[test]
fn pure_insert_txdml_commit_skips_sync_checkpoint() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use crate::repl::record::{TxDmlInsertPartition, TxDmlTableCommit};
    use crate::{ColumnData, ColumnDef, ColumnType};
    use std::path::Path;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ];
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "txdml-ckpt".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let wal = state.wal().expect("wal open");
    let state_path = root.join(".repl_state");
    let synced = |root: &Path| -> u64 {
        let text = std::fs::read_to_string(root.join(".repl_state")).expect("state file");
        text.lines()
            .find_map(|l| l.strip_prefix("synced_seq="))
            .and_then(|v| v.trim().parse().ok())
            .expect("synced_seq field")
    };
    let sidecar: &Path = &root.join("2026.12.11").join("trades").join(".checksums");

    let create = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("append create");
    engine.apply_log_record(&create).expect("apply create");
    let append = wal
        .append_no_wait(
            RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![
                        1_765_440_000_000_000_000,
                        1_765_440_000_100_000_000,
                    ]),
                    ColumnData::SymbolStr(vec![Some("AAPL".to_string()), Some("MSFT".to_string())]),
                    ColumnData::Float(vec![1.5, 2.5]),
                ],
            },
            1,
        )
        .expect("append rows");
    engine.apply_log_record(&append).expect("apply append");
    // The plain Append must not have checkpointed either: the
    // watermark still lags the applied Append.
    let synced_after_append = synced(&root);
    assert!(
            synced_after_append < append.seq,
            "plain Append must not checkpoint at apply time (synced={synced_after_append}, append seq={})",
            append.seq
        );
    let _ = create.seq;

    let insert_commit = |txid: u64, start_row: u64| {
        RecordKind::TxDmlCommit(TxDmlCommit {
            txid,
            now_ns: 1,
            tables: vec![TxDmlTableCommit {
                table: "trades".to_string(),
                schema_version: 1,
                deletes: Vec::new(),
                updates: Vec::new(),
                inserts: vec![TxDmlInsertPartition {
                    date,
                    start_row,
                    columns: vec![
                        ColumnData::Timestamp(vec![1_765_440_000_200_000_000]),
                        ColumnData::SymbolStr(vec![Some("NVDA".to_string())]),
                        ColumnData::Float(vec![3.5]),
                    ],
                }],
            }],
        })
    };
    let count = |engine: &Engine| -> i64 {
        match engine.execute("SELECT COUNT(*) FROM trades") {
            Ok(crate::QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
                Some(crate::Value::Long(n)) => *n,
                other => panic!("unexpected count value {other:?}"),
            },
            other => panic!("unexpected count result {other:?}"),
        }
    };

    // Two pure-insert commits in a row: rows land and are
    // visible, but neither may checkpoint synchronously.
    let mut last_seq = append.seq;
    for (txid, start_row) in [(77u64, 2u64), (78u64, 3u64)] {
        let rec = wal
            .append_no_wait(insert_commit(txid, start_row), 1)
            .expect("append txdml");
        engine.apply_log_record(&rec).expect("apply txdml");
        last_seq = rec.seq;
        assert_eq!(
            synced(&root),
            synced_after_append,
            "pure-insert TxDmlCommit must not advance synced_seq \
                 (synchronous O(tree) checkpoint per COMMIT, #209)"
        );
        assert!(
            !sidecar.exists(),
            "pure-insert TxDmlCommit must not rewrite .checksums sidecars"
        );
    }
    assert_eq!(count(&engine), 4, "both TxDmlCommit inserts landed");

    // The replay-end certification still works on demand:
    // checkpoint_applied certifies the partition manifest (#397
    // Step 1b) and its `.checksums` cache, and certifies the
    // applied prefix (startup replay calls it once at the end).
    // (Oracle note: before Step 1b this asserted only the
    // sidecar; the manifest is now the certification record and
    // the sidecar remains its Stage-1 cache — see the Step 1b
    // report §"Oracle changes".)
    engine.checkpoint_applied().expect("checkpoint");
    assert_eq!(synced(&root), last_seq);
    assert!(sidecar.exists(), "checkpoint must write the sidecar");
    let manifest_path = sidecar.with_file_name(".manifest");
    assert!(
        manifest_path.exists(),
        "checkpoint must write the partition manifest (#397 Step 1b)"
    );
    let manifest =
        crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join("trades"))
            .expect("read manifest")
            .expect("manifest present");
    assert_eq!(manifest.rows, 4, "manifest certifies all landed rows");
    assert_eq!(manifest.lsn, last_seq, "manifest lsn = certified applied");
    let _ = &state_path;
}

/// Bounded checkpoint sync (perf fix): `sync_filesystem` syncs
/// exactly the data tree (nested files + directories) instead
/// of `syncfs`-ing the whole filesystem, errors on a missing
/// or non-directory root, and skips non-regular entries.
#[test]
fn sync_filesystem_syncs_bounded_tree() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(root.join("2026.12.11").join("t").join("gen-000001")).expect("dirs");
    std::fs::write(root.join("2026.12.11/t/gen-000001/px"), b"12345678").expect("file");
    std::fs::write(root.join(".repl_state"), b"mode=manual\n").expect("state");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            root.join("2026.12.11/t/gen-000001/px"),
            root.join("2026.12.11/t/link"),
        )
        .expect("symlink");
    }
    sync_filesystem(&root).expect("bounded tree sync");
    assert!(
        sync_filesystem(&root.join("missing")).is_err(),
        "missing root must error (as syncfs's open did)"
    );
    assert!(
        sync_filesystem(&root.join(".repl_state")).is_err(),
        "non-directory root must error"
    );
}

/// #392 S5: a registered tier root outside the engine root must
/// be fsynced before `synced_seq` certifies. A missing tier root
/// fails certification (watermark unchanged); once present the
/// same call certifies; clearing the roots restores the plain
/// single-root path.
#[test]
fn sync_roots_missing_tier_root_blocks_certification_392() {
    use crate::repl::state::{ReplConfig, ReplMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    std::fs::create_dir_all(&root).expect("root");
    let tier = dir.path().join("tier-cold");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "s5-tier-sync".to_string(),
            ..Default::default()
        },
    )
    .expect("repl state");
    state.set_applied(2).expect("set applied 2");
    state.set_sync_roots(vec![tier.clone(), root.clone()]);
    assert!(
        !state.sync_and_mark_synced_to(2),
        "missing tier root must refuse certification"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        0,
        "failed certification must not advance synced"
    );
    std::fs::create_dir_all(&tier).expect("tier root");
    assert!(
        state.sync_and_mark_synced_to(2),
        "present tier root certifies"
    );
    assert_eq!(state.persisted_synced_seq(), 2);
    state.set_applied(3).expect("set applied 3");
    state.set_sync_roots(vec![]);
    assert!(
        state.sync_and_mark_synced_to(3),
        "no extra roots: plain path"
    );
    assert_eq!(state.persisted_synced_seq(), 3);
}

/// #382 step 2: the scoped checkpoint releases the seal-publish
/// guard before its fsync loop, so a waiting seal publish is
/// not held behind a slow checkpoint sync. With the one-shot
/// delay armed inside the fsync loop, acquiring
/// `seal_publish_guard` from another thread must succeed well
/// inside the delay window (pre-fix it waits out the delay).
#[test]
fn checkpoint_sync_releases_seal_publish_before_fsync_loop_382() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        crate::repl::state::ReplConfig {
            mode: crate::repl::state::ReplMode::Manual,
            node_id: "stall382-step2".to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: crate::AckMode::Local,
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.5)")
        .expect("seed");

    let eng = Arc::clone(&engine);
    let checkpoint = std::thread::spawn(move || {
        set_checkpoint_sync_delay_ms(10_000);
        eng.checkpoint_applied()
    });
    // #564: wait for the EVENT (delay hook entered, checkpoint
    // parked in its fsync loop) instead of a fixed 700 ms sleep
    // that a loaded host can miss. Why-line: before = sleep 700 ms
    // then probe bound 1 s; after = poll the reached flag (10 s
    // safety bound), then probe bound 5 s — still well inside the
    // 10 s delay window, so a checkpoint that holds the guard
    // through its loop (pre-fix) still fails, while a merely slow
    // or loaded host no longer races the setup sleep.
    let reached_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !crate::checkpoint_sync_delay_reached() {
        assert!(
            std::time::Instant::now() < reached_deadline,
            "checkpoint never entered its fsync-loop delay hook"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    eprintln!("checkpoint_sync_releases_seal_publish_before_fsync_loop_382 delay reached N=1");

    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let publisher = std::thread::spawn(move || {
        let _guard = crate::cluster::seal_publish_guard();
        let _ = tx.send(());
    });
    let acquired = rx.recv_timeout(std::time::Duration::from_secs(5));
    assert!(
        acquired.is_ok(),
        "seal_publish_guard must be released before the checkpoint fsync loop (#382 step 2)"
    );
    publisher.join().expect("publisher thread");
    set_checkpoint_sync_delay_ms(0);
    checkpoint
        .join()
        .expect("checkpoint thread")
        .expect("checkpoint completes");
}

/// #523 audit: the scoped synchronous checkpoint must never hold
/// `seal_publish_guard` while waiting for the repl write lock.
/// Snapshot capture takes the locks in the order repl-write ->
/// seal-publish, so a checkpoint that takes seal-publish first and
/// then blocks on the repl write lock inside `certify_partition`
/// forms an AB-BA cycle with any concurrent capture. Apply-time
/// checkpoints were safe only by accident (their callers already
/// held the reentrant repl write lock); unlocked callers (tier
/// MOVE's pre-move certification) deadlock. Choreography: this
/// thread holds the repl write lock exactly as a capture does,
/// a checkpoint runs unlocked on its own thread, and a publisher
/// probe must acquire the seal-publish guard while the checkpoint
/// is parked. Pre-fix the checkpoint holds the guard and the
/// probe times out; post-fix the checkpoint waits for the repl
/// lock before touching the guard and the probe succeeds at once.
#[test]
fn checkpoint_never_holds_seal_publish_while_waiting_for_repl_write_523() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-seal-order-523".to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: crate::AckMode::Local,
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.5)")
        .expect("seed");

    // Hold the repl write lock exactly as snapshot capture does
    // while it waits for the seal-publish guard.
    let _repl = engine.repl_write_lock().lock();
    let eng = Arc::clone(&engine);
    let checkpoint = std::thread::spawn(move || eng.checkpoint_applied());
    // Let the checkpoint reach its repl-write wait (the tree is
    // tiny; the scoped walk is metadata-only).
    std::thread::sleep(Duration::from_millis(1500));

    let (tx, rx) = mpsc::channel::<()>();
    let publisher = std::thread::spawn(move || {
        let _guard = crate::cluster::seal_publish_guard();
        let _ = tx.send(());
    });
    let acquired = rx.recv_timeout(Duration::from_secs(2));
    assert!(
        acquired.is_ok(),
        "seal_publish_guard must stay free while an unlocked checkpoint \
         waits for the repl write lock (lock order repl-write -> \
         seal-publish, #523)"
    );
    drop(_repl);
    publisher.join().expect("publisher thread");
    checkpoint
        .join()
        .expect("checkpoint thread")
        .expect("checkpoint completes");
}

/// #483/#484 round 5: the worker-side certification predicates
/// (the live successors of the deleted apply-time `publish_barrier`):
/// `seal_rewrite_risk` must fire for a plain seal of an unsealed
/// partition (it permutes rows even with no overlays — pre-fix the
/// overlay-only predicate returned false), `overlay_publish_risk`
/// must fire over a live tombstone overlay, and `seal_rewrite_risk`
/// must NOT fire for a re-seal of an already sealed-clean,
/// overlay-free partition (no rewrite risk; no certification owed).
#[test]
fn publish_risk_predicates_483() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        crate::repl::state::ReplConfig {
            mode: crate::repl::state::ReplMode::Manual,
            node_id: "barrier483".to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: crate::AckMode::Local,
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    let date = crate::Date::new(2026, 12, 11).expect("date");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create clustered");
    // Interleaved cluster keys: a seal permutes these rows.
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00','CCC',3.0), \
             ('2026-12-11 10:01:00','AAA',1.0), \
             ('2026-12-11 10:02:00','BBB',2.0)",
        )
        .expect("insert interleaved");
    let handle = engine.lookup_table("t").expect("table t");
    assert!(
        seal_rewrite_risk(&handle, date),
        "plain seal of an unsealed partition must certify (permutation risk)"
    );
    // A live tombstone overlay after DELETE.
    engine
        .execute("DELETE FROM t WHERE px = 1.0")
        .expect("delete creates tombstone overlay");
    assert!(
        overlay_publish_risk(&handle, date),
        "publish over a live overlay must certify"
    );
    // Seal it clean; a re-seal then rewrites the same row order.
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal (vacuum-filters the tombstone)");
    assert!(
        !seal_rewrite_risk(&handle, date),
        "re-seal of a sealed-clean overlay-free partition needs no certification"
    );
}

/// #392 S5 engine wiring: `checkpoint_applied` refreshes the
/// tier roots from the engine's registry and refuses to certify
/// while a tier tree cannot be synced; with the tree back, the
/// same checkpoint certifies again.
#[test]
fn checkpoint_applied_refuses_certify_when_tier_root_missing_392() {
    use crate::repl::state::{ReplConfig, ReplMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "s5-engine".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("cold".to_string(), tier.clone())],
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .checkpoint_applied()
        .expect("checkpoint with tier present");
    let synced_ok = state.persisted_synced_seq();
    assert!(synced_ok > 0, "checkpoint must certify with tier present");
    std::fs::remove_dir_all(&tier).expect("remove tier root");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5)")
        .expect("insert");
    assert!(
        engine.checkpoint_applied().is_err(),
        "checkpoint must fail while the tier root is missing"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced_ok,
        "failed checkpoint must not advance synced"
    );
    std::fs::create_dir_all(&tier).expect("recreate tier root");
    engine
        .checkpoint_applied()
        .expect("checkpoint recovers once tier root is back");
    assert!(state.persisted_synced_seq() > synced_ok);
}

/// #495 regression (deterministic form): the first checkpoint after
/// a restart — whose stamp map is empty, so every partition is
/// dirty and fully re-verified — must sync each tree file at most
/// twice (scoped changed-file sync + certification phase-3 sync),
/// with NO whole-tree `sync_filesystem` sweep of the tier roots.
/// On the pre-fix tree the tier trees were swept twice more per
/// checkpoint (`sync_extra_roots` before and after the scoped pass:
/// ~800 sequential fsyncs stretched the #316 recovery boot past
/// 300 s under disk saturation). The integration form of this
/// check (reopen under the watch) is timing-flaky — an
/// intermittent whole-tree verify sweep fires during open on some
/// runs — so this form drives `checkpoint_applied` directly after
/// clearing the stamps, which is exactly the boot-end state.
#[cfg(unix)]
#[test]
fn checkpoint_after_stamp_loss_syncs_each_tree_file_at_most_twice_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    fn count_files(roots: &[std::path::PathBuf]) -> usize {
        let mut n = 0;
        let mut stack: Vec<std::path::PathBuf> = roots.to_vec();
        while let Some(d) = stack.pop() {
            let Ok(rd) = std::fs::read_dir(&d) else {
                continue;
            };
            for entry in rd.flatten() {
                let Ok(ty) = entry.file_type() else { continue };
                if ty.is_dir() {
                    stack.push(entry.path());
                } else if ty.is_file() {
                    n += 1;
                }
            }
        }
        n
    }
    fn drain_checkpoint_worker(state: &ReplState) {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !state.checkpoint_in_flight_for_test(),
            "detached checkpoint worker did not drain within 60s"
        );
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "boot495-unit".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("cold".to_string(), tier.clone())],
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, tag TEXT)")
        .expect("create trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, px DOUBLE)")
        .expect("create quotes");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00','AAA',1.5,'x'), \
             ('2026-12-11T10:01:00','BBB',2.5,'yy'), \
             ('2026-12-11T10:02:00','CCC',3.5,'zzz')",
        )
        .expect("insert trades cold-to-be");
    engine
        .execute(
            "INSERT INTO quotes VALUES \
             ('2026-12-11T10:00:00',10.5), ('2026-12-11T10:01:00',11.5)",
        )
        .expect("insert quotes cold-to-be");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
        .expect("move 2026-12-11 to cold tier");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-12T10:00:00','DDD',4.5,'a'), \
             ('2026-12-12T10:01:00','EEE',5.5,'bb')",
        )
        .expect("insert trades hot");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12T10:00:00',12.5)")
        .expect("insert quotes hot");
    engine
        .checkpoint_applied()
        .expect("initial checkpoint stamps the tree");
    drain_checkpoint_worker(&state);
    let synced0 = state.persisted_synced_seq();
    assert!(synced0 > 0, "initial checkpoint must certify");
    // Uncertified rows land after certification (kill -9 shape),
    // one per partition so every manifest is behind the candidate.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:03:00','FFF',9.9,'wwww')")
        .expect("uncertified cold trade");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
        .expect("uncertified hot trade");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-11T10:02:00',19.9)")
        .expect("uncertified cold quote");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12T10:01:00',19.5)")
        .expect("uncertified hot quote");
    drain_checkpoint_worker(&state);

    let roots = vec![root.clone(), tier.clone()];
    let total_files = count_files(&roots) as u64;
    // Live partitions by construction: 2 tables x 2 dates (the
    // 2026-12-11 date lives only in the tier root; the source
    // stub dirs a tier move leaves behind are not live partitions
    // and certify to Skipped without a phase-3 sync).
    let partitions: u64 = 4;
    assert!(
        total_files >= 20,
        "tree must hold real files, got {total_files}"
    );

    // Simulate the restart stamp loss: the stamp map does not
    // survive a restart, so the first checkpoint re-verifies and
    // re-syncs everything — but (post-#495) each file at most
    // twice, and with no whole-tree sweep of any root.
    let taken = state.take_checkpoint_stamps();
    eprintln!(
        "boot495: cleared {n} checkpoint stamps to simulate restart",
        n = taken.len()
    );
    state.store_checkpoint_stamps(crate::repl::state::CheckpointStamps::new());

    crate::set_checkpoint_fsync_watch(true);
    let result = engine.checkpoint_applied();
    let counts = crate::checkpoint_fsync_counts();
    crate::set_checkpoint_fsync_watch(false);
    result.expect("stamp-loss checkpoint must certify");

    let syncs: u64 = counts.iter().sum();
    // Scoped sync: every file once (all stamp-dirty) + one sidecar
    // push per partition (may duplicate the sidecar already in the
    // changed set). Certification phase 3: each partition's files
    // once (a subset of the tree) + one dictionary sync per
    // partition. Total <= 2*F + 2*P; slack covers root-level
    // re-syncs (dictionary) and partitions certified unchanged.
    let bound = 2 * total_files + 2 * partitions + 24;
    eprintln!(
        "boot495: stamp-loss checkpoint syncs={syncs} \
         sites[scoped,syncfs,certify]={counts:?} files={total_files} \
         partitions={partitions} bound={bound} (cases examined: N=1 stamp-loss checkpoint)"
    );
    assert_eq!(
        counts[1],
        0,
        "tier/hot roots must not be whole-tree swept in the scoped \
         checkpoint (sync_filesystem site fired {n} times)",
        n = counts[1]
    );
    assert!(
        syncs <= bound,
        "stamp-loss checkpoint performed {syncs} counted fsyncs over \
         {total_files} files (bound {bound}): each tree file must be \
         synced at most twice"
    );

    // Correctness first: every acknowledged row is present and the
    // synced watermark advanced past the initial checkpoint.
    let trades = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select trades");
    let text = format!("{trades:?}");
    for px in ["1.5", "2.5", "3.5", "4.5", "5.5", "8.8", "9.9"] {
        assert!(text.contains(px), "trades must contain px={px}: {text}");
    }
    let quotes = engine
        .execute("SELECT px FROM quotes ORDER BY px")
        .expect("select quotes");
    let text = format!("{quotes:?}");
    for px in ["10.5", "11.5", "12.5", "19.5", "19.9"] {
        assert!(text.contains(px), "quotes must contain px={px}: {text}");
    }
    assert!(
        state.persisted_synced_seq() > synced0,
        "stamp-loss checkpoint must advance synced past {synced0}, got {}",
        state.persisted_synced_seq()
    );

    // Edge: with stamps intact, a one-row checkpoint is scoped —
    // it must not re-sync the whole tree again.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:03:00','HHH',7.7,'z')")
        .expect("one more hot trade");
    drain_checkpoint_worker(&state);
    crate::set_checkpoint_fsync_watch(true);
    let result2 = engine.checkpoint_applied();
    let counts2 = crate::checkpoint_fsync_counts();
    crate::set_checkpoint_fsync_watch(false);
    result2.expect("scoped checkpoint must certify");
    let syncs2: u64 = counts2.iter().sum();
    eprintln!(
        "boot495: scoped checkpoint syncs={syncs2} sites={counts2:?} \
         (cases examined: N=1 scoped re-checkpoint)"
    );
    assert!(
        syncs2 <= 4 * partitions + 24,
        "stamped checkpoint must stay scoped, got {syncs2} syncs \
         (sites {counts2:?}) over {total_files} files"
    );
    assert_eq!(
        counts2[1], 0,
        "scoped checkpoint must not whole-tree sweep either"
    );
}

/// #446: a tier move that switches location and deletes the
/// source copy while the synchronous checkpoint's manifest
/// certification is parked between capture and its overlay
/// payload read must not lose the UPDATE overlay or fail the
/// checkpoint (on the base this is exactly the leader's
/// `overlay payload ... unreadable — refusing to certify`
/// failed-stop). The acknowledged update must read back from the
/// live (warm) copy, and a genuinely missing payload under an
/// unchanged live pointer must still be refused.
#[test]
fn tier_move_during_certify_keeps_update_overlay_446() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let warm = dir.path().join("tier-warm");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&warm).expect("warm");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "tier-update-446".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("warm".to_string(), warm.clone())],
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:01:00', 2.5)",
        )
        .expect("insert");
    let date = crate::types::Date::new(2026, 12, 11).expect("date");
    let part_root = root.join("2026.12.11").join("trades");

    // Park the UPDATE's checkpoint certification after capture,
    // before the overlay-payload read.
    let (parked_tx, parked_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    crate::manifest_writer::set_certify_pause_hook(
        part_root.clone(),
        Box::new(move || {
            let _ = parked_tx.send(());
            let _ = release_rx.recv();
        }),
    );
    // Drive the apply the way the raft SM thread does — a
    // hand-built UpdateCommit through log_and_apply_locked — so
    // no originator scan snapshot pin is alive during certify
    // (an execute()-driven UPDATE keeps its scan pin in frame
    // and would mask the race).
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("trades").expect("handle");
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("live layout");
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let record = crate::repl::RecordKind::UpdateCommit {
        txid: 446_001,
        table: "trades".to_string(),
        schema_version: handle.schema_version(),
        now_ns: 0,
        partitions: vec![crate::repl::UpdatePartitionCommit {
            date,
            layout,
            snapshot_end: physical,
            patches: vec![crate::repl::UpdateColumnPatch {
                column: "px".to_string(),
                positions: vec![0],
                values: crate::types::ColumnData::Float(vec![9.5]),
            }],
        }],
    };
    let eng = Arc::clone(&engine);
    let updater = std::thread::spawn(move || {
        let _lock = eng.repl_write_lock().lock();
        eng.log_and_apply_locked(record)
    });
    // `#397 Step 2a oracle change:` a positional UPDATE commit no
    // longer checkpoints synchronously inside apply, so the
    // updater thread now completes without ever parking in
    // certification. Before: this thread parked inside the
    // synchronous checkpoint, still holding the hand-built apply
    // context, when `parked_rx` fired. After: join the updater,
    // then explicitly drive the detached checkpoint worker
    // (64 MiB byte-bound claim, same forcing as
    // `apply_checkpoint_scoped_to_dirty_partitions`) and park
    // THAT worker at the same hook. The #446 race under test is
    // unchanged: certification has captured the hot copy and
    // pauses before the overlay-payload read, while the tier
    // move below switches and deletes that captured source.
    let updated = updater
        .join()
        .expect("updater thread")
        .expect("UPDATE apply must succeed before deferred certification (#446)");
    let _ = updated;
    state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
    engine.maybe_checkpoint_applied();
    parked_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("certification parked after capture (#446 hook, detached worker)");

    // Move the partition hot -> warm while certification is
    // parked: the mover switches location and tries to delete
    // the captured hot source.
    let tiers = engine.tier_registry().expect("tier registry");
    let outcome = tiers
        .move_date(
            date,
            "warm",
            crate::tiering::MoveOptions {
                rate_bytes_per_sec: 0,
                pin_wait: Duration::from_millis(300),
                finalize_check: None,
            },
        )
        .expect("tier move while certify parked");
    eprintln!("446 tier-move outcome while parked: {outcome:?} (N=1 race)");
    let _ = release_tx.send(());
    // Drain the detached certification worker before reading the
    // live copy, so no late publish can race the asserts below.
    let drain_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < drain_deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        !state.checkpoint_in_flight_for_test(),
        "detached checkpoint worker did not drain within 60s after release"
    );

    // The acknowledged update reads back from the live copy.
    let rows = match engine
        .execute("SELECT px FROM trades ORDER BY ts")
        .expect("select after move")
    {
        crate::QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| r.into_iter().next().flatten())
            .collect::<Vec<Option<String>>>(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        rows,
        vec![Some("9.5".to_string()), Some("2.5".to_string())],
        "acknowledged UPDATE must survive the tier move"
    );
    let warm_part = warm.join("2026.12.11").join("trades");
    assert!(
        warm_part.join(".updated").is_file(),
        "live warm copy must carry the .updated pointer"
    );
    let payloads: Vec<std::path::PathBuf> = std::fs::read_dir(&warm_part)
        .expect("warm part")
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            let n = p
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            n.starts_with(".upd-") && n.ends_with(".bin")
        })
        .collect();
    assert_eq!(payloads.len(), 1, "warm copy payloads: {payloads:?}");

    // Genuine loss (payload gone, pointer unchanged, no move).
    // #509 review semantics: this TIER partition now defers
    // exactly like a hot one — the verdict comes from the real
    // hot-root WAL (`state.wal_dir()`), not a tier-local `wal/`
    // guess (which refused here pre-fix and reintroduced #509
    // on tiered trees). The scoped certify SKIPS the partition
    // (nothing certifies the missing payload; it stays dirty
    // for the next round / boot replay repair), and the
    // whole-tree verify gate still refuses to advance the
    // synced floor over it.
    std::fs::remove_file(&payloads[0]).expect("delete warm payload");
    engine
        .checkpoint_applied()
        .expect("certify defers missing tier payload to hot-WAL replay repair (#509 review)");
    let verified =
        crate::manifest_writer::verify_partition_prefixes(&warm_part, Some(&tiers), true);
    let err = verified.expect_err("verify gate must refuse the missing payload");
    assert!(
        err.to_string().contains("overlay payload"),
        "expected overlay-payload refusal, got: {err}"
    );
    eprintln!("446 cases examined: N=2 (move-during-certify race preserved, genuine tier payload loss deferred-not-certified, verify gate refuses)");
}

// ---- #399: checkpoint_applied must verify-before-certify
// tier-resident bytes (both certification records), not only the
// hot root. Each case corrupts one recorded byte of a tiered
// partition before the checkpoint and expects a refusal with the
// synced watermark and both certification records untouched.
fn tier399_open(
    root: &std::path::Path,
    tier: Option<&std::path::Path>,
) -> (Arc<Engine>, Arc<ReplState>) {
    use crate::repl::state::{ReplConfig, ReplMode};
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "tier-verify-399".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let tiers: Vec<(String, std::path::PathBuf)> = match tier {
        Some(t) => vec![("cold".to_string(), t.to_path_buf())],
        None => Vec::new(),
    };
    let engine = Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers,
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    (engine, state)
}

/// Baseline: create + insert + hot checkpoint, then move the
/// 2026.12.11 date to the cold tier (real MOVE) and checkpoint
/// once on the tier so stamps + both records live under the tier.
fn tier399_setup_tiered(
    root: &std::path::Path,
    tier: &std::path::Path,
) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = tier399_open(root, Some(tier));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:00:01', 2.5)",
        )
        .expect("insert");
    engine
        .checkpoint_applied()
        .expect("baseline hot checkpoint");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
        .expect("move date to cold tier");
    assert!(
        tier.join("2026.12.11").join("trades").is_dir(),
        "partition must be tier-resident after MOVE"
    );
    engine.checkpoint_applied().expect("tier checkpoint");
    (engine, state)
}

fn tier399_find_col_file(part_root: &std::path::Path) -> std::path::PathBuf {
    let sidecar = std::fs::read_to_string(part_root.join(".checksums")).expect("tier sidecar");
    let colname = sidecar
        .lines()
        .find(|l| !l.starts_with('#') && !l.is_empty())
        .and_then(|l| l.split_whitespace().next())
        .expect("column name in tier sidecar")
        .to_string();
    fn find(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find(&path, name) {
                    return Some(found);
                }
            } else if entry.file_name() == name {
                return Some(path);
            }
        }
        None
    }
    // The sidecar may already be deleted (manifest-only case):
    // fall back to the first schema column file name.
    find(part_root, &colname).unwrap_or_else(|| {
        find(part_root, "ts").unwrap_or_else(|| panic!("column file {colname} under {part_root:?}"))
    })
}

fn tier399_flip_first_byte(path: &std::path::Path) {
    let mut bytes = std::fs::read(path).expect("read tier column");
    assert!(!bytes.is_empty(), "column file must be non-empty");
    bytes[0] ^= 0xFF;
    std::fs::write(path, &bytes).expect("write corrupted column");
}

#[test]
fn checkpoint_applied_refuses_corrupt_tier_bytes_399() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    let part = tier.join("2026.12.11").join("trades");
    let synced_before = state.persisted_synced_seq();
    assert!(synced_before > 0, "tier checkpoint must certify");
    let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
    let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
    let victim = tier399_find_col_file(&part);
    tier399_flip_first_byte(&victim);
    let err = engine
        .checkpoint_applied()
        .expect_err("checkpoint must refuse corrupted tier-resident bytes (#399)");
    assert!(
        err.to_string().contains("checksum mismatch"),
        "expected #388/#399 checksum-mismatch refusal, got: {err}"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced_before,
        "refused checkpoint must not advance synced_seq"
    );
    assert_eq!(
        std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
        sidecar_before,
        "refused checkpoint must leave tier sidecar untouched"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).expect("tier manifest after"),
        manifest_before,
        "refused checkpoint must leave tier manifest untouched"
    );
    eprintln!("tier399: N=1 configured-tier corrupt byte refused");
}

#[test]
fn checkpoint_applied_refuses_corrupt_tier_bytes_399_manual_root() {
    // The exact registration mechanism of the #399 report:
    // partition moved under a tier root registered with
    // set_sync_roots, bytes corrupted, then checkpoint_applied.
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_open(&root, None);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11T10:00:00', 1.5), \
                 ('2026-12-11T10:00:01', 2.5)",
        )
        .expect("insert");
    engine
        .checkpoint_applied()
        .expect("baseline hot checkpoint");
    let synced_before = state.persisted_synced_seq();
    assert!(synced_before > 0);
    std::fs::rename(root.join("2026.12.11"), tier.join("2026.12.11"))
        .expect("move date dir to tier root");
    state.set_sync_roots(vec![tier.clone()]);
    let part = tier.join("2026.12.11").join("trades");
    let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
    let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
    let victim = tier399_find_col_file(&part);
    tier399_flip_first_byte(&victim);
    let err = engine.checkpoint_applied().expect_err(
        "checkpoint must refuse corrupted tier bytes under a manually registered sync root (#399)",
    );
    assert!(
        err.to_string().contains("checksum mismatch"),
        "expected #388/#399 checksum-mismatch refusal, got: {err}"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced_before,
        "refused checkpoint must not advance synced_seq"
    );
    assert_eq!(
        std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
        sidecar_before,
        "refused checkpoint must leave tier sidecar untouched"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).expect("tier manifest after"),
        manifest_before,
        "refused checkpoint must leave tier manifest untouched"
    );
    eprintln!("tier399: N=1 manual-root corrupt byte refused");
}

#[test]
fn checkpoint_applied_refuses_corrupt_tier_sidecar_only_399() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    let part = tier.join("2026.12.11").join("trades");
    let synced_before = state.persisted_synced_seq();
    let sidecar_before = std::fs::read(part.join(".checksums")).expect("tier sidecar before");
    let victim = tier399_find_col_file(&part);
    std::fs::remove_file(part.join(".manifest")).expect("drop tier manifest");
    tier399_flip_first_byte(&victim);
    let err = engine
        .checkpoint_applied()
        .expect_err("checkpoint must refuse corrupted tier bytes on sidecar record alone (#399)");
    assert!(
        err.to_string().contains("checksum mismatch"),
        "expected #388/#399 checksum-mismatch refusal, got: {err}"
    );
    assert_eq!(state.persisted_synced_seq(), synced_before);
    assert_eq!(
        std::fs::read(part.join(".checksums")).expect("tier sidecar after"),
        sidecar_before
    );
    assert!(
        !part.join(".manifest").exists(),
        "refused checkpoint must not publish a manifest over corrupt bytes"
    );
    eprintln!("tier399: N=1 sidecar-only corrupt byte refused");
}

#[test]
fn checkpoint_applied_refuses_corrupt_tier_manifest_only_399() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = tier399_setup_tiered(&root, &tier);
    let part = tier.join("2026.12.11").join("trades");
    let synced_before = state.persisted_synced_seq();
    let manifest_before = std::fs::read(part.join(".manifest")).expect("tier manifest before");
    let victim = tier399_find_col_file(&part);
    std::fs::remove_file(part.join(".checksums")).expect("drop tier sidecar");
    tier399_flip_first_byte(&victim);
    let err = engine
        .checkpoint_applied()
        .expect_err("checkpoint must refuse corrupted tier bytes on manifest record alone (#399)");
    assert!(
        err.to_string().contains("checksum mismatch"),
        "expected #388/#399 checksum-mismatch refusal, got: {err}"
    );
    assert_eq!(state.persisted_synced_seq(), synced_before);
    assert_eq!(
        std::fs::read(part.join(".manifest")).expect("tier manifest after"),
        manifest_before
    );
    assert!(
        !part.join(".checksums").exists(),
        "refused checkpoint must not publish a sidecar over corrupt bytes"
    );
    eprintln!("tier399: N=1 manifest-only corrupt byte refused");
}

// Second half of the extracted #[cfg(test)] block, moved verbatim
// by include! so every test keeps its repl::apply::tests::* path.
// Split into three include files (#504) in original order.
include!("tests_part2.rs");
include!("tests_part3.rs");
include!("tests_part4.rs");
