/// #332 round 4: the synchronous apply checkpoint is scoped
/// to files dirtied since the last certified seq (stat-diff),
/// instead of sweeping+syncing the whole tree per positional
/// commit (round-3 time-window coalescing broke snapshot/
/// replay fidelity). A delete touching only t1 must rewrite
/// t1's `.checksums` sidecar and advance the synced floor
/// (both now via the driven detached worker, #397 Step 2a),
/// while t2's sidecar (unchanged files) is NOT rewritten.
/// Chunked-delete marker staging finishes synchronously at
/// its apply (no deferral). N = 2 partitions examined.
#[test]
fn apply_checkpoint_scoped_to_dirty_partitions() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-scoped-test".to_string(),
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
        .expect("engine open"),
    );
    engine
        .execute("CREATE TABLE t1 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create t1");
    engine
        .execute("CREATE TABLE t2 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create t2");
    engine
        .execute(
            "INSERT INTO t1 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
        )
        .expect("insert t1");
    engine
        .execute(
            "INSERT INTO t2 VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)",
        )
        .expect("insert t2");
    let synced_field = |engine_root: &std::path::Path| -> u64 {
        let text =
            std::fs::read_to_string(engine_root.join(".repl_state")).expect("read state file");
        text.lines()
            .find_map(|l| l.strip_prefix("synced_seq="))
            .and_then(|v| v.trim().parse().ok())
            .expect("synced_seq field")
    };
    let sidecar = |table: &str| -> (String, Option<(u64, i64, u32)>) {
        let p = root.join("2026.12.11").join(table).join(".checksums");
        let text = std::fs::read_to_string(&p).unwrap_or_default();
        let stamp = std::fs::metadata(&p).ok().map(|m| {
            use std::os::unix::fs::MetadataExt;
            (m.len(), m.mtime(), m.mtime_nsec() as u32)
        });
        (text, stamp)
    };
    // `#397 round-2 oracle change:` certification of a delete
    // is no longer synchronous. Round 2 removed the second
    // synchronous checkpoint under `repl_write_lock` (the
    // review measured DELETE latency +51%..+73% for it, #382);
    // the delete's synchronous checkpoint now defers
    // manifest/sidecar certification (`blocked_before` still
    // pinned) and the detached checkpoint worker certifies at
    // its next claim. So drive that worker explicitly (the
    // 64 MiB byte-bound claim bypasses the progress/interval
    // gates — same forcing as the #431 test) and poll for its
    // published state instead of asserting it at DELETE
    // return. The scoped property under test is unchanged:
    // dirty t1 re-certified, clean t2 sidecar untouched. The
    // detached sweep publishes both partitions' manifests,
    // but `ensure_sidecar` leaves an unchanged sidecar's
    // bytes — and therefore its stamp — in place, so the t2
    // stamp assertions below still prove scoping in effect.
    let drive_checkpoint_until = |cond: &dyn Fn() -> bool| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            if cond() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "detached checkpoint worker did not certify within 60s"
            );
            if !state.checkpoint_in_flight_for_test() {
                state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
                engine.maybe_checkpoint_applied();
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // Drain any still-running sweep before stamps are
        // read, so a late publish cannot move a stamp after
        // it was sampled.
        while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    // Baseline: a positional delete on t2 certifies both
    // partitions' then-current state (via the detached worker).
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    drive_checkpoint_until(&|| {
        let (t1, _) = sidecar("t1");
        let (t2, _) = sidecar("t2");
        !t1.is_empty() && !t2.is_empty()
    });
    let (t1_before, t1_stamp_before) = sidecar("t1");
    let (t2_before, t2_stamp_before) = sidecar("t2");
    assert!(
        !t1_before.is_empty() && !t2_before.is_empty(),
        "both sidecars must exist after baseline checkpoint"
    );
    std::thread::sleep(std::time::Duration::from_millis(20));
    // Delete on t1 only: t1 sidecar rewritten + synced floor
    // advances past the marker; t2 sidecar untouched.
    engine
        .execute("DELETE FROM t1 WHERE id = 2")
        .expect("delete t1");
    let seq = state.applied_seq();
    let rec = state
        .wal()
        .expect("wal")
        .read_at(seq)
        .expect("read marker")
        .expect("marker record");
    let txid = match rec.kind {
        RecordKind::DeleteCommitMarker { txid, .. } => txid,
        other => panic!("expected marker at {seq}, got {other:?}"),
    };
    assert!(
        engine.peek_delete_staging(txid).is_none(),
        "marker staging must finish synchronously at its checkpoint (no deferral)"
    );
    // `#397 Step 2a oracle change:` before, the synced floor
    // was still synchronous here (the delete's own checkpoint
    // synced the files and `mark_synced` covered the marker at
    // DELETE return). Positional commits no longer checkpoint
    // at all, so the floor defers with the certification:
    // assert it has NOT covered the delete yet, and (after the
    // driven worker below) that it eventually does.
    assert!(
        synced_field(&root) < seq,
        "synced floor must defer past the delete ({} < seq {})",
        synced_field(&root),
        seq
    );
    // Round-2: drive the deferred certification to completion.
    drive_checkpoint_until(&|| {
        let (_, stamp) = sidecar("t1");
        if stamp.is_some() && stamp != t1_stamp_before {
            return true;
        }
        // Fallback for a byte-identical sidecar (see below):
        // t1's manifest lsn covering the delete marker's seq
        // proves a post-delete checkpoint certified t1.
        let part = root.join("2026.12.11").join("t1");
        matches!(
            crate::manifest::PartitionManifest::read_from(&part),
            Ok(Some(m)) if m.lsn >= seq
        )
    });
    // The stamp condition above can fire on the apply-time
    // sidecar rewrite alone, before any worker ran; drive
    // until the floor itself covers the delete.
    drive_checkpoint_until(&|| synced_field(&root) >= seq);
    assert!(
        synced_field(&root) >= seq,
        "driven checkpoint must eventually cover the delete (synced {} < seq {})",
        synced_field(&root),
        seq
    );
    let (t1_after, t1_stamp_after) = sidecar("t1");
    let (t2_after, t2_stamp_after) = sidecar("t2");
    // t1 must be RE-certified by a checkpoint covering the
    // delete. Normally its sidecar is rewritten (stamp
    // moves); but `ensure_sidecar` leaves a byte-identical
    // sidecar untouched (a positional delete can leave
    // column bytes unchanged), in which case t1's manifest
    // lsn advancing past the marker is the certification
    // proof. Either signal alone would also pass spuriously
    // only if a post-delete checkpoint ran — which is the
    // property under test.
    let _ = t1_before;
    let _ = &t1_after;
    let t1_manifest =
        crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join("t1"))
            .expect("read t1 manifest after delete")
            .expect("t1 manifest must exist after delete checkpoint");
    assert!(
            t1_stamp_after != t1_stamp_before || t1_manifest.lsn >= seq,
            "t1 must be re-certified covering the delete (stamp {:?} -> {:?}, manifest lsn {} < seq {})",
            t1_stamp_before,
            t1_stamp_after,
            t1_manifest.lsn,
            seq
        );
    assert_eq!(t2_after, t2_before, "t2 sidecar content must be untouched");
    assert_eq!(
        t2_stamp_after, t2_stamp_before,
        "t2 sidecar must NOT be rewritten by a t1-only checkpoint (scoped checkpoint)"
    );
    eprintln!(
            "332r4: N=2 partitions examined (t1 rewritten, t2 untouched; t1 manifest lsn={}, t1 stamp moved={}, t2 stamp moved={})",
            t1_manifest.lsn,
            t1_stamp_after != t1_stamp_before,
            t2_stamp_after != t2_stamp_before
        );
}

/// #332 round 5: the scoped checkpoint must detect a file
/// REPLACED (new inode) with same-length content and restored
/// mtime — the advisor's check case for the `(dev, ino)` stamp
/// component. Generation publishes rename new files over old
/// paths; if the stamp missed the replacement, the partition
/// sidecar would keep certifying the OLD bytes' CRCs. Since
/// #388 landed (merge with main), detection surfaces as a
/// REFUSAL: the dirty partition's rewrite verifies the recorded
/// prefix CRC first, so flipped bytes refuse re-certification
/// ("checksum mismatch", old sidecar untouched) instead of
/// being silently re-certified. A stamp that missed the
/// replacement would let the checkpoint succeed — that is the
/// failure this test guards. N=2 files examined.
#[test]
fn apply_checkpoint_detects_replaced_file_same_size_restored_mtime() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-replaced-test".to_string(),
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
        .expect("engine open"),
    );
    for t in ["t1", "t2"] {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            ))
            .expect("create table");
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
            ))
            .expect("insert rows");
    }
    // Baseline checkpoint certifies the current files.
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    engine.checkpoint_applied().expect("baseline checkpoint");
    let sidecar_text = |table: &str| -> String {
        std::fs::read_to_string(root.join("2026.12.11").join(table).join(".checksums"))
            .unwrap_or_default()
    };
    fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find_file(&path, name) {
                    return Some(found);
                }
            } else if entry.file_name() == name {
                return Some(path);
            }
        }
        None
    }
    let mut replaced = 0usize;
    for t in ["t1", "t2"] {
        let before = sidecar_text(t);
        assert!(!before.is_empty(), "sidecar must exist for {t}");
        // First data line of the sidecar names a column file.
        let colname = before
            .lines()
            .find(|l| !l.starts_with('#') && !l.is_empty())
            .and_then(|l| l.split_whitespace().next())
            .expect("column name in sidecar")
            .to_string();
        let part = root.join("2026.12.11").join(t);
        let path =
            find_file(&part, &colname).unwrap_or_else(|| panic!("column file {colname} for {t}"));
        let bytes = std::fs::read(&path).expect("read column file");
        assert!(!bytes.is_empty(), "column file must be non-empty");
        let (mtime_s, mtime_ns) = {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(&path).expect("metadata");
            (m.mtime(), m.mtime_nsec())
        };
        let mut flipped = bytes.clone();
        flipped[0] ^= 0xFF;
        let tmp = path.with_extension("tmp-repl");
        std::fs::write(&tmp, &flipped).expect("write replacement");
        std::fs::rename(&tmp, &path).expect("rename replacement over original");
        // Restore the ORIGINAL mtime (same size, same mtime:
        // only dev/ino/ctime can tell this file apart).
        let when = format!("@{mtime_s}.{mtime_ns:09}");
        let st = std::process::Command::new("touch")
            .args(["-d", &when])
            .arg(&path)
            .status()
            .expect("run touch");
        assert!(st.success(), "touch -d to restore mtime failed");
        // Certify: the checkpoint must notice the replacement —
        // under #388 that surfaces as a refusal to re-certify
        // the flipped prefix, leaving the old sidecar untouched.
        // (Stamps are restored on error, so the t2 iteration
        // still detects its own replacement independently.)
        let err = engine
            .checkpoint_applied()
            .expect_err("checkpoint must refuse same-size replacement with flipped bytes (#388)");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "expected #388 checksum-mismatch refusal, got: {err}"
        );
        assert_eq!(
            sidecar_text(t),
            before,
            "refused checkpoint must leave {t}'s sidecar untouched"
        );
        replaced += 1;
    }
    assert_eq!(replaced, 2, "both partitions replaced");
    eprintln!("332r5: N=2 replaced files detected+refused (same size, restored mtime, #388)");
}

/// #332 round 5: `forget_synced` (data dir/log replaced) must
/// clear checkpoint stamps: they describe the discarded tree
/// and must never certify files in the replacement tree.
/// N=2 checks (stored map, then empty after forget).
/// #332 send-back (leader decision): a recorded column file
/// that VANISHES from an otherwise unchanged partition must be
/// detected by the scoped checkpoint: the partition is marked
/// dirty via its deleted files, the sidecar rewrite hits
/// main's #388 refusal ("recorded in .checksums … is missing"),
/// and the old sidecar stays untouched. Without the
/// deleted-file dirty union the checkpoint would succeed
/// silently around the hole. Case B (partition dropped
/// wholesale) must NOT refuse. N=2 cases examined.
#[test]
fn apply_checkpoint_refuses_when_recorded_file_vanishes() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-vanished-test".to_string(),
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
        .expect("engine open"),
    );
    for t in ["t1", "t2"] {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            ))
            .expect("create table");
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES \
                     (1,'2026-12-11 10:00:00','AAA',1.5), \
                     (2,'2026-12-11 10:00:01','BBB',2.5)"
            ))
            .expect("insert rows");
    }
    engine
        .execute("DELETE FROM t2 WHERE id = 2")
        .expect("baseline delete t2");
    engine.checkpoint_applied().expect("baseline checkpoint");
    fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = find_file(&path, name) {
                    return Some(found);
                }
            } else if entry.file_name() == name {
                return Some(path);
            }
        }
        None
    }
    // Case B first (independent order): whole t2 partition
    // removed — checkpoint must succeed (nothing to recertify).
    std::fs::remove_dir_all(root.join("2026.12.11").join("t2")).expect("remove t2 partition");
    engine
        .checkpoint_applied()
        .expect("checkpoint after wholesale partition removal must succeed");
    // Case A: one recorded t1 column file vanishes.
    let sidecar_path = root.join("2026.12.11").join("t1").join(".checksums");
    let before = std::fs::read(&sidecar_path).expect("read t1 sidecar");
    let colname = String::from_utf8_lossy(&before)
        .lines()
        .find(|l| !l.starts_with('#') && !l.is_empty())
        .and_then(|l| l.split_whitespace().next())
        .expect("column name in sidecar")
        .to_string();
    let victim = find_file(&root.join("2026.12.11").join("t1"), &colname)
        .unwrap_or_else(|| panic!("column file {colname} for t1"));
    std::fs::remove_file(&victim).expect("delete recorded column file");
    let err = engine
        .checkpoint_applied()
        .expect_err("checkpoint must refuse when a recorded file vanished (#388)");
    assert!(
        err.to_string().contains("missing"),
        "expected #388 missing-file refusal, got: {err}"
    );
    assert_eq!(
        std::fs::read(&sidecar_path).expect("reread t1 sidecar"),
        before,
        "refused checkpoint must leave the old sidecar untouched"
    );
    eprintln!("332sb: N=2 cases (dropped partition ok, vanished recorded file refused)");
}

#[test]
fn forget_synced_clears_checkpoint_stamps() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "forget-stamps-test".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        },
    )
    .expect("repl state");
    let mut stamps: crate::repl::state::CheckpointStamps = std::collections::HashMap::new();
    stamps.insert(
        root.join("2026.12.11").join("t1").join("id"),
        (0, 0, 0, 0, 0, 0, 0, 0, 0),
    );
    state.store_checkpoint_stamps(stamps);
    state.forget_synced();
    assert!(
        state.take_checkpoint_stamps().is_empty(),
        "forget_synced must clear checkpoint stamps"
    );
    eprintln!("332r5: N=2 stamp checks (cleared by forget_synced)");
}

#[test]
fn leader_layout_mismatch_rolls_back_wal_and_staging_without_poison() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "leader-layout-rollback-test".to_string(),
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
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    let date = Date::new(2026, 1, 5).expect("date");
    let live = handle.current_layout_desc_for_date(date).expect("layout");
    let mut stale = live;
    stale.epoch += 1;
    let schema_version = handle.schema_version();
    let physical = handle.physical_row_count_for_date(date).expect("rows") as u64;
    let wal = state.wal().expect("wal");

    let _lock = engine.repl_write_lock().lock();

    let prev_seq = wal.last_seq();
    let update = crate::repl::RecordKind::UpdateCommit {
        txid: 601,
        table: "cap".to_string(),
        schema_version,
        now_ns: 0,
        partitions: vec![crate::repl::UpdatePartitionCommit {
            date,
            layout: stale,
            snapshot_end: physical,
            patches: vec![crate::repl::UpdateColumnPatch {
                column: "px".to_string(),
                positions: vec![1],
                values: crate::types::ColumnData::Float(vec![9.0]),
            }],
        }],
    };
    let err = engine
        .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, update])
        .expect_err("stale UpdateCommit must fail");
    assert!(
        matches!(err, Error::SchemaChanged(_)),
        "expected SchemaChanged, got {err:?}"
    );
    assert!(
        state.apply_poison().is_none(),
        "leader poisoned: {:?}",
        state.apply_poison()
    );
    assert_eq!(
        wal.last_seq(),
        prev_seq,
        "failed UpdateCommit must be truncated"
    );

    let meta = crate::repl::DeletePartitionMeta {
        date,
        layout: stale,
        snapshot_end: physical,
        deleted_count: 0,
        bitmap_len: 0,
    };
    engine
        .log_and_apply_locked(crate::repl::RecordKind::DeleteBegin {
            txid: 77,
            table: "cap".to_string(),
            schema_version,
            now_ns: 0,
            partitions: vec![meta.clone()],
        })
        .expect("DeleteBegin");
    assert!(
        engine.peek_delete_staging(77).is_some(),
        "DeleteBegin must stage tx 77"
    );
    let seq_after_begin = wal.last_seq();
    let marker = crate::repl::RecordKind::DeleteCommitMarker {
        txid: 77,
        table: "cap".to_string(),
        schema_version,
        now_ns: 0,
        partitions: vec![meta],
    };
    let err = engine
        .log_and_apply_batch_locked(vec![crate::repl::RecordKind::Noop, marker])
        .expect_err("stale DeleteCommitMarker must fail");
    assert!(
        matches!(err, Error::SchemaChanged(_)),
        "expected SchemaChanged, got {err:?}"
    );
    assert!(
        engine.peek_delete_staging(77).is_none(),
        "marker rollback must drop staging"
    );
    assert_eq!(
        wal.last_seq(),
        seq_after_begin,
        "failed marker must be truncated"
    );
    assert!(
        state.apply_poison().is_none(),
        "leader poisoned after marker: {:?}",
        state.apply_poison()
    );

    drop(_lock);

    engine
        .execute("INSERT INTO cap VALUES ('2026-01-05 11:00:00', 'CCC', 3.0)")
        .expect("insert after rollback");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 3);
}

/// CompressPartition replay after a lagged checkpoint: the record
/// must accept (a) the exact post-event layout, (b) the post-event
/// layout persisted over a raw generation flipped by a later
/// ALTER, and (c) an epoch already superseded by a later logged
/// layout event (a SEAL after the COMPRESS bumps epoch+1 over the
/// compressed generation, rewriting body_crc). A same-epoch
/// codec mismatch and an epoch ahead of the live layout are
/// genuinely different layouts and must still fence.
#[test]
fn compress_replay_accepts_applied_and_superseded_but_fences_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-test".to_string(),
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
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let date = Date::new(2026, 1, 5).expect("date");
    let handle = engine.lookup_table("cap").expect("handle");
    let source_desc = handle
        .current_layout_desc_for_date(date)
        .expect("source layout");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("compress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let post = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("post layout");
    assert_eq!(post.epoch, source_desc.epoch + 1, "compress bumps epoch");
    assert_ne!(post.codec_crc, 0, "compress sets codec_crc");

    let record =
        |expected_desc: crate::partition::LayoutDesc| crate::repl::RecordKind::CompressPartition {
            table: "cap".to_string(),
            date,
            source_desc,
            expected_desc,
            suite: crate::compress::SUITE_VERSION,
            plan_id: expected_desc.codec_crc,
        };

    // (a) Exact post-event replay over the compressed generation.
    engine
        .log_and_apply_locked(record(post))
        .expect("exact post-event replay must be idempotent");

    // (c) A later SEAL-after-COMPRESS bumped the epoch past the
    // record's expected epoch and rewrote body_crc with the
    // run-based derivation from the live generation (the healed
    // on-disk state a lagged-checkpoint restart replays
    // against): accept, do not fail-stop. This runs while the
    // live generation is still the compressed one, which is the
    // generation the seal heal derives from.
    let part_root = root.join("2026.01.05").join("cap");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let parted = crate::attributes::PartedIndex::load(&storage, "sym")
        .expect("parted load")
        .expect("parted present");
    let mut bumped = post;
    bumped.epoch += 1;
    bumped.body_crc = crate::partition::body_crc(
        parted.offsets(),
        &crate::partition::dictionary_strings(&part_root),
    );
    bumped
        .write_atomic(&part_root)
        .expect("write bumped layout");
    engine
        .log_and_apply_locked(record(post))
        .expect("superseded-epoch replay must be idempotent");
    // Restore the post-event descriptor for case (b).
    post.write_atomic(&part_root).expect("restore post layout");

    // (b) A later ALTER flips a rebuilt raw generation over the
    // compressed one (`.layout` still names the post-event
    // descriptor): replaying the compress record accepts it.
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    engine
        .log_and_apply_locked(record(post))
        .expect("post-event layout over raw generation must replay");

    // Negative: same epoch as live, different codec_crc — a
    // genuinely different layout. Must fence loudly.
    let mut bad_codec = bumped;
    bad_codec.codec_crc ^= 1;
    let err = engine
        .log_and_apply_locked(record(bad_codec))
        .expect_err("same-epoch codec mismatch must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );

    // Negative: expected epoch ahead of the live layout — this
    // compress never applied here. Must fence loudly.
    let mut future = bumped;
    future.epoch += 1;
    let err = engine
        .log_and_apply_locked(record(future))
        .expect_err("epoch ahead of live layout must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );
}

/// Compressed-table fixture for the replay-fence tests below:
/// returns the tempdir, root, engine, partition date, and the
/// raw source / compressed post layout descriptors.
fn compress_replay_setup() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<Engine>,
    Date,
    crate::partition::LayoutDesc,
    crate::partition::LayoutDesc,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-fence-test".to_string(),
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
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let date = Date::new(2026, 1, 5).expect("date");
    let source = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("source layout");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("compress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let post = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("post layout");
    (dir, root, engine, date, source, post)
}

fn compress_replay_record(
    date: Date,
    source: crate::partition::LayoutDesc,
    expected: crate::partition::LayoutDesc,
) -> crate::repl::RecordKind {
    crate::repl::RecordKind::CompressPartition {
        table: "cap".to_string(),
        date,
        source_desc: source,
        expected_desc: expected,
        suite: crate::compress::SUITE_VERSION,
        plan_id: expected.codec_crc,
    }
}

fn compress_replay_write(root: &std::path::Path, desc: crate::partition::LayoutDesc) {
    desc.write_atomic(&root.join("2026.01.05").join("cap"))
        .expect("write layout");
}

/// Replay the FIRST CompressPartition record for `date` whose
/// expected_desc is `expected`, read back from the WAL at its
/// original seq (the crash-restart position: later records are
/// already in the WAL after it, which is exactly what the
/// supersession lookahead scans). Resets the persisted floor to
/// just before the record first, as a lagged checkpoint would
/// leave it.
fn replay_first_compress(
    engine: &Engine,
    date: Date,
    expected: crate::partition::LayoutDesc,
) -> Result<()> {
    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn matches(kind: &RecordKind, date: Date, expected: &crate::partition::LayoutDesc) -> bool {
        match kind {
            RecordKind::CompressPartition {
                date: d,
                expected_desc,
                ..
            } => *d == date && expected_desc == expected,
            RecordKind::Batch { entries } => entries.iter().any(|e| matches(e, date, expected)),
            _ => false,
        }
    }
    let mut found = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if matches(&rec.kind, date, &expected) {
            found = Some(rec);
            break;
        }
    }
    let rec = found.expect("first compress record must be in the WAL");
    state
        .force_set_applied_persisted(rec.seq - 1)
        .expect("crash floor");
    engine.apply_log_record(&rec)
}

fn assert_compress_fences(
    engine: &Engine,
    date: Date,
    source: crate::partition::LayoutDesc,
    expected: crate::partition::LayoutDesc,
    what: &str,
) {
    let err = engine
        .log_and_apply_locked(compress_replay_record(date, source, expected))
        .expect_err(what);
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error for {what}: {err}"
    );
}

/// An epoch-ahead layout from a different codec/plan is not the
/// seal-heal supersession: replay must fence, not silently accept.
#[test]
fn compress_replay_fences_epoch_ahead_different_codec() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc ^= 0x1234_5678;
    live.body_crc ^= 0xdead_beef;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "different codec at epoch ahead must fence",
    );
}

/// A seal/vacuum rebuild that removed tombstones produces a
/// genuinely different body at a later epoch: replaying the
/// earlier compress record against it must fence.
#[test]
fn compress_replay_fences_seal_vacuum_tombstone_supersession() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    for sql in [
        "DELETE FROM cap WHERE px = 2.0",
        "VACUUM TABLE cap FOR DATE '2026-01-05'",
        "SEAL TABLE cap",
    ] {
        engine.execute(sql).expect("statement");
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    if live.epoch <= post.epoch {
        live.epoch = post.epoch + 1;
    }
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "seal/vacuum tombstone supersession must fence",
    );
}

/// #197: COMPRESS, then ALTER (DROP/ADD rebuilds the generation
/// raw while root `.layout` still names the compress post-state),
/// then COMPRESS again publishes a new epoch with the new
/// schema's codec_crc. A lagged-checkpoint restart replays the
/// first CompressPartition against that final state: the sealed
/// body positions (`body_rows`/`parted_crc`) are unchanged and
/// the live codec_crc genuinely describes the live containers,
/// so the replay must accept it as superseded — and likewise
/// against the raw generation a further ALTER leaves behind.
#[test]
fn compress_replay_accepts_alter_recompress_supersession() {
    let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post).expect("alter+recompress supersession must replay");
    // Raw live generation after a further ALTER (root `.layout`
    // still names the second compress post-state).
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
        .expect("add after recompress");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post)
        .expect("alter-after-recompress raw supersession must replay");
}

/// #197 variant: a SEAL between the ALTER and the second COMPRESS
/// recomputes `body_crc` over the new schema, so the final
/// descriptor differs from the first compress post-state in
/// body_crc as well as codec_crc/epoch; rows/parted_crc still
/// pin the same sealed body and the codec is genuine.
#[test]
fn compress_replay_accepts_alter_seal_recompress_supersession() {
    let (_dir, _root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("SEAL TABLE cap FOR DATE '2026-01-05'")
        .expect("seal after drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after seal");
    crate::bg_seal::wait_all_settled(&_root);
    crate::bg_vacuum::wait_all_settled(&_root);
    replay_first_compress(&engine, date, post)
        .expect("alter+seal+recompress supersession must replay");
}

/// Negative control for the ALTER-rebuild supersession pin: an
/// epoch-ahead descriptor whose codec_crc alone was flipped
/// (rows/parted/body unchanged) does not describe the live
/// containers and must still fence.
#[test]
fn compress_replay_fences_epoch_ahead_flipped_codec_only() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc ^= 0x1234_5678;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "flipped codec at epoch ahead must fence",
    );
}

/// #204 hole (a): on a compressed live generation the round-1
/// predicate ignored `body_crc` entirely (only the computed
/// codec was pinned), so flipping `body_crc` at epoch+1 over an
/// ALTER+recompress tree replayed cleanly. No later WAL record
/// explains the flipped descriptor: it must fence with the
/// original live-layout message.
#[test]
fn compress_replay_fences_flipped_body_crc_after_alter_recompress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.epoch += 1;
    live.body_crc ^= 0x0100_0000;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("flipped body_crc over recompress must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #204 hole (c): a bogus codec that open-time heal rewrites to
/// the genuine computed codec (bumping the epoch again) must not
/// become an accepted replay merely because the healed codec is
/// genuine. The healed descriptor (epoch past every later
/// CompressPartition record) is explained by no record: fence.
#[test]
fn compress_replay_fences_healed_bogus_codec_after_alter_recompress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let genuine = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    // Simulate the reviewer's tree + open heal: bogus codec at
    // epoch+1 is healed to (epoch+2, genuine codec, genuine body).
    let mut live = genuine;
    live.epoch += 2;
    compress_replay_write(&root, live);
    let err =
        replay_first_compress(&engine, date, post).expect_err("healed bogus codec must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #204 hole (b): on a raw live generation the round-1 predicate
/// accepted ANY `body_crc` at `epoch >= expected+2`. A v1-style
/// descriptor with an arbitrary body at epoch+3 over the raw
/// rebuild a further ALTER flipped in must fence.
#[test]
fn compress_replay_fences_arbitrary_body_raw_epoch_ahead() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap DROP COLUMN px")
        .expect("drop");
    engine
        .execute("COMPRESS TABLE cap FOR DATE '2026-01-05'")
        .expect("recompress after DROP");
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz DOUBLE DEFAULT 1.5")
        .expect("add after recompress");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.epoch = post.epoch + 3;
    live.body_crc = 0xfeed_face;
    live.codec_crc = 0;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("arbitrary raw body at epoch+3 must fence");
    assert!(
        err.to_string().contains("source layout"),
        "expected the original source-layout fence, got: {err}"
    );
}

/// #204 hole (a), isolated: epoch+1 with the genuine codec but a
/// flipped `body_crc` over the record's own compressed generation
/// (no later record exists). The legacy heal pin requires the
/// flipped body to be the run-based derivation; an arbitrary flip
/// is neither the expected content CRC nor the derivation: fence.
#[test]
fn compress_replay_fences_epoch_ahead_flipped_body_only() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.body_crc ^= 0x0100_0000;
    compress_replay_write(&root, live);
    let err = replay_first_compress(&engine, date, post)
        .expect_err("flipped body_crc at epoch ahead must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "unexpected error: {err}"
    );
}

/// Regression: a crash after a delete/update commit's
/// tombstone files land but before its checkpoint persists `applied_seq`
/// leaves the persisted floor behind the COMPRESS-time
/// `ClosePartition`. Restart replay re-applies that close
/// against a tree already carrying the commit's tombstones: the
/// close's inline seal vacuum-filtered them into a new
/// generation, and the following `CompressPartition` replay
/// fail-stopped on the survivor shape. The close replay must
/// reproduce its first apply (no overlay was live then): flush
/// and mark closed only, leaving the compressed body for the
/// compress record's idempotent skip and the commit's positional
/// re-apply. Fails on the pre-fix tree at the compress record.
#[test]
fn close_replay_skips_seal_over_future_tombstones() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    // Plain DELETE/UPDATE commits stand in for the explicit-tx
    // TxDmlCommit of the field sequence: both are overlay commits
    // whose checkpoint is the only thing certifying the COMPRESS
    // seq, and both sides of the replay see the same records.
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("UPDATE cap SET px = px + 10.0 WHERE px = 1.0")
        .expect("update");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn find_close(kind: &RecordKind, date: Date) -> bool {
        match kind {
            RecordKind::ClosePartition { table, date: d } => table == "cap" && *d == date,
            RecordKind::Batch { entries } => entries.iter().any(|e| find_close(e, date)),
            _ => false,
        }
    }
    let mut close_seq = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if find_close(&rec.kind, date) {
            close_seq = Some(seq);
            break;
        }
    }
    let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");

    // Crash floor: the TxDmlCommit checkpoint never persisted.
    state
        .force_set_applied_persisted(close_seq - 1)
        .expect("crash floor");
    for seq in close_seq..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        engine
            .apply_log_record(&rec)
            .unwrap_or_else(|e| panic!("replay of seq {seq} must succeed: {e}"));
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    assert_eq!(
        handle.current_layout_desc_for_date(date).expect("layout"),
        post,
        "replay must not publish a survivor generation"
    );
    assert!(
        handle.is_closed(date),
        "close replay must still mark closed"
    );
    match engine
        .execute("SELECT px FROM cap ORDER BY ts")
        .expect("query")
    {
        crate::QueryResult::Rows(rs) => {
            let got: Vec<Option<String>> = rs
                .to_text_rows()
                .into_iter()
                .map(|r| r.into_iter().next().flatten())
                .collect();
            assert_eq!(
                got,
                vec![Some("11".to_string()), Some("3".to_string())],
                "tombstone consumed once, update applied exactly once"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// A second compress with different parameters (different codec
/// and parted table at epoch+1) does not justify replaying the
/// first compress record: it must fence.
#[test]
fn compress_replay_fences_epoch_ahead_other_params() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let mut live = post;
    live.epoch += 1;
    live.codec_crc = post.codec_crc.wrapping_add(7);
    live.body_crc ^= 0x0f0f_0f0f;
    live.parted_crc ^= 0x0000_00ff;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "other-params epoch-ahead layout must fence",
    );
}

/// An ALTER between propose and replay rebuilds a raw generation
/// with a different body: replaying the compress record against
/// that layout must fence.
#[test]
fn compress_replay_fences_alter_superseded_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    engine
        .execute("ALTER TABLE cap ADD COLUMN zz SYMBOL DEFAULT 'ZZ1' NOT NULL")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    if live.epoch <= post.epoch {
        live.epoch = post.epoch + 1;
    }
    live.body_crc ^= 0x5a5a_5a5a;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "ALTER-superseded layout must fence",
    );
}

/// Two-table fixture for the #207 foreign-generation tests:
/// both tables run SEAL(by COMPRESS close) -> COMPRESS -> ALTER
/// DROP px -> COMPRESS on 2026-01-05. Table `u`'s symbols (or,
/// with `same_syms`, its `i` values) differ from `t`'s. Returns
/// the tempdir guard, root, engine, date, and `t`'s first
/// compress post-state descriptor.
fn compress_replay_setup_two_tables(
    same_syms: bool,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<Engine>,
    Date,
    crate::partition::LayoutDesc,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-207-test".to_string(),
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
    let date = Date::new(2026, 1, 5).expect("date");
    let mut t_post = crate::partition::LayoutDesc::default();
    for (tbl, sym_a, sym_b, ival) in [
        ("t", "AAA", "BBB", 10),
        (
            "u",
            if same_syms { "AAA" } else { "CCC" },
            if same_syms { "BBB" } else { "DDD" },
            if same_syms { 99 } else { 10 },
        ),
    ] {
        engine
            .execute(&format!(
                "CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, i INT) CLUSTER BY (sym)"
            ))
            .expect("create");
        engine
            .execute(&format!(
                "INSERT INTO {tbl} VALUES \
                     ('2026-01-05 09:00:00', '{sym_a}', 1.0, {ival}), \
                     ('2026-01-05 10:00:00', '{sym_b}', 2.0, {}), \
                     ('2026-01-06 09:00:00', '{sym_a}', 3.0, {ival})",
                ival + 10
            ))
            .expect("insert");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        engine
            .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
            .expect("compress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
        if tbl == "t" {
            t_post = engine
                .lookup_table("t")
                .expect("handle t")
                .current_layout_desc_for_date(date)
                .expect("t post layout");
        }
        engine
            .execute(&format!("ALTER TABLE {tbl} DROP COLUMN px"))
            .expect("drop px");
        engine
            .execute(&format!("COMPRESS TABLE {tbl} FOR DATE '2026-01-05'"))
            .expect("recompress");
        crate::bg_seal::wait_all_settled(&root);
        crate::bg_vacuum::wait_all_settled(&root);
    }
    (dir, root, engine, date, t_post)
}

/// Replay table `t`'s first CompressPartition record (expected
/// descriptor `expected`) at its original WAL seq.
fn replay_first_compress_t(
    engine: &Engine,
    date: Date,
    expected: crate::partition::LayoutDesc,
) -> Result<()> {
    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    let mut found = None;
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        let m = matches!(
            &rec.kind,
            RecordKind::CompressPartition { table, date: d, expected_desc, .. }
            if table == "t" && *d == date && expected_desc == &expected
        );
        if m {
            found = Some(rec);
            break;
        }
    }
    let rec = found.expect("t first compress record must be in the WAL");
    state
        .force_set_applied_persisted(rec.seq - 1)
        .expect("crash floor");
    engine.apply_log_record(&rec)
}

/// Copy every file of `u`'s live generation over `t`'s live
/// generation in the two-table fixture (the #207 partial-restore
/// shape: column files + genuine `.checksums` + manifest, no
/// forgery, `t`'s root `.layout` untouched).
fn swap_u_generation_into_t(root: &std::path::Path) {
    for tbl in ["t", "u"] {
        let _ = tbl;
    }
    let pt = root.join("2026.01.05").join("t");
    let pu = root.join("2026.01.05").join("u");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("t CURRENT")
            .trim(),
    );
    let gu = pu.join(
        std::fs::read_to_string(pu.join("CURRENT"))
            .expect("u CURRENT")
            .trim(),
    );
    for entry in std::fs::read_dir(&gu).expect("u gen") {
        let entry = entry.expect("u entry");
        if entry.file_type().expect("file type").is_file() {
            std::fs::copy(entry.path(), gt.join(entry.file_name())).expect("copy file");
        }
    }
}

/// #207 (deterministic): the genuine two-table tree replays
/// (positive control), but after `u`'s whole live generation is
/// copied over `t`'s — same schemas, different symbols, no
/// forged checksum — replaying `t`'s first CompressPartition
/// must fence with the original live-layout message instead of
/// serving `u`'s rows under `t`.
#[test]
fn compress_replay_fences_foreign_generation_swap_207() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    replay_first_compress_t(&engine, date, t_post)
        .expect("genuine supersession must replay (positive control)");
    swap_u_generation_into_t(&root);
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("foreign generation swap must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// #207 stronger variant: `u` shares `t`'s symbols and row
/// structure (identical `.parted` offsets and manifest) and
/// differs only in `i` values, so the parted pin alone cannot
/// refuse it — the seal-body content pin must.
#[test]
fn compress_replay_fences_foreign_same_parted_swap_207() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(true);
    replay_first_compress_t(&engine, date, t_post)
        .expect("genuine supersession must replay (positive control)");
    swap_u_generation_into_t(&root);
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("same-parted foreign generation must fence");
    assert!(
        err.to_string().contains("live layout"),
        "expected the original live-layout fence, got: {err}"
    );
}

/// Residual (b) decision (#207): deleting the all-Raw
/// `.compression` manifest from the recompress generation is
/// accepted only when the content pin proves the remaining
/// bytes are exactly the sealed body the log describes; flip
/// one surviving column byte and the same shape fences.
#[test]
fn compress_replay_missing_manifest_accepted_only_when_content_proven_207b() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    let pt = root.join("2026.01.05").join("t");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("CURRENT")
            .trim(),
    );
    std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
    replay_first_compress_t(&engine, date, t_post)
        .expect("content-proven missing-manifest shape must replay");
    // Flip one byte of a surviving column: bytes no longer
    // proven, same shape must now fence.
    let i_path = gt.join("i");
    let mut bytes = std::fs::read(&i_path).expect("read i");
    bytes[0] ^= 0xff;
    std::fs::write(&i_path, &bytes).expect("flip i");
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("byte-flipped missing-manifest shape must fence");
    assert!(
        err.to_string().contains("CompressPartition"),
        "expected a CompressPartition fence, got: {err}"
    );
}

/// #413/#397 Step 1b: a checkpoint between generation publish
/// and WAL proof must not turn the compress fence into a
/// checksum mismatch. With the `.compression` manifest deleted
/// and one surviving column byte flipped (bytes no longer
/// proven), a checkpoint runs first; the compress replay must
/// still fence as `CompressPartition` (never accepted, never a
/// sidecar/manifest-blessed pass). N=1 case examined.
#[test]
fn checkpoint_between_compress_publish_and_proof_still_fences_413() {
    let (_dir, root, engine, date, t_post) = compress_replay_setup_two_tables(false);
    let pt = root.join("2026.01.05").join("t");
    let gt = pt.join(
        std::fs::read_to_string(pt.join("CURRENT"))
            .expect("CURRENT")
            .trim(),
    );
    std::fs::remove_file(gt.join(".compression")).expect("delete manifest");
    let i_path = gt.join("i");
    let mut bytes = std::fs::read(&i_path).expect("read i");
    bytes[0] ^= 0xff;
    std::fs::write(&i_path, &bytes).expect("flip i");
    // The checkpoint under test: whatever it decides about the
    // flipped bytes (refuse on prefix verify, or skip the
    // generation-change partition), it must not bless them past
    // the fence below.
    let ckpt = engine.checkpoint_applied();
    eprintln!("413: checkpoint between publish and proof outcome: {ckpt:?}");
    let err = replay_first_compress_t(&engine, date, t_post)
        .expect_err("byte-flipped missing-manifest shape must fence after checkpoint");
    assert!(
        err.to_string().contains("CompressPartition"),
        "expected a CompressPartition fence, got: {err}"
    );
    eprintln!("413: checkpoint-does-not-bless case examined: N=1");
}

/// Positive control: the genuine seal-heal supersession — the
/// descriptor a seal over the compressed generation derives from
/// the live generation (epoch+1, same codec/parted/rows, body_crc
/// replaced by the run-based derivation) — still replays.
#[test]
fn compress_replay_accepts_seal_heal_superseded_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    let part_root = root.join("2026.01.05").join("cap");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let parted = crate::attributes::PartedIndex::load(&storage, "sym")
        .expect("parted load")
        .expect("parted present");
    let run_body_crc = crate::partition::body_crc(
        parted.offsets(),
        &crate::partition::dictionary_strings(&part_root),
    );
    let mut healed = post;
    healed.epoch += 1;
    healed.body_crc = run_body_crc;
    compress_replay_write(&root, healed);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("seal-heal superseded replay must be idempotent");
    // A second seal heals the same generation again at epoch+2
    // with the same derived body: still the heal's output.
    let mut healed2 = healed;
    healed2.epoch += 1;
    compress_replay_write(&root, healed2);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("twice-healed superseded replay must be idempotent");
    // Later compress cycles over the same body re-publish the
    // identical codec/parted/content body at a much higher
    // epoch: still the same layout identity, still replayable.
    let mut republished = post;
    republished.epoch += 5;
    compress_replay_write(&root, republished);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("multi-epoch republished-body replay must be idempotent");
}

/// Later raw publishes (seals over a raw generation) advance the
/// epoch while preserving the recorded source body identity —
/// same rows, parted/body CRCs and codec(0), only the epoch
/// moved. Replaying the compress record against that layout is
/// justified supersession, not a different body: accept.
#[test]
fn compress_replay_accepts_raw_supersession_preserving_source_body() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "compress-replay-raw-test".to_string(),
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
    engine
        .execute("CREATE TABLE cap (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO cap VALUES \
                 ('2026-01-05 09:00:00', 'AAA', 1.0), \
                 ('2026-01-05 10:00:00', 'BBB', 2.0), \
                 ('2026-01-06 09:00:00', 'AAA', 3.0)",
        )
        .expect("insert");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let date = Date::new(2026, 1, 5).expect("date");
    engine
        .close_partition("cap", date)
        .expect("close partition");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let source = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("source layout");
    let mut post = source;
    post.epoch += 1;
    post.codec_crc = 0x0bad_5eed;
    // The persisted descriptor is the recorded source body at a
    // later epoch (raw seal publishes advanced only the epoch
    // counter), over the still-raw live generation.
    let mut live = source;
    live.epoch = post.epoch + 2;
    compress_replay_write(&root, live);
    engine
        .log_and_apply_locked(compress_replay_record(date, source, post))
        .expect("raw supersession preserving the source body must replay");
}

/// #537 (from #394 round 4): the SYNCHRONOUS checkpoint path must
/// itself be scoped. `apply_checkpoint_scoped_to_dirty_partitions`
/// drives the detached throttled worker (`certify_all`, manifest
/// writer), which never executes `scoped_checkpoint_sync`; undoing
/// the stamp-diff inside `scoped_checkpoint_sync` (ignore saved
/// stamps / force-rewrite every partition) left that test green
/// (regress-guard item 9). This test calls `checkpoint_applied()`
/// directly — the only caller path into `scoped_checkpoint_sync`
/// — after dirtying t1 only, and asserts:
/// - t1 is re-certified: its `.manifest` lsn advances covering the
///   insert and its `.checksums` sidecar stamp moves (the insert
///   changes column bytes, so sidecar entries change);
/// - t2 is NOT touched: both `.manifest` and `.checksums` stamps
///   AND contents are byte-identical. The `.manifest` assertion is
///   the one that catches an ignore-stamps undo on the current
///   certify path: certifying a clean partition there still
///   rewrites its manifest at the new effective lsn (candidate !=
///   existing), moving its stamp, even though `ensure_sidecar`
///   leaves its sidecar bytes alone.
///   N = 2 partitions examined.
#[test]
fn sync_checkpoint_applied_scoped_to_dirty_partition_537() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "ckpt-sync-scoped-537".to_string(),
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
        .expect("engine open"),
    );
    for t in ["t1", "t2"] {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            ))
            .expect("create table");
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES \
                 (1,'2026-12-11 10:00:00','AAA',1.5), \
                 (2,'2026-12-11 10:00:01','BBB',2.5)"
            ))
            .expect("insert rows");
    }
    // Baseline: the synchronous checkpoint certifies both
    // partitions and stores the stamp map the scoped pass diffs
    // against. This call is the path under test
    // (`checkpoint_applied` -> `scoped_checkpoint_sync`).
    engine.checkpoint_applied().expect("baseline sync checkpoint");
    let artifact = |table: &str, name: &str| -> (Vec<u8>, Option<(u64, i64, u32)>) {
        let p = root.join("2026.12.11").join(table).join(name);
        let bytes = std::fs::read(&p).unwrap_or_default();
        let stamp = std::fs::metadata(&p).ok().map(|m| {
            use std::os::unix::fs::MetadataExt;
            (m.len(), m.mtime(), m.mtime_nsec() as u32)
        });
        (bytes, stamp)
    };
    let manifest_lsn = |table: &str| -> u64 {
        crate::manifest::PartitionManifest::read_from(&root.join("2026.12.11").join(table))
            .expect("read manifest")
            .expect("manifest must exist after baseline checkpoint")
            .lsn
    };
    let (t1_side_before, t1_side_stamp_before) = artifact("t1", ".checksums");
    let (t2_side_before, t2_side_stamp_before) = artifact("t2", ".checksums");
    let (t2_man_before, t2_man_stamp_before) = artifact("t2", ".manifest");
    let t1_lsn_before = manifest_lsn("t1");
    let t2_lsn_before = manifest_lsn("t2");
    assert!(
        !t1_side_before.is_empty() && !t2_side_before.is_empty() && !t2_man_before.is_empty(),
        "both sidecars and t2 manifest must exist after baseline checkpoint (N=2 partitions)"
    );
    std::thread::sleep(std::time::Duration::from_millis(25));
    // Dirty t1 only (a plain INSERT changes its column bytes).
    engine
        .execute("INSERT INTO t1 VALUES (3,'2026-12-11 10:00:02','CCC',3.5)")
        .expect("insert t1 only");
    let dirty_seq = state.applied_seq();
    // The synchronous scoped checkpoint: no detached worker, no
    // throttled claim — this executes `scoped_checkpoint_sync`.
    engine
        .checkpoint_applied()
        .expect("sync checkpoint after t1-only insert");
    let (t1_side_after, t1_side_stamp_after) = artifact("t1", ".checksums");
    let (t2_side_after, t2_side_stamp_after) = artifact("t2", ".checksums");
    let (t2_man_after, t2_man_stamp_after) = artifact("t2", ".manifest");
    let t1_lsn_after = manifest_lsn("t1");
    let t2_lsn_after = manifest_lsn("t2");
    assert!(
        t1_lsn_after > t1_lsn_before && t1_lsn_after >= dirty_seq,
        "t1 manifest must re-certify covering the insert (lsn {t1_lsn_before} -> {t1_lsn_after}, dirty seq {dirty_seq})"
    );
    assert_ne!(
        t1_side_stamp_after, t1_side_stamp_before,
        "t1 .checksums sidecar must be rewritten by the sync checkpoint (stamp must move)"
    );
    assert_ne!(
        t1_side_after, t1_side_before,
        "t1 .checksums content must change after the insert"
    );
    assert_eq!(
        t2_side_after, t2_side_before,
        "t2 .checksums content must be untouched by a t1-only sync checkpoint"
    );
    assert_eq!(
        t2_side_stamp_after, t2_side_stamp_before,
        "t2 .checksums stamp must NOT move (scoped sync checkpoint, #537)"
    );
    assert_eq!(
        t2_man_after, t2_man_before,
        "t2 .manifest content must be untouched by a t1-only sync checkpoint"
    );
    assert_eq!(
        t2_man_stamp_after, t2_man_stamp_before,
        "t2 .manifest stamp must NOT move: certifying clean t2 here means the stamp-diff was undone (#537)"
    );
    assert_eq!(
        t2_lsn_after, t2_lsn_before,
        "t2 manifest lsn must not advance (clean partition not re-certified)"
    );
    eprintln!(
        "537 sync scoped checkpoint: N=2 partitions examined \
         (t1 lsn {t1_lsn_before}->{t1_lsn_after} sidecar moved={}, \
          t2 lsn {t2_lsn_after} sidecar moved={}, manifest moved={})",
        t1_side_stamp_after != t1_side_stamp_before,
        t2_side_stamp_after != t2_side_stamp_before,
        t2_man_stamp_after != t2_man_stamp_before,
    );
}
