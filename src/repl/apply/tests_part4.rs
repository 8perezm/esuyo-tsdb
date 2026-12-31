/// Differential test for the batched overlay scan: the chunked
/// `overlay_commit_after_seq` must decide exactly as the old
/// per-record `read_at` loop on every random WAL shape, including
/// empty ranges, boundary `record_seq` values, nested batches,
/// torn tails (garbage appended past the last indexed frame,
/// ignored by both) and a CRC-damaged early frame (both skip it
/// and still find a later match; the batched read refuses the
/// chunk and the scan falls back per-record there).
#[test]
fn overlay_scan_matches_per_record_loop_on_random_wals() {
    use crate::repl::log::{Wal, WalConfig, WalSync};
    use std::io::{Seek, SeekFrom, Write};

    fn old_overlay(wal: &Wal, table: &str, txids: &[u64], record_seq: u64) -> bool {
        (record_seq + 1..=wal.last_seq()).any(|seq| {
            wal.read_at(seq)
                .ok()
                .flatten()
                .is_some_and(|r| overlay_commits_txid(&r.kind, table, txids))
        })
    }
    // xorshift64*: deterministic shapes, no external crates.
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let tables = ["cap", "other"];
    let kind_for = |r: u64, txids: &[u64]| {
        let txid = txids[(r >> 8) as usize % txids.len()];
        let table = tables[(r >> 16) as usize % tables.len()].to_string();
        let other = txids[(r >> 24) as usize % txids.len()];
        match r % 8 {
            0 => RecordKind::Noop,
            1 => RecordKind::TxAbort { txid },
            2 => RecordKind::SeqAlloc {
                seq_id: 1,
                high_water: r as i64,
            },
            3 => RecordKind::TxCommit {
                txid,
                table,
                schema_version: 1,
                partitions: Vec::new(),
            },
            4 => RecordKind::DeleteCommit {
                txid,
                table: table.clone(),
                schema_version: 1,
                now_ns: 0,
                partitions: vec![DeletePartitionCommit {
                    date: Date::new(2026, 1, 5).expect("date"),
                    layout: crate::partition::LayoutDesc {
                        epoch: 1,
                        body_rows: 8,
                        parted_crc: 0,
                        body_crc: 0,
                        codec_crc: 0,
                    },
                    snapshot_end: 8,
                    deleted_count: 1,
                    bitmap: vec![0b0000_0010],
                }],
            },
            5 => RecordKind::Batch {
                entries: vec![
                    RecordKind::Noop,
                    RecordKind::DeleteCommitMarker {
                        txid: other,
                        table: table.clone(),
                        schema_version: 1,
                        now_ns: 0,
                        partitions: vec![crate::repl::record::DeletePartitionMeta {
                            date: Date::new(2026, 1, 5).expect("date"),
                            layout: crate::partition::LayoutDesc {
                                epoch: 1,
                                body_rows: 8,
                                parted_crc: 0,
                                body_crc: 0,
                                codec_crc: 0,
                            },
                            snapshot_end: 8,
                            deleted_count: 1,
                            bitmap_len: 1,
                        }],
                    },
                ],
            },
            6 => RecordKind::UpdateCommit {
                txid,
                table,
                schema_version: 1,
                now_ns: 0,
                partitions: vec![UpdatePartitionCommit {
                    date: Date::new(2026, 1, 5).expect("date"),
                    layout: crate::partition::LayoutDesc {
                        epoch: 1,
                        body_rows: 8,
                        parted_crc: 0,
                        body_crc: 0,
                        codec_crc: 0,
                    },
                    snapshot_end: 8,
                    patches: vec![crate::repl::record::UpdateColumnPatch {
                        column: "px".to_string(),
                        positions: vec![0],
                        values: ColumnData::Long(vec![1]),
                    }],
                }],
            },
            _ => RecordKind::TxCommit {
                txid: other,
                table: tables[(r >> 32) as usize % tables.len()].to_string(),
                schema_version: 1,
                partitions: Vec::new(),
            },
        }
    };
    let pool = [11_u64, 22, 33];
    let mut cases = 0_usize;
    for _case in 0..2000 {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 2048,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        let len = (next() % 24) as usize;
        for _ in 0..len {
            wal.append(kind_for(next(), &pool), 1).expect("append");
        }
        let table = tables[(next() % 2) as usize];
        let txids: Vec<u64> = pool.iter().copied().filter(|_| next() % 2 == 0).collect();
        let record_seq = next() % (len as u64 + 3);
        let want = old_overlay(&wal, table, &txids, record_seq);
        let got = overlay_commit_after_seq(&wal, table, &txids, record_seq);
        assert_eq!(
            got, want,
            "case {cases}: len={len} table={table} txids={txids:?} record_seq={record_seq}"
        );
        cases += 1;
        wal.close().expect("close");
    }
    // Torn tail: garbage past the last indexed frame is ignored
    // by both scans; a match before it is still found.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        for i in 0..5 {
            let kind = if i == 4 {
                RecordKind::TxCommit {
                    txid: 77,
                    table: "cap".to_string(),
                    schema_version: 1,
                    partitions: Vec::new(),
                }
            } else {
                RecordKind::Noop
            };
            wal.append(kind, 1).expect("append");
        }
        let seg = std::fs::read_dir(dir.path())
            .expect("list")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "seg"))
            .expect("segment");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&seg)
            .expect("open seg");
        f.write_all(b"\xff\x00garbage-torn-tail-not-a-frame")
            .expect("write garbage");
        drop(f);
        for record_seq in [0_u64, 3, 4, 5, 99] {
            let want = old_overlay(&wal, "cap", &[77], record_seq);
            let got = overlay_commit_after_seq(&wal, "cap", &[77], record_seq);
            assert_eq!(got, want, "torn tail record_seq={record_seq}");
            cases += 1;
        }
        wal.close().expect("close");
    }
    // CRC-damaged early frame: both scans skip the damaged
    // record and still find the later match.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        wal.append(RecordKind::Noop, 1).expect("append");
        wal.append(
            RecordKind::TxCommit {
                txid: 88,
                table: "cap".to_string(),
                schema_version: 1,
                partitions: Vec::new(),
            },
            1,
        )
        .expect("append");
        wal.append(RecordKind::Noop, 1).expect("append");
        let seg = std::fs::read_dir(dir.path())
            .expect("list")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "seg"))
            .expect("segment");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg)
            .expect("open seg");
        f.seek(SeekFrom::Start(10)).expect("seek");
        let mut byte = [0_u8; 1];
        std::io::Read::read_exact(&mut f, &mut byte).expect("read byte");
        byte[0] ^= 0xff;
        f.seek(SeekFrom::Start(10)).expect("seek back");
        f.write_all(&byte).expect("flip byte");
        drop(f);
        let want = old_overlay(&wal, "cap", &[88], 0);
        let got = overlay_commit_after_seq(&wal, "cap", &[88], 0);
        assert_eq!(got, want, "crc-damaged early frame");
        assert!(got, "later match must be found past the damage");
        cases += 1;
        wal.close().expect("close");
    }
    assert!(cases >= 2000, "differential cases examined: {cases}");
    eprintln!("overlay differential cases examined: {cases}");
}

/// Regression for the rewound-watermark DELETE+DDL shape: after
/// COMPRESS, a DELETE tombstone and an ALTER land on disk; a
/// restart replay rewound behind the COMPRESS-time close then
/// re-applies `ClosePartition` (no-seal: future overlay) and
/// `CompressPartition` against a tree whose local compress
/// preflight now refuses (live tombstone / schema past the
/// manifest). The live descriptor is still exactly the record's
/// post-state, so the compress replay must accept it idempotently
/// instead of fail-stopping the node.
#[test]
fn close_replay_with_future_delete_and_alter_replays_compress() {
    let (_dir, root, engine, date, _source, post) = compress_replay_setup();
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("ALTER TABLE cap ADD COLUMN extra LONG")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let handle = engine.lookup_table("cap").expect("handle");
    // The ALTER flip can still be landing when the settle waits
    // return under suite load: wait until the live descriptor is
    // stable at the compressed post-state (three equal reads)
    // before fixing the replay fixture, so the replay below
    // starts from a quiesced tree.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut stable_reads = 0_u32;
    let live_before = loop {
        let desc = handle
            .current_layout_desc_for_date(date)
            .expect("live layout before replay");
        if desc == post {
            stable_reads += 1;
            if stable_reads >= 3 {
                break desc;
            }
        } else {
            stable_reads = 0;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live layout never settled at the compressed post-state: {desc:?} vs {post:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        live_before, post,
        "fixture: ALTER must leave the compressed descriptor intact"
    );

    let state = engine.replication().expect("repl state");
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    fn find_kind(kind: &RecordKind, date: Date, want_compress: bool) -> bool {
        match kind {
            RecordKind::ClosePartition { table, date: d } => {
                !want_compress && table == "cap" && *d == date
            }
            RecordKind::CompressPartition { table, date: d, .. } => {
                want_compress && table == "cap" && *d == date
            }
            RecordKind::Batch { entries } => {
                entries.iter().any(|e| find_kind(e, date, want_compress))
            }
            _ => false,
        }
    }
    let (mut close_seq, mut compress_seq) = (None, None);
    for seq in 1..=last {
        let rec = wal.read_at(seq).expect("read").expect("record");
        if close_seq.is_none() && find_kind(&rec.kind, date, false) {
            close_seq = Some(seq);
        }
        if compress_seq.is_none() && find_kind(&rec.kind, date, true) {
            compress_seq = Some(seq);
        }
    }
    let close_seq = close_seq.expect("COMPRESS must log a ClosePartition");
    let compress_seq = compress_seq.expect("COMPRESS must log CompressPartition");

    state
        .force_set_applied_persisted(close_seq - 1)
        .expect("rewound floor");
    for seq in close_seq..=compress_seq {
        let rec = wal.read_at(seq).expect("read").expect("record");
        engine.apply_log_record(&rec).unwrap_or_else(|e| {
            panic!(
                "replay of seq {seq} must succeed: {e}; live layout then: {:?}",
                engine
                    .lookup_table("cap")
                    .expect("handle")
                    .current_layout_desc_for_date(date)
            )
        });
    }
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);

    let handle = engine.lookup_table("cap").expect("handle");
    assert_eq!(
        handle.current_layout_desc_for_date(date).expect("layout"),
        post,
        "replay must leave the compressed post-state untouched"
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
                vec![Some("1".to_string()), Some("3".to_string())],
                "tombstone consumed once by the positional replay"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Negative companion: the same future DELETE+ALTER shape but
/// with a live descriptor that is NOT the compress record's
/// post-state must still fence, not silently accept.
#[test]
fn compress_replay_fences_future_alter_with_mismatched_layout() {
    let (_dir, root, engine, date, source, post) = compress_replay_setup();
    engine
        .execute("DELETE FROM cap WHERE px = 2.0")
        .expect("delete");
    engine
        .execute("ALTER TABLE cap ADD COLUMN extra LONG")
        .expect("alter");
    crate::bg_seal::wait_all_settled(&root);
    crate::bg_vacuum::wait_all_settled(&root);
    let mut live = engine
        .lookup_table("cap")
        .expect("handle")
        .current_layout_desc_for_date(date)
        .expect("live layout");
    live.body_crc ^= 0x0bad_f00d;
    compress_replay_write(&root, live);
    assert_compress_fences(
        &engine,
        date,
        source,
        post,
        "mismatched layout over future DELETE+ALTER must fence",
    );
}

/// #366 mechanism (apply): applying a root-wide-barrier record
/// (`CreateTable` — DDL stays in the else branch after #404 F3)
/// whose pre-apply settle snapshot contains seal A must complete
/// while seal B — scheduled directly after the snapshot was
/// gathered and held at publish — is still parked. Apply is
/// serial, so B belongs to a later log position than the record
/// being applied; waiting for the snapshot set in full preserves
/// log-order determinism without letting B's stream freeze the
/// apply thread. On the pre-fix code the else branch re-gathers B
/// in `wait_all_settled` and the apply wedges behind the held B.
/// (The record was a `SealPartition` before #404 F3 moved seal
/// records to the partition-targeted barrier, whose wait does not
/// take this gather snapshot; the targeted class is pinned by
/// `tests/intent_404.rs`.)
/// N=1 record examined; exact row/seal state asserted after the
/// stream is released.
#[test]
fn apply_else_branch_snapshot_ignores_later_held_seal_366() {
    use std::sync::mpsc;
    use std::time::Duration;
    let _serial = crate::bg_seal::serial366_lock();

    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            node_id: "a366".into(),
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
        .expect("open"),
    );
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Descending seeding: day11 first, then day10 (no rollover seals).
    engine
        .execute(
            "INSERT INTO t VALUES (201,'2026-12-11T10:00:00','MSFT',2.0),\
                 (202,'2026-12-11T10:00:01','MSFT',3.0)",
        )
        .expect("day11");
    engine
        .execute(
            "INSERT INTO t VALUES (101,'2026-12-10T10:00:00','AAPL',1.0),\
                 (102,'2026-12-10T10:00:01','AAPL',1.5)",
        )
        .expect("day10");
    let handle = engine.lookup_table("t").expect("handle");
    let d10 = crate::types::Date::new(2026, 12, 10).expect("d10");
    let d11 = crate::types::Date::new(2026, 12, 11).expect("d11");
    let part10 = root.join("2026.12.10").join("t");
    let part11 = root.join("2026.12.11").join("t");
    let wal = state.wal().expect("wal");
    let record = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "u366".to_string(),
                schema: vec![
                    crate::types::ColumnDef::new("id", crate::types::ColumnType::Long)
                        .expect("id col"),
                ],
                cluster_by: None,
                primary_key: vec![],
            },
            1,
        )
        .expect("append create record");

    // Park seal A (day10) before build.
    crate::bg_seal::set_pause_for_root(1, Some(&part10));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d10).expect("schedule seal A");
    assert!(
        crate::bg_seal::wait_pause(1, Duration::from_secs(15)),
        "seal A never parked"
    );
    // Arm the gather park, then start the apply: its snapshot
    // gather contains {A} and parks inside the checkpoint.
    crate::bg_seal::set_gather_park_for_root(Some(&root));
    let (tx, rx) = mpsc::channel::<String>();
    let eng = Arc::clone(&engine);
    let rec = record.clone();
    let applier = std::thread::spawn(move || {
        let out = match eng.apply_log_record(&rec) {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("err:{e}"),
        };
        let _ = tx.send(out);
    });
    let gathered = crate::bg_seal::wait_gather_park(Duration::from_secs(20));
    // Schedule seal B (day11) after the snapshot; B queues behind
    // the parked A on the single bg-seal worker and parks held at
    // publish once A is released. Collect flags first and release
    // everything before asserting.
    crate::bg_seal::set_hold_stream_for_root(true, Some(&part11));
    crate::bg_seal::schedule_handle_auto(Arc::clone(&handle), d11).expect("schedule seal B");
    // Release gather (snapshot = {A}) and A: A publishes, then B
    // builds and parks held at publish.
    crate::bg_seal::release_gather_park();
    crate::bg_seal::release_pause();
    let b_parked = crate::bg_seal::wait_pause(3, Duration::from_secs(20));
    // Apply must complete while B is still held.
    let first = rx.recv_timeout(Duration::from_secs(6)).ok();
    crate::bg_seal::set_hold_stream_for_root(false, Some(&part11));
    crate::bg_seal::release_pause();
    assert!(
        gathered,
        "apply settle snapshot gather never reached (N=1 record)"
    );
    assert!(b_parked, "seal B never parked at publish");
    assert!(applier.join().is_ok(), "apply thread panicked");
    assert!(
        first.is_some(),
        "apply blocked behind held seal B scheduled after its \
             snapshot (#366 unbounded re-gather; N=1 record)"
    );
    assert_eq!(first.expect("checked above"), "ok");
    engine
        .lookup_table("u366")
        .expect("the applied CreateTable record must land");
    assert!(
        crate::bg_seal::wait_for_seal(&part11, d11, Duration::from_secs(20)),
        "seal B never settled after release"
    );
    assert!(
        crate::bg_seal::wait_for_seal(&part10, d10, Duration::from_secs(20)),
        "seal A never settled"
    );
    let total = match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        crate::QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(crate::Value::Long(n)) => *n,
            other => panic!("count shape: {other:?}"),
        },
        other => panic!("count result: {other:?}"),
    };
    println!("REPL366_APPLY total={total} N=1");
    assert_eq!(total, 4, "all rows intact after snapshot apply");
}

/// #498 (rehearsal2-316 kill9-follower104): a `SealPartition`
/// publish for a TIERED (warm) partition is still queued when a
/// checkpoint certifies the tree. The seal-watermark clamp must
/// hold `seal_synced_seq` below the seal record until the publish
/// lands; otherwise a kill-9 + restart replays the seal record as
/// already-published (`is_on_disk` against the seal floor), the
/// publish is lost for good, and the first post-seal Append
/// (`start_row` fenced against the sealed layout on the leader)
/// diverges against this node's pre-seal layout and failed-stops
/// the Raft SM. The clamp registration resolved the owning
/// replication state by engine-root prefix only, which a warm
/// tier root (a sibling of the data root) never matches; the
/// publish was parked deterministically at the bg-seal pause
/// point so the checkpoint races nothing.
#[test]
fn tiered_seal_publish_clamps_seal_watermark_498() {
    use crate::{ColumnData, ColumnDef, ColumnType};

    let _serial = crate::bg_seal::serial366_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let warm = dir.path().join("warm");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&warm).expect("warm");
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "div498-tier-seal".to_string(),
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
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym col"),
        ColumnDef::new("px", ColumnType::Float).expect("px col"),
    ];
    let wal = state.wal().expect("wal");
    let create = wal
        .append_no_wait(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: Some("sym".to_string()),
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("append create");
    engine.apply_log_record(&create).expect("apply create");
    let append = |start_row: u64, syms: Vec<&str>, base: i64| {
        let n = syms.len() as i64;
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp((0..n).map(|i| base + i).collect()),
                ColumnData::SymbolStr(
                    syms.into_iter().map(|s| Some(s.to_string())).collect(),
                ),
                ColumnData::Float((0..n).map(|i| (base + i) as f64).collect()),
            ],
        }
    };
    for rec in [
        wal.append_no_wait(append(0, vec!["AAA", "BBB", "AAA"], 100), 1)
            .expect("append 1"),
        wal.append_no_wait(append(3, vec!["BBB"], 200), 1)
            .expect("append 2"),
    ] {
        engine.apply_log_record(&rec).expect("apply append");
    }
    let handle = engine.lookup_table("trades").expect("handle");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 4);

    // Move the partition to the warm tier (sibling of the data
    // root) BEFORE the seal record, exactly as in the incident.
    let tiers = engine.tier_registry().expect("tier registry");
    tiers
        .move_date(
            date,
            "warm",
            crate::tiering::MoveOptions {
                rate_bytes_per_sec: 0,
                pin_wait: Duration::from_millis(300),
                finalize_check: None,
            },
        )
        .expect("tier move to warm");
    let warm_part = warm.join("2026.12.11").join("trades");
    assert!(
        warm_part.join(".schema").exists(),
        "partition must live under the warm root after the move"
    );

    // Park the seal publish (bg-seal pause point 3 = before
    // publish), then apply the seal record: the job is queued and
    // parked with its publish NOT landed.
    crate::bg_seal::set_pause_for_root_skipping(3, Some(&warm_part), 0);
    let seal_rec = wal
        .append_no_wait(
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date,
                target_rows: Some(4),
                expected_epoch: Some(1),
            },
            1,
        )
        .expect("append seal");
    let seal_seq = seal_rec.seq;
    engine.apply_log_record(&seal_rec).expect("apply seal");
    assert!(
        crate::bg_seal::wait_pause(3, Duration::from_secs(30)),
        "seal publish must park at the pause point"
    );

    // A checkpoint now must NOT certify the seal record: the
    // watermark stays below it while the publish is queued.
    engine.checkpoint_applied().expect("checkpoint");
    assert!(
        state.persisted_seal_synced_seq() < seal_seq,
        "seal_synced_seq {} must stay below the unpublished seal record {} (#498)",
        state.persisted_seal_synced_seq(),
        seal_seq
    );

    // Release the publish; it lands the sealed generation.
    crate::bg_seal::release_pause();
    crate::bg_seal::wait_all_settled(&root);
    // #525: the settle signal is the contract — by the time a waiter
    // wakes from it, a successful settle must ALREADY have released
    // its seal-watermark clamp. Releasing after signalling left a
    // window (widened under full-lib parallel load) in which this
    // checkpoint below still saw the clamp held and stayed at
    // seal_synced=3 despite the publish having landed.
    assert_eq!(
        state.lowest_pending_seal_seq(),
        None,
        "settled seal must have released its watermark clamp before signalling done (#525)"
    );
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("layout after seal");
    assert_eq!(layout.epoch, 1, "seal publish must land at epoch 1");
    assert_eq!(layout.body_rows, 4, "sealed body covers all rows");

    // Now certification may pass the seal record.
    engine.checkpoint_applied().expect("checkpoint after seal");
    assert!(
        state.persisted_seal_synced_seq() >= seal_seq,
        "published seal record must certify (seal_synced={} seal_seq={seal_seq})",
        state.persisted_seal_synced_seq()
    );

    // The first post-seal Append (start_row fenced against the
    // sealed layout, as the leader logs it) applies cleanly —
    // no divergent-overlap failure.
    let post = wal
        .append_no_wait(append(4, vec!["AAA"], 300), 1)
        .expect("append post-seal");
    engine
        .apply_log_record(&post)
        .expect("post-seal append must apply cleanly (#498)");
    assert_eq!(handle.physical_row_count_for_date(date).expect("rows"), 5);
    eprintln!("tier498: N=1 tiered seal clamp + post-seal append");
}

// ---- #495 round 2: boot seeding from durable evidence -----------

fn boot495_open(
    root: &std::path::Path,
    tier: &std::path::Path,
) -> (Arc<Engine>, Arc<ReplState>) {
    use crate::repl::state::{ReplConfig, ReplMode};
    let state = ReplState::new(
        root.to_path_buf(),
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
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                tiers: vec![("cold".to_string(), tier.to_path_buf())],
                ..Default::default()
        },
        )
        .expect("engine"),
    );
    (engine, state)
}

fn boot495_drain(state: &ReplState) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while state.checkpoint_in_flight_for_test() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !state.checkpoint_in_flight_for_test(),
        "detached checkpoint worker did not drain within 60s"
    );
}

/// Two tables x two dates, 2026-12-11 tier-moved to cold, then a
/// synchronous checkpoint certifying all four live partitions.
fn boot495_setup(root: &std::path::Path, tier: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = boot495_open(root, tier);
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
        .expect("certifying checkpoint");
    boot495_drain(&state);
    (engine, state)
}

fn boot495_manifests(
    root: &std::path::Path,
    tier: &std::path::Path,
) -> Vec<(String, std::path::PathBuf, Vec<u8>)> {
    [
        ("cold-trades", tier.join("2026.12.11/trades/.manifest")),
        ("cold-quotes", tier.join("2026.12.11/quotes/.manifest")),
        ("hot-trades", root.join("2026.12.12/trades/.manifest")),
        ("hot-quotes", root.join("2026.12.12/quotes/.manifest")),
    ]
    .into_iter()
    .map(|(name, p)| {
        let bytes = std::fs::read(&p).unwrap_or_else(|e| panic!("{name} manifest {p:?}: {e}"));
        (name.to_string(), p, bytes)
    })
    .collect()
}

/// #495 round 2: after a restart (engine reopened on the same
/// tree), the first checkpoint must only re-certify the partition
/// changed by the uncertified tail — the other partitions keep
/// their manifest byte-for-byte and their files are not re-synced.
/// Pre-fix (empty stamps at open) this checkpoint re-synced the
/// whole tree (~85 syncs on this shape, round-1 test) and rewrote
/// every manifest at the new lsn.
#[cfg(unix)]
#[test]
fn restart_seeded_checkpoint_only_recertifies_changed_partition_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");

    let (engine, state) = boot495_setup(&root, &tier);
    let synced0 = state.persisted_synced_seq();
    assert!(synced0 > 0, "setup checkpoint must certify");
    let manifests_before = boot495_manifests(&root, &tier);
    drop(engine);
    drop(state);

    // Restart: reopen on the same tree. Boot seeding must stamp
    // the certified partitions from durable evidence.
    let (engine, state) = boot495_open(&root, &tier);
    let seeded = state.take_checkpoint_stamps();
    let seeded_n = seeded.len();
    state.store_checkpoint_stamps(seeded);
    eprintln!(
        "boot495r2: seeded {seeded_n} checkpoint stamps at reopen (cases examined: N=1 restart)"
    );
    assert!(
        seeded_n >= 20,
        "reopen must seed stamps for the certified partitions, got {seeded_n}"
    );

    // Uncertified tail: one row in ONE partition (hot trades).
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
        .expect("tail insert");
    boot495_drain(&state);

    crate::set_checkpoint_fsync_watch(true);
    let result = engine.checkpoint_applied();
    let counts = crate::checkpoint_fsync_counts();
    crate::set_checkpoint_fsync_watch(false);
    result.expect("seeded first checkpoint must certify the tail partition");
    let syncs: u64 = counts.iter().sum();
    eprintln!(
        "boot495r2: seeded restart checkpoint syncs={syncs} sites={counts:?} \
         (cases examined: N=1 seeded restart checkpoint)"
    );
    assert_eq!(
        counts[1], 0,
        "seeded checkpoint must not whole-tree sweep (syncfs site fired)"
    );
    assert!(
        syncs <= 48,
        "seeded first checkpoint must stay proportional to the one changed \
         partition, got {syncs} syncs (sites {counts:?}); whole-tree stamp \
         loss re-syncs ~85 on this shape"
    );
    assert!(
        state.persisted_synced_seq() > synced0,
        "checkpoint must advance synced past {synced0}"
    );

    // Only the tail partition's manifest may change.
    for (name, path, before) in &manifests_before {
        let after = std::fs::read(path).expect("manifest after");
        if name == "hot-trades" {
            assert_ne!(&after, before, "tail partition manifest must advance");
        } else {
            assert_eq!(
                &after, before,
                "{name} manifest must stay byte-identical (not re-certified)"
            );
        }
    }
    let text = format!(
        "{:?}",
        engine
            .execute("SELECT px FROM trades ORDER BY px")
            .expect("select trades")
    );
    for px in ["1.5", "2.5", "3.5", "4.5", "5.5", "8.8"] {
        assert!(text.contains(px), "trades must contain px={px}: {text}");
    }
    eprintln!("boot495r2: N=1 seeded restart checkpoint proportional, other manifests untouched");
}

/// #495 round 2 edges, all after a seeded reopen:
/// (a) a pwrite-flipped certified byte (stamp-changing) re-dirties
///     its partition and the Strict certify refuses (verify-before-
///     certify intact; synced + records unchanged);
/// (b) an mmap-flipped byte (stamp-unchanged on tmpfs) is NOT
///     re-certified by checkpoint_applied (records byte-identical —
///     the accepted #449 intra-session class) but the whole-tree
///     CRC gate still refuses it;
/// (c) a partition with no manifest evidence is not seeded and the
///     first checkpoint republishes its manifest (fallback path).
#[cfg(unix)]
#[test]
fn restart_seeded_checkpoint_refuses_damage_and_fallback_495() {
    use std::os::unix::fs::MetadataExt as _;
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);

    // (a) pwrite flip after seeding.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        drop(engine);
        drop(state);
        let (engine, state) = boot495_open(&root, &tier);
        let synced_before = state.persisted_synced_seq();
        let part = tier.join("2026.12.11/trades");
        let manifest_before = std::fs::read(part.join(".manifest")).expect("cold manifest");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("cold sidecar");
        let victim = tier399_find_col_file(&part);
        tier399_flip_first_byte(&victim);
        let cp = engine.checkpoint_applied();
        assert!(
            cp.is_err(),
            "pwrite-flipped seeded partition must refuse Strict certify: {cp:?}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_before,
            "refused partition manifest must stay byte-identical"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("sidecar after"),
            sidecar_before,
            "refused partition sidecar must stay byte-identical"
        );
        eprintln!("boot495r2: N=1 pwrite flip after seeding refused by certify");
    }

    // (b) mmap flip after seeding (the #449 class).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        drop(engine);
        drop(state);
        let (engine, state) = boot495_open(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        let part = tier.join("2026.12.11/trades");
        let victim = tier399_find_col_file(&part);
        let stamp = |p: &std::path::Path| {
            let m = std::fs::metadata(p).expect("victim metadata");
            let (birth_s, birth_ns) = crate::partition::path_birth_time(p);
            (
                m.dev(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
                birth_s,
                birth_ns,
            )
        };
        let before = stamp(&victim);
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&victim)
                .expect("victim open for mmap");
            unsafe {
                let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
                m[0] ^= 0xFF;
                m.flush().expect("victim mmap flush");
            }
        }
        let stamp_equal = before == stamp(&victim);
        let manifest_before = std::fs::read(part.join(".manifest")).expect("cold manifest");
        let sidecar_before = std::fs::read(part.join(".checksums")).expect("cold sidecar");
        let synced_before = state.persisted_synced_seq();
        let cp = engine.checkpoint_applied();
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_before,
            "mmap-flipped partition must never be re-certified"
        );
        assert_eq!(
            std::fs::read(part.join(".checksums")).expect("sidecar after"),
            sidecar_before,
            "mmap-flipped partition sidecar must stay byte-identical"
        );
        if stamp_equal {
            assert!(
                cp.is_ok(),
                "stamp-unchanged tier is outside the dirty set (accepted #449 class): {cp:?}"
            );
        } else {
            assert!(
                cp.is_err(),
                "stamp-changed mmap flip must be dirty-certified and refuse"
            );
            assert_eq!(state.persisted_synced_seq(), synced_before);
        }
        let applied = state.applied_seq_now();
        assert!(
            !state.sync_and_mark_synced_to(applied),
            "whole-tree CRC gate must still refuse the mmap-flipped bytes"
        );
        eprintln!(
            "boot495r2: N=1 mmap flip after seeding not recertified, whole-tree gate refuses (stamp_equal={stamp_equal})"
        );
    }

    // (c) manifest deleted while down: not seeded, first
    // checkpoint republishes it and rows stay intact.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        let synced0 = state.persisted_synced_seq();
        drop(engine);
        drop(state);
        let cold_manifest = tier.join("2026.12.11/trades/.manifest");
        std::fs::remove_file(&cold_manifest).expect("delete cold manifest while down");
        let (engine, state) = boot495_open(&root, &tier);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        boot495_drain(&state);
        engine
            .checkpoint_applied()
            .expect("fallback checkpoint must republish the missing manifest");
        assert!(
            cold_manifest.is_file(),
            "first checkpoint must republish the deleted manifest"
        );
        assert!(
            state.persisted_synced_seq() > synced0,
            "fallback checkpoint must advance synced"
        );
        let text = format!(
            "{:?}",
            engine
                .execute("SELECT px FROM trades ORDER BY px")
                .expect("select trades")
        );
        for px in ["1.5", "2.5", "3.5", "4.5", "5.5", "8.8"] {
            assert!(text.contains(px), "trades must contain px={px}: {text}");
        }
        eprintln!("boot495r2: N=1 missing-manifest partition republished by fallback checkpoint");
    }
}

/// #495 round 3 (review NO-GO): damage planted while the server is
/// DOWN must never be seeded at reopen. Round 2 seeded from
/// length/identity evidence alone, capturing post-damage stamps, so
/// the first checkpoint skipped Strict certify for the damaged
/// partition and advanced `synced_seq` over corrupted certified
/// bytes (reviewer matrix: `synced 1611->1661`, main refused #388).
/// Each case asserts after reopen: the damaged partition holds NO
/// seeded stamps, `checkpoint_applied` refuses, `synced_seq` is
/// unchanged, and the partition's manifest/sidecar stay
/// byte-identical (failure direction: refuse, never bless).
#[cfg(unix)]
#[test]
fn restart_seeded_refuses_while_down_damage_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);

    fn seeded_contains(state: &ReplState, part: &std::path::Path) -> bool {
        let s = state.take_checkpoint_stamps();
        let hit = s.keys().any(|k| k.starts_with(part));
        state.store_checkpoint_stamps(s);
        hit
    }

    // One while-down damage case against the cold trades partition.
    // `plant` receives (partition root, victim column file).
    fn case<F>(label: &str, plant: F)
    where
        F: FnOnce(&std::path::Path, &std::path::Path),
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let tier = dir.path().join("tier-cold");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&tier).expect("tier");
        let (engine, state) = boot495_setup(&root, &tier);
        let synced0 = state.persisted_synced_seq();
        drop(engine);
        drop(state);

        let part = tier.join("2026.12.11/trades");
        let victim = tier399_find_col_file(&part);
        plant(&part, &victim);
        // Records as found at reopen (post-damage) must survive the
        // refused checkpoint byte-for-byte.
        let manifest_after_plant =
            std::fs::read(part.join(".manifest")).expect("cold manifest post-plant");
        let sidecar_path = victim
            .parent()
            .expect("victim storage")
            .join(".checksums");
        let sidecar_after_plant =
            std::fs::read(&sidecar_path).expect("cold sidecar post-plant");

        let (engine, state) = boot495_open(&root, &tier);
        assert!(
            !seeded_contains(&state, &part),
            "{label}: damaged-while-down partition must NOT be seeded at reopen"
        );
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
            .expect("hot tail insert");
        let cp = engine.checkpoint_applied();
        assert!(
            cp.is_err(),
            "{label}: first checkpoint must refuse over damaged certified bytes: {cp:?}"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            synced0,
            "{label}: refused checkpoint must not advance synced_seq"
        );
        assert_eq!(
            std::fs::read(part.join(".manifest")).expect("manifest after"),
            manifest_after_plant,
            "{label}: damaged partition manifest must stay byte-identical"
        );
        assert_eq!(
            std::fs::read(&sidecar_path).expect("sidecar after"),
            sidecar_after_plant,
            "{label}: damaged partition sidecar must stay byte-identical"
        );
        eprintln!("boot495r3: N=1 while-down case {label} refused, not seeded, synced unchanged");
    }

    case("pwrite_prefix", |_part, victim| {
        tier399_flip_first_byte(victim);
    });
    case("mmap_prefix", |_part, victim| {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(victim)
            .expect("victim open for mmap");
        unsafe {
            let mut m = memmap2::MmapMut::map_mut(&f).expect("victim mmap");
            m[0] ^= 0xFF;
            m.flush().expect("victim mmap flush");
        }
    });
    case("backdate_mtime", |_part, victim| {
        let before = std::fs::metadata(victim)
            .expect("victim metadata")
            .modified()
            .expect("victim mtime");
        tier399_flip_first_byte(victim);
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(victim)
            .expect("victim reopen");
        f.set_times(std::fs::FileTimes::new().set_modified(before))
            .expect("restore mtime");
    });
    case("sidecar_crc_damage", |_part, victim| {
        let sc = victim.parent().expect("victim storage").join(".checksums");
        let mut b = std::fs::read(&sc).expect("read sidecar");
        // Flip one hex digit of the first entry's CRC (same length),
        // mirroring the reviewer matrix plant.
        let first_sp = b.iter().position(|&c| c == b' ').expect("sidecar space 1");
        let second_sp = b[first_sp + 1..]
            .iter()
            .position(|&c| c == b' ')
            .map(|i| first_sp + 1 + i)
            .expect("sidecar space 2");
        b[second_sp + 2] ^= 1;
        std::fs::write(&sc, &b).expect("write damaged sidecar");
    });
    case("torn_short_aligned", |_part, victim| {
        let len = std::fs::metadata(victim).expect("victim metadata").len();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(victim)
            .expect("victim reopen");
        f.set_len(len - 8).expect("truncate victim");
    });
}

/// #495 round 4: the verify->stamp TOCTOU. An external writer flips a
/// certified byte *while* `verify_partition_prefixes` is reading the
/// partition at boot seeding. Round 3 captured stamps after the
/// verify pass, so a flip landing between the CRC read and
/// `stamp_partition_files` was stamped as "unchanged since
/// certification" and the first checkpoint advanced `synced_seq`
/// over corrupted bytes (reviewer's inotify race probe, k=6/k=9).
/// Round 4 captures each partition's stamps BEFORE verifying and
/// stores those, so any flip in the window either fails the CRC
/// (partition left unseeded) or mismatches the stored stamp at the
/// first checkpoint (dirty -> Strict certify refuses).
///
/// The flipper is an inotify thread in this test (no server hook):
/// it counts `IN_OPEN`s of the victim column and flips byte 0 on
/// the `FLIP_AT`th open — the open issued by boot seeding's
/// recorded-prefix verify (calibrated against the recovery opens
/// that precede it; see the probe print). The victim `tag` column
/// is made large so the verify pass lasts long enough for the
/// flip to land inside it deterministically.
#[cfg(unix)]
#[test]
fn restart_seeded_verify_stamp_race_refused_495() {
    let _serial = crate::lock(&CHECKPOINT_TEST_SERIAL);
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc as StdArc;

    // The victim-column open (1-based, counted from just before the
    // reopening `Engine::open`) at which the flipper strikes: the
    // boot-seeding verify open, after the recovery opens.
    const FLIP_AT: usize = 6; // calibrated: 5 recovery opens, then seeding verify

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let tier = dir.path().join("tier-cold");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&tier).expect("tier");
    let (engine, state) = boot495_open(&root, &tier);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, tag TEXT)")
        .expect("create trades");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, px DOUBLE)")
        .expect("create quotes");
    // Large cold `tag` column so the recorded-prefix CRC pass over
    // it takes milliseconds: one row whose tag is 8M high-entropy
    // hex chars (xorshift64), plus ordinary rows. Repeated-char
    // padding would lz4-collapse and defeat the purpose.
    let mut values = String::with_capacity(16 * 1024 * 1024);
    for i in 0..3_000 {
        values.push_str(&format!(
            "('2026-12-11T10:00:{:02}','S{}',{i}.5,'{i:06}{}'),",
            i % 60,
            i % 1000,
            "x".repeat(50)
        ));
    }
    let mut rng_state = 0x1234_5678_9abc_def0u64;
    let mut big_tag = String::with_capacity(8 * 1024 * 1024);
    while big_tag.len() < 8 * 1024 * 1024 {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        big_tag.push_str(&format!("{rng_state:016x}"));
    }
    values.push_str(&format!(
        "('2026-12-11T10:01:00','BIG',9.9,'{big_tag}')"
    ));
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert large cold trades");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-11T10:00:00',10.5), ('2026-12-11T10:01:00',11.5)")
        .expect("insert quotes cold-to-be");
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER cold")
        .expect("move 2026-12-11 to cold tier");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:00:00','DDD',4.5,'a')")
        .expect("insert trades hot");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12T10:00:00',12.5)")
        .expect("insert quotes hot");
    engine.checkpoint_applied().expect("certifying checkpoint");
    boot495_drain(&state);
    let synced0 = state.persisted_synced_seq();
    drop(engine);
    drop(state);

    let part = tier.join("2026.12.11/trades");
    // Victim = the largest column file in the partition (the
    // 8M-char tag lives in the `tag~var` overflow segment, not the
    // small `tag` dictionary file).
    fn find_largest_col(dir: &std::path::Path) -> std::path::PathBuf {
        let mut best = std::path::PathBuf::from("/nonexistent-495");
        let mut best_len = 0u64;
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for entry in std::fs::read_dir(&d).expect("read_dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if let Ok(m) = std::fs::metadata(&path) {
                    if m.len() > best_len {
                        best_len = m.len();
                        best = path;
                    }
                }
            }
        }
        best
    }
    let victim = find_largest_col(&part);
    assert!(victim.exists(), "victim column must exist: {victim:?}");
    let victim_len = std::fs::metadata(&victim).expect("victim metadata").len();
    eprintln!("boot495r4: victim tag len={victim_len}");

    // Flipper thread: inotify on the victim's storage dir, flip
    // byte 0 (pwrite + fsync, like an external writer) on the
    // FLIP_AT-th IN_OPEN of the victim file.
    let stop = StdArc::new(AtomicBool::new(false));
    let flipped = StdArc::new(AtomicBool::new(false));
    let stop_t = StdArc::clone(&stop);
    let flipped_t = StdArc::clone(&flipped);
    let victim_t = victim.clone();
    let flipper = std::thread::spawn(move || {
        let mut opens: Vec<(usize, u128)> = Vec::new();
        unsafe {
            let fd = libc::inotify_init1(libc::IN_CLOEXEC);
            assert!(fd >= 0, "inotify_init1 failed");
            let store = victim_t.parent().expect("victim storage");
            let cpath = std::ffi::CString::new(store.as_os_str().as_encoded_bytes())
                .expect("storage cstring");
            let wd = libc::inotify_add_watch(fd, cpath.as_ptr(), libc::IN_OPEN);
            assert!(wd >= 0, "inotify_add_watch failed");
            let mut buf = vec![0u8; 8192];
            let victim_name = victim_t
                .file_name()
                .expect("victim name")
                .to_string_lossy()
                .into_owned();
            'outer: while !stop_t.load(Ordering::SeqCst) {
                // Blocking poll (20 ms timeout only to notice the
                // stop flag): wake the instant an event lands.
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let pr = libc::poll(&mut pfd, 1, 20);
                if pr <= 0 {
                    continue;
                }
                let n = libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len());
                if n <= 0 {
                    continue;
                }
                let buf = &buf[..n as usize];
                let mut off = 0;
                while off + 16 <= buf.len() {
                    let mask = u32::from_ne_bytes(buf[off + 4..off + 8].try_into().unwrap());
                    let len = u32::from_ne_bytes(buf[off + 12..off + 16].try_into().unwrap())
                        as usize;
                    let name = buf[off + 16..off + 16 + len]
                        .split(|&b| b == 0)
                        .next()
                        .unwrap_or_default();
                    off += 16 + len;
                    if mask & libc::IN_OPEN == 0 {
                        continue;
                    }
                    if name != victim_name.as_bytes() {
                        continue;
                    }
                    let abs_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis())
                        .unwrap_or(0);
                    opens.push((opens.len() + 1, abs_ms));
                    if opens.len() >= FLIP_AT {
                        let mut f = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&victim_t)
                            .expect("flipper opens victim");
                        use std::io::{Read, Seek, SeekFrom, Write};
                        let mut b = [0u8; 1];
                        f.read_exact(&mut b).expect("flipper reads victim");
                        f.seek(SeekFrom::Start(0)).expect("flipper seeks");
                        f.write_all(&[b[0] ^ 0xFF]).expect("flipper flips victim");
                        f.sync_all().expect("flipper syncs victim");
                        flipped_t.store(true, Ordering::SeqCst);
                        break 'outer;
                    }
                }
            }
            libc::close(fd);
        }
        opens
    });

    let (engine, state) = boot495_open(&root, &tier);
    stop.store(true, Ordering::SeqCst);
    let opens = flipper.join().expect("flipper thread");
    eprintln!("boot495r4: victim opens during reopen: {opens:?}");

    assert!(
        flipped.load(Ordering::SeqCst),
        "flipper must have fired during reopen (opens: {opens:?})"
    );
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12T10:02:00','GGG',8.8,'wwww')")
        .expect("hot tail insert");
    let cp = engine.checkpoint_applied();
    assert!(
        cp.is_err(),
        "flip during seed verify must refuse at first checkpoint: {cp:?}"
    );
    assert_eq!(
        state.persisted_synced_seq(),
        synced0,
        "refused checkpoint must not advance synced_seq"
    );
    eprintln!("boot495r4: verify-stamp race refused, synced unchanged");
}

/// #509: replay of a DeleteCommit whose pointer survived but whose
/// bitmap payload rename was lost (power loss in the publish→flip
/// window; replicated staging name likewise gone) must NOT take the
/// duplicate-skip path — it must re-publish, rebuilding the bitmap
/// from the record bytes. Pre-fix, the duplicate check matched on
/// pointer txid+layout alone and skipped, leaving a dangling live
/// pointer (campaign seed 12001 cut@4434: `deleted bitmap: tx …
/// bitmap file .del-….bm missing for live pointer`).
#[test]
fn delete_commit_replay_rebuilds_missing_bitmap_509() {
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "delete-replay-missing-bitmap-509".to_string(),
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

    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join("2026.12.11").join("t");
    let handle = engine.lookup_table("t").expect("handle");
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("live layout");
    let txid = 509_001u64;
    // Row 1 (BBB) deleted: LSB-first bit 1 of byte 0.
    let bitmap = vec![0b0000_0010u8];
    let record = crate::repl::RecordKind::DeleteCommit {
        txid,
        table: "t".to_string(),
        schema_version: handle.schema_version(),
        now_ns: 0,
        partitions: vec![crate::repl::DeletePartitionCommit {
            date,
            layout,
            snapshot_end: 3,
            deleted_count: 1,
            bitmap: bitmap.clone(),
        }],
    };
    let apply = |engine: &Engine| {
        let _lock = engine.repl_write_lock().lock();
        engine.log_and_apply_locked(record.clone())
    };
    apply(&engine).expect("first DeleteCommit apply");

    let bm_name = format!(".del-{txid}.bm");
    let bm_path = part_root.join(&bm_name);
    assert!(bm_path.is_file(), "bitmap published by first apply");
    let syms = |engine: &Engine| -> Vec<String> {
        match engine.execute("SELECT sym FROM t ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    };
    assert_eq!(syms(&engine), ["AAA", "CCC"], "BBB deleted by first apply");

    // Simulate the #509 power-loss reconstruction: pointer rename
    // kept, payload rename (and staging name) lost.
    std::fs::remove_file(&bm_path).expect("drop payload");
    assert!(
        part_root.join(".deleted").is_file(),
        "pointer survives the loss"
    );

    // Replay of the same record must rebuild the payload from the
    // record bytes instead of duplicate-skipping.
    apply(&engine).expect("replay DeleteCommit apply");
    assert_eq!(
        std::fs::read(&bm_path).expect("bitmap rebuilt by replay"),
        bitmap,
        "replay must rebuild the missing bitmap payload from the record"
    );
    assert_eq!(syms(&engine), ["AAA", "CCC"], "delete still in effect");
}

/// #509 B-shape: the applied watermark is persisted PAST a
/// DeleteCommit whose bitmap payload rename was lost (pointer kept,
/// staging gone). Program order should make this unreachable (every
/// persisted-applied advancement is preceded by a sync covering the
/// partition dir after the payload rename — the pointer flip's own
/// dir sync suffices — and snapshot install syncs the tree before
/// `set_applied_persisted`), but the state is constructible on disk
/// and boot must not strand it: recovery defers the pointer to WAL
/// replay, yet replay normally starts after the persisted applied
/// seq and would never re-apply the record. `load_replay_scope`
/// detects deferred missing payloads, finds the producing record in
/// its existing boot scan, and lowers the applied replay floor to
/// just below it so replay rebuilds the payload (seal-floor
/// precedent). Pre-fix this test fails: the payload stays missing
/// and SELECT fences with CorruptColumnFile.
#[test]
fn replay_rebuilds_payload_below_applied_floor_509() {
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let open = |root: &std::path::Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "bshape-509".to_string(),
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

    let txid = 509_002u64;
    let bitmap = vec![0b0000_0010u8];
    let bm_path = root.join("2026.12.11").join("t").join(format!(".del-{txid}.bm"));
    // Phase 1 (pre-crash process): create + seed + DeleteCommit,
    // then checkpoint so the persisted applied/synced watermarks
    // cover the DeleteCommit seq.
    {
        let (engine, _state) = open(&root);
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
        let date = Date::new(2026, 12, 11).expect("date");
        let handle = engine.lookup_table("t").expect("handle");
        let layout = handle
            .current_layout_desc_for_date(date)
            .expect("live layout");
        let record = crate::repl::RecordKind::DeleteCommit {
            txid,
            table: "t".to_string(),
            schema_version: handle.schema_version(),
            now_ns: 0,
            partitions: vec![crate::repl::DeletePartitionCommit {
                date,
                layout,
                snapshot_end: 3,
                deleted_count: 1,
                bitmap: bitmap.clone(),
            }],
        };
        {
            let _lock = engine.repl_write_lock().lock();
            engine.log_and_apply_locked(record).expect("apply delete");
        }
        assert!(bm_path.is_file(), "bitmap published in phase 1");
        engine
            .checkpoint_applied()
            .expect("checkpoint persists applied past the delete");
    }

    // The B-shape on disk: live pointer kept, payload rename lost,
    // persisted applied already past the producing record.
    std::fs::remove_file(&bm_path).expect("drop payload (lost rename)");

    // Phase 2 (reboot): recovery defers the pointer; replay must
    // rebuild the payload from the retained WAL record even though
    // its seq is at/below the persisted applied floor.
    let (engine, _state) = open(&root);
    assert_eq!(
        std::fs::read(&bm_path).expect("bitmap rebuilt at boot"),
        bitmap,
        "boot replay must rebuild a missing payload from its WAL record \
         even below the persisted applied floor (#509 B-shape)"
    );
    match engine.execute("SELECT sym FROM t ORDER BY ts").expect("select") {
        QueryResult::Rows(rs) => {
            let syms: Vec<String> = rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect();
            assert_eq!(syms, ["AAA", "CCC"], "delete still in effect");
        }
        other => panic!("select must return rows, got {other:?}"),
    }
}

/// #509 review (B-shape through the REAL replicated DELETE path):
/// every replicated DELETE emits DeleteBegin/DeleteChunk +
/// DeleteCommitMarker (never a synthetic DeleteCommit). Replay at
/// the marker persists applied_seq past the marker, so a lost
/// payload rename under the live pointer is the B-shape for the
/// marker kind: `load_replay_scope`'s repair floor must match
/// DeleteCommitMarker (and rebuild staging from WAL on replay).
/// Pre-fix this fails: the marker is never re-applied and the
/// pointer stays dangling (open/select fence).
#[test]
fn chunked_delete_rebuilds_payload_below_applied_floor_509() {
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let open = |root: &std::path::Path| -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "bshape-marker-509".to_string(),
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
    let part = root.join("2026.12.11").join("t");

    // Phase 1: seed + real SQL DELETE (chunked replicated path).
    let bitmap_bytes: Vec<u8>;
    {
        let (engine, state) = open(&root);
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
        engine
            .execute("DELETE FROM t WHERE sym = 'BBB'")
            .expect("chunked delete");
        // Prove the real path logged a DeleteCommitMarker (not a
        // synthetic DeleteCommit) and applied past it.
        let wal = state.wal().expect("wal");
        let marker_seq = state.applied_seq();
        let marker = wal.read_at(marker_seq).expect("read marker").expect("marker");
        assert!(
            matches!(marker.kind, crate::repl::RecordKind::DeleteCommitMarker { .. }),
            "delete must go through the chunked marker path, got {:?}",
            marker.kind
        );
        let payloads: Vec<_> = std::fs::read_dir(&part)
            .expect("part dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".del-") && n.ends_with(".bm"))
            .collect();
        assert_eq!(payloads.len(), 1, "one bitmap payload published: {payloads:?}");
        bitmap_bytes = std::fs::read(part.join(&payloads[0])).expect("bitmap bytes");
        engine
            .checkpoint_applied()
            .expect("checkpoint persists applied past the marker");
    }

    // B-shape on disk: live pointer kept, payload rename lost,
    // persisted applied already past the DeleteCommitMarker.
    for entry in std::fs::read_dir(&part).expect("part dir").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(".del-") && name.ends_with(".bm") {
            std::fs::remove_file(entry.path()).expect("drop payload (lost rename)");
        }
    }

    // Phase 2 (reboot): replay must rebuild the payload from the
    // retained chunk records via the marker, below the applied floor.
    let (engine, _state) = open(&root);
    let rebuilt: Vec<_> = std::fs::read_dir(&part)
        .expect("part dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            let n = p.file_name().unwrap().to_string_lossy();
            n.starts_with(".del-") && n.ends_with(".bm")
        })
        .collect();
    assert_eq!(rebuilt.len(), 1, "bitmap rebuilt at boot from the marker replay");
    assert_eq!(
        std::fs::read(&rebuilt[0]).expect("rebuilt bytes"),
        bitmap_bytes,
        "rebuilt bitmap must equal the pre-crash payload"
    );
    match engine.execute("SELECT sym FROM t ORDER BY ts").expect("select") {
        QueryResult::Rows(rs) => {
            let syms: Vec<String> = rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect();
            assert_eq!(syms, ["AAA", "CCC"], "delete still in effect");
        }
        other => panic!("select must return rows, got {other:?}"),
    }
}

/// #613: persisted `applied_seq` ahead of persisted `synced_seq`
/// with the excess records' column writes NOT durable (the
/// power-loss reconstruction shape: WAL fsynced under
/// `--wal-sync always`, column appends lost, lazy `.repl_state`
/// persist kept applied ahead of the synced data floor). Boot
/// replay must re-land the appends in `(synced, applied]` from
/// the WAL instead of starting the loop at persisted applied
/// and silently losing acknowledged rows. The non-torn twin
/// (kill-9 shape: columns already hold the rows) must replay
/// the same window without duplicating. Pre-fix the torn case
/// fails: only the checkpointed batch survives.
#[test]
fn boot_replays_appends_between_synced_and_applied_613() {
    use crate::QueryResult;

    fn open613(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "powerloss-613".to_string(),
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
    }
    fn rids613(engine: &Engine) -> Vec<i64> {
        match engine.execute("SELECT rid FROM t ORDER BY rid").expect("select") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| {
                    r[0].as_deref()
                        .expect("rid present")
                        .parse::<i64>()
                        .expect("rid text")
                })
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    }

    let mut cases = 0u32;
    for (torn, tx_copy) in [(true, false), (false, false), (true, true), (false, true)] {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let part = root.join("2026.12.11").join("t");
        let mut batch1_lens: Vec<(std::path::PathBuf, u64)> = Vec::new();
        // Phase 1: batch 1 checkpointed (synced == applied ==
        // manifest lsn); batch 2 applied + persisted applied
        // ahead of synced by a lazy persist with no column sync.
        {
            let (engine, state) = open613(&root);
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE, rid LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO t VALUES \
                     ('2026-12-11 10:00:00', 1.0, 1), \
                     ('2026-12-11 10:00:01', 2.0, 2), \
                     ('2026-12-11 10:00:02', 3.0, 3)",
                )
                .expect("batch 1");
            engine.checkpoint_applied().expect("checkpoint batch 1");
            let synced1 = state.persisted_synced_seq();
            assert_eq!(state.persisted_applied_seq(), synced1, "checkpoint pair");
            let storage = crate::partition::resolve_storage_dir(&part);
            for col in ["ts", "px", "rid"] {
                let p = storage.join(col);
                batch1_lens.push((p.clone(), std::fs::metadata(&p).expect("col meta").len()));
            }
            if tx_copy {
                // COPY-shaped batch 2: TxBegin/TxChunk/TxCommit
                // logged + applied through the WAL (the seed-4001
                // mechanism: the commit sits in (synced, applied]).
                use crate::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
                let wal = state.wal().expect("wal");
                let date = Date::new(2026, 12, 11).expect("date");
                let txid = 613_001u64;
                let recs = vec![
                    RecordKind::TxBegin {
                        txid,
                        table: "t".to_string(),
                        schema_version: 1,
                        purpose: TxPurpose::Copy,
                    },
                    RecordKind::TxChunk {
                        txid,
                        chunk_seq: 0,
                        partitions: vec![TxPartitionChunk {
                            date,
                            placement: TxPlacement::Segment,
                            start_row: 3,
                            columns: vec![
                                ColumnData::Timestamp(vec![
                                    1_700_000_003_000_000,
                                    1_700_000_004_000_000,
                                    1_700_000_005_000_000,
                                ]),
                                ColumnData::Float(vec![4.0, 5.0, 6.0]),
                                ColumnData::Long(vec![4, 5, 6]),
                            ],
                        }],
                    },
                    RecordKind::TxCommit {
                        txid,
                        table: "t".to_string(),
                        schema_version: 1,
                        partitions: vec![TxPartitionCommit {
                            date,
                            placement: TxPlacement::Segment,
                            start_row: 3,
                            row_count: 3,
                        }],
                    },
                ];
                for kind in recs {
                    let rec = wal.append_no_wait(kind, 1).expect("append tx rec");
                    engine.apply_log_record(&rec).expect("apply tx rec");
                }
                drop(wal);
            } else {
                engine
                    .execute(
                        "INSERT INTO t VALUES \
                         ('2026-12-11 10:00:03', 4.0, 4), \
                         ('2026-12-11 10:00:04', 5.0, 5), \
                         ('2026-12-11 10:00:05', 6.0, 6)",
                    )
                    .expect("batch 2");
            }
            state.persist_state().expect("lazy persist");
            assert_eq!(
                state.persisted_synced_seq(),
                synced1,
                "lazy persist must not advance synced"
            );
            assert!(
                state.persisted_applied_seq() > synced1,
                "applied {} must be ahead of synced {} after batch 2",
                state.persisted_applied_seq(),
                synced1
            );
        }
        // Power loss on the torn twin: unsynced batch-2 column
        // appends are gone; WAL and .repl_state (both fsynced)
        // survive exactly as persisted above.
        if torn {
            for (p, len) in &batch1_lens {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(p)
                    .expect("open col for truncate")
                    .set_len(*len)
                    .expect("truncate col to batch-1 length");
            }
        }
        // Phase 2 (reboot): replay must land batch 2 exactly
        // once in both shapes.
        let (engine, _state) = open613(&root);
        assert_eq!(
            rids613(&engine),
            vec![1, 2, 3, 4, 5, 6],
            "boot must replay appends in (synced, applied] exactly once (torn={torn}, tx_copy={tx_copy})"
        );
        drop(engine);
        drop(_state);
    }
    eprintln!("boot_replays_appends_between_synced_and_applied_613 cases examined: N={cases}");
}

/// #613 follow-up (mg103 merge check): boot replay of the
/// `(synced, applied]` window must not resurrect rows deleted by a
/// NEWER tombstone pointer already on disk. Re-applying the older
/// `DeleteCommit` in the window flips `.deleted` back to its own
/// bitmap, un-deleting the intervening rows (`px=10 resurrected`
/// in `review_delete_manual`). A superseded delete commit whose
/// on-disk pointer was written by a later log record must land as
/// a no-op (#676: ordering by the pointer's `seq=` log position,
/// not by txid).
#[test]
fn boot_replay_window_delete_does_not_resurrect_intervening_tombstone_613() {
    use crate::QueryResult;

    fn open613d(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "powerloss-613d".to_string(),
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
    }
    fn px613d(engine: &Engine) -> Vec<f64> {
        match engine.execute("SELECT px FROM t ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .iter()
                .map(|r| r[0].as_deref().expect("px present").parse::<f64>().expect("px text"))
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let part = root.join("2026.12.11").join("t");
    {
        let (engine, state) = open613d(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 10.0), \
                 ('2026-12-11 10:00:01', 20.0), \
                 ('2026-12-11 10:00:02', 30.0), \
                 ('2026-12-11 10:00:03', 40.0)",
            )
            .expect("insert");
        engine.checkpoint_applied().expect("checkpoint inserts");
        let synced1 = state.persisted_synced_seq();
        // Baseline tombstone (row 2) inside the (synced, applied]
        // window after the lazy persist below.
        engine
            .execute("DELETE FROM t WHERE px = 30.0")
            .expect("baseline delete");
        state.persist_state().expect("lazy persist");
        assert!(
            state.persisted_applied_seq() > synced1 && state.persisted_synced_seq() == synced1,
            "delete record must sit in (synced, applied]: applied {} synced {}",
            state.persisted_applied_seq(),
            state.persisted_synced_seq()
        );
        assert_eq!(px613d(&engine), vec![10.0, 20.0, 40.0], "baseline delete live");
        // Intervening tombstone lands on disk only (rows 0 and 2),
        // preserving every other pointer field — the shape the
        // manual-DELETE review test builds. #676: the intervening
        // pointer is newer by LOG POSITION (its `seq=` stamp is
        // past the baseline record's seq), which is the ordering
        // the replay guard now uses; its txid being larger is
        // incidental and no longer load-bearing.
        let baseline_seq = state.persisted_applied_seq();
        let pointer_path = part.join(".deleted");
        let text = std::fs::read_to_string(&pointer_path).expect("read .deleted");
        let f: Vec<&str> = text.split_whitespace().collect();
        assert_eq!(f.len(), 12, "pointer line fields: {text:?}");
        let old_txid: u64 = f[1].parse().expect("txid");
        let new_txid = old_txid + 777_000;
        let bitmap = [0b0000_0101u8];
        assert_eq!(
            f[9].parse::<u64>().expect("bitmap_len"),
            bitmap.len() as u64,
            "test bitmap length must match the live pointer's"
        );
        std::fs::write(part.join(format!(".del-{new_txid}.bm")), bitmap)
            .expect("write intervening bitmap");
        let line = format!(
            "v1 {} {} {} {} {} {} {} {} {} {:08x} seq={}\n",
            new_txid,
            f[2],
            f[3],
            f[4],
            f[5],
            f[6],
            f[7],
            2,
            bitmap.len(),
            crate::ops::crc32c(&bitmap),
            baseline_seq + 777_000
        );
        let tmp = part.join(".deleted.tmp");
        std::fs::write(&tmp, line).expect("write .deleted.tmp");
        std::fs::rename(&tmp, &pointer_path).expect("flip .deleted");
    }
    // Reboot: the window replay re-applies the baseline delete;
    // it must not flip the pointer back over the intervening
    // tombstone.
    let (engine, _state) = open613d(&root);
    assert_eq!(
        px613d(&engine),
        vec![20.0, 40.0],
        "px=10 resurrected by window delete re-apply"
    );
    eprintln!("boot_replay_window_delete_does_not_resurrect_intervening_tombstone_613: N=1");
}

/// #676: txids are NOT ordered by log position (`new_tx_id` is seeded
/// from time+pid per process, so after a restart or a leader change a
/// later DELETE can draw a much smaller txid than an earlier one).
/// Applying txid 200 and then, at a later log position, txid 100 with
/// a cumulative superset bitmap must publish the txid-100 pointer.
/// Pre-fix (#613's txid comparison) the second commit lands as a
/// no-op: the pointer stays at 200 and its rows stay deleted while
/// the acked second delete is silently lost (and the leader's
/// superseded-GC then unlinks the payload the pointer still names).
#[test]
fn delete_apply_smaller_txid_later_seq_676() {
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "delete-txid-order-676".to_string(),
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

    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join("2026.12.11").join("t");
    let handle = engine.lookup_table("t").expect("handle");
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("live layout");
    let apply_delete = |engine: &Engine, txid: u64, bitmap: Vec<u8>, deleted_count: u64| {
        let record = crate::repl::RecordKind::DeleteCommit {
            txid,
            table: "t".to_string(),
            schema_version: handle.schema_version(),
            now_ns: 0,
            partitions: vec![crate::repl::DeletePartitionCommit {
                date,
                layout,
                snapshot_end: 3,
                deleted_count,
                bitmap,
            }],
        };
        let _lock = engine.repl_write_lock().lock();
        engine.log_and_apply_locked(record)
    };
    let syms = |engine: &Engine| -> Vec<String> {
        match engine.execute("SELECT sym FROM t ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    };

    // First delete (row 1) under the larger txid.
    apply_delete(&engine, 200, vec![0b0000_0010], 1).expect("apply txid 200");
    assert_eq!(syms(&engine), ["AAA", "CCC"], "BBB deleted by txid 200");

    // Second delete (rows 1+2, cumulative) under a smaller txid at a
    // later log position: log order, not txid order, must win.
    apply_delete(&engine, 100, vec![0b0000_0110], 2).expect("apply txid 100");
    assert_eq!(
        syms(&engine),
        ["AAA"],
        "CCC must be deleted by the later-seq txid-100 commit"
    );
    let pointer = crate::partition::DeletedPointer::read_from(&part_root)
        .expect("read pointer")
        .expect("pointer present");
    assert_eq!(
        pointer.txid, 100,
        "live pointer must name the later-seq commit"
    );
    assert!(
        part_root.join(".del-100.bm").is_file(),
        "payload for the live pointer must exist"
    );
    eprintln!("delete_apply_smaller_txid_later_seq_676 cases examined: N=1");
}

/// #676 UPDATE twin of
/// [`delete_apply_smaller_txid_later_seq_676`]: a smaller txid at a
/// later log position must publish its patch pointer, not be skipped
/// as "superseded" by txid comparison.
#[test]
fn update_apply_smaller_txid_later_seq_676() {
    use crate::QueryResult;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            mode: ReplMode::Manual,
            node_id: "update-txid-order-676".to_string(),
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

    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join("2026.12.11").join("t");
    let handle = engine.lookup_table("t").expect("handle");
    let layout = handle
        .current_layout_desc_for_date(date)
        .expect("live layout");
    let apply_update = |engine: &Engine, txid: u64, value: f64| {
        let record = crate::repl::RecordKind::UpdateCommit {
            txid,
            table: "t".to_string(),
            schema_version: handle.schema_version(),
            now_ns: 0,
            partitions: vec![crate::repl::UpdatePartitionCommit {
                date,
                layout,
                snapshot_end: 3,
                patches: vec![crate::repl::UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![0],
                    values: crate::types::ColumnData::Float(vec![value]),
                }],
            }],
        };
        let _lock = engine.repl_write_lock().lock();
        engine.log_and_apply_locked(record)
    };
    let px0 = |engine: &Engine| -> f64 {
        match engine.execute("SELECT px FROM t ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
                .as_deref()
                .expect("px present")
                .parse::<f64>()
                .expect("px text"),
            other => panic!("select must return rows, got {other:?}"),
        }
    };

    apply_update(&engine, 200, 9.5).expect("apply txid 200");
    assert_eq!(px0(&engine), 9.5, "txid 200 patch live");
    apply_update(&engine, 100, 8.5).expect("apply txid 100");
    assert_eq!(
        px0(&engine),
        8.5,
        "later-seq txid-100 patch must win over txid 200"
    );
    let pointer = crate::partition::UpdatedPointer::read_from(&part_root)
        .expect("read pointer")
        .expect("pointer present");
    assert_eq!(
        pointer.txid, 100,
        "live .updated pointer must name the later-seq commit"
    );
    assert!(
        part_root.join(".upd-100.bin").is_file(),
        "patch file for the live pointer must exist"
    );
    eprintln!("update_apply_smaller_txid_later_seq_676 cases examined: N=1");
}

/// #676 end-to-end (the soak shape): on a manual-WAL leader, rewrite
/// the live `.deleted` pointer to the largest possible txid (and
/// rename its bitmap to match — the pointer CRC covers only the
/// bitmap bytes), modelling a predecessor delete issued by a process
/// whose time/pid seed drew a bigger id. The next leader DELETE
/// draws a smaller txid. Pre-fix the apply skips the new commit by
/// txid comparison and the leader's superseded-GC unlinks the bitmap
/// the unchanged pointer still names: after a reopen the partition
/// refuses reads with "bitmap file .del-<id>.bm missing for live
/// pointer". Post-fix the later log position wins and the reopened
/// node reads only the surviving row.
#[test]
fn manual_leader_delete_after_huge_txid_pointer_676() {
    use crate::QueryResult;

    fn open676(root: &std::path::Path) -> Arc<Engine> {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                mode: ReplMode::Manual,
                node_id: "manual-leader-txid-676".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        )
    }
    fn syms676(engine: &Engine) -> Vec<String> {
        match engine.execute("SELECT sym FROM t ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| r[0].clone().expect("sym"))
                .collect(),
            other => panic!("select must return rows, got {other:?}"),
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let part = root.join("2026.12.11").join("t");
    {
        let engine = open676(&root);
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
        engine
            .execute("DELETE FROM t WHERE sym = 'BBB'")
            .expect("baseline delete");
        assert_eq!(syms676(&engine), ["AAA", "CCC"], "baseline delete live");
    }
    // Rewrite the live pointer's txid to u64::MAX and rename the
    // bitmap to match (CRC covers bitmap bytes only).
    let pointer_path = part.join(".deleted");
    let text = std::fs::read_to_string(&pointer_path).expect("read .deleted");
    let f: Vec<&str> = text.split_whitespace().collect();
    let old_txid: u64 = f[1].parse().expect("txid");
    let line = text.replacen(&format!(" {old_txid} "), " 18446744073709551615 ", 1);
    let huge_tmp = part.join(".del-18446744073709551615.bm");
    std::fs::rename(
        part.join(format!(".del-{old_txid}.bm")),
        &huge_tmp,
    )
    .expect("rename bitmap to huge txid");
    let tmp = part.join(".deleted.tmp");
    std::fs::write(&tmp, line).expect("write .deleted.tmp");
    std::fs::rename(&tmp, &pointer_path).expect("flip .deleted");

    // Reopen (fresh pointer load) and delete the remaining row via
    // the manual-WAL leader path (apply + leader superseded-GC).
    {
        let engine = open676(&root);
        assert_eq!(
            syms676(&engine),
            ["AAA", "CCC"],
            "huge-txid predecessor delete live after reopen"
        );
        engine
            .execute("DELETE FROM t WHERE sym = 'CCC'")
            .expect("second delete");
        assert_eq!(syms676(&engine), ["AAA"], "second delete live");
    }
    // Reopen again: a fresh load must not fence on a dangling pointer.
    let engine = open676(&root);
    assert_eq!(
        syms676(&engine),
        ["AAA"],
        "both deletes must survive a fresh load (no dangling live pointer)"
    );
    eprintln!("manual_leader_delete_after_huge_txid_pointer_676 cases examined: N=1");
}
