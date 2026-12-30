//! Phase 5a WAL tests: framing, rotation, torn-tail/sealed corruption,
//! positional append_at, truncation/compaction/reset.

use esuyo_tsdb::repl::log::{crc32c, Wal, WalConfig, WalSync};
use esuyo_tsdb::repl::record::RecordKind;
use esuyo_tsdb::{
    ColumnData, ColumnDef, ColumnType, Date, Engine, EngineOptions, Error, ReplConfig, ReplState,
    Role,
};
use std::sync::Arc;

fn cfg(segment_bytes: u64, sync: WalSync) -> WalConfig {
    WalConfig {
        segment_bytes,
        sync,
    }
}

fn append_kind(i: u64) -> RecordKind {
    RecordKind::Append {
        table: "trades".to_string(),
        date: Date::new(2026, 12, 11).expect("date"),
        start_row: i * 2,
        columns: vec![
            ColumnData::Timestamp(vec![100 + i as i64, 200 + i as i64]),
            ColumnData::SymbolStr(vec![Some("AAPL".to_string()), None]),
            ColumnData::Float(vec![1.5, f64::NAN]),
        ],
    }
}

#[test]
fn crc32c_known_vector() {
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(crc32c(b""), 0);
}

#[test]
fn wal_append_read_roundtrip_all_kinds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let wal = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("open wal");
    let r1 = wal.append(RecordKind::Noop, 1).expect("noop");
    let r2 = wal
        .append(
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
                    ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
                    ColumnDef::new("px", ColumnType::Float).expect("col"),
                ],
                cluster_by: None,
                primary_key: Vec::new(),
            },
            1,
        )
        .expect("create");
    let r3 = wal.append(append_kind(0), 1).expect("append");
    assert_eq!((r1.seq, r2.seq, r3.seq), (1, 2, 3));
    assert_eq!(wal.last_seq(), 3);
    assert_eq!(wal.first_seq(), 1);
    assert_eq!(wal.term_at(2), Some(1));
    let got = wal.read_at(3).expect("read").expect("record");
    match &got.kind {
        RecordKind::Append {
            columns, start_row, ..
        } => {
            assert_eq!(*start_row, 0);
            assert_eq!(columns.len(), 3);
            match &columns[1] {
                ColumnData::SymbolStr(v) => assert_eq!(v, &vec![Some("AAPL".to_string()), None]),
                other => panic!("expected SymbolStr, got {other:?}"),
            }
        }
        other => panic!("expected Append, got {other:?}"),
    }
    let all = wal.read_from(0, 10).expect("range");
    assert_eq!(all.len(), 3);
    wal.close().expect("close");

    let wal2 = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("reopen");
    assert_eq!(wal2.last_seq(), 3);
    assert!(wal2.read_at(3).expect("read").is_some());
    wal2.close().expect("close2");
}

#[test]
fn wal_segment_rotation_and_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let wal = Wal::open(&wal_dir, cfg(180, WalSync::None)).expect("open");
    for i in 0..30u64 {
        wal.append(append_kind(i), 1).expect("append");
    }
    let infos = wal.segment_infos();
    assert!(infos.len() > 3, "expected rotation, got {infos:?}");
    for (first, _, _) in &infos {
        let name = format!("{first:020}.seg");
        assert!(wal_dir.join(&name).exists(), "missing segment {name}");
    }
    assert_eq!(wal.last_seq(), 30);
    wal.close().expect("close");
}

#[test]
fn wal_torn_tail_truncated_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    {
        let wal = Wal::open(&wal_dir, cfg(1 << 20, WalSync::Always)).expect("open");
        for i in 0..3u64 {
            wal.append(append_kind(i), 1).expect("append");
        }
        wal.close().expect("close");
    }
    // Append a torn partial frame to the (only/last) segment.
    let seg = wal_dir.join(format!("{:020}.seg", 1));
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&seg)
            .expect("seg");
        f.write_all(&[0xFF, 0x00, 0x10]).expect("garbage");
        f.write_all(&[1, 2, 3, 4, 5]).expect("garbage2");
    }
    let wal =
        Wal::open(&wal_dir, cfg(1 << 20, WalSync::Always)).expect("reopen truncates torn tail");
    assert_eq!(wal.last_seq(), 3);
    let r = wal
        .append(append_kind(3), 1)
        .expect("append after recovery");
    assert_eq!(r.seq, 4);
    wal.close().expect("close");
}

#[test]
fn wal_sealed_segment_corruption_is_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    {
        let wal = Wal::open(&wal_dir, cfg(200, WalSync::Always)).expect("open");
        for i in 0..12u64 {
            wal.append(append_kind(i), 1).expect("append");
        }
        wal.close().expect("close");
    }
    // Corrupt a byte inside the first (sealed) segment's payload region.
    let seg = wal_dir.join(format!("{:020}.seg", 1));
    let mut bytes = std::fs::read(&seg).expect("read seg");
    assert!(bytes.len() > 30);
    bytes[20] ^= 0xFF;
    std::fs::write(&seg, &bytes).expect("corrupt seg");
    let res = Wal::open(&wal_dir, cfg(200, WalSync::Always));
    match res {
        Err(Error::CorruptLog(_)) => {}
        Err(e) => panic!("sealed corruption must be CorruptLog, got {e:?}"),
        Ok(wal) => {
            let last = wal.last_seq();
            panic!("sealed corruption must fail open (last_seq={last})");
        }
    }
}

#[test]
fn wal_append_at_gap_and_duplicate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(dir.path().join("wal"), cfg(4096, WalSync::Always)).expect("open");
    let rec1 = esuyo_tsdb::LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec1).expect("append_at 1"));
    // Duplicate (same term) is idempotent Ok(false).
    assert!(!wal.append_at(&rec1).expect("duplicate"));
    // Gap: seq 5 when next is 2.
    let rec5 = esuyo_tsdb::LogRecord::new(5, 1, RecordKind::Noop);
    assert!(matches!(wal.append_at(&rec5), Err(Error::LogGap(_))));
    wal.close().expect("close");
}

#[test]
fn wal_truncate_compact_reset() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let wal = Wal::open(&wal_dir, cfg(200, WalSync::Always)).expect("open");
    for i in 0..12u64 {
        wal.append(append_kind(i), 1).expect("append");
    }
    wal.truncate_after(5).expect("truncate");
    assert_eq!(wal.last_seq(), 5);
    assert_eq!(wal.next_seq(), 6);
    let r = wal
        .append(append_kind(99), 2)
        .expect("append after truncate");
    assert_eq!(r.seq, 6);
    // compact_before removes sealed segments entirely below seq.
    for i in 0..10u64 {
        wal.append(append_kind(100 + i), 2).expect("append2");
    }
    wal.compact_before(8).expect("compact");
    assert!(wal.first_seq() >= 6, "first_seq={}", wal.first_seq());
    wal.reset_to(100, 3, 0).expect("reset");
    assert_eq!(wal.last_seq(), 100);
    assert_eq!(wal.first_seq(), 101);
    assert_eq!(
        wal.wal_base(),
        (100, 3, 0),
        "durable base exact after reset"
    );
    let r = wal.append(RecordKind::Noop, 3).expect("append after reset");
    assert_eq!(r.seq, 101);
    wal.close().expect("close");
    // Reopen survives reset base.
    let wal2 = Wal::open(&wal_dir, cfg(200, WalSync::Always)).expect("reopen");
    assert_eq!(wal2.last_seq(), 101);
    assert_eq!(wal2.first_seq(), 101);
    assert_eq!(wal2.wal_base(), (100, 3, 0), "base exact after reopen");
    wal2.close().expect("close2");
}

#[test]
fn wal_batch_record_roundtrip_and_torn_batch_is_atomic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let batch = RecordKind::Batch {
        entries: vec![append_kind(0), append_kind(1)],
    };
    let logical_len;
    {
        let wal = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("open");
        wal.append(RecordKind::Noop, 1).expect("noop");
        let rec = wal.append(batch.clone(), 1).expect("batch");
        assert_eq!(rec.seq, 2);
        let got = wal.read_at(2).expect("read").expect("record");
        match &got.kind {
            RecordKind::Batch { entries } => assert_eq!(entries.len(), 2),
            other => panic!("expected Batch, got {other:?}"),
        }
        // Segments are pre-sized; tear at the logical record end, not
        // the physical file length (which is the full segment size).
        logical_len = wal
            .segment_infos()
            .into_iter()
            .map(|(_, _, len)| len)
            .max()
            .expect("segment info");
        wal.close().expect("close");
    }
    // Tear the batch frame in half: reopening must drop the WHOLE
    // batch (last_seq stays at the Noop), never half its entries.
    let seg = wal_dir.join(format!("{:020}.seg", 1));
    {
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&seg)
            .expect("seg");
        f.set_len(logical_len - 3).expect("tear");
    }
    let wal = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("reopen");
    assert_eq!(wal.last_seq(), 1, "torn Batch must vanish whole");
    assert!(wal.read_at(2).expect("read2").is_none());
    let rec = wal
        .append(append_kind(7), 1)
        .expect("append after torn batch");
    assert_eq!(rec.seq, 2, "seq reused after torn-tail truncation");
    wal.close().expect("close2");
}

#[test]
fn wal_v1_frames_are_refused_405() {
    // Issue #405: pre-v3 frames are refused loudly (no compatibility;
    // DISK_FORMAT_VERSION is now 11). This test used to require the
    // v1 frame to remain readable; the expectation changed with the
    // format bump — a CRC-valid v1 frame is a hard error at open and
    // the segment must be left byte-identical, never truncated.
    // Hand-build a version-1 frame (kind byte without any flag) the
    // way Phase 5a wrote it.
    use esuyo_tsdb::repl::record::encode_payload;
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    // #405 step 2 format: the dir carries its BASE header (created
    // by a first open-close), so the refusal below is the pre-v3
    // frame error, not the missing-header error.
    {
        let wal = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("seed open");
        wal.close().expect("seed close");
    }
    let payload = encode_payload(&RecordKind::Noop).expect("payload");
    let mut body = Vec::new();
    body.extend_from_slice(&1u64.to_le_bytes()); // term
    body.extend_from_slice(&1u64.to_le_bytes()); // seq
    body.push(1u8); // KIND_NOOP, v1 (no flag)
    body.extend_from_slice(&payload);
    let crc = crc32c(&body);
    let mut frame = Vec::new();
    frame.extend_from_slice(&((4 + body.len()) as u32).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    let seg = wal_dir.join(format!("{:020}.seg", 1));
    std::fs::write(&seg, &frame).expect("write seg");
    let err = match Wal::open(&wal_dir, cfg(4096, WalSync::Always)) {
        Ok(_) => panic!("v1 segment must be refused at open (#405)"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("pre-v3"),
        "expected pre-v3 refusal, got {err} (N=1 frame)"
    );
    assert_eq!(
        std::fs::read(&seg).expect("read seg after refusal"),
        frame,
        "segment must be left byte-identical (no torn-tail truncation)"
    );
    assert!(esuyo_tsdb::repl::log::scan_wal_dir_read_only(&wal_dir)
        .expect_err("read-only scan must refuse v1 frames")
        .to_string()
        .contains("pre-v3"));
}

#[test]
fn wal_batch_append_waits_for_group_commit_sync() {
    // Group commit contract: with WalSync::Batch, append() returns
    // only once the seq is fsynced (synced_seq reaches it). The old
    // implementation returned immediately and left sync to a 1 ms
    // coalescing timer holding the WAL lock during fsync.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(dir.path().join("wal"), cfg(4096, WalSync::Batch)).expect("open");
    for i in 0..10u64 {
        let rec = wal.append(append_kind(i), 1).expect("append");
        assert_eq!(
            wal.synced_seq(),
            rec.seq,
            "batch append {i} must be durable on return"
        );
    }
    wal.close().expect("close");
}

#[test]
fn wal_sync_policies_all_durable_across_reopen() {
    for sync in [WalSync::Always, WalSync::Batch, WalSync::None] {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_dir = dir.path().join("wal");
        {
            let wal = Wal::open(&wal_dir, cfg(4096, sync)).expect("open");
            wal.append(RecordKind::Noop, 1).expect("append");
            wal.append(append_kind(0), 1).expect("append2");
            wal.close().expect("close");
        }
        let wal = Wal::open(&wal_dir, cfg(4096, sync)).expect("reopen");
        assert_eq!(wal.last_seq(), 2, "sync={sync:?}");
        wal.close().expect("close");
    }
}

/// WAL codec round-trip for the numeric types (design §15 task N2
/// proving area "WAL replay"): schema-only records carry
/// Short/Int/Real column types, data records carry the narrow
/// payloads with in-band NULL sentinels, across reopen.
#[test]
fn wal_numeric_schema_and_data_roundtrip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("s", ColumnType::Short).expect("col"),
        ColumnDef::new("i", ColumnType::Int).expect("col"),
        ColumnDef::new("r", ColumnType::Real).expect("col"),
        ColumnDef::new("ln", ColumnType::Long).expect("col"),
        ColumnDef::new("f", ColumnType::Float).expect("col"),
    ];
    let wal = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("open wal");
    wal.append(
        RecordKind::CreateTable {
            name: "nums".to_string(),
            schema,
            cluster_by: None,
            primary_key: Vec::new(),
        },
        1,
    )
    .expect("create");
    wal.append(
        RecordKind::Append {
            table: "nums".to_string(),
            date: Date::new(2026, 12, 11).expect("date"),
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![100, 200]),
                ColumnData::Short(vec![7, i16::MIN]),
                ColumnData::Int(vec![42, i32::MIN]),
                ColumnData::Real(vec![1.5, f32::NAN]),
                ColumnData::Long(vec![-9, i64::MIN]),
                ColumnData::Float(vec![2.5, f64::NAN]),
            ],
        },
        1,
    )
    .expect("append");
    wal.close().expect("close");

    let wal2 = Wal::open(&wal_dir, cfg(4096, WalSync::Always)).expect("reopen wal");
    let all = wal2.read_from(0, 10).expect("range");
    assert_eq!(all.len(), 2);
    match &all[0].kind {
        RecordKind::CreateTable { schema: got, .. } => {
            let tys: Vec<ColumnType> = got.iter().map(|c| c.ty).collect();
            assert_eq!(
                tys,
                vec![
                    ColumnType::Timestamp,
                    ColumnType::Short,
                    ColumnType::Int,
                    ColumnType::Real,
                    ColumnType::Long,
                    ColumnType::Float,
                ]
            );
        }
        other => panic!("expected CreateTable, got {other:?}"),
    }
    match &all[1].kind {
        RecordKind::Append { columns, .. } => {
            match &columns[1] {
                ColumnData::Short(v) => assert_eq!(v, &vec![7, i16::MIN]),
                o => panic!("expected Short payload, got {o:?}"),
            }
            match &columns[2] {
                ColumnData::Int(v) => assert_eq!(v, &vec![42, i32::MIN]),
                o => panic!("expected Int payload, got {o:?}"),
            }
            match &columns[3] {
                ColumnData::Real(v) => {
                    assert_eq!(v[0].to_bits(), 1.5f32.to_bits());
                    assert!(v[1].is_nan(), "real NULL sentinel survives");
                }
                o => panic!("expected Real payload, got {o:?}"),
            }
            match &columns[4] {
                ColumnData::Long(v) => assert_eq!(v, &vec![-9, i64::MIN]),
                o => panic!("expected Long payload, got {o:?}"),
            }
        }
        other => panic!("expected Append, got {other:?}"),
    }
    wal2.close().expect("close2");
}

/// Soak regression: WAL retention must run during normal leader writes,
/// not just at startup. With a dead follower (no replica ever connects)
/// and a byte/segment budget, the WAL must stay bounded across a steady
/// stream of inserts. Before the write-path hook, retention ran only in
/// `replay_wal` at open and the WAL grew without limit.
#[test]
fn wal_retention_bounds_growth_with_dead_follower() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 2048,
        wal_retain_segments: 2,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..EngineOptions::default()
            },
        )
        .expect("open engine"),
    );
    engine
        .execute("CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    // No follower is ever started. Write ~30 KB across several batches,
    // pausing past the retention throttle so each batch sweeps once.
    for batch in 0..6 {
        let rows: Vec<String> = (0..60)
            .map(|j| {
                format!(
                    "('2026-12-{:02} {:02}:00:00','AAPL',1.5)",
                    1 + batch % 28,
                    j % 24
                )
            })
            .collect();
        engine
            .execute(&format!(
                "INSERT INTO w (ts,sym,px) VALUES {}",
                rows.join(",")
            ))
            .expect("insert batch");
        std::thread::sleep(std::time::Duration::from_millis(1100));
    }
    let wal_dir = root.join("wal");
    let bytes = esuyo_tsdb::ops::wal_bytes_in(&wal_dir);
    let segments = std::fs::read_dir(&wal_dir)
        .expect("read wal dir")
        .filter(|e| {
            e.as_ref()
                .map(|e| e.path().extension().is_some_and(|x| x == "seg"))
                .unwrap_or(false)
        })
        .count();
    assert!(
        bytes <= 8 * 1024,
        "WAL not bounded with dead follower: {bytes} bytes across {segments} segments"
    );
}

/// Issue #213 regression (retention clamp): with small segments and a
/// byte-retention cap, retention must never delete WAL at or above
/// *persisted* `applied_seq + 1` — the startup tx scan resumes there,
/// and the persisted value lags the in-memory applied seq by a whole
/// checkpoint window on a pure-insert workload. Deterministic form:
/// advance the in-memory applied seq without persisting, pin an open
/// transaction in the middle, sweep retention, then check that a
/// reopened state (persisted floor read back from `.repl_state`)
/// still finds the head of the retained WAL at or below its scan
/// start, that the blocked (open-tx begin) record survives, and that
/// retention still actually deleted old segments (bounded WAL).
#[test]
fn wal_retention_never_deletes_past_persisted_applied_213() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 2048,
        wal_retain_segments: 0,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg.clone()).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Arc::new(Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("wal"));
    state.attach_wal(Arc::clone(&wal));
    let mut last = 0u64;
    for i in 0..400u64 {
        last = wal.append(append_kind(i), 1).expect("append").seq;
    }
    // In-memory applied races ahead; persisted stays at the
    // set_role checkpoint (0) until retention refreshes it.
    state.set_applied(last).expect("set applied");
    assert_eq!(
        state.persisted_applied_seq(),
        0,
        "precondition: persisted applied must lag in-memory applied"
    );
    // An open transaction whose begin sits mid-log: its segment must
    // survive retention too (blocked-before clamp).
    let blocked = last / 2;
    state.set_blocked_before(blocked);
    let pre_bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    state.apply_retention().expect("retention");
    assert!(
        wal.read_at(blocked).expect("read blocked").is_some(),
        "open-tx begin record at seq {blocked} was compacted away"
    );
    let persisted = state.persisted_applied_seq();
    assert!(
        wal.first_seq() <= persisted + 1,
        "retention deleted past the persisted floor: first={} persisted={persisted}",
        wal.first_seq()
    );
    // Bounded: retention still deleted everything below the blocked
    // begin (roughly the older half of the log in this fixture).
    let bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    assert!(
        bytes * 5 <= pre_bytes * 3,
        "WAL not bounded after retention: {bytes} bytes of {pre_bytes} (first={})",
        wal.first_seq()
    );
    wal.close().expect("close wal");
    drop(state);
    // Restart view: the persisted floor on disk must still cover
    // the retained head (this is the exact reopen failure in #213).
    let reopened = ReplState::new(root.clone(), rcfg).expect("reopen state");
    let wal2 = Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("reopen wal");
    assert!(
        wal2.first_seq() <= reopened.applied_seq() + 1,
        "243: startup scan would miss seq {} (first={})",
        reopened.applied_seq() + 1,
        wal2.first_seq()
    );
    wal2.close().expect("close wal2");
}

/// Issue #234 regression (retention vs the data-synced watermark):
/// with small segments and a byte cap, retention must never delete
/// a WAL record past the persisted `synced_seq + 1` — `applied_seq`
/// being persisted proves nothing about the column files reaching
/// disk. Deterministic form: persist `applied_seq` at the log tail
/// with `synced_seq` still 0, sweep retention, and require (a) the
/// sweep synced the data tree first (persisted synced advanced to
/// the applied sample — the sync-before-delete half of the fix,
/// without which retention would freeze at seq 1 and the WAL would
/// grow without bound), (b) the retained head is at or below the
/// *new* persisted synced floor + 1, and (c) the WAL actually
/// shrank under the byte cap (bounded, not frozen).
#[test]
fn wal_retention_never_deletes_past_persisted_synced_234() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 2048,
        wal_retain_segments: 0,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg.clone()).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Arc::new(Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("wal"));
    state.attach_wal(Arc::clone(&wal));
    let mut last = 0u64;
    for i in 0..400u64 {
        last = wal.append(append_kind(i), 1).expect("append").seq;
    }
    // Applied (in memory and persisted) at the tail; the data-sync
    // watermark has never advanced — the exact #234 shape: every
    // record's column writes are, for all the state file proves,
    // still only in the page cache.
    state.set_applied(last).expect("set applied");
    state.persist_state().expect("persist applied");
    assert_eq!(state.persisted_applied_seq(), last);
    assert_eq!(
        state.persisted_synced_seq(),
        0,
        "precondition: synced watermark must lag at 0"
    );
    assert_eq!(
        state.retention_floor_cap(),
        1,
        "precondition: cap must sit at synced+1 before the sweep"
    );
    let pre_bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    state.apply_retention().expect("retention");
    let synced_after = state.persisted_synced_seq();
    assert!(
        synced_after > 0,
        "retention must sync the data tree before deleting past the \
         old synced floor (synced stayed {synced_after})"
    );
    assert!(
        wal.first_seq() <= synced_after + 1,
        "retention deleted past the persisted synced floor: first={} synced={synced_after}",
        wal.first_seq()
    );
    assert!(
        wal.first_seq() <= state.persisted_seal_synced_seq() + 1,
        "retention deleted past the persisted seal floor: first={} seal={}",
        wal.first_seq(),
        state.persisted_seal_synced_seq()
    );
    let bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    assert!(
        bytes * 2 <= pre_bytes,
        "WAL not bounded after retention synced+deleted: {bytes} of {pre_bytes} (first={})",
        wal.first_seq()
    );
    wal.close().expect("close wal");
    drop(state);
    // Restart view: the floors on disk still cover the retained head.
    let reopened = ReplState::new(root.clone(), rcfg).expect("reopen state");
    let wal2 = Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("reopen wal");
    assert!(
        wal2.first_seq() <= reopened.persisted_synced_seq() + 1,
        "restart would lose acked-but-unsynced records: first={} synced={}",
        wal2.first_seq(),
        reopened.persisted_synced_seq()
    );
    assert!(
        wal2.first_seq() <= reopened.persisted_seal_synced_seq() + 1,
        "restart would lose unpublished seal records: first={} seal={}",
        wal2.first_seq(),
        reopened.persisted_seal_synced_seq()
    );
    wal2.close().expect("close wal2");
}

/// Issue #591: the retention sweep's unfreeze sync (whole-tree
/// verify + fsync on the writer thread) must be throttled. The
/// first sweep syncs and deletes (the #234 guarantee); an
/// immediate second sweep over fresh appends must NOT re-sync —
/// the synced watermark stays put and the WAL head never passes
/// the last certified floor — or steady state over the budget
/// pays a whole-tree sync every sweep
/// (measured 7x insert slowdown in the #591 harness before this
/// throttle). Deletion below the last certified floor still
/// works in both sweeps.
/// Issue #668: the throttle interval is 10 s of wall clock
/// (`RETENTION_SYNC_INTERVAL_MS`), so this test must not spend
/// that budget between its sweeps. The original version appended
/// 400 more records between sweep 1 and sweep 2; under suite
/// load those appends (plus sweep 1's own sync) could take more
/// than 10 s, the interval legitimately expired, sweep 2
/// re-synced, and the assertion failed on a working throttle.
/// Now all 800 records are appended up front and only the
/// *applied* watermark moves between the sweeps — one in-memory
/// setter, no append work — so the interval cannot be consumed
/// by test work between the claim in sweep 1 and the claim
/// check in sweep 2. The claim logic itself is pinned
/// deterministically (virtual timestamps, no host-speed
/// dependence at all) in the
/// `retention_sync_claim_throttle_virtual_clock_668` unit test
/// in `src/repl/state.rs`.
#[test]
fn wal_retention_sync_is_throttled_591() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 2048,
        wal_retain_segments: 0,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Arc::new(Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("wal"));
    state.attach_wal(Arc::clone(&wal));
    // All appends up front (#668): the applied watermark is what
    // races the synced floor between the sweeps, not new records.
    let mut last = 0u64;
    let mut applied1 = 0u64;
    for i in 0..800u64 {
        last = wal.append(append_kind(i), 1).expect("append").seq;
        if i == 399 {
            applied1 = last;
        }
    }
    state.set_applied(applied1).expect("set applied");
    state.persist_state().expect("persist applied");
    assert_eq!(
        state.persisted_synced_seq(),
        0,
        "precondition: synced lags at 0"
    );
    // Sweep 1: claims the sync slot, certifies up to applied1,
    // deletes below that floor.
    state.apply_retention().expect("retention sweep 1");
    let synced1 = state.persisted_synced_seq();
    let first1 = wal.first_seq();
    assert!(
        synced1 > 0,
        "first sweep must sync the data tree (synced={synced1})"
    );
    assert!(
        first1 > 1,
        "first sweep must delete below the certified floor"
    );
    // Preconditions for sweep 2 to actually reach the throttle
    // claim: the WAL is still over budget (records past applied1
    // remain) and the synced floor still lags the last seq, so
    // the binding floor is the data-sync floor sweep 1 certified.
    let total_before_sweep2: u64 = wal.segment_infos().iter().map(|(_, _, l)| *l).sum();
    assert!(
        total_before_sweep2 > 2048,
        "precondition: WAL still over budget before sweep 2 (total={total_before_sweep2})"
    );
    assert!(
        synced1 < last,
        "precondition: synced floor lags last seq (synced={synced1} last={last})"
    );
    // Move only the applied watermark (one in-memory setter, no
    // appends), then sweep 2 immediately: throttled — no re-sync.
    let t_after_sweep1 = std::time::Instant::now();
    state.set_applied(last).expect("set applied 2");
    state
        .apply_retention()
        .expect("retention sweep 2 (immediate)");
    let gap = t_after_sweep1.elapsed();
    assert_eq!(
        state.persisted_synced_seq(),
        synced1,
        "second immediate sweep re-synced the whole tree (throttle missing); \
         gap since sweep 1 returned {gap:?} (10s interval; deterministic pin: \
         retention_sync_claim_throttle_virtual_clock_668 unit test)"
    );
    // Expectation corrected 2026-12-29 after the first run failed
    // here (first_seq 385 -> 401 with synced unchanged): sweep 1
    // stops deleting once under the byte budget, so sweep 2 may
    // legitimately delete MORE segments below the same certified
    // floor without any sync. The throttle invariant is therefore
    // not "head unchanged" but "head never passes the last
    // certified floor (synced1 + 1)" — plus the synced-watermark
    // assertion above, which is what actually distinguishes a
    // throttled sweep from a re-syncing one.
    assert!(
        wal.first_seq() <= synced1 + 1,
        "second immediate sweep deleted past the last certified floor: first={} synced={synced1}",
        wal.first_seq()
    );
    let _ = first1;
    eprintln!("wal_retention_sync_is_throttled_591 cases examined: N=2 gap_since_sweep1={gap:?}");
    wal.close().expect("close wal");
}

/// Issue #213 regression (startup tolerance): a data dir whose WAL
/// head was already compacted above the persisted applied seq (the
/// shape the bug produced in the field) must reopen instead of
/// failing with "raft startup tx scan missing seq ...". Replay
/// already adopts the retained head positionally; the tx scan now
/// does the same. Deterministic: rewind the persisted watermarks in
/// `.repl_state` and delete the early segments by hand, then reopen
/// the engine and verify every landed row.
#[test]
fn truncated_wal_head_reopens_213() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 0,
        wal_retain_segments: 0,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg.clone()).expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..EngineOptions::default()
            },
        )
        .expect("open engine"),
    );
    engine
        .execute("CREATE TABLE w213 (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..120u64 {
        engine
            .execute(&format!(
                "INSERT INTO w213 VALUES ('2026-12-11 00:{:02}:00','AAPL',{})",
                i % 60,
                i
            ))
            .expect("insert");
    }
    drop(engine);
    drop(state);
    // Rewind persisted watermarks to the floor, as a lazily
    // checkpointed dir looks after a hard stop mid-workload.
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("read repl_state");
    let mut out = String::new();
    for line in text.lines() {
        // Strip the stale CRC trailer; a fresh one is recomputed
        // over the rewritten body below (loader requires it).
        if line.starts_with("crc=") {
            continue;
        }
        if let Some((k, _)) = line.split_once('=') {
            if matches!(k.trim(), "applied_seq" | "synced_seq" | "seal_synced_seq") {
                out.push_str(&format!("{}=1\n", k.trim()));
                continue;
            }
        }
        out.push_str(line);
        out.push('\n');
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewrite repl_state");
    // Compact away all but the last two WAL segments (the #213 head
    // shape). #405 step 2: the shape is produced through
    // `compact_before` now — hand-deleting segment files under a
    // stale BASE header is (correctly) a refused invariant violation
    // at open, covered as such in repl/log.rs
    // (`base_invariant_violation_refuses_open_405_2`).
    let wal_dir = root.join("wal");
    let mut segs: Vec<_> = std::fs::read_dir(&wal_dir)
        .expect("read wal dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "seg"))
        .collect();
    segs.sort();
    assert!(
        segs.len() > 4,
        "precondition: many segments, got {}",
        segs.len()
    );
    let keep_from: u64 = segs[segs.len() - 2]
        .file_stem()
        .expect("seg stem")
        .to_str()
        .expect("seg stem utf8")
        .parse()
        .expect("seg first seq");
    let wal = Wal::open(&wal_dir, cfg(1024, WalSync::Batch)).expect("open wal for compact");
    wal.compact_before(keep_from).expect("compact head away");
    wal.close().expect("close wal");
    // Reopen must succeed (pre-fix: LogGap from the startup tx scan).
    let state2 = ReplState::new(root.clone(), rcfg).expect("reopen state");
    let engine2 = Engine::open_with_options(
        &root,
        EngineOptions {
            replication: Some(Arc::clone(&state2)),
            ..EngineOptions::default()
        },
    )
    .expect("reopen engine over truncated WAL head");
    match engine2.execute("SELECT COUNT(*) FROM w213") {
        Ok(esuyo_tsdb::QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => {
                assert_eq!(*n, 120, "all landed rows must survive head adoption")
            }
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    }
}

/// Issue #591: the default retention budget must be bounded. Before
/// the fix the default was 0 = unlimited, so a standalone (manual)
/// server never purged its WAL (wal_first_seq pinned at 1 for hours
/// in the soak-316 evidence) while Raft mode purged via snapshots.
/// Negative control: on the pre-fix tree this assertion fails with
/// wal_retain_bytes == 0.
#[test]
fn wal_retain_default_is_bounded_591() {
    let cfg = ReplConfig::default();
    // Round 2 (#591): 256 MiB was never crossed in the 340-min soak
    // (~201 MiB written, wal_first_seq stayed 1); the default is now
    // one 64 MiB segment so the purge begins at the first rotation
    // past the budget. Expectation change recorded in the r2 report.
    assert_eq!(
        cfg.wal_retain_bytes, 67_108_864,
        "default WAL retention budget must be bounded (64 MiB, #591 r2)"
    );
    assert_eq!(
        cfg.wal_retain_segments, 0,
        "no segment-count minimum by default (byte budget + active segment)"
    );
    eprintln!("wal_retain_default_is_bounded_591 cases examined: N=1");
}

/// Issue #591: while continuous WAL archiving is configured,
/// retention must never purge a sealed segment whose archived copy
/// is not yet complete — PITR replays `base_seq+1..=until` from the
/// archive, so purging ahead of the archiver would leave a gap the
/// restore can only refuse. Deterministic form (the #234 shape):
/// applied at the tail, nothing archived, small byte budget —
/// retention must delete nothing; after archiving every segment,
/// the same sweep must shrink the WAL under the budget.
#[test]
fn wal_retention_never_purges_unarchived_segment_591() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let archive = root.join("wal-archive");
    let rcfg = ReplConfig {
        wal_segment_bytes: 1024,
        wal_retain_bytes: 2048,
        wal_retain_segments: 0,
        wal_archive_dir: Some(archive.clone()),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Arc::new(Wal::open(root.join("wal"), cfg(1024, WalSync::Batch)).expect("wal"));
    state.attach_wal(Arc::clone(&wal));
    let mut last = 0u64;
    for i in 0..400u64 {
        last = wal.append(append_kind(i), 1).expect("append").seq;
    }
    state.set_applied(last).expect("set applied");
    state.persist_state().expect("persist applied");
    let pre_bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    assert!(
        pre_bytes > 2048,
        "precondition: WAL over budget, {pre_bytes}"
    );
    // Nothing archived yet: the sweep may sync the data tree but
    // must not unlink a single segment.
    state.apply_retention().expect("retention before archive");
    assert_eq!(
        wal.first_seq(),
        1,
        "retention purged past the archive floor (first unarchived segment)"
    );
    // Archive every segment (the server's --archive-wal cycle), then
    // the same sweep must make bounded progress.
    let report =
        esuyo_tsdb::ops::archive_wal_segments(&root.join("wal"), &archive).expect("archive wal");
    assert!(report.copied > 0, "archiver copied nothing: {report:?}");
    state.apply_retention().expect("retention after archive");
    assert!(
        wal.first_seq() > 1,
        "retention made no progress after archiving (first={})",
        wal.first_seq()
    );
    let bytes = esuyo_tsdb::ops::wal_bytes_in(&root.join("wal"));
    assert!(
        bytes * 2 <= pre_bytes,
        "WAL not bounded after archive+retention: {bytes} of {pre_bytes} (first={})",
        wal.first_seq()
    );
    eprintln!("wal_retention_never_purges_unarchived_segment_591 cases examined: N=2");
    wal.close().expect("close wal");
}

/// Issue #591: an in-memory engine's WAL is its only store — every
/// restart replays from seq 1 — so retention must never purge it,
/// even with an explicit small budget. Before the fix the sweep
/// deleted the head segments and the restart silently lost the
/// early records (here: the CREATE TABLE itself). Negative
/// control: on the pre-fix tree `first_seq > 1` after the sweep
/// and the reopened engine answers "table not found".
#[test]
fn mem_engine_wal_is_never_purged_591() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk_engine = |root: &std::path::Path| {
        let rcfg = ReplConfig {
            wal_segment_bytes: 1024,
            wal_retain_bytes: 2048,
            wal_retain_segments: 0,
            wal_dir: Some(root.join("wal")),
            initial_role: Some(Role::Leader),
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let engine = Arc::new(Engine::in_memory_with_options(EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        }));
        engine.init_replication().expect("init replication");
        (engine, state)
    };
    let (engine, state) = mk_engine(&root);
    engine
        .execute("CREATE TABLE mt591 (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..360u64 {
        engine
            .execute(&format!(
                "INSERT INTO mt591 VALUES ('2026-12-11 00:{:02}:00','AAPL',{})",
                i % 60,
                i
            ))
            .expect("insert");
    }
    // Explicit sweep under a tiny budget: a disk engine would purge
    // here; the mem engine must retain everything for replay.
    state.apply_retention().expect("retention sweep");
    let wal = state.wal().expect("wal attached");
    assert_eq!(
        wal.first_seq(),
        1,
        "mem-engine WAL head purged; restart replay would lose early records"
    );
    drop(wal);
    drop(engine);
    drop(state);
    // Restart view: replay from seq 1 rebuilds the table and rows.
    let (engine2, _state2) = mk_engine(&root);
    match engine2.execute("SELECT COUNT(*) FROM mt591") {
        Ok(esuyo_tsdb::QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => assert_eq!(*n, 360, "all rows must survive"),
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("mem restart after retention sweep: {other:?}"),
    }
    eprintln!("mem_engine_wal_is_never_purged_591 cases examined: N=2");
}

/// Issue #591 round 2: the soak-316 re-check wrote ~201 MiB of WAL in
/// 340 min at fixed live rows and `wal_first_seq` stayed 1 — not because
/// purge was blocked (the certified floors advance under churn, proven
/// by the seal/delete test below and the r2 runtime harness), but
/// because the 256 MiB default budget was never crossed: at soak churn
/// rates the first purge was ~7 h away. The default budget is now
/// 64 MiB (one default segment), so writing just over 64 MiB must purge
/// in-process with no restart. Negative control: on the pre-fix tree
/// (256 MiB default) this same fixed 72 MiB volume leaves
/// `first_seq == 1` and the byte assertion fails for the same reason
/// the soak showed no purge.
#[test]
fn wal_default_retain_purges_past_budget_591_r2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    // Default retention budget (whatever `ReplConfig::default()` says);
    // only the segment size is shrunk so the volume fits in-memory index
    // limits. The written volume is a FIXED 72 MiB (just over the
    // 64 MiB round-2 default), never derived from the default — deriving
    // it from the constant would pass on the pre-fix tree too.
    let rcfg = ReplConfig {
        wal_segment_bytes: 8192,
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg.clone()).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Arc::new(Wal::open(root.join("wal"), cfg(8192, WalSync::None)).expect("wal"));
    state.attach_wal(Arc::clone(&wal));
    let target = 72 * 1024 * 1024u64;
    let mut last = 0u64;
    let mut i = 0u64;
    while wal.logical_bytes() <= target {
        last = wal.append(append_kind(i), 1).expect("append").seq;
        i += 1;
    }
    state.set_applied(last).expect("set applied");
    state.apply_retention().expect("retention sweep");
    assert!(
        wal.first_seq() > 1,
        "default-budget WAL not purged after {target} logical bytes \
         (first={} last={} bytes={}) — the #591 r2 soak shape",
        wal.first_seq(),
        wal.last_seq(),
        wal.logical_bytes()
    );
    assert!(
        wal.logical_bytes() <= 64 * 1024 * 1024 + 2 * 8192,
        "WAL not bounded near the 64 MiB default budget: {} bytes",
        wal.logical_bytes()
    );
    wal.close().expect("close wal");
    drop(state);
    // Restart view: persisted floors must cover the retained head.
    let reopened = ReplState::new(root.clone(), rcfg).expect("reopen state");
    let wal2 = Wal::open(root.join("wal"), cfg(8192, WalSync::Batch)).expect("reopen wal");
    assert!(
        wal2.first_seq() <= reopened.persisted_synced_seq() + 1,
        "restart would lose acked-but-unsynced records: first={} synced={}",
        wal2.first_seq(),
        reopened.persisted_synced_seq()
    );
    assert!(
        wal2.first_seq() <= reopened.persisted_seal_synced_seq() + 1,
        "restart would lose seal records: first={} seal={}",
        wal2.first_seq(),
        reopened.persisted_seal_synced_seq()
    );
    assert!(wal2.read_at(last).expect("read tail").is_some());
    wal2.close().expect("close wal2");
    eprintln!("wal_default_retain_purges_past_budget_591_r2 cases examined: N={i}");
}

/// Issue #591 round 2 safety under the exact soak shape: insert +
/// ring-delete + periodic SEAL churn on a disk engine with a small
/// retention budget must purge in-process (no restart), and every
/// acknowledged live row must survive a reopen (the unit-level
/// kill -9 equivalent: state was persisted by the sweep before any
/// unlink). This guards the seal-publish interaction the first-round
/// insert-only tests never exercised.
#[test]
fn wal_retention_under_seal_delete_churn_591_r2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk = |root: &std::path::Path| {
        let rcfg = ReplConfig {
            wal_segment_bytes: 1024,
            wal_retain_bytes: 8192,
            wal_retain_segments: 0,
            initial_role: Some(Role::Leader),
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg.clone()).expect("repl state");
        state.set_role(Role::Leader).expect("leader");
        let engine = Arc::new(
            Engine::open_with_options(
                root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..EngineOptions::default()
                },
            )
            .expect("open engine"),
        );
        (engine, state, rcfg)
    };
    let (engine, state, rcfg) = mk(&root);
    engine
        .execute(
            "CREATE TABLE w591 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        )
        .expect("create");
    let dates = [
        "2026-12-01",
        "2026-12-02",
        "2026-12-03",
        "2026-12-04",
        "2026-12-05",
    ];
    let mut live: std::collections::VecDeque<u64> = std::collections::VecDeque::new();
    let mut next_id = 1u64;
    let mut model = 0i64;
    for round in 0..40u64 {
        let d = dates[(round % 5) as usize];
        let ids: Vec<u64> = (0..60)
            .map(|_| {
                let id = next_id;
                next_id += 1;
                id
            })
            .collect();
        let vals: Vec<String> = ids
            .iter()
            .map(|id| format!("({id},'{d} 01:02:03','AAPL',1.5)"))
            .collect();
        engine
            .execute(&format!(
                "INSERT INTO w591 (id,ts,sym,px) VALUES {}",
                vals.join(",")
            ))
            .expect("insert batch");
        live.extend(ids.iter().copied());
        model += ids.len() as i64;
        // Ring delete oldest once the live ring passes the cap.
        let mut batch: Vec<u64> = Vec::new();
        while live.len() > 600 && batch.len() < 120 {
            batch.push(live.pop_front().expect("ring"));
        }
        if !batch.is_empty() {
            engine
                .execute(&format!(
                    "DELETE FROM w591 WHERE id IN ({})",
                    batch
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                ))
                .expect("ring delete");
            model -= batch.len() as i64;
        }
        if round % 4 == 3 {
            engine
                .execute(&format!(
                    "SEAL TABLE w591 FOR DATE '{}'",
                    dates[((round / 4) % 5) as usize]
                ))
                .expect("seal");
        }
        state.apply_retention().expect("retention sweep");
    }
    // Seal publishes settle asynchronously; poll the sweep until the
    // pending-seal clamp releases and the head advances.
    let wal = state.wal().expect("wal attached");
    let mut advanced = false;
    for _ in 0..100 {
        state.apply_retention().expect("retention poll");
        if wal.first_seq() > 1 {
            advanced = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        advanced,
        "WAL head never advanced under seal+delete churn (first={})",
        wal.first_seq()
    );
    drop(wal);
    drop(engine);
    drop(state);
    // Reopen (restart view): every acknowledged live row survives.
    let (engine2, _state2, _rcfg2) = mk(&root);
    match engine2.execute("SELECT COUNT(*) FROM w591") {
        Ok(esuyo_tsdb::QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => assert_eq!(*n, model, "live rows after reopen"),
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("reopen after churn retention: {other:?}"),
    }
    let _ = rcfg;
    eprintln!("wal_retention_under_seal_delete_churn_591_r2 cases examined: N=40");
}

/// Review N3: a background standby prefill must be joined and its temp
/// file removed on close. Repeated open/append/close cycles must not
/// accumulate detached threads or `.wal-new-standby-*.tmp` orphans.
#[test]
fn standby_worker_leaves_no_temp_file_across_open_close_loops() {
    for _ in 0..1000 {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_dir = dir.path().join("wal");
        let wal = Wal::open(&wal_dir, cfg(1024, WalSync::Batch)).expect("open wal");
        // Cross the half-full mark so a standby prefill is staged.
        for i in 0..8u64 {
            wal.append(append_kind(i), 1).expect("append");
        }
        wal.close().expect("close");
        let strays: Vec<String> = std::fs::read_dir(&wal_dir)
            .expect("read wal dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".wal-new-standby-"))
            .collect();
        assert!(strays.is_empty(), "stray standby temp files: {strays:?}");
    }
}
