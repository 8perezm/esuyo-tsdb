use super::*;

#[test]
fn standby_backoff_is_exponential_and_never_below_one_second() {
    // First failure waits at least 1s; each further failure doubles,
    // capped at an hour. A retry can therefore never happen more
    // than once per second (review N1).
    assert_eq!(next_standby_backoff(0), 1);
    assert_eq!(next_standby_backoff(1), 2);
    assert_eq!(next_standby_backoff(2), 4);
    assert_eq!(next_standby_backoff(16), 32);
    assert_eq!(next_standby_backoff(3600), 3600);
    assert_eq!(standby_retry_delay(0), std::time::Duration::from_secs(1));
    assert_eq!(standby_retry_delay(8), std::time::Duration::from_secs(8));
}

#[test]
fn crc32c_known_vector() {
    // CRC32C("123456789") = 0xE3069283
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(crc32c(b""), 0);
}

#[test]
fn crc32c_slicing_matches_byte_loop() {
    // The slicing-by-8 fast path must agree with the byte-at-a-time
    // recurrence on every length class (empty, tail-only, exact
    // chunks, chunk+tail) — a lane-order slip only shows past the
    // first eight bytes.
    fn reference(data: &[u8]) -> u32 {
        let mut crc: u32 = 0xFFFF_FFFF;
        for &b in data {
            let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
            crc = CRC_TABLE[idx] ^ (crc >> 8);
        }
        crc ^ 0xFFFF_FFFF
    }
    let mut state = 0x1234_5678u32;
    let mut buf = vec![0u8; 4097];
    for b in &mut buf {
        // xorshift32 filler covering all byte values repeatedly.
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        *b = (state & 0xFF) as u8;
    }
    for len in [
        0usize, 1, 7, 8, 9, 15, 16, 17, 31, 64, 100, 255, 256, 1024, 4097,
    ] {
        assert_eq!(
            crc32c(&buf[..len]),
            reference(&buf[..len]),
            "crc mismatch at len {len}"
        );
    }
}

/// Issue #405 step 405-1: frame v3 carries (term, leader); the
/// leader must survive a WAL close/reopen exactly (no side map),
/// `append_at` must refuse a different leader at an existing seq,
/// and a pre-v3 frame (v2 header, no leader field) must be
/// refused by decode. N=4 cases.
#[test]
fn frame_v3_leader_survives_reopen_and_mismatch_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::Batch,
    };
    {
        let wal = Wal::open(dir.path(), cfg()).expect("open wal");
        let rec = wal
            .append_with_leader(RecordKind::Noop, 7, 3)
            .expect("append with leader");
        assert_eq!((rec.term, rec.leader, rec.seq), (7, 3, 1));
        assert_eq!(wal.term_leader_at(1), Some((7, 3)));
        // Same seq, same (term,leader): idempotent duplicate.
        let dup = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
        assert!(
            !wal.append_at(&dup).expect("append_at dup"),
            "dup stored=false"
        );
        // Same seq, different leader: refused (follower cross-check).
        let wrong = LogRecord::new_with_leader(1, 7, 9, RecordKind::Noop);
        let err = wal
            .append_at(&wrong)
            .expect_err("leader mismatch must be refused");
        assert!(
            err.to_string().contains("(term,leader) mismatch"),
            "expected leader mismatch, got {err}"
        );
        wal.close().expect("close");
    }
    // Reopen: index scan and read path both recover (7,3) from
    // the frame itself; the read-only scan agrees.
    let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
    assert_eq!(wal.term_leader_at(1), Some((7, 3)), "leader after reopen");
    let rec = wal.read_at(1).expect("read_at").expect("record present");
    assert_eq!((rec.term, rec.leader, rec.seq), (7, 3, 1));
    wal.close().expect("close reopened");
    let scanned = scan_wal_dir_read_only(dir.path()).expect("read-only scan");
    assert_eq!(scanned.len(), 1, "N=1 scanned record");
    assert_eq!(
        (scanned[0].term, scanned[0].leader, scanned[0].seq),
        (7, 3, 1)
    );

    // Pre-v3 frame: v2 header (term+seq+kind|0x80, no leader
    // field, CRC valid for that body) must be refused by decode.
    let mut body = Vec::new();
    body.extend_from_slice(&7u64.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.push(kind_byte_of(&RecordKind::Noop) | FRAME_VERSION_V2_FLAG);
    let mut old = Vec::new();
    old.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
    old.extend_from_slice(&crc32c(&body).to_le_bytes());
    old.extend_from_slice(&body);
    let err = decode_frame_bytes(&old).expect_err("pre-v3 frame must be refused");
    assert!(
        err.to_string().contains("not v3") || err.to_string().contains("too short"),
        "expected pre-v3 refusal, got {err}"
    );
    println!("405-1 frame v3 log cases N=4 (reopen, mismatch, scan, pre-v3 refusal)");
}

/// #486 round 2: a frame whose body is intact but whose stored
/// CRC differs from `crc32c(body)` must be refused by decode.
/// Flipping only the stored-CRC field byte isolates the check:
/// no other validation distinguishes the tampered frame, so
/// removing the CRC comparison in `decode_frame` makes this
/// test fail (the frame then decodes normally). N=2 cases
/// (intact decodes; CRC-field flip refused).
#[test]
fn decode_frame_rejects_crc_mismatch_486() {
    let rec = LogRecord::new_with_leader(3, 7, 3, RecordKind::Noop);
    let frame = encode_frame(&rec).expect("encode");
    let ok = decode_frame_bytes(&frame)
        .expect("intact frame must decode")
        .expect("intact frame must yield a record");
    assert_eq!((ok.seq, ok.term, ok.leader), (3, 7, 3));
    let mut bad = frame.clone();
    bad[4] ^= 1; // stored CRC field only; body untouched
    let err = decode_frame_bytes(&bad).expect_err("crc-mismatched frame must be refused");
    assert!(
        err.to_string().contains("crc mismatch"),
        "expected crc refusal, got {err}"
    );
    println!("486 decode_frame crc-mismatch cases N=2 (intact, crc-flip)");
}

/// Issue #405 leader note 1: a v2 WAL of only Noop frames (each
/// len=21, CRC-valid, short enough to fail the v3 length test
/// before any CRC check) must be refused at open as a hard error
/// and left byte-identical — never truncated as a torn tail.
/// N=3 frames.
#[test]
fn v2_only_noop_wal_refused_and_left_byte_identical_405() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seg = dir.path().join("00000000000000000001.seg");
    let mut bytes = Vec::new();
    for seq in 1..=3u64 {
        let mut body = Vec::new();
        body.extend_from_slice(&1u64.to_le_bytes()); // term
        body.extend_from_slice(&seq.to_le_bytes());
        body.push(kind_byte_of(&RecordKind::Noop) | FRAME_VERSION_V2_FLAG);
        bytes.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
        bytes.extend_from_slice(&crc32c(&body).to_le_bytes());
        bytes.extend_from_slice(&body);
    }
    std::fs::write(&seg, &bytes).expect("write v2 segment");
    // #405 step 2: the dir carries a genesis BASE header like
    // every format-10 wal dir, so the refusal below is the
    // pre-v3 frame error, not the missing-header error.
    write_live_base_header(dir.path(), 0, 0, 0).expect("write BASE");
    let err = match Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    ) {
        Ok(_) => panic!("v2-only WAL must be refused at open"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("pre-v3"),
        "expected pre-v3 refusal, got {err}"
    );
    let after = std::fs::read(&seg).expect("read segment after refused open");
    assert_eq!(
        after, bytes,
        "segment must be left byte-identical (no truncation)"
    );
    // The read-only scan refuses too (same hard error, N=3 frames).
    assert!(scan_wal_dir_read_only(dir.path())
        .expect_err("read-only scan must refuse pre-v3")
        .to_string()
        .contains("pre-v3"));
    println!("405-1 v2-only-Noop WAL refusal cases N=3 frames, bytes identical");
}

/// Issue #430 (table test): a first `Wal::open` of a NEW wal
/// dir has 2 sync steps (0 = inner `sync_dir(wal)`, 1 =
/// `sync_dir(parent)`). Injecting the fault at EACH step must
/// fail the open, leave the dir absent or registered unproven,
/// fail again on an armed retry, and succeed once disarmed.
/// Plus the #430 regression case: after the INNER sync failed
/// first, the retry must still attempt the parent sync
/// (arming step 1 of the retry must fail it) — pre-fix the
/// retry skipped the parent sync and opened Ok.
#[test]
fn wal_open_fails_at_every_sync_step_and_retry_resyncs() {
    let cfg = || WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::Always,
    };
    let mut cases = 0u32;
    for step in 0..2u64 {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = dir.path().join("wal");
        crate::partition::arm_sync_dir_fault_on_call(step);
        let res = Wal::open(&wal, cfg());
        crate::partition::disarm_sync_dir_faults();
        assert!(res.is_err(), "step {step}: first open must fail");
        assert!(
            !wal.exists() || crate::partition::entry_unproven(&wal),
            "step {step}: wal dir exists but is not registered unproven"
        );
        crate::partition::arm_sync_dir_fault_on_call(step);
        let res2 = Wal::open(&wal, cfg());
        crate::partition::disarm_sync_dir_faults();
        assert!(res2.is_err(), "step {step}: armed retry must fail");
        drop(Wal::open(&wal, cfg()).expect("clean retry"));
        assert!(wal.is_dir(), "step {step}: wal dir after clean retry");
        assert!(
            !crate::partition::entry_unproven(&wal),
            "step {step}: wal dir still unproven after clean retry"
        );
    }
    // #430 regression case.
    cases += 1;
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = dir.path().join("wal");
    crate::partition::arm_sync_dir_fault_on_call(0);
    assert!(
        Wal::open(&wal, cfg()).is_err(),
        "#430: first open must fail at the inner sync"
    );
    crate::partition::arm_sync_dir_fault_on_call(1);
    let res = Wal::open(&wal, cfg());
    crate::partition::disarm_sync_dir_faults();
    assert!(
        res.is_err(),
        "#430: retry must attempt the parent sync and fail when step 1 faults"
    );
    drop(Wal::open(&wal, cfg()).expect("clean retry"));
    eprintln!("wal_open step cases examined: N={cases}");
    assert_eq!(cases, 3);
}

#[test]
fn preallocated_segment_zero_tail_survives_reopen_and_appends() {
    // A pre-sized segment has a zero tail past its last record. The
    // restart scan must accept that tail, keep the logical length,
    // and resume appends at the logical end rather than the physical
    // (full-size) end.
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::Always,
    };
    {
        let wal = Wal::open(dir.path(), cfg()).expect("open wal");
        for _ in 0..20 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        wal.close().expect("close");
    }
    let seg = fs::read_dir(dir.path())
        .expect("read dir")
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().and_then(|x| x.to_str()) == Some("seg"))
        .expect("segment exists")
        .path();
    #[cfg(target_os = "linux")]
    assert_eq!(
        fs::metadata(&seg).expect("stat").len(),
        1 << 20,
        "segment is pre-sized to its full configured length"
    );
    let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
    assert_eq!(wal.last_seq(), 20);
    for seq in 1..=20 {
        assert!(
            wal.read_at(seq).expect("read").is_some(),
            "seq {seq} restored"
        );
    }
    let r = wal
        .append(RecordKind::Noop, 1)
        .expect("append after restart");
    assert_eq!(r.seq, 21, "writer resumed at the logical end");
    assert!(wal.read_at(21).expect("read new").is_some());
    #[cfg(target_os = "linux")]
    assert_eq!(
        fs::metadata(&seg).expect("stat").len(),
        1 << 20,
        "append overwrote the pre-sized tail instead of growing the file"
    );
    wal.close().expect("close");
}

#[test]
fn preallocated_segment_nonzero_torn_tail_is_truncated_on_reopen() {
    // Zero padding is a clean end of records; *nonzero* garbage is a
    // torn frame and must be discarded on restart, not silently
    // treated as more preallocated space.
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::None,
    };
    {
        let wal = Wal::open(dir.path(), cfg.clone()).expect("open wal");
        wal.append(RecordKind::Noop, 1).expect("append");
        wal.close().expect("close");
    }
    let seg = fs::read_dir(dir.path())
        .expect("read dir")
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().and_then(|x| x.to_str()) == Some("seg"))
        .expect("segment exists")
        .path();
    let logical = scan_segment(&seg, 1, true, false)
        .expect("clean scan")
        .valid_len;
    {
        let mut f = OpenOptions::new()
            .write(true)
            .open(&seg)
            .expect("open for garbage");
        f.seek(SeekFrom::Start(logical))
            .expect("seek to logical end");
        f.write_all(&[0xAB; 16]).expect("write torn garbage");
        f.sync_all().expect("sync garbage");
    }
    let wal = Wal::open(dir.path(), cfg).expect("reopen after torn tail");
    assert_eq!(wal.last_seq(), 1, "only the committed record survives");
    assert!(wal.read_at(1).expect("read").is_some());
    assert!(
        wal.read_at(2).expect("read").is_none(),
        "torn frame removed"
    );
    let r = wal
        .append(RecordKind::Noop, 1)
        .expect("append after repair");
    assert_eq!(r.seq, 2);
    wal.close().expect("close");
}

#[test]
fn truncate_after_keeps_preallocation_and_clears_replayed_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::None,
    };
    let wal = Wal::open(dir.path(), cfg).expect("open wal");
    for _ in 0..20 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    wal.truncate_after(10).expect("truncate");
    let r = wal
        .append(RecordKind::Noop, 1)
        .expect("append after truncate");
    assert_eq!(r.seq, 11);
    for seq in 1..=11 {
        assert!(
            wal.read_at(seq).expect("read").is_some(),
            "seq {seq} present"
        );
    }
    for seq in 12..=20 {
        assert!(
            wal.read_at(seq).expect("read").is_none(),
            "seq {seq} beyond truncation must be gone"
        );
    }
    wal.close().expect("close");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::None,
        },
    )
    .expect("reopen after truncate");
    assert_eq!(wal.last_seq(), 11);
    for seq in 12..=20 {
        assert!(wal.read_at(seq).expect("read").is_none());
    }
    wal.close().expect("close");
}

#[test]
fn failed_segment_creation_leaves_no_orphan_and_recovers_after_truncate() {
    // F5: a failed creation must not leave a file that a later
    // append reopens at its physical (preallocated) length. The
    // acked records before and after the truncate must survive a
    // restart, and no zero gap may appear in the segment.
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 4096,
        sync: WalSync::Always,
    };
    let wal = Wal::open(dir.path(), cfg()).expect("open");
    // Create and commit the first segment before arming the fault,
    // otherwise the first append fails while creating segment 1.
    let mut healthy = 0u64;
    for _ in 0..5 {
        wal.append(RecordKind::Noop, 1).expect("seed append");
        healthy += 1;
    }
    set_segment_fault(1);
    let mut failed = false;
    for _ in 0..500 {
        match wal.append(RecordKind::Noop, 1) {
            Ok(r) => {
                assert_eq!(r.seq, healthy + 1);
                healthy += 1;
            }
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    clear_segment_fault();
    assert!(failed && healthy > 2, "rotation fault must fire");
    assert!(
        segment_fault_hits() > 0,
        "fault hook must have been exercised"
    );
    // No `.seg` file or temp file may have been published by the
    // failed creation; the map and the directory must agree.
    let seg_count = fs::read_dir(dir.path())
        .expect("dir")
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            // A staged standby segment (background zero-fill of the
            // next segment, F8) is a legitimate temporary file, not
            // an orphan of the failed creation.
            n.ends_with(".seg")
                || (n.starts_with(".wal-new-")
                    && !n.starts_with(".wal-new-standby-")
                    && n.ends_with(".tmp"))
        })
        .count();
    assert_eq!(
        seg_count,
        wal.segment_infos().len(),
        "no orphan segment or temp file"
    );
    // In-session heal: truncate to before the failed append; this
    // clears `broken` after sweeping orphans.
    wal.truncate_after(healthy - 1).expect("truncate heals");
    let healed = wal.append(RecordKind::Noop, 1).expect("append after heal");
    assert_eq!(healed.seq, healthy);
    wal.close().expect("close");
    let wal = Wal::open(dir.path(), cfg()).expect("restart");
    assert_eq!(wal.last_seq(), healthy);
    for seq in 1..=healthy {
        assert!(
            wal.read_at(seq).expect("read").is_some(),
            "acked seq {seq} survived"
        );
    }
    wal.close().expect("close2");
}

#[test]
fn sealed_segments_are_shrunk_to_logical_end_at_rotation() {
    // F1: only the active segment may keep zero slack. A sealed
    // segment must be byte-identical in form to main's output so a
    // downgrade can open a multi-segment directory.
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 4096,
        sync: WalSync::Always,
    };
    {
        let wal = Wal::open(dir.path(), cfg()).expect("open");
        for _ in 0..400 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        wal.close().expect("close");
    }
    let infos = {
        let wal = Wal::open(dir.path(), cfg()).expect("reopen");
        let infos = wal.segment_infos();
        wal.close().expect("close");
        infos
    };
    assert!(infos.len() > 2, "expected several segments: {infos:?}");
    for &(first, last, logical) in &infos[..infos.len() - 1] {
        let physical = fs::metadata(dir.path().join(segment_name(first)))
            .expect("stat")
            .len();
        assert_eq!(
            physical, logical,
            "sealed segment {first} (last seq {last}) must have no zero slack"
        );
    }
}

#[test]
fn truncate_after_prealloc_failure_does_not_poison_appends() {
    // F4/F9: a failed zero-fill is an optimisation failure, not a
    // state-machine failure. Appends continue in place and the log
    // is exact after a restart.
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = || WalConfig {
        segment_bytes: 1 << 20,
        sync: WalSync::Always,
    };
    let wal = Wal::open(dir.path(), cfg()).expect("open");
    for _ in 0..20 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    set_segment_fault(5);
    wal.truncate_after(10)
        .expect("truncate with injected failure");
    clear_segment_fault();
    assert!(segment_fault_hits() > 0);
    let r = wal
        .append(RecordKind::Noop, 1)
        .expect("append after failure");
    assert_eq!(r.seq, 11);
    for seq in 12..=20 {
        assert!(wal.read_at(seq).expect("read").is_none());
    }
    wal.close().expect("close");
    let wal = Wal::open(dir.path(), cfg()).expect("restart");
    assert_eq!(wal.last_seq(), 11);
    for seq in 1..=11 {
        assert!(wal.read_at(seq).expect("read").is_some());
    }
    wal.close().expect("close2");
}

#[test]
fn concurrent_batch_appends_all_sync() {
    // Many committers race the inline sync leader / flusher:
    // every append must return durably (its seq synced), seqs
    // stay contiguous, and nothing hangs or loses a record.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let mut handles = Vec::new();
    for _ in 0..8 {
        let wal = Arc::clone(&wal);
        handles.push(std::thread::spawn(move || {
            for _ in 0..50 {
                wal.append(RecordKind::Noop, 1).expect("append");
            }
        }));
    }
    for h in handles {
        h.join().expect("committer thread");
    }
    assert_eq!(wal.last_seq(), 400);
    assert_eq!(wal.synced_seq(), 400, "all appends durable on return");
    for seq in 1..=400u64 {
        assert!(
            wal.read_at(seq).expect("read").is_some(),
            "seq {seq} stored"
        );
    }
    wal.close().expect("close");
}

#[test]
fn for_each_in_range_visits_exact_range_and_handles_empty() {
    // Startup membership scan walks every retained record of a
    // never-compacted WAL. The batched range visitor must yield
    // exactly [from, to] (no more, no less), including a single
    // segment with many records and an out-of-range request.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::None,
        },
    )
    .expect("open wal");
    // 40 records in one segment (> MAX_BATCH_ENTRIES of a Raft
    // replication fetch) so a naive per-record reopen is visible.
    for _ in 1..=40 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    let mut seen = Vec::new();
    wal.for_each_in_range(5, 12, |rec| seen.push(rec.seq))
        .expect("scan");
    assert_eq!(seen, (5..=12).collect::<Vec<_>>());
    seen.clear();
    wal.for_each_in_range(0, 3, |rec| seen.push(rec.seq))
        .expect("scan from before floor");
    assert_eq!(seen, vec![1, 2, 3], "must clamp to the WAL floor");
    seen.clear();
    wal.for_each_in_range(38, 100, |rec| seen.push(rec.seq))
        .expect("scan past tail");
    assert_eq!(seen, vec![38, 39, 40], "must stop at the WAL tail");
    seen.clear();
    wal.for_each_in_range(100, 200, |rec| seen.push(rec.seq))
        .expect("empty scan");
    assert!(seen.is_empty(), "out-of-range scan yields nothing");
    wal.close().expect("close");
}

#[test]
fn batch_append_surfaces_fsync_failure_instead_of_hanging() {
    // Regression: the group-commit flusher used to skip syncing
    // entirely under `fault_fsync` while `wait_synced` waited
    // forever, and ignored real fsync errors while advancing
    // `synced_seq`. Append must now error promptly, leave
    // `synced_seq` behind the failed seq, and recover once the
    // fault is disarmed.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    wal.set_fault_fsync(true);
    let wal2 = Arc::clone(&wal);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(wal2.append(RecordKind::Noop, 1).map(|r| r.seq));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("append must not hang under fsync fault");
    let err = res.expect_err("append must surface the fsync failure");
    assert!(
        err.to_string().contains("fsync"),
        "expected fsync error, got {err}"
    );
    assert_eq!(wal.synced_seq(), 0, "failed fsync must not advance synced");
    wal.set_fault_fsync(false);
    wal.sync().expect("sync after disarm");
    assert_eq!(wal.synced_seq(), wal.last_seq());
    wal.append(RecordKind::Noop, 1)
        .expect("append after recovery");
    wal.close().expect("close");
}

/// #425: a flusher fsync wave whose writer clone fails (or whose
/// writer is missing with dirty data) must fail like a failed
/// fsync — sticky `sync_error`, no `synced_seq` advance — never
/// ack the unsynced tail. The writer is removed directly (the
/// same inner-state poke `append_refused_after_sticky_sync_error`
/// uses for `sync_error`) with waves blocked via `sync_in_flight`
/// so the setup is deterministic; on the pre-fix tree the flusher
/// mapped the missing writer to `Ok(())` and advanced to seq 2.
#[test]
fn flusher_missing_writer_does_not_advance_synced_seq_425() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let rec = LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec).expect("append_at"), "stored");
    wal.wait_synced_through(1).expect("initial sync");
    {
        let mut g = wal.lock();
        g.sync_in_flight = true;
    }
    let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec2).expect("append_at 2"), "stored");
    {
        let mut g = wal.lock();
        let _ = g.writer.take();
        g.sync_in_flight = false;
    }
    wal.flusher_wake.notify_one();
    let mut polls = 0u32;
    loop {
        polls += 1;
        {
            let g = wal.lock();
            if g.sync_error.is_some() || g.synced_seq >= 2 {
                break;
            }
        }
        if polls >= 500 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        wal.synced_seq(),
        1,
        "missing-writer wave must not advance synced_seq (polls={polls}, N=500 max)"
    );
    let sync_error = wal.lock().sync_error.clone();
    assert!(
        sync_error
            .as_deref()
            .is_some_and(|m| m.contains("writer unavailable")),
        "expected sticky writer-unavailable sync_error, got {sync_error:?} (polls={polls})"
    );
    drop(wal);
}

/// #425, `wait_synced` side: a committer waiting on an unsynced seq
/// whose sync wave cannot obtain a writer must get an error, not a
/// release. Pre-fix the inline leader mapped `None` to `Ok(())`,
/// advanced `synced_seq` and released the waiter.
#[test]
fn wait_synced_missing_writer_errors_instead_of_releasing_425() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let rec = LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec).expect("append_at"), "stored");
    wal.wait_synced_through(1).expect("initial sync");
    {
        let mut g = wal.lock();
        g.sync_in_flight = true;
    }
    let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec2).expect("append_at 2"), "stored");
    {
        let mut g = wal.lock();
        let _ = g.writer.take();
        g.sync_in_flight = false;
    }
    let wal2 = Arc::clone(&wal);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(wal2.wait_synced_through(2));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("wait must not hang when the writer is missing");
    let err = res.expect_err("missing writer must error the wait, not release it");
    assert!(
        err.to_string().contains("writer"),
        "expected writer-unavailable error, got {err}"
    );
    assert_eq!(wal.synced_seq(), 1, "synced_seq must not advance");
    drop(wal);
}

/// #425, explicit `sync()` side: with a dirty tail and no writer,
/// `sync()` must error (same path as a failed fsync) instead of
/// returning `Ok(())` over unsynced data. Pre-fix it returned Ok
/// and left the caller believing the tail was durable.
#[test]
fn sync_with_missing_writer_and_dirty_tail_errors_425() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    {
        let mut g = wal.lock();
        g.sync_in_flight = true;
    }
    let rec = LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec).expect("append_at"), "stored");
    {
        let mut g = wal.lock();
        let _ = g.writer.take();
        g.sync_in_flight = false;
    }
    let err = wal
        .sync()
        .expect_err("sync() with dirty tail and no writer must error");
    assert!(
        err.to_string().contains("writer unavailable"),
        "expected writer-unavailable error, got {err}"
    );
    assert_eq!(wal.synced_seq(), 0, "sync() must not advance synced_seq");
    drop(wal);
}

/// #425: an injected writer-clone failure (the EMFILE-at-`try_clone`
/// case from the issue) must fail the append like a failed fsync:
/// prompt error, `synced_seq` behind the failed seq, recovery once
/// the fault is disarmed.
#[test]
fn fault_clone_fails_append_without_advancing_synced_425() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    wal.set_fault_clone(true);
    let wal2 = Arc::clone(&wal);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(wal2.append(RecordKind::Noop, 1).map(|r| r.seq));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("append must not hang under clone fault");
    let err = res.expect_err("append must surface the clone failure");
    assert!(
        err.to_string().contains("clone"),
        "expected clone error, got {err}"
    );
    assert_eq!(wal.synced_seq(), 0, "failed clone must not advance synced");
    wal.set_fault_clone(false);
    wal.sync().expect("sync after disarm");
    assert_eq!(wal.synced_seq(), wal.last_seq());
    wal.append(RecordKind::Noop, 1)
        .expect("append after recovery");
    wal.close().expect("close");
}

#[test]
fn wait_synced_through_releases_after_group_commit_and_errors_on_fault() {
    // The Raft log store waits on the group-commit flusher
    // instead of taking its own lock-held sync: after an
    // `append_at` (which does not sync inline under Batch) the
    // wait must release once the flusher's fsync lands, and must
    // surface an injected fsync fault as an error, not a hang
    // or a false success.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let rec = LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec).expect("append_at"), "stored");
    wal.wait_synced_through(1)
        .expect("flusher group-commit must release the wait");
    assert_eq!(wal.synced_seq(), 1);

    wal.set_fault_fsync(true);
    let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
    assert!(
        wal.append_at(&rec2).expect("append_at under fault"),
        "stored"
    );
    let wal2 = Arc::clone(&wal);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(wal2.wait_synced_through(2));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("wait must not hang under fsync fault");
    let err = res.expect_err("fsync fault must surface from the wait");
    assert!(
        err.to_string().contains("fsync"),
        "expected fsync error, got {err}"
    );
    assert_eq!(wal.synced_seq(), 1, "failed seq must not count as synced");
    wal.set_fault_fsync(false);
    wal.wait_synced_through(2)
        .expect("wait releases once the fault is disarmed");
    wal.close().expect("close");
}

/// F1 (durability audit): after a flusher fsync wave fails and
/// the error sticks (`sync_error`), further appends must be
/// REFUSED — growing a page-cache-only tail is what let the
/// manual replica keep acking under `--wal-sync batch` after a
/// sticky failure. Before the fix `append_at`/`append_locked`
/// checked only `broken`, so appends kept succeeding and
/// `synced_seq` never advanced: an ack built on them was not
/// power-loss durable. (The flusher only records `sync_error`
/// on a genuine wave I/O failure — the injected-fault knob
/// short-circuits waves — so the test pokes the same field a
/// failed wave would set, then proves the refusal and the
/// recovery via `sync()`.)
#[test]
fn append_refused_after_sticky_sync_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let rec = LogRecord::new(1, 1, RecordKind::Noop);
    assert!(wal.append_at(&rec).expect("append_at"), "stored");
    wal.wait_synced_through(1).expect("initial sync");
    {
        let mut g = wal.lock();
        g.sync_error = Some("injected fsync failure (fault_fsync)".to_string());
    }
    let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
    let err = wal
        .append_at(&rec2)
        .expect_err("append after sticky sync_error must be refused");
    assert!(
        err.to_string().contains("refusing appends"),
        "expected sticky-sync refusal, got {err}"
    );
    assert_eq!(wal.last_seq(), 1, "refused append must not be indexed");
    // Recovery: an explicit sync succeeds and clears the error.
    wal.sync().expect("sync clears sticky error");
    assert!(wal.append_at(&rec2).expect("append after sync"), "stored");
    wal.wait_synced_through(2).expect("wait after recovery");
    wal.close().expect("close");
}

/// F-01: a sync failure while closing a segment for rotation
/// must fail the rotating append BEFORE the new segment is
/// opened or the record is written/acked — `synced_seq` must
/// never advance past a sealed segment whose sync failed.
#[test]
fn f01_rotation_sync_failure_fails_append_before_write() {
    // segment_bytes=96: a v3 Noop frame is 33 wire bytes (was 25
    // in v2), so 96 fits exactly two frames and the third append
    // rotates (64 would rotate on the second v3 frame).
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 96,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    wal.append(RecordKind::Noop, 1).expect("append 1");
    wal.append(RecordKind::Noop, 1).expect("append 2");
    assert_eq!(wal.synced_seq(), 2);
    wal.set_fault_rotation_fsync(true);
    let res = wal.append(RecordKind::Noop, 1);
    wal.set_fault_rotation_fsync(false);
    assert!(
        res.is_err(),
        "rotating append must fail on rotation sync error alone \
             (group commit is healthy: this is the F-01 regression)"
    );
    assert_eq!(
        wal.last_seq(),
        2,
        "failed rotation must not write the record"
    );
    assert_eq!(
        wal.synced_seq(),
        2,
        "synced_seq must not advance past the failure"
    );
    let segs: Vec<_> = fs::read_dir(dir.path())
        .expect("read dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|x| x == "seg"))
        .collect();
    assert_eq!(
        segs.len(),
        1,
        "no new segment may be opened on rotation failure"
    );
    drop(wal);
    // Reopen must be clean (no torn sealed segment).
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 96,
            sync: WalSync::Batch,
        },
    )
    .expect("reopen cleanly");
    assert_eq!(wal.last_seq(), 2);
    wal.close().expect("close reopened");
}

/// F-02: creating a WAL segment whose directory entry cannot
/// be synced must fail the append instead of acking records
/// into a segment that power loss could make vanish.
#[test]
fn f02_segment_creation_dir_sync_failure_fails_append() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    crate::partition::set_sync_dir_fault(true);
    let res = wal.append(RecordKind::Noop, 1);
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "append into a segment with unsynced dir entry must fail"
    );
    assert_eq!(wal.last_seq(), 0, "record must not be written");
    drop(wal);
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("reopen");
    wal.append(RecordKind::Noop, 1)
        .expect("append after reopen");
    wal.close().expect("close");
}

/// F-04 (WAL side): `compact_before` must surface a failed
/// directory sync after segment deletion instead of silently
/// reporting the purge durable.
#[test]
fn f04_compact_before_surfaces_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 64,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    for _ in 0..4 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    crate::partition::set_sync_dir_fault(true);
    let res = wal.compact_before(3);
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "compact_before must fail when the post-deletion dir sync fails"
    );
    wal.close().expect("close");
}

// --- #405 step 2: durable WAL BASE header -------------------------

fn base_cfg(segment_bytes: u64) -> WalConfig {
    WalConfig {
        segment_bytes,
        sync: WalSync::Always,
    }
}

#[test]
fn base_header_roundtrip_and_refusals_405_2() {
    let live = WalBase {
        seq: 5,
        term: 2,
        leader: 9,
        resetting: false,
    };
    assert_eq!(WalBase::parse(&live.serialize()).expect("parse"), live);
    let resetting = WalBase {
        resetting: true,
        ..live
    };
    assert_eq!(
        WalBase::parse(&resetting.serialize()).expect("parse resetting"),
        resetting
    );
    // CRC tamper refuses.
    let tampered = live.serialize().replace("base_seq=5", "base_seq=6");
    assert!(
        WalBase::parse(&tampered).is_err(),
        "crc mismatch must refuse"
    );
    // Unknown field refuses even with a valid CRC over the body.
    let body = "# esuyo-wal-base v1\nbase_seq=5\nbase_term=2\nbase_leader=9\nstate=live\nextra=1\n";
    let forged = format!("{body}crc={:08x}\n", crc32c(body.as_bytes()));
    assert!(
        WalBase::parse(&forged).is_err(),
        "unknown field must refuse"
    );
    println!("405-2 base header parse cases N=4 (live, resetting, crc, unknown)");
}

#[test]
fn base_header_created_on_first_open_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
    assert_eq!(wal.wal_base(), (0, 0, 0), "genesis base");
    assert_eq!(
        read_base_header(dir.path()).expect("read"),
        Some(WalBase {
            seq: 0,
            term: 0,
            leader: 0,
            resetting: false
        })
    );
    wal.append_with_leader(RecordKind::Noop, 1, 3)
        .expect("append");
    wal.close().expect("close");
    let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen");
    assert_eq!(wal.wal_base(), (0, 0, 0));
    assert_eq!(wal.first_seq(), 1);
    println!("405-2 genesis base cases N=2 (create, reopen)");
}

/// The regression this step exists for: reset, stop BEFORE the
/// first post-reset append, restart. Pre-#405 the reopened WAL
/// floored at seq 1 and the leader's `base + 1` entry gap-fataled
/// (the shape the three startup repairs papered over).
#[test]
fn reset_to_survives_restart_with_empty_wal_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
        for _ in 0..3 {
            wal.append_with_leader(RecordKind::Noop, 7, 3)
                .expect("append");
        }
        wal.reset_to(100, 7, 3).expect("reset");
        wal.close().expect("close");
    }
    let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen");
    assert_eq!(wal.wal_base(), (100, 7, 3), "base exact from header");
    assert_eq!(wal.first_seq(), 101);
    assert_eq!(wal.next_seq(), 101);
    assert_eq!(wal.last_seq(), 100);
    let rec = wal
        .append_with_leader(RecordKind::Noop, 7, 3)
        .expect("append at base+1 after restart");
    assert_eq!(rec.seq, 101);
    println!("405-2 reset-restart cases N=1 (empty WAL reopens at base 100)");
}

#[test]
fn compact_before_writes_exact_base_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
    for seq in 1..=18u64 {
        let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
        wal.append_with_leader(RecordKind::Noop, term, leader)
            .expect("append");
    }
    let infos = wal.segment_infos();
    assert!(infos.len() >= 3, "need several segments: {infos:?}");
    let new_first = infos[1].0;
    let base_seq = new_first - 1;
    let (expect_term, expect_leader) = wal
        .term_leader_at(base_seq)
        .expect("frame at new base still indexed");
    wal.compact_before(new_first).expect("compact");
    assert_eq!(wal.wal_base(), (base_seq, expect_term, expect_leader));
    assert_eq!(wal.first_seq(), new_first);
    assert!(
        !dir.path().join(segment_name(infos[0].0)).exists(),
        "dropped segment unlinked"
    );
    wal.close().expect("close");
    let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen");
    assert_eq!(
        wal.wal_base(),
        (base_seq, expect_term, expect_leader),
        "base exact after reopen for non-empty compacted WAL"
    );
    assert_eq!(wal.first_seq(), new_first);
    assert!(wal.read_at(base_seq).expect("read").is_none());
    assert!(wal.read_at(new_first).expect("read").is_some());
    println!("405-2 compact-base cases N=18 appends, base_seq={base_seq}");
}

/// Review #463 regression: `before_seq` at/past the active
/// segment's last seq puts the active segment in `to_delete`
/// too, but the unlink loop always retains it — the new base
/// must be derived from the RETAINED segments (active included)
/// and published before any unlink, or the next open refuses
/// the directory (`first_seq - 1 != base_seq`). The Raft purge
/// reaches this shape when applied == last_seq
/// (before == last+1).
#[test]
fn compact_before_past_active_last_advances_base_405_2() {
    for trial in 0..3u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        // trial 2: a single segment only (no sealed segments).
        let n = if trial == 2 { 3 } else { 14 };
        for seq in 1..=n {
            let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
            wal.append_with_leader(RecordKind::Noop, term, leader)
                .expect("append");
        }
        let infos = wal.segment_infos();
        let active_first = infos.last().expect("active segment").0;
        let expect_base = active_first - 1;
        let (expect_term, expect_leader) = if expect_base == 0 {
            (0, 0)
        } else {
            wal.term_leader_at(expect_base)
                .expect("frame at retained base still indexed")
        };
        let last = wal.last_seq();
        let before = match trial {
            0 => last + 1,
            1 => u64::MAX - 1,
            _ => last + 1,
        };
        wal.compact_before(before)
            .expect("compact past active last");
        assert_eq!(
            wal.wal_base(),
            (expect_base, expect_term, expect_leader),
            "trial {trial}: base advanced to retained active segment"
        );
        assert_eq!(wal.first_seq() - 1, wal.wal_base().0, "trial {trial}");
        assert_eq!(wal.first_seq(), active_first, "trial {trial}");
        for (f, _, _) in &infos[..infos.len() - 1] {
            assert!(
                !dir.path().join(segment_name(*f)).exists(),
                "trial {trial}: sealed segment {f} unlinked"
            );
        }
        assert!(
            dir.path().join(segment_name(active_first)).exists(),
            "trial {trial}: active segment retained"
        );
        // Review #466: the LIVE Wal must still serve the retained
        // frames immediately after the compaction (no restart):
        // the in-memory index trims to the durable floor, never
        // to the requested before_seq.
        let live_last = wal
            .read_at(last)
            .expect("live read_at(last) after compact past active");
        assert!(
            live_last.is_some(),
            "trial {trial}: live last frame retained"
        );
        let (lt, ll) = if last <= 9 { (1, 3) } else { (2, 4) };
        assert_eq!(
            wal.term_leader_at(last),
            Some((lt, ll)),
            "trial {trial}: live term/leader at last"
        );
        assert!(
            wal.read_at(active_first)
                .expect("live read_at(first)")
                .is_some(),
            "trial {trial}: live first retained frame readable"
        );
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen after compact");
        assert_eq!(wal.wal_base(), (expect_base, expect_term, expect_leader));
        assert_eq!(wal.first_seq(), active_first);
        assert_eq!(wal.last_seq(), last);
        assert!(wal.read_at(last).expect("read").is_some());
        let rec = wal
            .append_with_leader(RecordKind::Noop, 2, 4)
            .expect("append after reopen");
        assert_eq!(rec.seq, last + 1);
    }
    println!("405-2 compact-past-active cases N=3 (last+1, beyond, single-segment)");
}

/// Review #466 boundary matrix (live process, no restart):
/// every `before_seq` boundary — first, last, last+1, far
/// beyond — leaves the live Wal serving exactly the retained
/// frames, with `first_seq - 1 == base_seq` in memory and
/// after reopen. Before the fix, the past-active boundaries
/// trimmed the live index to `before_seq` and `read_at(last)`
/// returned LogGap on frames still on disk.
#[test]
fn compact_before_boundaries_keep_live_index_405_2() {
    // (trial name, before selector)
    for trial in 0..5u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        for seq in 1..=14u64 {
            let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
            wal.append_with_leader(RecordKind::Noop, term, leader)
                .expect("append");
        }
        let infos = wal.segment_infos();
        let first_seg_first = infos[0].0;
        let second_seg_first = infos[1].0;
        let active_first = infos.last().expect("active").0;
        let last = wal.last_seq();
        let before = match trial {
            0 => first_seg_first,  // boundary: first
            1 => second_seg_first, // boundary: first sealed drop
            2 => last,             // boundary: last
            3 => last + 1,         // boundary: last+1 (past active)
            _ => u64::MAX - 1,     // boundary: far beyond
        };
        wal.compact_before(before).expect("compact at boundary");
        // Live-process invariants at every boundary.
        assert_eq!(wal.first_seq() - 1, wal.wal_base().0, "trial {trial}");
        assert_eq!(wal.last_seq(), last, "trial {trial}");
        let live = wal.read_at(last).expect("live read_at(last) at boundary");
        assert!(live.is_some(), "trial {trial}: live last retained");
        assert_eq!(
            wal.term_leader_at(last),
            Some((2, 4)),
            "trial {trial}: live identity at last"
        );
        assert!(
            wal.read_at(wal.first_seq())
                .expect("live read_at(first_seq)")
                .is_some(),
            "trial {trial}: live first retained readable"
        );
        if trial >= 3 {
            // Past-active boundaries: nothing at/above the
            // retained floor may be lost from the live index,
            // and the floor is the active segment's first seq.
            assert_eq!(wal.first_seq(), active_first, "trial {trial}");
            assert_eq!(wal.wal_base(), (active_first - 1, 2, 4), "trial {trial}");
        }
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen at boundary");
        assert_eq!(
            wal.first_seq() - 1,
            wal.wal_base().0,
            "trial {trial} reopen"
        );
        assert_eq!(wal.last_seq(), last, "trial {trial} reopen");
        assert!(wal.read_at(last).expect("read").is_some());
    }
    println!("405-2 compact boundaries live-index cases N=5 (first, sealed, last, last+1, far)");
}

/// Review #463 kill stages for the past-active shape: crash
/// after the header-first write, before/within the unlinks —
/// the reopen must sweep to the retained segment and verify.
#[test]
fn compact_past_active_header_first_crash_windows_reopen_405_2() {
    for stage in 0..2u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let (active_first, expect_base, expect_term, expect_leader, first_seg);
        {
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            for seq in 1..=14u64 {
                let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
                wal.append_with_leader(RecordKind::Noop, term, leader)
                    .expect("append");
            }
            let infos = wal.segment_infos();
            active_first = infos.last().expect("active").0;
            first_seg = infos[0].0;
            expect_base = active_first - 1;
            let tl = wal
                .term_leader_at(expect_base)
                .expect("frame at retained base");
            expect_term = tl.0;
            expect_leader = tl.1;
            wal.close().expect("close");
        }
        // Stage 0: crash after header write, before any unlink.
        // Stage 1: crash after the first sealed unlink.
        write_live_base_header(dir.path(), expect_base, expect_term, expect_leader)
            .expect("write advanced header");
        if stage == 1 {
            std::fs::remove_file(dir.path().join(segment_name(first_seg)))
                .expect("unlink first sealed segment");
        }
        let wal =
            Wal::open(dir.path(), base_cfg(200)).expect("reopen sweeps to retained active segment");
        assert_eq!(wal.wal_base(), (expect_base, expect_term, expect_leader));
        assert_eq!(wal.first_seq(), active_first);
        assert_eq!(wal.last_seq(), 14);
        assert!(wal.read_at(14).expect("read").is_some());
        let remaining = wal_segment_files(dir.path());
        assert_eq!(remaining.len(), 1, "stage {stage}: only active retained");
    }
    println!("405-2 past-active crash windows N=2 (post-header, mid-unlink)");
}

/// Crash between the compaction header write and the unlinks:
/// segments at/below the base are swept at open.
#[test]
fn open_sweeps_segments_at_or_below_base_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (seg1_first, seg1_last, term, leader);
    {
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        for _ in 0..12 {
            wal.append_with_leader(RecordKind::Noop, 4, 6)
                .expect("append");
        }
        let infos = wal.segment_infos();
        seg1_first = infos[0].0;
        seg1_last = infos[0].1;
        let tl = wal.term_leader_at(seg1_last).expect("frame");
        term = tl.0;
        leader = tl.1;
        wal.close().expect("close");
    }
    // Simulate the crash window: header advanced, unlink not done.
    write_live_base_header(dir.path(), seg1_last, term, leader).expect("write header");
    assert!(dir.path().join(segment_name(seg1_first)).exists());
    let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen sweeps");
    assert!(
        !dir.path().join(segment_name(seg1_first)).exists(),
        "segment at/below base swept at open"
    );
    assert_eq!(wal.wal_base(), (seg1_last, term, leader));
    assert_eq!(wal.first_seq(), seg1_last + 1);
    assert!(wal.read_at(seg1_last + 1).expect("read").is_some());
    println!("405-2 sweep cases N=1 (seg1 last={seg1_last} swept)");
}

/// Crash after the resetting header (reset_to commit point),
/// before the segment sweep: open completes the reset.
#[test]
fn open_resolves_resetting_header_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
        for _ in 0..6 {
            wal.append_with_leader(RecordKind::Noop, 2, 5)
                .expect("append");
        }
        wal.close().expect("close");
    }
    write_base_header(
        dir.path(),
        WalBase {
            seq: 6,
            term: 2,
            leader: 5,
            resetting: true,
        },
    )
    .expect("write resetting");
    assert!(!wal_segment_files(dir.path()).is_empty());
    let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen resolves");
    assert_eq!(wal.wal_base(), (6, 2, 5));
    assert_eq!(wal.first_seq(), 7);
    assert_eq!(wal.last_seq(), 6);
    assert!(wal_segment_files(dir.path()).is_empty(), "all swept");
    let text = std::fs::read_to_string(dir.path().join(WAL_BASE_FILE)).expect("read");
    assert!(text.contains("state=live"), "header rewritten live: {text}");
    let rec = wal
        .append_with_leader(RecordKind::Noop, 2, 5)
        .expect("append at base+1");
    assert_eq!(rec.seq, 7);
    println!("405-2 resetting-resolve cases N=1 (base 6)");
}

fn wal_segment_files(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .expect("read dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "seg"))
        .collect()
}

#[test]
fn missing_or_corrupt_base_refuses_open_405_2() {
    // Missing header with segments present: refuse, segments intact.
    let dir = tempfile::tempdir().expect("tempdir");
    let seg_bytes;
    {
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
        wal.append(RecordKind::Noop, 1).expect("append");
        wal.close().expect("close");
        seg_bytes = std::fs::read(dir.path().join(segment_name(1))).expect("seg");
        std::fs::remove_file(dir.path().join(WAL_BASE_FILE)).expect("remove BASE");
    }
    let err = match Wal::open(dir.path(), base_cfg(4096)) {
        Ok(_) => panic!("missing BASE with segments must refuse"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("BASE"),
        "refusal names BASE: {err}"
    );
    assert_eq!(
        std::fs::read(dir.path().join(segment_name(1))).expect("seg after"),
        seg_bytes,
        "segments byte-identical after refusal"
    );
    // Corrupt CRC refuses before any segment is touched.
    let dir2 = tempfile::tempdir().expect("tempdir");
    {
        let wal = Wal::open(dir2.path(), base_cfg(4096)).expect("open2");
        wal.append(RecordKind::Noop, 1).expect("append");
        wal.close().expect("close");
        let text = std::fs::read_to_string(dir2.path().join(WAL_BASE_FILE)).expect("read");
        std::fs::write(
            dir2.path().join(WAL_BASE_FILE),
            text.replace("base_seq=0", "base_seq=9"),
        )
        .expect("tamper");
    }
    let err = match Wal::open(dir2.path(), base_cfg(4096)) {
        Ok(_) => panic!("corrupt BASE crc must refuse"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("crc"),
        "refusal names the CRC: {err}"
    );
    println!("405-2 missing/corrupt BASE cases N=2 (missing, crc)");
}

#[test]
fn base_invariant_violation_refuses_open_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        for _ in 0..12 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        wal.close().expect("close");
    }
    // Hand-delete the head segment: first-1 (genesis 0) no longer
    // matches the retained head — refuse instead of guessing.
    let mut segs = wal_segment_files(dir.path());
    segs.sort();
    assert!(segs.len() > 1);
    std::fs::remove_file(&segs[0]).expect("delete head segment");
    let err = match Wal::open(dir.path(), base_cfg(200)) {
        Ok(_) => panic!("base invariant violation must refuse"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("BASE"),
        "refusal names BASE: {err}"
    );
    println!("405-2 invariant-violation cases N=1");
}

#[test]
fn truncate_down_to_base_never_moves_base_405_2() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base;
    {
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        for _ in 0..12 {
            wal.append_with_leader(RecordKind::Noop, 3, 7)
                .expect("append");
        }
        let new_first = wal.segment_infos()[1].0;
        wal.compact_before(new_first).expect("compact");
        base = wal.wal_base();
        assert_eq!(base.0, new_first - 1);
        wal.truncate_after(base.0).expect("truncate down to base");
        assert_eq!(wal.wal_base(), base, "truncation never moves base");
        assert_eq!(wal.first_seq(), base.0 + 1);
        assert_eq!(wal.last_seq(), base.0);
        // Below-base truncate clamps to the same state.
        wal.truncate_after(0).expect("truncate below base clamps");
        assert_eq!(wal.wal_base(), base);
        assert_eq!(wal.last_seq(), base.0);
        wal.close().expect("close");
    }
    let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen");
    assert_eq!(wal.wal_base(), base);
    let rec = wal
        .append_with_leader(RecordKind::Noop, 3, 7)
        .expect("append at base+1");
    assert_eq!(rec.seq, base.0 + 1);
    println!("405-2 truncate-to-base cases N=2 (to base, below base)");
}

/// F-12: `Wal::close` must report a failed final sync instead
/// of returning `Ok` while the tail is not durable.
#[test]
fn f12_close_surfaces_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    wal.append(RecordKind::Noop, 1).expect("append 1");
    wal.set_fault_fsync(true);
    let _ = wal.append(RecordKind::Noop, 1); // written, sync fails
    let res = wal.close();
    wal.set_fault_fsync(false);
    assert!(res.is_err(), "close must surface the failed final sync");
}

/// F-13: frame-length conversion must error at the 2^32
/// boundary instead of truncating.
#[test]
fn f13_frame_len_checked_boundary() {
    assert_eq!(checked_frame_len(0).expect("zero"), 4);
    assert_eq!(
        checked_frame_len(u32::MAX as usize - 4).expect("max"),
        u32::MAX
    );
    assert!(
        checked_frame_len(u32::MAX as usize - 3).is_err(),
        "one past the u32 frame length must error"
    );
}

/// `read_range_raw` returns exactly the stored frame bytes (the
/// same bytes `read_at` decodes), across a segment rotation,
/// stops at the first missing seq, and is empty outside the
/// retained range — the replication fetch/streamer fast path
/// relies on byte-equality with the decode path.
#[test]
fn read_range_raw_matches_read_at_across_segments() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 64,
            sync: WalSync::Batch,
        },
    )
    .expect("open wal");
    let mut expected: Vec<Vec<u8>> = Vec::new();
    for i in 0..6 {
        let rec = wal
            .append(RecordKind::Noop, 1)
            .unwrap_or_else(|_| panic!("append {i}"));
        expected.push(encode_frame_bytes(&rec).expect("encode"));
    }
    assert!(wal.segment_infos().len() > 1, "rotation must have occurred");

    let raw = wal.read_range_raw(1, 6).expect("raw range");
    assert_eq!(raw, expected, "raw frames must equal encoded frames");
    for (i, frame) in raw.iter().enumerate() {
        let decoded = wal
            .read_at(i as u64 + 1)
            .expect("read_at")
            .expect("present");
        assert_eq!(decoded.seq, i as u64 + 1);
        let raw_decoded = decode_frame_bytes(frame)
            .expect("decode raw")
            .expect("some");
        assert_eq!(
            (raw_decoded.seq, raw_decoded.term),
            (decoded.seq, decoded.term)
        );
        assert_eq!(
            encode_frame_bytes(&raw_decoded).expect("re-encode raw"),
            *frame,
            "raw frame must decode to the read_at record"
        );
    }
    // Sub-range, past-the-end stop, and empty ranges.
    assert_eq!(
        wal.read_range_raw(3, 4).expect("sub"),
        expected[2..4].to_vec()
    );
    assert_eq!(
        wal.read_range_raw(5, 99).expect("tail"),
        expected[4..].to_vec()
    );
    assert!(wal.read_range_raw(7, 9).expect("past end").is_empty());
    assert!(wal.read_range_raw(4, 3).expect("inverted").is_empty());
    wal.close().expect("close");
}

/// A frame with valid index/length but a damaged CRC (torn write
/// or bit rot after indexing) must be refused by `read_range_raw`
/// just as `read_at` + `decode_frame` refuses it. The manual
/// streamer ships raw frames verbatim, so without this check a
/// corrupt frame would reach a follower and poison it.
#[test]
fn read_range_raw_refuses_crc_damaged_frame() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path(),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::None,
        },
    )
    .expect("open wal");
    for _ in 0..3 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    // Flip a payload byte of seq 2 in place; the index entry stays.
    let (seg_first, offset, total_len) = {
        let g = wal.lock();
        let e = g.index.get(2).expect("indexed");
        (e.segment_first, e.offset, e.total_len as usize)
    };
    let path = dir.path().join(segment_name(seg_first));
    let mut bytes = fs::read(&path).expect("read segment");
    bytes[offset as usize + total_len - 1] ^= 0xFF;
    fs::write(&path, &bytes).expect("write damaged segment");

    assert!(
        wal.read_range_raw(1, 3).is_err(),
        "raw read must refuse a CRC-damaged frame"
    );
    // The decode path agrees (it never accepted the frame).
    assert!(wal.read_at(2).is_err());
    wal.close().expect("close");
}
