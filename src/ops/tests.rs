use super::*;

/// #588/#615: root-level transient temps (`.roles.tmp`,
/// `.roles.bak.tmp`, `.repl_state.tmp.<pid>.<seq>`) are writer
/// staging files, never data. `collect_tree` excludes exactly the
/// root-level names (the writers only stage at the root); a nested
/// look-alike stays listed so verify still flags stray files in
/// subdirectories, and the committed `.roles` stays listed.
#[test]
fn collect_tree_excludes_root_transient_tmps() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let live = root.join("2026.12.11/t");
    std::fs::create_dir_all(&live).unwrap();
    for name in [
        ".roles.tmp",
        ".roles.bak.tmp",
        ".repl_state.tmp.424242.0",
        ".repl_state.tmp.424242.1",
    ] {
        std::fs::write(root.join(name), b"torn").unwrap();
    }
    std::fs::write(root.join(".roles"), b"catalog").unwrap();
    std::fs::write(root.join("keep.me"), b"keep").unwrap();
    std::fs::write(live.join(".schema"), b"ts:timestamp\n").unwrap();
    std::fs::write(live.join(".roles.tmp"), b"nested stray").unwrap();
    let (_dirs, files) = backup_tree::collect_tree(root).expect("collect");
    for name in [
        ".roles.tmp",
        ".roles.bak.tmp",
        ".repl_state.tmp.424242.0",
        ".repl_state.tmp.424242.1",
    ] {
        assert!(
            !files.iter().any(|f| f == name),
            "root residue {name} listed: {files:?}"
        );
    }
    assert!(
        files.iter().any(|f| f == ".roles"),
        ".roles listed: {files:?}"
    );
    assert!(
        files.iter().any(|f| f == "keep.me"),
        "keep.me listed: {files:?}"
    );
    assert!(
        files.iter().any(|f| f == "2026.12.11/t/.roles.tmp"),
        "nested look-alike must stay listed (root-only proof): {files:?}"
    );
    eprintln!("tmpres-588 collect_tree cases examined: N=4 root tmps excluded");
}

/// #588/#615 restore side: a backup taken by an older build can
/// *list* a root transient temp in its manifest. Verify must still
/// pass it exactly as before (the manifest is the backup's truth),
/// but restore must not plant the staging file in the restored
/// tree — the destination is locked for the whole restore, so no
/// live writer can own the name there.
#[test]
fn restore_omits_manifest_listed_root_tmps_verify_unchanged() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    // Craft the old-build shape: residue files physically present
    // AND listed in the manifest with correct hashes.
    let mut manifest = read_manifest(&backup).unwrap();
    for name in [".roles.tmp", ".repl_state.tmp.424242.0"] {
        let p = backup.join(BACKUP_DATA_DIR).join(name);
        fs::write(&p, b"torn-residue").unwrap();
        let (size, crc, sha) = file_crc(&p).unwrap();
        manifest.files.push(ManifestEntry {
            rel: name.to_string(),
            size,
            crc,
            mtime_ms: 0,
            sha256: sha,
            referenced: false,
        });
        manifest.total_bytes += size;
    }
    manifest.files.sort_by(|a, b| a.rel.cmp(&b.rel));
    write_manifest(&backup, &manifest).unwrap();

    // Verify behaves as before: the crafted backup is internally
    // consistent, so plain verify still passes it.
    let report = verify_backup(&backup).expect("verify crafted backup unchanged");
    assert_eq!(report.files, manifest.files.len());

    let restored = tmp.path().join("restored");
    let rreport = restore_backup(&backup, &restored).expect("restore crafted backup");
    assert_eq!(
        rreport.files,
        manifest.files.len(),
        "report counts as before"
    );
    for name in [".roles.tmp", ".repl_state.tmp.424242.0"] {
        assert!(
            !restored.join(name).exists(),
            "restore planted residue {name} in the destination"
        );
    }
    // Every real file still landed byte-identical.
    assert_eq!(
        fs::read(restored.join("sym")).unwrap(),
        fs::read(src.join("sym")).unwrap()
    );
    eprintln!("tmpres-588 restore cases examined: N=2 manifest tmps omitted");
}

/// Round 2 (#248 review F5): backup tree walks must exclude
/// `.drop-trash-*` generations entirely, so a background reaper
/// deleting deferred trash can never race a backup/verify walk
/// (a listed-then-vanished file would fail the backup).
#[test]
fn collect_tree_excludes_drop_trash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let live = root.join("2026.12.11/t");
    let trash = root.join("2026.12.11/.drop-trash-74657374-1-0");
    std::fs::create_dir_all(&live).unwrap();
    std::fs::create_dir_all(&trash).unwrap();
    std::fs::write(live.join(".schema"), b"ts:timestamp\n").unwrap();
    std::fs::write(live.join("ts"), b"0123456789").unwrap();
    std::fs::write(trash.join(".schema"), b"ts:timestamp\n").unwrap();
    std::fs::write(trash.join("ts"), b"0123456789").unwrap();
    let (dirs, files) = backup_tree::collect_tree(root).expect("collect");
    assert!(
        files.iter().any(|f| f == "2026.12.11/t/ts"),
        "live files listed: {files:?}"
    );
    assert!(
        !dirs.iter().any(|d| d.contains(".drop-trash-"))
            && !files.iter().any(|f| f.contains(".drop-trash-")),
        "trash excluded from backup walk: dirs={dirs:?} files={files:?}"
    );
}

#[test]
fn crc32c_known_vector() {
    // CRC32C check value for "123456789" (Castagnoli).
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(crc32c(b""), 0);
    // Streaming matches one-shot and the WAL implementation.
    let mut h = Crc32c::new();
    h.update(b"1234");
    h.update(b"56789");
    assert_eq!(h.finish(), crate::repl::log::crc32c(b"123456789"));
}

/// #451 regression: a CRC-valid pre-v3 frame of the LONG form
/// (`len >= 29`, v3 flag clear) after valid v3 frames must be
/// a hard error from `archive_wal_segments` — never a silently
/// truncated archive prefix returned as `Ok`. Before the fix
/// this exact shape returned `Ok(copied=1, bytes=74)` from a
/// 107-byte source (review probe, N=1).
#[test]
fn archive_refuses_crc_valid_pre_v3_long_frame() {
    // Raw frame builders (the prefix scan checks len/CRC/seq/
    // v3 flag; it does not decode payloads).
    let frame_v3 = |seq: u64, payload: &[u8]| -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&1u64.to_le_bytes()); // term
        body.extend_from_slice(&3u64.to_le_bytes()); // leader
        body.extend_from_slice(&seq.to_le_bytes());
        body.push(1 | 0xC0); // Noop kind with v2+v3 flags
        body.extend_from_slice(payload);
        let mut out = Vec::new();
        out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
        out.extend_from_slice(&crc32c(&body).to_le_bytes());
        out.extend_from_slice(&body);
        out
    };
    // v2 long frame: term + seq + kind|0x80 + 8 payload bytes
    // (wire 33 B, len 29). Wire offset 32 = body[24] =
    // payload[7] = 0, so the v3 flag is clear.
    let frame_v2_long = |seq: u64| -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&1u64.to_le_bytes()); // term
        body.extend_from_slice(&seq.to_le_bytes());
        body.push(1 | 0x80); // Noop kind, v2 flag only
        body.extend_from_slice(&[0u8; 8]);
        let mut out = Vec::new();
        out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
        out.extend_from_slice(&crc32c(&body).to_le_bytes());
        out.extend_from_slice(&body);
        out
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let archive_dir = dir.path().join("archive");
    std::fs::create_dir_all(&wal_dir).expect("mkdir wal");
    let mut src = frame_v3(1, &[]);
    src.extend_from_slice(&frame_v3(2, &[9u8; 8]));
    src.extend_from_slice(&frame_v2_long(3));
    assert_eq!(src.len(), 33 + 41 + 33, "review-probe shape (107 B, N=1)");
    let seg_name = "00000000000000000001.seg";
    std::fs::write(wal_dir.join(seg_name), &src).expect("write seg");
    let err = archive_wal_segments(&wal_dir, &archive_dir)
        .expect_err("CRC-valid pre-v3 long frame must hard-error, not truncate");
    assert!(
        err.to_string().contains("pre-v3"),
        "error names the refusal: {err}"
    );
    assert!(
        !archive_dir.join(seg_name).exists(),
        "no truncated segment written to the archive"
    );
    // Positive control: the two v3 frames alone archive cleanly.
    let mut good = frame_v3(1, &[]);
    good.extend_from_slice(&frame_v3(2, &[9u8; 8]));
    std::fs::write(wal_dir.join(seg_name), &good).expect("rewrite v3-only seg");
    let report = archive_wal_segments(&wal_dir, &archive_dir).expect("v3-only archives");
    assert_eq!((report.copied, report.bytes), (1, 74));
    assert_eq!(
        std::fs::read(archive_dir.join(seg_name)).expect("archived seg"),
        good
    );
    // The PITR anchor scan meets the same frame: hard error,
    // not a silent "missing record" stop.
    let anchor_dir = dir.path().join("anchor-archive");
    std::fs::create_dir_all(&anchor_dir).expect("mkdir anchor archive");
    std::fs::write(anchor_dir.join(seg_name), &src).expect("write anchor seg");
    let err = archive_record_anchor(&anchor_dir, 3)
        .expect_err("anchor scan must hard-error on CRC-valid pre-v3");
    assert!(err.to_string().contains("pre-v3"), "anchor error: {err}");
    assert_eq!(
        archive_record_anchor(&anchor_dir, 1).expect("anchor before pre-v3"),
        Some((1, crc32c(&[]))),
        "anchor finds v3 record 1 before the pre-v3 frame"
    );
    // Torn-tail control: CRC-invalid tail bytes still stop the
    // prefix silently (a torn write is not an old format).
    let mut torn = good.clone();
    torn.extend_from_slice(&frame_v3(3, &[9u8; 8]));
    let last = torn.len() - 1;
    torn[last] ^= 0xFF; // break frame 3's CRC
    std::fs::write(wal_dir.join(seg_name), &torn).expect("rewrite torn seg");
    let archive_dir2 = dir.path().join("archive2");
    let report = archive_wal_segments(&wal_dir, &archive_dir2).expect("torn tail archives prefix");
    assert_eq!(
        (report.copied, report.bytes),
        (1, 74),
        "torn tail: valid prefix only, still Ok"
    );
}

/// Review-backup5 F2: backup parallelism is bounded by default
/// (half the cores, capped at 8, at least 2) instead of rayon's
/// global all-cores pool, and `ESUYO_BACKUP_THREADS` overrides
/// it within sane limits.
#[test]
fn backup_thread_count_bounds_default_and_honours_override() {
    assert_eq!(backup_thread_count(32, None), 8);
    assert_eq!(backup_thread_count(16, None), 8);
    assert_eq!(backup_thread_count(8, None), 4);
    assert_eq!(backup_thread_count(4, None), 2);
    assert_eq!(backup_thread_count(2, None), 2);
    assert_eq!(backup_thread_count(1, None), 1);
    assert_eq!(backup_thread_count(32, Some("3")), 3);
    assert_eq!(backup_thread_count(32, Some(" 5 ")), 5);
    // Invalid / zero overrides fall back to the bounded default.
    assert_eq!(backup_thread_count(8, Some("0")), 4);
    assert_eq!(backup_thread_count(8, Some("abc")), 4);
    assert_eq!(backup_thread_count(8, Some("")), 4);
    // Absurd overrides are clamped.
    assert_eq!(backup_thread_count(8, Some("999")), 64);
}

#[test]
fn statement_kind_classification() {
    assert_eq!(StatementKind::from_sql("SELECT 1"), StatementKind::Select);
    assert_eq!(
        StatementKind::from_sql("  -- hi\n INSERT INTO t VALUES (1)"),
        StatementKind::Insert
    );
    assert_eq!(
        StatementKind::from_sql("/* a /* b */ c */ create table t (x long)"),
        StatementKind::Create
    );
    assert_eq!(
        StatementKind::from_sql("WITH x AS (SELECT 1) SELECT * FROM x"),
        StatementKind::With
    );
    assert_eq!(
        StatementKind::from_sql("show esuyo_role"),
        StatementKind::Show
    );
    assert_eq!(
        StatementKind::from_sql("COPY t FROM STDIN"),
        StatementKind::Copy
    );
    assert_eq!(StatementKind::from_sql(""), StatementKind::Empty);
    assert_eq!(
        StatementKind::from_sql("  -- only a comment"),
        StatementKind::Empty
    );
    assert_eq!(
        StatementKind::from_sql("GRANT SELECT ON t TO x"),
        StatementKind::Other
    );
    assert_eq!(StatementKind::from_sql(";"), StatementKind::Other);
}

#[test]
fn registry_records_and_renders() {
    let reg = Arc::new(MetricsRegistry::new());
    reg.record_statement(StatementKind::Insert, false, Duration::from_millis(2), 3);
    reg.record_sql("SELECT 1", false, Duration::from_millis(20), 0);
    reg.record_sql("SELEC oops", true, Duration::from_secs(11), 0);
    let snap = reg.snapshot();
    assert_eq!(snap.statement(StatementKind::Insert), (1, 0));
    assert_eq!(snap.statement(StatementKind::Select), (1, 0));
    assert_eq!(snap.statement(StatementKind::Other), (0, 1));
    assert_eq!(snap.rows_ingested, 3);
    assert_eq!(snap.latency_count, 3);
    // 2ms -> bucket 0.005 (index 1), 20ms -> 0.025 (index 3), 11s -> +Inf only.
    assert_eq!(snap.latency_buckets[1], 1);
    assert_eq!(snap.latency_buckets[3], 1);

    let guard = reg.connection_guard();
    assert_eq!(reg.snapshot().connections_current, 1);
    assert_eq!(reg.snapshot().connections_total, 1);
    drop(guard);
    assert_eq!(reg.snapshot().connections_current, 0);
    assert_eq!(reg.snapshot().connections_total, 1);

    let mut msnap = MetricsSnapshot {
        stats: snap,
        health_writable: true,
        ready: true,
        role: Some("leader".to_string()),
        wal_bytes: Some(123),
        partitions: Some(2),
        sealed_partitions: Some(1),
        lag_records: Some(4),
        ..MetricsSnapshot::default()
    };
    let text = render_prometheus(&msnap);
    assert!(
        text.contains("esuyo_statements_total{kind=\"insert\",result=\"success\"} 1\n"),
        "{text}"
    );
    assert!(text.contains("esuyo_rows_ingested_total 3\n"), "{text}");
    assert!(
        text.contains("esuyo_statement_latency_seconds_bucket{le=\"+Inf\"} 3\n"),
        "{text}"
    );
    assert!(text.contains("esuyo_wal_bytes 123\n"), "{text}");
    assert!(text.contains("esuyo_replication_lag_records 4\n"), "{text}");
    // No label injection through a hostile role string.
    msnap.role = Some("leader\"\nINJECTED 1".to_string());
    let text = render_prometheus(&msnap);
    assert!(!text.contains("INJECTED 1\nesuyo"), "{text}");
    assert!(!text.contains("leader\""), "{text}");
}

#[test]
fn readiness_rules() {
    use Role::*;
    assert!(readiness(None, false, "", false));
    assert!(readiness(Some(Standalone), false, "", false));
    assert!(readiness(Some(Leader), false, "", false));
    assert!(readiness(Some(Replica), false, "", false));
    assert!(!readiness(Some(Fenced), false, "", false));
    assert!(readiness(Some(Leader), true, "leader", false));
    assert!(readiness(Some(Replica), true, "follower", false));
    assert!(!readiness(Some(Replica), true, "candidate", false));
    assert!(!readiness(Some(Replica), true, "", false));
    assert!(!readiness(Some(Leader), true, "leader", true));
    assert!(gateway_readiness(true));
    assert!(!gateway_readiness(false));
}

#[test]
fn readiness_quorum_gate_602() {
    use Role::*;
    // Fresh multi-voter leader: ready; stale leader (#602: both
    // followers gone, state still "leader"): not ready.
    assert!(readiness_with_quorum_fresh(
        Some(Leader),
        true,
        "leader",
        false,
        true
    ));
    assert!(!readiness_with_quorum_fresh(
        Some(Leader),
        true,
        "leader",
        false,
        false
    ));
    // The gate never makes a follower / non-raft / failed node
    // ready, and never blocks a follower.
    assert!(readiness_with_quorum_fresh(
        Some(Replica),
        true,
        "follower",
        false,
        false
    ));
    assert!(!readiness_with_quorum_fresh(
        Some(Replica),
        true,
        "candidate",
        false,
        true
    ));
    assert!(readiness_with_quorum_fresh(
        Some(Standalone),
        false,
        "",
        false,
        false
    ));
    assert!(!readiness_with_quorum_fresh(
        Some(Fenced),
        true,
        "leader",
        false,
        true
    ));
    assert!(!readiness_with_quorum_fresh(
        Some(Leader),
        true,
        "leader",
        true,
        true
    ));
}

#[test]
fn metrics_addr_loopback_rules() {
    let loopback: SocketAddr = "127.0.0.1:9187".parse().unwrap();
    let wildcard: SocketAddr = "0.0.0.0:9187".parse().unwrap();
    let v6_loopback: SocketAddr = "[::1]:9187".parse().unwrap();
    assert!(validate_metrics_addr(loopback, false).is_ok());
    assert!(validate_metrics_addr(v6_loopback, false).is_ok());
    assert!(validate_metrics_addr(wildcard, false).is_err());
    assert!(validate_metrics_addr(wildcard, true).is_ok());
}

#[test]
fn request_head_parsing() {
    let (m, t) = parse_request_head(b"GET /metrics?x=1 HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
    assert_eq!(m, "GET");
    assert_eq!(t, "/metrics?x=1");
    assert!(parse_request_head(b"garbage\r\n\r\n").is_none());
    assert!(parse_request_head(b"\xff\xfe binary").is_none());
}

fn write_tree(root: &Path) {
    fs::create_dir_all(root.join("2026.12.11/trades")).unwrap();
    fs::create_dir_all(root.join("empty-dir")).unwrap();
    // Writer-written dictionary (v3 per-entry CRCs, #390): a
    // legacy-format fixture would now audit-flag as unprotected.
    {
        let mut dict = crate::symbol::SymbolDictionary::open(root).unwrap();
        dict.intern("AAPL").unwrap();
        dict.intern("MSFT").unwrap();
        dict.flush().unwrap();
    }
    fs::write(
        root.join("2026.12.11/trades/.schema"),
        b"ts:timestamp\nsym:symbol\n",
    )
    .unwrap();
    fs::write(root.join("2026.12.11/trades/ts"), [1u8; 16]).unwrap();
    // The partition's SYMBOL codes file: real trees always carry
    // it beside the ts column, and the schema-presence scan
    // (round-5 HIGH A) rightly refuses a backup whose schema
    // lists a column the partition lacks.
    // 2 rows to match ts (2 × 8 bytes): the offline backup audit
    // refuses unequal column lengths, so the healthy fixture
    // must itself be length-consistent (2 × u32 symbol codes).
    fs::write(root.join("2026.12.11/trades/sym"), [0u8; 8]).unwrap();
    fs::write(root.join("2026.12.11/trades/.closed"), b"").unwrap();
}

fn tree_map(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                walk(root, &p, out);
            } else {
                let rel = p
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                // The data-dir lock file is not data.
                if rel != ".lock" {
                    out.insert(rel, fs::read(&p).unwrap());
                }
            }
        }
    }
    walk(root, root, &mut out);
    out
}

#[test]
fn backup_restore_roundtrip_and_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let before = tree_map(&src);
    assert_eq!(count_partitions(&src), (1, 1, 1));

    let backup = tmp.path().join("backup");
    let report = backup_data_dir(&src, &backup).unwrap();
    assert_eq!(report.files, before.len());
    assert!(backup.join(BACKUP_MANIFEST_NAME).is_file());
    assert!(verify_backup(&backup).is_ok());

    // Backup refuses a non-empty destination.
    assert!(backup_data_dir(&src, &backup).is_err());

    let restored = tmp.path().join("restored");
    let report = restore_backup(&backup, &restored).unwrap();
    assert_eq!(report.files, before.len());
    assert_eq!(tree_map(&restored), before);
    assert!(restored.join("empty-dir").is_dir());

    // Restore refuses a non-empty target.
    assert!(restore_backup(&backup, &restored).is_err());

    // Corruption is detected and the target is untouched.
    let victim = backup.join(BACKUP_DATA_DIR).join("sym");
    let mut bytes = fs::read(&victim).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).unwrap();
    let err = verify_backup(&backup).unwrap_err();
    assert!(err.to_string().contains("CRC"), "{err}");
    let target = tmp.path().join("should-not-exist");
    assert!(restore_backup(&backup, &target).is_err());
    assert!(!target.exists());

    // Overlapping paths are refused.
    assert!(backup_data_dir(&src, &src.join("backup")).is_err());
    assert!(restore_backup(&backup, &backup.join("data")).is_err());
}

/// Review-backup5 F4: a sealed partition whose every column
/// file was zeroed (sidecar removed/regenerated) must be
/// refused when its `.layout` still records sealed body rows —
/// never shipped as a valid empty backup. An honestly empty
/// seal (`body_rows = 0`) must NOT be refused.
#[test]
fn backup_refuses_sealed_partition_with_all_zero_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let part = src.join("2026.12.11/trades");
    fs::write(part.join("ts"), b"").unwrap();
    fs::write(part.join("sym"), b"").unwrap();

    // Sealed with rows, then every column zeroed.
    fs::write(part.join(".layout"), b"v1 0 2 00000000 00000000\n").unwrap();
    let backup = tmp.path().join("backup");
    let err = backup_data_dir(&src, &backup).unwrap_err();
    assert!(err.to_string().contains("body rows"), "{err}");
    assert!(!backup.exists(), "refused backup must not be left behind");

    // Honestly empty seal: no refusal.
    fs::write(part.join(".layout"), b"v1 0 0 00000000 00000000\n").unwrap();
    let backup2 = tmp.path().join("backup2");
    backup_data_dir(&src, &backup2).unwrap();
    assert!(verify_backup(&backup2).is_ok());
}

#[test]
fn backup_rejects_missing_source_and_extra_files() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();
    // An extra unlisted file fails verification.
    fs::write(backup.join(BACKUP_DATA_DIR).join("extra"), b"x").unwrap();
    assert!(verify_backup(&backup).is_err());
    assert!(backup_data_dir(&tmp.path().join("nope"), &tmp.path().join("b2")).is_err());
}

#[cfg(unix)]
#[test]
fn backup_refuses_symlinked_destination_inside_source() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let inside = src.join("inside-link-target");
    fs::create_dir_all(&inside).unwrap();
    let link = tmp.path().join("dest-link");
    std::os::unix::fs::symlink(&inside, &link).unwrap();
    assert!(backup_data_dir(&src, &link).is_err());
    // Nothing was written into the source tree through the link.
    assert_eq!(fs::read_dir(&inside).unwrap().count(), 0);
}

/// Hold the OS advisory lock on `<dir>/.lock` through a fresh
/// handle in this process (a second open file description
/// conflicts even in-process, unlike `Database`'s refcounted
/// same-process sharing).
fn hold_data_dir_lock(dir: &Path) -> fs::File {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(DATA_DIR_LOCK_NAME))
        .unwrap();
    file.try_lock().unwrap();
    file
}

#[test]
fn backup_and_restore_refuse_when_data_dir_locked() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    let report = backup_data_dir(&src, &backup).unwrap();
    // The lock file the backup took on the source is not data:
    // backup created `<src>/.lock`, but it was not copied.
    assert!(src.join(DATA_DIR_LOCK_NAME).is_file());
    assert!(!backup
        .join(BACKUP_DATA_DIR)
        .join(DATA_DIR_LOCK_NAME)
        .exists());
    assert_eq!(report.files, tree_map(&src).len());

    // Backup of a locked source refuses and creates nothing.
    let source_lock = hold_data_dir_lock(&src);
    let dest = tmp.path().join("backup2");
    let err = backup_data_dir(&src, &dest).unwrap_err();
    assert!(err.to_string().contains("locked"), "{err}");
    assert!(err.to_string().contains("stop"), "{err}");
    assert!(!dest.exists());
    drop(source_lock);

    // Restore into a locked (empty) target refuses and leaves
    // the target with only the lock file the holder created.
    let target = tmp.path().join("locked-target");
    fs::create_dir_all(&target).unwrap();
    let target_lock = hold_data_dir_lock(&target);
    let err = restore_backup(&backup, &target).unwrap_err();
    assert!(err.to_string().contains("locked"), "{err}");
    let names: Vec<_> = fs::read_dir(&target)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "target must be untouched: {names:?}");
    drop(target_lock);

    // Once released, both operations work again.
    assert!(backup_data_dir(&src, &dest).is_ok());
    assert!(restore_backup(&backup, &target).is_ok());
}

/// Killed-backup retry must never delete anything that is
/// not positively provenanced as this build's own staging.
/// Covers: a user directory holding only `data/` (with and
/// without a root `.lock`) refused byte-identical; the legacy
/// direct-write partial shape at the destination refused (it
/// cannot be told from user data — the user removes it);
/// a complete backup (never deleted: retry refuses, manifest
/// byte-identical); unrelated junk (refused, untouched); a
/// symlink destination (refused, link and target intact);
/// a stale destination lock file beside an absent destination
/// (does not wedge); dead-pid staging siblings WITH a valid
/// marker (swept) vs without a marker, with a mismatched
/// marker, for a different destination, or with a live pid
/// (all untouched).
#[test]
fn backup_retry_never_deletes_unprovenanced_and_sweeps_only_marked_staging() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);

    // User directory holding only data/ (exactly the shape a
    // manifest-less partial backup has): refused, and every
    // byte survives. Shape is not provenance.
    let user = tmp.path().join("bk-user");
    fs::create_dir_all(user.join(BACKUP_DATA_DIR).join("2026.12.11/trades")).unwrap();
    fs::write(
        user.join(BACKUP_DATA_DIR).join("2026.12.11/trades/px"),
        b"my important user data",
    )
    .unwrap();
    let err = backup_data_dir(&src, &user).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert!(err.to_string().contains("remove it"), "{err}");
    assert_eq!(
        fs::read(user.join(BACKUP_DATA_DIR).join("2026.12.11/trades/px")).unwrap(),
        b"my important user data",
        "a user directory must never be deleted by a backup attempt"
    );
    assert!(!user.join(BACKUP_MANIFEST_NAME).exists());

    // Same, plus a root .lock: still refused, still intact.
    let user_lock = tmp.path().join("bk-user-lock");
    fs::create_dir_all(user_lock.join(BACKUP_DATA_DIR)).unwrap();
    fs::write(
        user_lock.join(BACKUP_DATA_DIR).join("report.txt"),
        b"report",
    )
    .unwrap();
    fs::write(user_lock.join(DATA_DIR_LOCK_NAME), b"my app lock").unwrap();
    let err = backup_data_dir(&src, &user_lock).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(user_lock.join(BACKUP_DATA_DIR).join("report.txt")).unwrap(),
        b"report"
    );

    // A real complete backup, for the kept-complete check.
    let dest = tmp.path().join("bk-complete");
    backup_data_dir(&src, &dest).expect("backup to a fresh destination");
    assert!(
        !dest.join(BACKUP_STAGING_MARKER_NAME).exists(),
        "the staging marker must not survive into a published backup"
    );

    // Complete backup: retry refuses and deletes nothing.
    let before = fs::read(dest.join(BACKUP_MANIFEST_NAME)).unwrap();
    let err = backup_data_dir(&src, &dest).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(dest.join(BACKUP_MANIFEST_NAME)).unwrap(),
        before,
        "a complete backup must never be deleted by a retry"
    );
    assert!(verify_backup(&dest).is_ok());

    // Unrelated junk: refused and left byte-identical.
    let junk = tmp.path().join("bk-junk");
    fs::create_dir_all(&junk).unwrap();
    fs::write(junk.join("keep.txt"), b"user data").unwrap();
    let err = backup_data_dir(&src, &junk).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(fs::read(junk.join("keep.txt")).unwrap(), b"user data");
    assert!(!junk.join(BACKUP_DATA_DIR).exists());

    #[cfg(unix)]
    {
        // Symlink destination: refused as a symlink; the link
        // and the target tree survive byte-identical.
        let real = tmp.path().join("bk-link-real");
        fs::create_dir_all(real.join(BACKUP_DATA_DIR)).unwrap();
        fs::write(real.join(BACKUP_DATA_DIR).join("keep.txt"), b"keep me").unwrap();
        let link = tmp.path().join("bk-link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let err = backup_data_dir(&src, &link).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(
            fs::read(real.join(BACKUP_DATA_DIR).join("keep.txt")).unwrap(),
            b"keep me"
        );
        assert!(!real.join(BACKUP_MANIFEST_NAME).exists());

        // Stale lock file beside an absent destination: the
        // flock is free, so the backup succeeds (a stale lock
        // file alone never wedges a retry).
        let dest_stale = tmp.path().join("bk-stale");
        fs::write(tmp.path().join(".bk-stale.backup-lock"), b"stale lock\n").unwrap();
        backup_data_dir(&src, &dest_stale).expect("backup beside a stale lock file");
        assert!(verify_backup(&dest_stale).is_ok());

        // Dead-pid staging sibling WITH a valid marker for
        // this exact destination: swept by the retry (this
        // is the killed-run wedge fix).
        let dest_dead = tmp.path().join("bk-dead");
        let dead = tmp.path().join(".bk-dead.staging-9999999999-1");
        fs::create_dir_all(&dead).unwrap();
        fs::write(dead.join("junk"), b"x").unwrap();
        fs::write(
            dead.join(BACKUP_STAGING_MARKER_NAME),
            format!(
                "{BACKUP_STAGING_MARKER_MAGIC}\npid=9999999999\ndest={}\n",
                dest_dead.display()
            ),
        )
        .unwrap();
        backup_data_dir(&src, &dest_dead).expect("backup with marked dead staging sibling");
        assert!(!dead.exists(), "marked dead-pid staging must be swept");
        assert!(verify_backup(&dest_dead).is_ok());

        // Dead-pid staging-shaped directory WITHOUT a marker:
        // a user's hidden directory that merely looks like
        // staging. Untouched, and the backup still succeeds.
        let unmarked = tmp.path().join(".bk-unmarked.staging-9999999999-1");
        fs::create_dir_all(&unmarked).unwrap();
        fs::write(unmarked.join("precious.txt"), b"do not delete").unwrap();
        let dest_unmarked = tmp.path().join("bk-unmarked");
        backup_data_dir(&src, &dest_unmarked).expect("backup beside unmarked staging lookalike");
        assert_eq!(
            fs::read(unmarked.join("precious.txt")).unwrap(),
            b"do not delete",
            "an unmarked staging-shaped directory must never be swept"
        );
        assert!(!dest_unmarked.join(BACKUP_STAGING_MARKER_NAME).exists());
        let _ = fs::remove_dir_all(&unmarked);

        // Marker present but naming a different pid: ambiguous
        // provenance, never swept.
        let wrong_pid = tmp.path().join(".bk-wrongpid.staging-9999999999-1");
        fs::create_dir_all(&wrong_pid).unwrap();
        fs::write(wrong_pid.join("precious.txt"), b"do not delete").unwrap();
        fs::write(
            wrong_pid.join(BACKUP_STAGING_MARKER_NAME),
            format!(
                "{BACKUP_STAGING_MARKER_MAGIC}\npid=12345\ndest={}\n",
                tmp.path().join("bk-wrongpid").display()
            ),
        )
        .unwrap();
        let dest_wrong = tmp.path().join("bk-wrongpid");
        backup_data_dir(&src, &dest_wrong).expect("backup beside mismarked staging lookalike");
        assert_eq!(
            fs::read(wrong_pid.join("precious.txt")).unwrap(),
            b"do not delete",
            "a marker whose pid does not match the staging name must not be swept"
        );
        let _ = fs::remove_dir_all(&wrong_pid);

        // Live-pid staging sibling (this process), even with a
        // valid marker: untouched.
        let live = tmp
            .path()
            .join(format!(".bk-live.staging-{}-1", std::process::id()));
        fs::create_dir_all(&live).unwrap();
        fs::write(live.join("junk"), b"x").unwrap();
        fs::write(
            live.join(BACKUP_STAGING_MARKER_NAME),
            format!(
                "{BACKUP_STAGING_MARKER_MAGIC}\npid={}\ndest={}\n",
                std::process::id(),
                tmp.path().join("bk-live").display()
            ),
        )
        .unwrap();
        let dest_live = tmp.path().join("bk-live");
        backup_data_dir(&src, &dest_live).expect("backup beside live staging");
        assert!(
            live.join("junk").is_file(),
            "live staging must be untouched"
        );
        assert!(verify_backup(&dest_live).is_ok());
        let _ = fs::remove_dir_all(&live);
    }
}

/// A backup destination holding only a root `.lock` entry is
/// NOT empty: a backup never creates `<dest>/.lock` (it holds
/// the source lock and a sibling destination lock), so any
/// pre-existing entry at the destination — a regular `.lock`
/// file, a `.lock` directory, a `.lock` symlink, or `.lock`
/// beside any other entry — refuses the backup byte-identical.
/// Restore keeps its older behaviour: an empty directory whose
/// only entry is a regular `.lock` (the file `lock_for_offline`
/// itself creates) is still an empty restore target, while a
/// non-empty restore target is refused untouched.
#[test]
fn backup_destination_lone_lock_refused_restore_still_tolerates_it() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);

    // Lone regular `.lock` file: refused, byte-identical.
    let lone = tmp.path().join("bk-lone-lock");
    fs::create_dir_all(&lone).unwrap();
    fs::write(lone.join(DATA_DIR_LOCK_NAME), b"my precious lock").unwrap();
    let err = backup_data_dir(&src, &lone).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert!(err.to_string().contains("remove it yourself"), "{err}");
    assert_eq!(
        fs::read(lone.join(DATA_DIR_LOCK_NAME)).unwrap(),
        b"my precious lock",
        "a lone .lock at a backup destination must never be deleted"
    );
    assert!(!lone.join(BACKUP_MANIFEST_NAME).exists());

    // `.lock` as a directory: refused, intact.
    let lockdir = tmp.path().join("bk-lock-dir");
    fs::create_dir_all(lockdir.join(DATA_DIR_LOCK_NAME)).unwrap();
    fs::write(lockdir.join(DATA_DIR_LOCK_NAME).join("keep.txt"), b"keep").unwrap();
    let err = backup_data_dir(&src, &lockdir).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(lockdir.join(DATA_DIR_LOCK_NAME).join("keep.txt")).unwrap(),
        b"keep"
    );

    // `.lock` as a symlink: refused; link and target intact.
    #[cfg(unix)]
    {
        let linkdest = tmp.path().join("bk-lock-symlink");
        fs::create_dir_all(&linkdest).unwrap();
        let target = tmp.path().join("lock-target");
        fs::write(&target, b"target bytes").unwrap();
        std::os::unix::fs::symlink(&target, linkdest.join(DATA_DIR_LOCK_NAME)).unwrap();
        let err = backup_data_dir(&src, &linkdest).unwrap_err();
        assert!(err.to_string().contains("non-empty"), "{err}");
        assert!(linkdest
            .join(DATA_DIR_LOCK_NAME)
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(fs::read(&target).unwrap(), b"target bytes");
    }

    // `.lock` plus another entry: refused, both intact.
    let plus = tmp.path().join("bk-lock-plus");
    fs::create_dir_all(&plus).unwrap();
    fs::write(plus.join(DATA_DIR_LOCK_NAME), b"lock bytes").unwrap();
    fs::write(plus.join("keep.txt"), b"user data").unwrap();
    let err = backup_data_dir(&src, &plus).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(plus.join(DATA_DIR_LOCK_NAME)).unwrap(),
        b"lock bytes"
    );
    assert_eq!(fs::read(plus.join("keep.txt")).unwrap(), b"user data");

    // Positive control: a pre-created EMPTY directory is still a
    // valid backup destination (only entries are refused).
    let emptydest = tmp.path().join("bk-empty");
    fs::create_dir_all(&emptydest).unwrap();
    backup_data_dir(&src, &emptydest).expect("backup into an empty directory");
    assert!(verify_backup(&emptydest).is_ok());

    // Restore is unchanged: an empty directory holding only a
    // regular `.lock` is an empty restore target.
    let backup = tmp.path().join("bk-good");
    backup_data_dir(&src, &backup).expect("backup to a fresh destination");
    let rlock = tmp.path().join("restore-lone-lock");
    fs::create_dir_all(&rlock).unwrap();
    fs::write(rlock.join(DATA_DIR_LOCK_NAME), b"lock state").unwrap();
    restore_backup(&backup, &rlock).expect("restore into a directory holding only .lock");
    assert_eq!(
        fs::read(rlock.join(DATA_DIR_LOCK_NAME)).unwrap(),
        b"lock state",
        "the pre-existing restore-target lock file stays"
    );
    assert_eq!(
        fs::read(rlock.join("sym")).unwrap(),
        fs::read(src.join("sym")).unwrap(),
        "restored dictionary is byte-identical to the source"
    );

    // Restore into a non-empty directory: refused, untouched,
    // and the lock file the attempt created is removed again.
    let rnonempty = tmp.path().join("restore-nonempty");
    fs::create_dir_all(&rnonempty).unwrap();
    fs::write(rnonempty.join("keep.txt"), b"user data").unwrap();
    let err = restore_backup(&backup, &rnonempty).unwrap_err();
    assert!(err.to_string().contains("non-empty"), "{err}");
    assert_eq!(fs::read(rnonempty.join("keep.txt")).unwrap(), b"user data");
    assert!(
        !rnonempty.join(DATA_DIR_LOCK_NAME).exists(),
        "a refused restore leaves the target as found"
    );
    assert!(!rnonempty.join("sym").exists());
}

/// Recompute a manifest's end-line CRC32C from its body lines
/// (the cheap tamper a CRC-only verify cannot distinguish),
/// preserving any fifth end-line field untouched.
fn fix_manifest_end_crc(lines: &mut [String]) {
    let end_idx = lines
        .iter()
        .position(|l| l.starts_with("end\t"))
        .expect("manifest end line");
    let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
    let new_crc = crc32c(body.as_bytes());
    let mut fields: Vec<&str> = lines[end_idx].split('\t').collect();
    fields[3] = Box::leak(format!("{new_crc:08x}").into_boxed_str());
    lines[end_idx] = fields.join("\t");
}

fn read_manifest_lines(backup: &Path) -> Vec<String> {
    fs::read_to_string(backup.join(BACKUP_MANIFEST_NAME))
        .unwrap()
        .lines()
        .map(|l| l.to_string())
        .collect()
}

fn write_manifest_lines(backup: &Path, lines: &[String]) {
    fs::write(backup.join(BACKUP_MANIFEST_NAME), lines.join("\n") + "\n").unwrap();
}

#[test]
fn backup_dest_lock_refuses_second_holder() {
    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("dest");
    let first = lock_backup_dest(&dest).unwrap();
    let lock_path = backup_dest_lock_path(&dest);
    assert!(lock_path.is_file(), "sibling lock file created");
    assert_eq!(lock_path.parent(), Some(tmp.path()));
    // In-process second holder: refused, not queued.
    let err = match lock_backup_dest(&dest) {
        Ok(_) => panic!("second in-process holder must be refused"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("already in use"), "{err}");
    // Cross-process mechanics: a fresh fd on the same lock file
    // cannot take the OS lock while the first guard holds it.
    let other = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .unwrap();
    assert!(other.try_lock().is_err());
    drop(first);
    // After release the destination is lockable again.
    let again = lock_backup_dest(&dest).unwrap();
    drop(again);
}

#[test]
fn verify_reports_sha256_integrity_and_manifest_digest() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    let report = backup_data_dir(&src, &backup).unwrap();
    let manifest_bytes = fs::read(backup.join(BACKUP_MANIFEST_NAME)).unwrap();
    let want_sha = sha256_hex(&manifest_bytes);
    assert_eq!(report.manifest_sha256, want_sha);
    let verify = verify_backup(&backup).unwrap();
    assert_eq!(verify.integrity, "sha256");
    assert_eq!(verify.manifest_sha256, want_sha);
    assert!(manifest_bytes.starts_with(b"esuyo-backup\t4\n"));
}

#[test]
fn crc_only_rewrite_tamper_caught_by_manifest_digest() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    // Tamper 1 (manifest only): change a recorded mtime and fix
    // only the end-line CRC32C, leaving the recorded manifest
    // SHA-256 stale. Verify must fail on the manifest digest.
    let mut lines = read_manifest_lines(&backup);
    for line in lines.iter_mut() {
        if line.starts_with("file\t") {
            let mut fields: Vec<String> = line.split('\t').map(|s| s.to_string()).collect();
            fields[3] = "9999999999999".to_string();
            *line = fields.join("\t");
            break;
        }
    }
    fix_manifest_end_crc(&mut lines);
    write_manifest_lines(&backup, &lines);
    let err = verify_backup(&backup).unwrap_err();
    assert!(err.to_string().contains("manifest SHA-256"), "{err}");
}

#[test]
fn crc_rewrite_tamper_caught_by_per_file_sha256() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    // Flip a data byte and rewrite its recorded CRC32C (and the
    // manifest end CRC) to match, leaving the recorded SHA-256
    // stale: the exact negative control for CRC-only verify.
    let victim = backup.join(BACKUP_DATA_DIR).join("sym");
    let mut bytes = fs::read(&victim).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).unwrap();
    let new_crc = crc32c(&bytes);
    let mut lines = read_manifest_lines(&backup);
    let mut fixed = false;
    for line in lines.iter_mut() {
        if line.starts_with("file\t") && line.ends_with("\tsym") {
            let mut fields: Vec<String> = line.split('\t').map(|s| s.to_string()).collect();
            assert_eq!(fields.len(), 6, "v4 file line keeps its sha field");
            fields[1] = format!("{new_crc:08x}");
            // Also refresh the recorded manifest digest, so this
            // tamper isolates the per-file SHA-256 check (it is
            // still an unkeyed digest: a full rewrite that fixes
            // every digest is indistinguishable by construction,
            // which is why the digest is printed for pinning).
            *line = fields.join("\t");
            fixed = true;
        }
    }
    assert!(fixed, "sym file line found");
    fix_manifest_end_crc(&mut lines);
    // Refresh the end-line manifest digest over the tampered body:
    // this models the tamperer who fixes every manifest-internal
    // digest; per-file SHA-256 must still catch the data change.
    let end_idx = lines
        .iter()
        .position(|l| l.starts_with("end\t"))
        .expect("end line");
    let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
    let digest = sha256_hex(body.as_bytes());
    let mut fields: Vec<String> = lines[end_idx].split('\t').map(|s| s.to_string()).collect();
    assert_eq!(fields.len(), 5);
    fields[4] = digest;
    lines[end_idx] = fields.join("\t");
    write_manifest_lines(&backup, &lines);

    let err = verify_backup(&backup).unwrap_err();
    assert!(err.to_string().contains("SHA-256"), "{err}");
}

#[test]
fn legacy_crc_only_backup_verifies_and_restores_with_notice() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    // Downgrade the manifest to the legacy v2 shape: header 2,
    // file lines without the SHA-256 field, end line without a
    // manifest digest, end CRC recomputed. (Offline manifests
    // carry no v3-only lines to strip.)
    let mut lines = read_manifest_lines(&backup);
    lines[0] = "esuyo-backup\t2".to_string();
    for line in lines.iter_mut() {
        if line.starts_with("file\t") || line.starts_with("reffile\t") {
            let fields: Vec<&str> = line.split('\t').collect();
            assert_eq!(fields.len(), 6);
            *line = [fields[0], fields[1], fields[2], fields[3], fields[5]].join("\t");
        } else if line.starts_with("end\t") {
            let fields: Vec<&str> = line.split('\t').collect();
            *line = fields[..4].join("\t");
        }
    }
    fix_manifest_end_crc(&mut lines);
    write_manifest_lines(&backup, &lines);

    let verify = verify_backup(&backup).unwrap();
    assert_eq!(verify.integrity, "legacy_crc_only");
    assert!(!verify.manifest_sha256.is_empty());
    let restored = tmp.path().join("restored-legacy");
    let report = restore_backup(&backup, &restored).unwrap();
    assert_eq!(report.wal_seq, None);
    assert_eq!(tree_map(&restored), tree_map(&src));
}

#[test]
fn failed_restore_midway_removes_partial_tree() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    // Success into a pre-existing empty directory.
    let empty_ok = tmp.path().join("empty-ok");
    fs::create_dir_all(&empty_ok).unwrap();
    restore_backup(&backup, &empty_ok).unwrap();
    assert_eq!(tree_map(&empty_ok), tree_map(&src));

    // Failure after the first copied file, into a pre-existing
    // empty directory: the partial tree (and the lock file the
    // restore created) must be gone, leaving the directory
    // empty as found — not a half-restored tree.
    let empty = tmp.path().join("empty");
    fs::create_dir_all(&empty).unwrap();
    let err = restore_backup_inner(&backup, &empty, Some(0), false).unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    assert!(empty.is_dir());
    assert_eq!(
        fs::read_dir(&empty).unwrap().count(),
        0,
        "partial restore must be removed from a pre-existing empty dir"
    );

    // Failure into a not-yet-existing target removes it entirely.
    let missing = tmp.path().join("missing-target");
    assert!(restore_backup_inner(&backup, &missing, Some(0), false).is_err());
    assert!(!missing.exists());

    // The emptied directory is reusable for a full restore.
    assert!(restore_backup(&backup, &empty).is_ok());
    assert_eq!(tree_map(&empty), tree_map(&src));
}

#[test]
fn verify_backup_writes_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("data");
    fs::create_dir_all(&src).unwrap();
    write_tree(&src);
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).unwrap();

    let listing = |dir: &Path| -> BTreeSet<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };
    let root_before = listing(&backup);
    let data_before = listing(&backup.join(BACKUP_DATA_DIR));
    let tree_before = tree_map(&backup.join(BACKUP_DATA_DIR));

    verify_backup(&backup).unwrap();

    assert_eq!(listing(&backup), root_before);
    assert_eq!(listing(&backup.join(BACKUP_DATA_DIR)), data_before);
    assert_eq!(tree_map(&backup.join(BACKUP_DATA_DIR)), tree_before);
    // In particular, verify creates no lock file anywhere.
    assert!(!backup.join(DATA_DIR_LOCK_NAME).exists());
    assert!(!backup
        .join(BACKUP_DATA_DIR)
        .join(DATA_DIR_LOCK_NAME)
        .exists());
}
