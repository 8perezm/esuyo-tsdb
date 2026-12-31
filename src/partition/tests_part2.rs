#[test]
fn recover_delete_journals_rolls_forward_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join(date.to_string()).join("trades");
    fs::create_dir_all(&part_root).expect("partition dir");
    write_partition_rows(&part_root, 10);
    // Bitmap durable, pointer never flipped (crash after journal).
    let mut bm = DeletedBitmap::new(10);
    bm.set(3);
    bm.set(7);
    write_deleted_bitmap(&part_root, 41, bm.as_bytes()).expect("bitmap");
    let ptr = DeletedPointer::from_bitmap(
        41,
        live_generation_name(&part_root),
        current_layout_desc(&part_root).expect("layout"),
        &bm,
    );
    let journal = write_delete_journal(root, 41, "trades", date, &ptr);
    // Round-trip the framing itself.
    let parsed = journal_parse_delete(&fs::read(&journal).expect("journal bytes"));
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].txid, 41);
    assert_eq!(parsed[0].partitions[0].pointer, ptr);

    recover_delete_journals(root).expect("roll forward");
    assert!(!journal.exists(), "journal deleted after flips");
    assert_eq!(
        DeletedPointer::read_from(&part_root).expect("pointer"),
        Some(ptr.clone())
    );

    // Idempotent: a duplicate journal (crash before journal
    // delete) re-flips nothing and still completes.
    let journal = write_delete_journal(root, 41, "trades", date, &ptr);
    recover_delete_journals(root).expect("idempotent");
    assert!(!journal.exists());
    assert_eq!(
        DeletedPointer::read_from(&part_root).expect("pointer"),
        Some(ptr)
    );

    // Torn journal (truncated frame): discarded, nothing flips.
    let torn = root.join(".tx").join("delete-42");
    fs::write(&torn, b"\x10\x00\x00\x00\x00").expect("torn journal");
    let stale = DeletedPointer::from_bitmap(
        42,
        "-".into(),
        LayoutDesc::default(),
        &DeletedBitmap::new(10),
    );
    recover_delete_journals(root).expect("torn discarded");
    assert!(!torn.exists());
    assert_ne!(
        DeletedPointer::read_from(&part_root)
            .expect("pointer")
            .expect("pointer present"),
        stale
    );
}

#[test]
fn recover_delete_journals_short_bitmap_is_hard_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let date = Date::new(2026, 12, 11).expect("date");
    let part_root = root.join(date.to_string()).join("trades");
    fs::create_dir_all(&part_root).expect("partition dir");
    write_partition_rows(&part_root, 10);
    // Journal claims a 2-byte bitmap; only 1 byte is on disk.
    let mut bm = DeletedBitmap::new(10);
    bm.set(0);
    bm.set(9);
    let ptr = DeletedPointer::from_bitmap(51, "-".into(), LayoutDesc::default(), &bm);
    fs::write(
        part_root.join(deleted_bitmap_file_name(51)),
        &bm.as_bytes()[..1],
    )
    .expect("short bitmap");
    let journal = write_delete_journal(root, 51, "trades", date, &ptr);
    assert!(matches!(
        recover_delete_journals(root),
        Err(Error::CorruptColumnFile(_))
    ));
    assert!(journal.exists(), "journal survives a failed roll-forward");
    assert!(!part_root.join(DELETED_POINTER_FILE).exists());
}

#[test]
fn load_deleted_state_cached_reuses_then_reloads_on_flip() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 61, 10, &[1]);
    let first = load_deleted_state_cached(dir.path(), 10, None)
        .expect("load")
        .expect("state");
    // Unchanged pointer: the cached Arc is reused pointer-equal.
    let again = load_deleted_state_cached(dir.path(), 10, Some(&first))
        .expect("cached")
        .expect("state");
    assert!(Arc::ptr_eq(&first, &again));
    // Simulated second-writer publish: new pointer reloads.
    write_tombstone(dir.path(), 62, 10, &[1, 9]);
    let flipped = load_deleted_state_cached(dir.path(), 10, Some(&again))
        .expect("reload")
        .expect("state");
    assert!(!Arc::ptr_eq(&again, &flipped));
    assert_eq!(flipped.txid, 62);
    assert!(flipped.is_deleted(9));
    // Pointer removed: refresh yields absent.
    fs::remove_file(dir.path().join(DELETED_POINTER_FILE)).expect("remove pointer");
    assert!(load_deleted_state_cached(dir.path(), 10, Some(&flipped))
        .expect("absent")
        .is_none());
}

// ---- Compression read path (Step 1) ----

fn all_types_schema() -> Vec<ColumnDef> {
    let mk = |name: &str, ty: ColumnType, id: u32| ColumnDef {
        name: name.to_string(),
        ty,
        id,
        default: None,
        typmod: -1,
    };
    let mut schema = vec![
        mk("ts", ColumnType::Timestamp, 1),
        mk("b", ColumnType::Bool, 2),
        mk("sh", ColumnType::Short, 3),
        mk("i", ColumnType::Int, 4),
        mk("l", ColumnType::Long, 5),
        mk("r", ColumnType::Real, 6),
        mk("f", ColumnType::Float, 7),
        mk("sym", ColumnType::Symbol, 8),
        mk("n8", ColumnType::Numeric, 9),
        mk("n16", ColumnType::Numeric, 10),
        mk("u", ColumnType::Uuid, 11),
    ];
    for def in schema.iter_mut() {
        if def.name == "n8" {
            def.typmod = crate::types::encode_numeric_typmod(10, 2);
        }
        if def.name == "n16" {
            def.typmod = crate::types::encode_numeric_typmod(30, 2);
        }
    }
    schema
}

fn all_types_values() -> Vec<(String, Vec<u8>)> {
    let rows = 3000usize;
    let mut cols: Vec<(String, Vec<u8>)> = Vec::new();
    let mut bytes = |name: &str, width: usize, vals: Vec<u128>| {
        let mut out = Vec::new();
        for v in &vals {
            out.extend_from_slice(&v.to_le_bytes()[..width]);
        }
        cols.push((name.to_string(), out));
    };
    let pat = |f: &dyn Fn(usize) -> u128| -> Vec<u128> { (0..rows).map(f).collect() };
    bytes(
        "ts",
        8,
        pat(&|i| match i {
            0 => crate::types::TIMESTAMP_NULL as u64 as u128,
            1 => i64::MIN as u64 as u128,
            2 => i64::MAX as u64 as u128,
            _ => (1_700_000_000_000_000_000u64 + i as u64 * 1000) as u128,
        }),
    );
    bytes("b", 1, pat(&|i| (i % 2) as u128));
    bytes(
        "sh",
        2,
        pat(&|i| match i {
            0 => i16::MIN as u16 as u128,
            1 => i16::MAX as u128,
            _ => (i % 300) as u128,
        }),
    );
    bytes(
        "i",
        4,
        pat(&|i| match i {
            0 => i32::MIN as u32 as u128,
            _ => (i * 7 % 100_000) as u128,
        }),
    );
    bytes(
        "l",
        8,
        pat(&|i| match i {
            0 => i64::MIN as u64 as u128,
            1 => i64::MAX as u64 as u128,
            _ => (i * 12345) as u128,
        }),
    );
    bytes(
        "r",
        4,
        pat(&|i| match i {
            0 => crate::types::REAL_NULL_BITS as u128,
            1 => 0x7f80_0001,
            _ => ((i % 100) as f32 * 0.5).to_bits() as u128,
        }),
    );
    bytes(
        "f",
        8,
        pat(&|i| match i {
            0 => f64::NAN.to_bits() as u128,
            1 => 0x7ff0_0000_0000_0001,
            _ => ((i % 100) as f64 * 0.25).to_bits() as u128,
        }),
    );
    bytes(
        "sym",
        4,
        pat(&|i| match i {
            0 => crate::types::SYMBOL_NULL as u128,
            _ => (i % 50) as u128,
        }),
    );
    bytes(
        "n8",
        8,
        pat(&|i| match i {
            0 => i64::MIN as u64 as u128,
            _ => (i * 31) as u128,
        }),
    );
    bytes(
        "n16",
        16,
        pat(&|i| match i {
            0 => i128::MIN as u128,
            _ => (i * 999) as u128,
        }),
    );
    bytes(
        "u",
        16,
        pat(&|i| {
            if i == 0 {
                0
            } else {
                (i as u128) * 0x0000_0001_0000_0000_0000_0000_0001
            }
        }),
    );
    cols
}

/// Compressed generation must read byte-identically to its raw
/// twin for every fixed type incl. sentinels and NaN payloads;
/// a corrupt `.cz` payload is a hard error; decoded-cache limit
/// 0 still reads (decode without retention).
#[test]
fn compressed_generation_reads_identically_to_raw_twin() {
    let _serial = crate::compression::compress_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("trades");
    fs::create_dir_all(&root).expect("mkdir");
    let schema = all_types_schema();
    let values = all_types_values();
    for (name, bytes) in &values {
        fs::write(root.join(name), bytes).expect("write col");
    }
    fs::write(root.join(".closed"), b"").expect("closed marker");

    let date = Date::new(2026, 12, 11).expect("date");
    let mk_part = |schema: &[ColumnDef]| {
        Partition::new(root.clone(), date, "trades".to_string(), schema.to_vec())
    };
    let raw = mk_part(&schema);
    assert_eq!(raw.row_count().expect("raw rows"), 3000);
    assert_eq!(raw.int_column("i").expect("raw i")[0], i32::MIN);
    assert_eq!(
        raw.symbol_column("sym").expect("raw sym")[0],
        crate::types::SYMBOL_NULL
    );

    let suite = crate::compress::SuiteConfig {
        min_bytes: 1024,
        ..crate::compress::DEFAULT_SUITE
    };
    let outcome = crate::compression::compress_partition_dir(
        &root,
        &schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress");
    assert!(!outcome.already_compressed);

    let part = mk_part(&schema);
    assert_eq!(part.row_count().expect("compressed rows"), 3000);
    for (name, bytes) in &values {
        let got: Vec<u8> = match name.as_str() {
            "ts" => part
                .timestamp_column(name)
                .expect("ts")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "b" => part.bool_column(name).expect("b").to_vec(),
            "sh" => part
                .short_column(name)
                .expect("sh")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "i" => part
                .int_column(name)
                .expect("i")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "l" => part
                .long_column(name)
                .expect("l")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "r" => part
                .real_column(name)
                .expect("r")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "f" => part
                .float_column(name)
                .expect("f")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "sym" => part
                .symbol_column(name)
                .expect("sym")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "n8" => part
                .numeric8_column(name)
                .expect("n8")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "n16" => part
                .numeric16_column(name)
                .expect("n16")
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "u" => part
                .uuid_column(name)
                .expect("u")
                .iter()
                .flat_map(|v| v.as_bytes().to_vec())
                .collect(),
            other => panic!("unexpected column {other}"),
        };
        assert_eq!(&got, bytes, "column {name} must be bit-identical");
    }
    assert_eq!(part.uuid_column("u").expect("u")[0].as_bytes(), &[0u8; 16]);
    assert_eq!(part.numeric8_column("n8").expect("n8")[0], i64::MIN);
    assert_eq!(part.numeric16_column("n16").expect("n16")[0], i128::MIN);

    // Cache limit 0: re-reads still work (decode without retention).
    set_decoded_cache_limit(0);
    clear_decoded_cache_for_tests();
    let cold = mk_part(&schema);
    assert_eq!(cold.timestamp_column("ts").expect("cold ts").len(), 3000);
    set_decoded_cache_limit(512 * 1024 * 1024);

    // Corrupt one payload byte: that column errors loudly.
    let storage = resolve_storage_dir(&root);
    let cz = storage.join("i.cz");
    assert!(cz.is_file(), "int column should be encoded: {storage:?}");
    let mut payload = fs::read(&cz).expect("read cz");
    let mid = payload.len() / 2;
    payload[mid] ^= 0xff;
    fs::write(&cz, &payload).expect("corrupt cz");
    let corrupt_part = mk_part(&schema);
    assert!(
        matches!(
            corrupt_part.int_column("i"),
            Err(Error::CorruptColumnFile(_))
        ),
        "corrupt payload must error"
    );
}

#[test]
fn compressed_snapshot_clone_pinned_survives_template_close() {
    let _serial = crate::compression::compress_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("trades");
    fs::create_dir_all(&root).expect("mkdir");
    for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
        let mut bytes = Vec::new();
        for i in 0..3u128 {
            bytes.extend_from_slice(&i.to_le_bytes()[..width]);
        }
        fs::write(root.join(name), bytes).expect("write col");
    }
    fs::write(root.join(".closed"), b"").expect("closed marker");
    let schema = schema();
    let suite = crate::compress::SuiteConfig {
        min_bytes: 16,
        ..crate::compress::DEFAULT_SUITE
    };
    crate::compression::compress_partition_dir(
        &root,
        &schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress");
    let date = Date::new(2026, 12, 11).expect("date");
    let mut template = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
    template.pin_snapshot_state();
    let snap = template.snapshot_clone(3);
    template.close().expect("close template");
    assert_eq!(snap.timestamp_column("ts").expect("snap ts").len(), 3);
    assert_eq!(snap.row_count().expect("snap rows"), 3);
}

/// Lazy per-statement decode: pinning a snapshot must map the
/// `.cz` containers WITHOUT decoding any encoded column; a
/// snapshot decodes only the column it actually touches, and a
/// corrupt untouched column does not break reads of its siblings
/// (it errors loudly only when touched).
#[test]
fn compressed_pin_is_lazy_and_decode_is_per_column() {
    let _serial = crate::compression::compress_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("trades");
    fs::create_dir_all(&root).expect("mkdir");
    let rows = 2_000usize;
    for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
        let mut bytes = Vec::with_capacity(rows * width);
        for i in 0..rows as u128 {
            let v = if name == "px" {
                (100.0f64 + (i % 100) as f64).to_le_bytes().to_vec()
            } else {
                i.to_le_bytes()[..width].to_vec()
            };
            bytes.extend_from_slice(&v);
        }
        fs::write(root.join(name), bytes).expect("write col");
    }
    fs::write(root.join(".closed"), b"").expect("closed marker");
    let schema = schema();
    let suite = crate::compress::SuiteConfig {
        min_bytes: 16,
        ..crate::compress::DEFAULT_SUITE
    };
    crate::compression::compress_partition_dir(
        &root,
        &schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress");

    let date = Date::new(2026, 12, 11).expect("date");
    let template = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
    let plan = template
        .compression
        .plan
        .clone()
        .expect("compressed generation must carry a plan");
    let encoded: Vec<usize> = (0..schema.len()).filter(|&i| plan.is_encoded(i)).collect();
    assert!(
        encoded.len() >= 2,
        "fixture must encode >=2 columns: {encoded:?}"
    );

    // Pinning maps containers but decodes nothing.
    template.pin_snapshot_state();
    for &idx in &encoded {
        assert!(
            template.decoded[idx].get().is_none(),
            "pin must not decode column idx {idx}"
        );
        assert!(
            template.cz_mmaps[idx].get().is_some(),
            "pin must map the container for idx {idx}"
        );
    }

    // A snapshot touching only the first encoded column decodes
    // only that column.
    let snap = template.snapshot_clone(rows);
    let target = encoded[0];
    let decoded = snap
        .decoded_for_index(target)
        .expect("decode target column")
        .expect("target column is encoded");
    assert!(!decoded.is_empty());
    for &idx in &encoded[1..] {
        assert!(
            snap.decoded[idx].get().is_none(),
            "untouched encoded column idx {idx} must stay undecoded"
        );
    }

    // Corrupt an untouched sibling's payload: reads of the good
    // column still succeed; touching the corrupt one errors.
    let victim = encoded[1];
    let storage = resolve_storage_dir(&root);
    let cz = storage.join(crate::compress::cz_file_name(&crate::types::column_file_name(&schema[victim].name)));
    let mut payload = fs::read(&cz).expect("read victim cz");
    let mid = payload.len() / 2;
    payload[mid] ^= 0xff;
    fs::write(&cz, &payload).expect("corrupt victim cz");
    // Fresh handle over the corrupted generation (unique tempdir
    // path, so the process decoded cache cannot mask the flip).
    let fresh = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
    fresh.pin_snapshot_state();
    let snap2 = fresh.snapshot_clone(rows);
    assert!(
        snap2
            .decoded_for_index(target)
            .expect("good column")
            .is_some(),
        "corrupt sibling must not break the good column"
    );
    assert!(
        matches!(
            snap2.decoded_for_index(victim),
            Err(Error::CorruptColumnFile(_))
        ),
        "corrupt column must error loudly when touched"
    );
}

/// R1 for listings: a fully-encoded generation (no raw column
/// files at all) must still report rows present, and a segment
/// merge must refuse to touch it loudly.
#[test]
fn compressed_has_rows_and_segment_merge_fence() {
    let _serial = crate::compression::compress_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("trades");
    fs::create_dir_all(&root).expect("mkdir");
    let rows = 2_000usize;
    for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
        let mut bytes = Vec::with_capacity(rows * width);
        for i in 0..rows as u128 {
            let v = if name == "px" {
                100.0f64.to_le_bytes().to_vec()
            } else {
                i.to_le_bytes()[..width].to_vec()
            };
            bytes.extend_from_slice(&v);
        }
        fs::write(root.join(name), bytes).expect("write col");
    }
    fs::write(root.join(".closed"), b"").expect("closed marker");
    let schema = schema();
    let suite = crate::compress::SuiteConfig {
        min_bytes: 16,
        ..crate::compress::DEFAULT_SUITE
    };
    crate::compression::compress_partition_dir(
        &root,
        &schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress");

    let storage = resolve_storage_dir(&root);
    let plan = CompressionPlan::load(&storage, &schema)
        .expect("load plan")
        .expect("compressed plan");
    for (idx, def) in schema.iter().enumerate() {
        assert!(
            plan.is_encoded(idx),
            "fixture column {} must be encoded (no raw file)",
            def.name
        );
        assert!(
            !storage.join(&def.name).exists(),
            "encoded column {} must have no raw file",
            def.name
        );
    }
    assert!(
        partition_dir_has_rows(&root),
        "fully-encoded generation must report rows present"
    );

    let mut noop = || Ok(());
    assert!(
        matches!(
            merge_segment_into_live(&root, &schema, 9, 0, rows as u64, false, &mut noop),
            Err(Error::Unsupported(_))
        ),
        "segment merge into a compressed generation must refuse"
    );
    // The failed merge changed nothing.
    let part = Partition::new(
        root.clone(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema,
    );
    assert_eq!(part.row_count().expect("rows after refused merge"), rows);
}

// -----------------------------------------------------------------
// F3 (durability audit): `.checksums` sidecar.
// -----------------------------------------------------------------

/// Minimal raw partition dir (ts/sym/px × 2 rows) written by hand.
fn write_raw_partition(dir: &Path) -> PathBuf {
    std::fs::create_dir_all(dir).expect("mkdir");
    std::fs::write(
        dir.join("ts"),
        [1i64.to_le_bytes(), 2i64.to_le_bytes()].concat(),
    )
    .expect("ts file");
    std::fs::write(
        dir.join("sym"),
        [0u32.to_le_bytes(), 1u32.to_le_bytes()].concat(),
    )
    .expect("sym file");
    std::fs::write(
        dir.join("px"),
        [1.5f64.to_le_bytes(), 2.5f64.to_le_bytes()].concat(),
    )
    .expect("px file");
    dir.to_path_buf()
}

fn flip_file_byte(path: &Path, offset: u64) {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open");
    f.seek(SeekFrom::Start(offset)).expect("seek");
    let mut byte = [0u8; 1];
    f.read_exact(&mut byte).expect("read byte");
    f.seek(SeekFrom::Start(offset)).expect("seek back");
    f.write_all(&[byte[0] ^ 0xFF]).expect("flip byte");
}

fn column_status<'a>(report: &'a PartitionChecksumReport, name: &str) -> &'a ColumnChecksumStatus {
    &report
        .columns
        .iter()
        .find(|(n, _)| n.as_str() == name)
        .expect("column in report")
        .1
}

/// F3: a flipped byte in a checkpointed raw column file is
/// detected by the sidecar — in the report, at the recovery
/// gate, and through `recover_partition_dir`, which must
/// refuse BEFORE truncating anything. Pre-F3 dirs (no sidecar)
/// stay unverified and open exactly as before.
#[test]
fn checksums_sidecar_detects_checkpointed_bit_rot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();

    // No sidecar yet: unverified, gate passes (pre-F3 directory).
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert_eq!(report.sidecar, ChecksumsSidecarState::Absent);
    assert!(
        report
            .columns
            .iter()
            .all(|(_, s)| *s == ColumnChecksumStatus::Unverified),
        "{report:?}"
    );
    verify_partition_checksums(&part, &schema).expect("absent sidecar verifies clean");

    // Checkpoint: sidecar written, everything Ok.
    write_partition_checksums(&part, &schema).expect("write sidecar");
    assert!(part.join(CHECKSUMS_FILE).exists());
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert_eq!(report.sidecar, ChecksumsSidecarState::Present);
    assert!(
        report
            .columns
            .iter()
            .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
        "{report:?}"
    );

    // Bit rot in checkpointed px.
    flip_file_byte(&part.join("px"), 0);
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(!report.is_clean(), "{report:?}");
    assert!(matches!(
        column_status(&report, "px"),
        ColumnChecksumStatus::Mismatch { .. }
    ));
    let err = verify_partition_checksums(&part, &schema).expect_err("bit rot must refuse");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
        "{err:?}"
    );

    // Recovery refuses too, with px left byte-for-byte intact
    // (verify runs before any truncation).
    let err = recover_partition_dir(&part, &schema).expect_err("recovery must refuse");
    assert!(matches!(&err, Error::CorruptColumnFile(_)), "{err:?}");
    assert_eq!(
        std::fs::metadata(part.join("px")).expect("px meta").len(),
        16,
        "verify must precede truncation"
    );
}

/// Review-backup5 F3 regression: concurrent `.checksums`
/// publishers (detached checkpoint worker vs synchronous
/// apply-time syncs) must never steal each other's staging
/// file. With the old single fixed `.checksums.tmp` name, a
/// sibling's rename made the victim's rename fail with ENOENT
/// — and when the victim was synchronous apply, it poisoned
/// the node's apply state until restart. Hammer the writer
/// from several threads released together; every call must
/// succeed and the final sidecar must verify.
#[test]
fn checksums_concurrent_writers_never_steal_staging_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    write_partition_checksums(&part, &schema).expect("seed sidecar");

    const THREADS: usize = 4;
    const ITERS: usize = 200;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let part = part.clone();
        let schema = schema.clone();
        let barrier = std::sync::Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..ITERS {
                write_partition_checksums(&part, &schema)
                    .expect("concurrent checksums write must not fail");
            }
        }));
    }
    for h in handles {
        h.join().expect("writer thread panicked");
    }
    verify_partition_checksums(&part, &schema).expect("final sidecar verifies");
    // No in-flight staging files may be left behind by
    // successful writers.
    let leftovers: Vec<_> = std::fs::read_dir(&part)
        .expect("read_dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".checksums") && n.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "staging leftovers: {leftovers:?}");
}

/// A generation publish superseding the storage directory
/// (remove old generation, optionally recreate the name)
/// while a sidecar write is between staging and rename must
/// skip this partition, not fail with ENOENT: the synchronous
/// apply-time checkpoint propagates that error out of apply
/// and fail-stops the node. The stale sidecar must also never
/// land in a recreated directory — it certifies the old
/// generation's CRCs, and the publisher owns the new
/// generation's sidecar.
#[test]
fn checksums_write_skips_storage_removed_mid_write() {
    // Directory gone at rename time.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let victim = part.clone();
    set_checksums_pause_hook(
        part.clone(),
        Box::new(move || {
            std::fs::remove_dir_all(&victim).expect("publish removes old generation");
        }),
    );
    write_partition_checksums(&part, &schema)
        .expect("superseded storage mid-write must skip, not ENOENT");
    assert!(!part.exists(), "writer must not recreate the directory");

    // Directory removed and recreated (new generation under
    // the same name) at rename time: skip, and publish
    // nothing into the new directory.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let victim = part.clone();
    set_checksums_pause_hook(
        part.clone(),
        Box::new(move || {
            std::fs::remove_dir_all(&victim).expect("publish removes old generation");
            std::fs::create_dir_all(&victim).expect("publish recreates generation");
        }),
    );
    write_partition_checksums(&part, &schema)
        .expect("recreated storage mid-write must skip, not ENOENT");
    assert!(
        part.is_dir(),
        "recreated generation directory stays (publisher's)"
    );
    assert!(
        !part.join(CHECKSUMS_FILE).exists(),
        "stale sidecar must not be published into the new generation"
    );
}

/// #562: `storage_dir_identity` must change when a directory is
/// removed and recreated under the same name — on ext4 the
/// recreation reuses the same inode number (measured on a bench host
/// disk: ino 7747067 three recreations running), so `(dev, ino)`
/// alone compared equal and `storage_superseded` missed the new
/// generation. The birth-time component separates them. N=3
/// recreations, each also checked against the identity of the
/// directory it replaced; a live directory is never superseded.
#[cfg(unix)]
#[test]
fn storage_dir_identity_changes_on_recreate_even_if_ino_reused_562() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = dir.path().join("gen-000001");
    fs::create_dir_all(&storage).expect("storage dir");
    let mut prev = crate::partition::storage_dir_identity(&storage).expect("identity");
    assert!(
        !crate::partition::storage_superseded(&storage, Some(prev)),
        "live directory must not look superseded"
    );
    for case in 0..3 {
        // Birth timestamps may be coarse-grained; space the
        // recreations out so successive inode objects are
        // distinguishable on any filesystem clock.
        std::thread::sleep(std::time::Duration::from_millis(15));
        fs::remove_dir_all(&storage).expect("remove storage");
        fs::create_dir_all(&storage).expect("recreate storage");
        let now = crate::partition::storage_dir_identity(&storage).expect("identity");
        assert_ne!(
            now, prev,
            "case {case}: recreated directory must not reuse the identity \
             (dev={} ino={} prev={prev:?} now={now:?})",
            now.0, now.1
        );
        assert!(
            crate::partition::storage_superseded(&storage, Some(prev)),
            "case {case}: replaced directory must read as superseded"
        );
        assert!(
            !crate::partition::storage_superseded(&storage, Some(now)),
            "case {case}: recreated directory is live under its own identity"
        );
        prev = now;
    }
    eprintln!("storage_dir_identity_changes_on_recreate_even_if_ino_reused_562: N=3 recreations");
}

/// #487 round 2 (review Finding A): a genuine rename IO error on a
/// LIVE storage directory must propagate from the integrity writer
/// too — only a superseded generation may be skipped. The trusted
/// form reaches the rename (the strict form's recorded-sidecar
/// read would fail first on a `.checksums` directory). N=2 cases,
/// plus a retry after removing the blocker (no wedge).
#[test]
fn checksums_rename_io_error_propagates_on_live_storage() {
    let schema = schema();
    for case in 0..2 {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        fs::create_dir(part.join(CHECKSUMS_FILE)).expect("checksums blocker dir");
        let err = write_partition_checksums_trusted(&part, &schema).expect_err(&format!(
            "case {case}: EISDIR rename on live storage must propagate, not skip"
        ));
        eprintln!("checksums_rename_io_error_propagates case {case}: propagated {err}");
        fs::remove_dir(part.join(CHECKSUMS_FILE)).expect("remove blocker");
        let leftovers: Vec<_> = fs::read_dir(&part)
            .expect("read_dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".checksums") && n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "case {case}: staging leftovers: {leftovers:?}");
        write_partition_checksums_trusted(&part, &schema)
            .expect("retry after blocker removal must publish");
        assert!(part.join(CHECKSUMS_FILE).is_file(), "case {case}: retry published");
    }
    eprintln!("checksums_rename_io_error_propagates_on_live_storage: N=2 cases + retries");
}

/// Batch-56 round 2: ALTER replay certification must be able to
/// tell "final columns already certified by name" from "stale
/// name-set". The pre-flip stamp (#308) already wrote the
/// final-schema sidecar in the common crash cuts; a replay that
/// rewrites it unconditionally pays a full CRC re-read + temp
/// write + file fsync + rename + dir fsync per partition
/// (measured 0.5-2.0 s per fsync under load), which pushed
/// branch boots past the crashtest 30 s refusal timeout. Cases:
/// no sidecar; fresh sidecar covers; append-grown file still
/// covers BY NAME (length/CRC freshness is the checkpoint's
/// prefix-verified job, as on main); basis-name sidecar (the
/// flip-time writer's pre-rename output) does not cover.
#[test]
fn partition_checksums_cover_final_columns_detects_name_coverage() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    assert!(
        !partition_checksums_cover_final_columns(&part, &schema),
        "no sidecar yet -> must not cover"
    );
    write_partition_checksums_trusted(&part, &schema).expect("seed sidecar");
    assert!(
        partition_checksums_cover_final_columns(&part, &schema),
        "freshly written sidecar must cover"
    );
    // Append-grown column file: recorded length/CRC are stale,
    // but the name-coverage invariant (#308) still holds and
    // the checkpoint re-certifies the prefix. Cover must hold
    // so replay does not pay the rewrite's fsyncs.
    {
        use std::io::Write as _;
        let mut f = OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("open px");
        f.write_all(&[9u8; 8]).expect("append px");
    }
    assert!(
        partition_checksums_cover_final_columns(&part, &schema),
        "append-grown file still covered by name"
    );
    // Stale the #308 way: a valid-trailer sidecar written from
    // the BASIS schema (pre-rename column name), as a flip-time
    // writer would have left it.
    let basis_schema: Vec<ColumnDef> = schema
        .iter()
        .map(|c| {
            let mut c = c.clone();
            if c.name == "px" {
                c.name = "px_old".to_string();
            }
            c
        })
        .collect();
    write_partition_checksums_trusted(&part, &basis_schema).expect("seed basis sidecar");
    assert!(
        !partition_checksums_cover_final_columns(&part, &schema),
        "basis-name sidecar must not cover the final schema"
    );
    eprintln!("partition_checksums_cover_final_columns_detects_name_coverage: N=4 cases");
}

/// #487 round 2: a genuine staging-create IO error (EACCES on a
/// read-only live storage dir) must propagate from the integrity
/// writer, not be skipped as superseded.
#[cfg(unix)]
#[test]
fn checksums_create_io_error_propagates_on_live_storage() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    fs::set_permissions(&part, fs::Permissions::from_mode(0o555)).expect("chmod 0555");
    let res = write_partition_checksums(&part, &schema);
    fs::set_permissions(&part, fs::Permissions::from_mode(0o755)).expect("chmod back");
    assert!(
        res.is_err(),
        "EACCES on staging create with live storage must propagate: {res:?}"
    );
    eprintln!("checksums_create_io_error_propagates_on_live_storage: N=1 case");
}

/// F3 edges: appends past the recorded length verify by prefix
/// CRC; a file shortened after the sidecar (truncate) is hard
/// corruption at the strict gate (#536 — expectation changed with
/// this fix: shorter-than-recorded used to be skipped until the
/// next checkpoint; boot recovery alone still tolerates and
/// completes that shape); a malformed sidecar is hard corruption.
#[test]
fn checksums_sidecar_prefix_shorter_and_corrupt_cases() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    write_partition_checksums(&part, &schema).expect("write sidecar");

    // Uncheckpointed tail: third px row appended after the
    // checkpoint. Recorded prefix still matches.
    OpenOptions::new()
        .append(true)
        .open(part.join("px"))
        .expect("px open")
        .write_all(&3.5f64.to_le_bytes())
        .expect("append px row");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        matches!(
            column_status(&report, "px"),
            ColumnChecksumStatus::OkPrefix {
                recorded_len: 16,
                extra_bytes: 8
            }
        ),
        "{report:?}"
    );
    verify_partition_checksums(&part, &schema).expect("prefix-verified passes");

    // Truncate below the recorded length: checkpointed bytes
    // lost after certification. The strict gate (live open/scan,
    // presync, supersession) refuses (#536); only boot recovery
    // tolerates the shape (its reconciliation completes it).
    let f = OpenOptions::new()
        .write(true)
        .open(part.join("px"))
        .expect("px open");
    f.set_len(8).expect("truncate px");
    drop(f);
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        matches!(
            column_status(&report, "px"),
            ColumnChecksumStatus::ShorterThanRecorded {
                recorded_len: 16,
                actual_len: 8
            }
        ),
        "{report:?}"
    );
    let err = verify_partition_checksums(&part, &schema)
        .expect_err("shorter-than-recorded must refuse at the strict gate (#536)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("shorter than recorded in .checksums")),
        "{err:?}"
    );
    assert!(
        report.corruption().is_some(),
        "strict corruption verdict must name the short file: {report:?}"
    );
    assert!(
        report.recovery_corruption().is_none(),
        "recovery gate alone tolerates stale-short for completion: {report:?}"
    );
    // (The recovery gate itself is exercised end-to-end via
    // `recover_partition_dir` in the recovery tests below.)

    // Malformed sidecar: hard corruption, loud refusal.
    std::fs::write(part.join(CHECKSUMS_FILE), b"garbage\n").expect("corrupt sidecar");
    let err = verify_partition_checksums(&part, &schema).expect_err("corrupt sidecar must refuse");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("sidecar corrupt")),
        "{err:?}"
    );
}

/// #536: a sidecar that was published for a file must fail
/// closed at the strict (live open/scan) gate when the file is
/// missing or shorter than recorded, torn sidecars already
/// refuse, and the by-design unverified shapes stay open:
/// absent sidecar (never checkpointed), appends past the
/// recorded prefix, and boot recovery completing an engine-cut
/// crash window (all columns consistently cut, sidecar stale).
/// N=6 cases; the shorter/missing cases are the negative
/// controls (they passed the gate before this fix).
#[test]
fn checksums_536_recorded_missing_or_short_fails_closed() {
    let schema = schema();
    let mut n = 0usize;

    // Case 1 (negative control): recorded file deleted after
    // publication -> strict gate refuses naming the file.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("write sidecar");
    std::fs::remove_file(part.join("px")).expect("delete recorded px");
    let err = verify_partition_checksums(&part, &schema)
        .expect_err("recorded-missing must refuse (#536)");
    n += 1;
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("px") && m.contains(".checksums")),
        "case 1: {err:?}"
    );

    // Case 2 (negative control): recorded file truncated ->
    // strict gate refuses; the scan verdict (`corruption()`)
    // agrees, so live open/scan cannot serve the short file.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("write sidecar");
    let f = OpenOptions::new()
        .write(true)
        .open(part.join("ts"))
        .expect("ts open");
    f.set_len(8).expect("truncate ts below recorded");
    drop(f);
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    n += 1;
    assert!(
        matches!(&report.corruption(), Some(m) if m.contains("ts") && m.contains("shorter than recorded")),
        "case 2: {report:?}"
    );
    assert!(
        verify_partition_checksums(&part, &schema).is_err(),
        "case 2: strict gate must refuse"
    );

    // Case 3 (healthy control): no sidecar at all (never
    // checkpointed / written without one by design) still opens
    // unverified — fail-closed must not refuse healthy trees.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    n += 1;
    assert!(
        report.sidecar == ChecksumsSidecarState::Absent
            && report.corruption().is_none(),
        "case 3: absent sidecar stays unverified: {report:?}"
    );
    verify_partition_checksums(&part, &schema).expect("case 3 gate passes");

    // Case 4 (healthy control): appends past the recorded
    // prefix (crash between column write and next sidecar write)
    // still verify by prefix CRC.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("write sidecar");
    OpenOptions::new()
        .append(true)
        .open(part.join("px"))
        .expect("px open")
        .write_all(&9.5f64.to_le_bytes())
        .expect("append px row");
    n += 1;
    verify_partition_checksums(&part, &schema).expect("case 4 prefix passes");

    // Case 5 (healthy control): engine-cut crash window — every
    // column consistently cut to 1 row, sidecar stale at 2 rows.
    // Boot recovery reconciles (all counts agree at 1), completes
    // the trusted sidecar rewrite, and the strict gate is clean
    // afterwards. One-column-only truncation is recovery's
    // pre-existing torn-tail salvage and is NOT blessed here.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("write sidecar");
    for (name, len) in [("ts", 8u64), ("sym", 4), ("px", 8)] {
        let f = OpenOptions::new()
            .write(true)
            .open(part.join(name))
            .expect("col open");
        f.set_len(len).expect("engine-cut truncate");
        drop(f);
    }
    let report = recover_partition_dir(&part, &schema).expect("case 5 recovery completes");
    n += 1;
    assert_eq!(report.row_count, 1, "case 5: reconciled to the cut count");
    let after = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        after.corruption().is_none() && after.is_clean(),
        "case 5: completed sidecar verifies clean: {after:?}"
    );
    verify_partition_checksums(&part, &schema).expect("case 5 strict gate clean");

    // Case 6 (negative control): torn sidecar (valid bytes,
    // flipped trailer) refuses at the strict gate — the shape
    // that was already closed, kept as a regression pin.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    write_partition_checksums(&part, &schema).expect("write sidecar");
    let sidecar = part.join(CHECKSUMS_FILE);
    let mut bytes = std::fs::read(&sidecar).expect("read sidecar");
    let last = bytes.len() - 2;
    bytes[last] = if bytes[last] == b'0' { b'1' } else { b'0' };
    std::fs::write(&sidecar, bytes).expect("tear sidecar trailer");
    let err = verify_partition_checksums(&part, &schema)
        .expect_err("torn sidecar must refuse");
    n += 1;
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("sidecar corrupt")),
        "case 6: {err:?}"
    );

    eprintln!("checksums_536_recorded_missing_or_short_fails_closed: N={n} cases");
}

/// #382: the in-memory pre-sync watermark covers exactly the
/// sync it recorded; a shrink invalidates it, a failed pre-sync
/// never advances it (the previous entry, if any, is untouched),
/// and an empty registry (fresh process / follower) covers
/// nothing.
#[test]
fn presync_watermark_covers_and_fault_never_advances_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    let layout = LayoutDesc::default();
    // 2 rows in write_raw_partition.
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 2),
        "no entry yet: not covered"
    );
    presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
    assert!(
        live_partition_covered(&part, &schema, "-", &layout, 2),
        "recorded sync covers its apply"
    );
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 3),
        "different row count is not covered"
    );
    // Failed pre-sync (fault armed) for a different row count
    // must not advance/replace the recorded watermark.
    set_deferred_sync_fault(true);
    let err = presync_live_partition(&part, &schema, "-", &layout, 3);
    set_deferred_sync_fault(false);
    assert!(err.is_err(), "fault-armed presync must fail: {err:?}");
    assert!(
        live_partition_covered(&part, &schema, "-", &layout, 2),
        "failed presync leaves the previous watermark intact"
    );
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 3),
        "failed presync must not advance the watermark to rows=3"
    );
    // A shrink below the recorded lengths invalidates coverage.
    let f = OpenOptions::new()
        .write(true)
        .open(part.join("px"))
        .expect("px open");
    f.set_len(8).expect("truncate px");
    drop(f);
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 2),
        "shrunk column file is not covered"
    );
}

/// #507: on a saturated disk every sequential fsync wave on the
/// DELETE path costs a journal-commit wait, so presync must not
/// fsync the directories (the apply's certify + pointer flip sync
/// both before the flip is durable) and replicated bitmap staging
/// must not fsync the partition directory (the WAL record carries
/// the bytes for replay re-staging). Sync recording makes directory
/// fsyncs observable (`sync_dir` records the directory it synced);
/// the standalone staging variant is the negative control — it
/// keeps its directory fsync because the standalone journal does
/// not carry the bitmap bytes.
#[test]
fn presync_and_replicated_staging_skip_directory_fsyncs_507() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.12").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    let layout = LayoutDesc::default();

    crate::table::set_sync_recording(true);
    let _ = crate::table::take_synced_files();
    presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
    let synced_presync = crate::table::take_synced_files();
    stage_deleted_bitmap_replicated(&part, 510, &[0xff]).expect("stage replicated");
    let synced_repl = crate::table::take_synced_files();
    stage_deleted_bitmap(&part, 509, &[0xff]).expect("stage standalone");
    let synced_standalone = crate::table::take_synced_files();
    crate::table::set_sync_recording(false);

    assert!(
        live_partition_covered(&part, &schema, "-", &layout, 2),
        "presync still records its watermark without the directory fsyncs"
    );
    assert!(
        synced_presync.iter().all(|p| *p != part),
        "presync must not fsync directories (#507): {synced_presync:?}"
    );
    assert!(
        synced_repl.iter().all(|p| *p != part),
        "replicated staging must not fsync the partition directory (#507): {synced_repl:?}"
    );
    assert!(
        synced_standalone.contains(&part),
        "standalone staging keeps its directory fsync (negative control): {synced_standalone:?}"
    );
    eprintln!(
        "507 dir-fsync recording: presync={} replicated_stage={} standalone_stage={} recorded paths",
        synced_presync.len(),
        synced_repl.len(),
        synced_standalone.len()
    );
}

/// #509 (recovery-repair design): the payload rename is NOT
/// directory-synced before the pointer flip (that cost DELETE
/// +7.6% / UPDATE +5.1%, limit +2%). Power loss can therefore keep
/// the pointer rename and lose the payload rename. Boot recovery
/// must then (a) rename the surviving staged `.tmp` payload into
/// place, or (b) when no staging survived, defer the live pointer
/// to WAL replay — which rebuilds the payload from the record
/// bytes — instead of refusing to boot. Without a WAL there is
/// nothing to rebuild from and the refusal stands (negative
/// control). The publish functions themselves record no partition
/// dir sync (the zero-per-statement-cost contract).
#[test]
fn recover_missing_overlay_payload_defers_to_wal_replay_509() {
    // Deleted, no WAL: hard error (standalone behaviour unchanged).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    write_partition_rows(&part, 10);
    write_tombstone(&part, 5091, 10, &[3]);
    fs::remove_file(part.join(deleted_bitmap_file_name(5091))).expect("drop bitmap");
    assert!(!deleted_pointer_deferred(&part, 10, false));
    assert!(matches!(
        recover_deleted_pointers(&part, &schema(), false),
        Err(Error::CorruptColumnFile(_))
    ));

    // Deleted, WAL present: deferred, pointer kept byte-intact,
    // payload still absent (replay rebuilds it; recovery must not
    // invent bytes).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    write_partition_rows(&part, 10);
    write_tombstone(&part, 5091, 10, &[3]);
    fs::remove_file(part.join(deleted_bitmap_file_name(5091))).expect("drop bitmap");
    assert!(deleted_pointer_deferred(&part, 10, true));
    recover_deleted_pointers(&part, &schema(), true).expect("deferred to replay");
    assert!(part.join(DELETED_POINTER_FILE).exists(), "pointer kept");
    assert!(
        !part.join(deleted_bitmap_file_name(5091)).exists(),
        "payload left for replay to rebuild"
    );

    // Updated, no WAL: hard error.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    write_partition_rows(&part, 10);
    write_valid_live_updated(&part, 5092);
    fs::remove_file(part.join(updated_patch_file_name(5092))).expect("drop patch");
    assert!(matches!(
        recover_updated_pointers(&part, &schema(), false),
        Err(Error::CorruptColumnFile(_))
    ));

    // Updated, WAL present: deferred, pointer kept.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    write_partition_rows(&part, 10);
    write_valid_live_updated(&part, 5092);
    fs::remove_file(part.join(updated_patch_file_name(5092))).expect("drop patch");
    recover_updated_pointers(&part, &schema(), true).expect("deferred to replay");
    assert!(part.join(UPDATED_POINTER_FILE).exists(), "pointer kept");
    assert!(
        !part.join(updated_patch_file_name(5092)).exists(),
        "patch left for replay to rebuild"
    );
}

/// #509 review (tiered partitions): the WAL lives under the HOT
/// root only; a warm-tier partition root has no `wal/` beside it.
/// Deferral must be decided from the real (hot) WAL location, not
/// guessed from `<partition_root>/../../wal`. Layout here mirrors
/// the reviewer's injection: hot root carries `wal/`, the warm
/// partition (deleted payload under a live pointer) has no WAL of
/// its own. Pre-fix this hard-refuses exactly like pristine main.
#[test]
fn recover_tier_partition_defers_missing_payload_to_hot_wal_509() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("db");
    let warm = dir.path().join("db-warm");
    let part = warm.join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    fs::create_dir_all(hot.join("wal")).expect("hot wal dir");
    assert!(!warm.join("wal").exists(), "warm root has no wal (review shape)");
    write_partition_rows(&part, 10);
    write_tombstone(&part, 5099, 10, &[3]);
    fs::remove_file(part.join(deleted_bitmap_file_name(5099))).expect("drop bitmap");
    assert!(deleted_pointer_deferred(&part, 10, true));
    // The verdict is about the HOT root's WAL: with no WAL the
    // same tier partition hard-refuses (negative control).
    assert!(!deleted_pointer_deferred(&part, 10, false));
    recover_deleted_pointers(&part, &schema(), true).expect("tier partition defers to hot WAL replay");
    assert!(part.join(DELETED_POINTER_FILE).exists(), "pointer kept");
    assert!(
        !part.join(deleted_bitmap_file_name(5099)).exists(),
        "payload left for replay to rebuild"
    );

    // Updated twin on the warm root.
    let part2 = warm.join("2026.12.14").join("t");
    fs::create_dir_all(&part2).expect("part2 dir");
    write_partition_rows(&part2, 10);
    write_valid_live_updated(&part2, 5100);
    fs::remove_file(part2.join(updated_patch_file_name(5100))).expect("drop patch");
    recover_updated_pointers(&part2, &schema(), true).expect("tier updated defers to hot WAL replay");
    assert!(part2.join(UPDATED_POINTER_FILE).exists(), "pointer kept");
}

/// #509 staging-rename repair: when power loss kept the pointer
/// and lost the payload rename but the fsynced staging `.tmp`
/// survived, recovery renames it into place and validation then
/// proceeds exactly as for a synced publish — no WAL needed.
#[test]
fn recover_renames_surviving_staging_payload_509() {
    // Deleted twin (no WAL dir at all).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    write_partition_rows(&part, 10);
    write_tombstone(&part, 5093, 10, &[3]);
    let mut bm = DeletedBitmap::new(10);
    bm.set(3);
    fs::remove_file(part.join(deleted_bitmap_file_name(5093))).expect("drop final bm");
    fs::write(
        part.join(deleted_bitmap_staging_name(5093)),
        bm.as_bytes(),
    )
    .expect("stage bm tmp");
    recover_deleted_pointers(&part, &schema(), false).expect("staging repair");
    assert!(
        part.join(deleted_bitmap_file_name(5093)).is_file(),
        "staged bitmap renamed into place"
    );
    assert!(
        !part.join(deleted_bitmap_staging_name(5093)).exists(),
        "staging name consumed"
    );

    // Updated twin (no WAL dir at all).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.13").join("t");
    fs::create_dir_all(&part).expect("part dir");
    write_partition_rows(&part, 10);
    write_valid_live_updated(&part, 5094);
    fs::remove_file(part.join(updated_patch_file_name(5094))).expect("drop final patch");
    fs::write(
        part.join(updated_patch_staging_name(5094)),
        encode_updated_patches(&[]),
    )
    .expect("stage patch tmp");
    recover_updated_pointers(&part, &schema(), false).expect("staging repair");
    assert!(
        part.join(updated_patch_file_name(5094)).is_file(),
        "staged patch renamed into place"
    );
    assert!(
        !part.join(updated_patch_staging_name(5094)).exists(),
        "staging name consumed"
    );
}

/// #509 zero-per-statement-cost contract: `publish_staged_*` does
/// not fsync the partition directory (recovery repair replaced the
/// publish sync). The following pointer flip still syncs the same
/// dir (negative control, so the recording is live).
#[test]
fn publish_staged_overlay_does_not_sync_partition_dir_509() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.13").join("t");
    let part = write_raw_partition(&root);
    stage_deleted_bitmap_replicated(&part, 5095, &[0xff]).expect("stage bm");
    stage_updated_patch_file_replicated(&part, 5096, b"patch").expect("stage patch");

    crate::table::set_sync_recording(true);
    let _ = crate::table::take_synced_files();
    publish_staged_deleted_bitmap(&part, 5095, &[0xff]).expect("publish bm");
    let synced_bm = crate::table::take_synced_files();
    publish_staged_updated_patch_file(&part, 5096, b"patch").expect("publish patch");
    let synced_upd = crate::table::take_synced_files();
    let bm = DeletedBitmap::from_bytes(vec![0xff], 8).expect("bm");
    let ptr = DeletedPointer::from_bitmap(5095, "-".into(), LayoutDesc::default(), &bm);
    ptr.write_atomic(&part).expect("flip pointer");
    let synced_flip = crate::table::take_synced_files();
    crate::table::set_sync_recording(false);

    assert!(
        !synced_bm.contains(&part),
        "bitmap publish must not fsync the partition dir (#509 recovery repair): {synced_bm:?}"
    );
    assert!(
        !synced_upd.contains(&part),
        "patch publish must not fsync the partition dir (#509 recovery repair): {synced_upd:?}"
    );
    assert!(
        synced_flip.contains(&part),
        "negative control: the pointer flip syncs the same dir: {synced_flip:?}"
    );
    assert!(part.join(".del-5095.bm").exists(), "bitmap published");
    assert!(part.join(".upd-5096.bin").exists(), "patch published");
}


/// #434 reviewer case 2 through the product path: an in-place
/// segment merge (`merge_segment_into_live` with
/// `sync_live=false`, the standalone deferred-sync shape)
/// rewrites covered bytes at identical file lengths. The
/// pre-fix length-only watermark still reported covered; the
/// merge's writer-epoch bump must invalidate it. (A raw pwrite
/// bypassing every product function is outside the writer
/// model — all product writers hold the writer guard.)
#[test]
fn presync_watermark_invalidated_by_segment_merge_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    let layout = LayoutDesc::default();
    presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
    assert!(
        live_partition_covered(&part, &schema, "-", &layout, 2),
        "recorded sync covers its apply"
    );
    // Segment txid 9: one replacement row (values differ from
    // the live row 1), merged in place at start_row=1 with NO
    // live sync — exactly the deferred-sync standalone shape.
    std::fs::write(part.join(".seg-9--ts"), 99i64.to_le_bytes()).expect("seg ts");
    std::fs::write(part.join(".seg-9--sym"), 7u32.to_le_bytes()).expect("seg sym");
    std::fs::write(part.join(".seg-9--px"), 9.5f64.to_le_bytes()).expect("seg px");
    let mut noop = || Ok(());
    merge_segment_into_live(&part, &schema, 9, 1, 1, false, &mut noop).expect("merge");
    // Sanity: the rewrite really landed at identical lengths.
    let px = std::fs::read(part.join("px")).expect("read px in");
    assert_eq!(px.len(), 16, "in-place merge keeps lengths");
    assert_eq!(&px[8..16], &9.5f64.to_le_bytes(), "row 1 rewritten");
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 2),
        "#434 case 2: in-place rewritten bytes must not be covered \
             by the pre-merge watermark"
    );
}

/// #434 reviewer case 3 through the product cut: presync,
/// then `truncate_partition_tail` (the by-path rollback cut)
/// below the recorded lengths, then an extend-only regrow —
/// the INSERT append shape — back to exactly the recorded
/// lengths, still unsynced. The pre-fix length-only watermark
/// reported covered again; the cut's writer-epoch bump must
/// keep it invalidated. The `Table` twin of this cut (the
/// replicated TxCommit rollback in `sql/tx.rs`) is pinned in
/// table.rs (`presync_watermark_invalidated_by_rollback_truncate_and_append`).
#[test]
fn presync_watermark_invalidated_by_truncate_and_regrow_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    let layout = LayoutDesc::default();
    presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
    assert!(
        live_partition_covered(&part, &schema, "-", &layout, 2),
        "recorded sync covers its apply"
    );
    let kept = truncate_partition_tail(&part, &schema, 1).expect("rollback cut");
    assert_eq!(kept, 1, "cut to one row");
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 2),
        "shrunk below recorded lengths: not covered"
    );
    // Extend-only regrow to the original lengths (new values,
    // no fsync) — the shape a later INSERT append produces.
    for (name, bytes) in [
        ("ts", 99i64.to_le_bytes().to_vec()),
        ("sym", 7u32.to_le_bytes().to_vec()),
        ("px", 9.5f64.to_le_bytes().to_vec()),
    ] {
        OpenOptions::new()
            .append(true)
            .open(part.join(name))
            .expect("regrow open")
            .write_all(&bytes)
            .expect("regrow append");
    }
    assert!(
        !live_partition_covered(&part, &schema, "-", &layout, 2),
        "#434 case 3: truncate-then-regrow to the recorded lengths \
             must not resurrect coverage"
    );
}

/// #382 (sidecar alone, no manifest involved): a certified byte
/// flipped before or after the pre-sync must make the apply-time
/// sync refuse even though the watermark covers it (main's #388
/// verify-before-re-certify). The sidecar stays byte-identical;
/// restoring the byte lets a retry certify cleanly.
#[test]
fn presynced_apply_refuses_flipped_certified_byte_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    let layout = LayoutDesc::default();
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read seed sidecar");
    for flip_before_presync in [true, false] {
        if flip_before_presync {
            flip_file_byte(&part.join("px"), 0);
        }
        presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
        if !flip_before_presync {
            flip_file_byte(&part.join("px"), 0);
        }
        assert!(
            live_partition_covered(&part, &schema, "-", &layout, 2),
            "the refusal must not depend on losing coverage"
        );
        let err = sync_live_partition_presynced(&part, &schema, "-", &layout, 2)
            .expect_err("apply must refuse over a flipped certified byte");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "refusal must be the #388 prefix-CRC mismatch, got {err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar after"),
            sidecar_before,
            "refused apply leaves the sidecar untouched"
        );
        flip_file_byte(&part.join("px"), 0);
        sync_live_partition_presynced(&part, &schema, "-", &layout, 2).expect("clean retry");
    }
}

/// #388: a checkpoint must NOT re-certify already-certified
/// bytes that no longer match the recorded CRC. Flipping one
/// byte in a checkpointed column, then running any checkpoint
/// path (`write_partition_checksums`, the strict
/// `write_all_partition_checksums` behind
/// `checkpoint_applied`, `sync_live_partition` on the
/// standalone commit path), must refuse and leave the old
/// sidecar untouched so verify/recovery/backup still fail.
#[test]
fn checkpoint_refuses_to_recertify_flipped_prefix_byte() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("t");
    let part = write_raw_partition(&root);
    let schema = schema();
    crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema file");
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read seed sidecar");

    flip_file_byte(&part.join("px"), 0);

    // N=3 checkpoint paths, same refusal reason on each.
    let err = write_partition_checksums(&part, &schema)
        .expect_err("checkpoint must refuse corrupted prefix (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch") && m.contains("px")),
        "{err:?}"
    );
    let err =
        write_all_partition_checksums(dir.path()).expect_err("strict write_all (#388) must refuse");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
        "{err:?}"
    );
    let err =
        sync_live_partition(&part, &schema).expect_err("standalone sync_live (#388) must refuse");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
        "{err:?}"
    );
    // Best-effort (detached periodic) writes nothing for the
    // corrupt partition instead of blessing it.
    let written = write_all_partition_checksums_best_effort(dir.path());
    assert_eq!(
        written, 0,
        "best-effort checkpoint must skip corrupt partition"
    );

    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar after refused checkpoints"),
        sidecar_before,
        "refused checkpoints must leave the old sidecar untouched"
    );
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        matches!(
            column_status(&report, "px"),
            ColumnChecksumStatus::Mismatch { .. }
        ),
        "verify must still report the corruption: {report:?}"
    );

    // Appending a fresh row must not launder the flipped
    // prefix into a new certification either.
    OpenOptions::new()
        .append(true)
        .open(part.join("px"))
        .expect("px open")
        .write_all(&3.5f64.to_le_bytes())
        .expect("append px row");
    let err = write_partition_checksums(&part, &schema)
        .expect_err("appended tail must not launder flipped prefix (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
        sidecar_before,
        "still untouched after append+checkpoint attempt"
    );
    eprintln!(
        "checkpoint_refuses_to_recertify_flipped_prefix_byte: N=4 checkpoint attempts refused"
    );
}

/// #388: the same refusal for a flipped byte in a variable
/// blob (`<col>~var`, text-var storage), which the sidecar
/// covers alongside the offsets column file.
#[test]
fn checkpoint_refuses_to_recertify_flipped_var_blob_byte() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    assert!(schema[1].is_text_var_column());
    let mut blob: Vec<u8> = Vec::new();
    crate::types::text_var_encode(Some("aa"), &mut blob);
    crate::types::text_var_encode(Some("bb"), &mut blob);
    let offsets: Vec<u8> = [0u64, 3, 6].iter().flat_map(|o| o.to_le_bytes()).collect();
    std::fs::write(
        part.join("ts"),
        [1i64.to_le_bytes(), 2i64.to_le_bytes()].concat(),
    )
    .expect("ts file");
    std::fs::write(part.join("txt"), &offsets).expect("offsets file");
    std::fs::write(part.join("txt~var"), &blob).expect("blob file");

    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
    assert!(
        String::from_utf8_lossy(&sidecar_before).contains("txt~var"),
        "sidecar must cover the var blob"
    );

    flip_file_byte(&part.join("txt~var"), 1);
    let err = write_partition_checksums(&part, &schema)
        .expect_err("checkpoint must refuse flipped var blob (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch") && m.contains("txt~var")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar after"),
        sidecar_before,
        "var-blob refusal must leave the old sidecar untouched"
    );
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        matches!(
            column_status(&report, "txt~var"),
            ColumnChecksumStatus::Mismatch { .. }
        ),
        "{report:?}"
    );
    eprintln!("checkpoint_refuses_to_recertify_flipped_var_blob_byte: N=1 case refused");
}

/// #388: malformed sidecars, shrink below the recorded
/// length, and a recorded file gone missing must also refuse
/// re-certification (the old sidecar stays byte-for-byte, so
/// the damage remains visible to verify/backup). Engine
/// truncations are not affected: they rewrite the sidecar
/// themselves (see `engine_truncation_rewrites_sidecar`).
#[test]
fn checkpoint_refuses_malformed_sidecar_shrink_and_missing() {
    // Malformed existing sidecar.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    let schema = schema();
    std::fs::write(part.join(CHECKSUMS_FILE), b"garbage\n").expect("corrupt sidecar");
    let err = write_partition_checksums(&part, &schema)
        .expect_err("malformed sidecar must refuse re-certify (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("sidecar corrupt")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
        b"garbage\n",
        "malformed sidecar must not be overwritten by a checkpoint"
    );

    // Shrink below the recorded length.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
    let f = OpenOptions::new()
        .write(true)
        .open(part.join("px"))
        .expect("px open");
    f.set_len(8).expect("truncate px");
    drop(f);
    let err = write_partition_checksums(&part, &schema)
        .expect_err("shrunk certified file must refuse re-certify (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("shorter than recorded")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
        sidecar_before
    );

    // Recorded file missing.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
    std::fs::remove_file(part.join("px")).expect("remove px");
    let err = write_partition_checksums(&part, &schema)
        .expect_err("missing recorded file must refuse re-certify (#388)");
    assert!(
        matches!(&err, Error::CorruptColumnFile(m) if m.contains("missing")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
        sidecar_before
    );
    eprintln!("checkpoint_refuses_malformed_sidecar_shrink_and_missing: N=3 cases refused");
}

/// #388 happy paths (must keep working): append growth past
/// the recorded prefix certifies the extension; an engine
/// rollback cut (`truncate_partition_tail`) rewrites the
/// sidecar itself so the next checkpoint verifies clean; a
/// recovery truncation (torn append) likewise leaves a
/// sidecar the next checkpoint accepts.
#[test]
fn checkpoint_certifies_append_growth_and_engine_cuts() {
    // Append growth.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    let schema = schema();
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    OpenOptions::new()
        .append(true)
        .open(part.join("px"))
        .expect("px open")
        .write_all(&3.5f64.to_le_bytes())
        .expect("append px row");
    write_partition_checksums(&part, &schema)
        .expect("append growth over a verified prefix must certify (#388)");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        matches!(column_status(&report, "px"), ColumnChecksumStatus::Ok),
        "extended sidecar must cover the full file: {report:?}"
    );

    // Engine rollback cut rewrites the sidecar (trusted).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    let kept = truncate_partition_tail(&part, &schema, 1).expect("engine cut");
    assert_eq!(kept, 1);
    write_partition_checksums(&part, &schema)
        .expect("checkpoint after an engine cut must succeed (#388)");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        report
            .columns
            .iter()
            .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
        "post-cut sidecar must verify Ok: {report:?}"
    );

    // Recovery truncation of a torn append.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("t"));
    write_partition_checksums(&part, &schema).expect("seed sidecar");
    OpenOptions::new()
        .append(true)
        .open(part.join("px"))
        .expect("px open")
        .write_all(&[0xEEu8; 5])
        .expect("append torn bytes");
    recover_partition_dir(&part, &schema).expect("recover torn append");
    write_partition_checksums(&part, &schema)
        .expect("checkpoint after recovery truncation must succeed (#388)");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(
        report.is_clean(),
        "post-recovery sidecar must verify clean: {report:?}"
    );
    eprintln!("checkpoint_certifies_append_growth_and_engine_cuts: N=3 happy paths");
}

/// Perf-fix guard: CRC-ing a recorded prefix longer than the
/// file (shrank underfoot — rollback racing the DETACHED
/// checkpoint's sidecar sweep) must error, never return a CRC
/// over fewer bytes than the recorded length claims.
#[test]
fn crc32c_of_prefix_errors_on_short_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("px");
    std::fs::write(&path, b"12345678").expect("col");
    let crc = crc32c_of_prefix(&path, 8).expect("exact length");
    assert_eq!(crc, crc32c_fast(b"12345678"));
    let err = crc32c_of_prefix(&path, 16).expect_err("short file must error");
    assert!(
        err.to_string().contains("shrank"),
        "expected shrink error, got {err}"
    );
}

/// F3: `verify_data_dir` (admin verify-data) walks a data root,
/// reports the rotten partition, and modifies nothing.
#[test]
fn verify_data_dir_reports_bit_rot_without_modifying() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let part = write_raw_partition(&root.join("2026.12.11").join("t"));
    crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema file");
    write_partition_checksums(&part, &schema()).expect("write sidecar");
    flip_file_byte(&part.join("ts"), 0);

    let reports = verify_data_dir(&root).expect("walk");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].0, part);
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);
    assert!(matches!(
        column_status(&reports[0].1, "ts"),
        ColumnChecksumStatus::Mismatch { .. }
    ));
    assert_eq!(
        std::fs::metadata(part.join("ts")).expect("ts meta").len(),
        16,
        "verify-data is read-only"
    );
}

/// F-R1: missing raw column files must be reported as
/// `missing-file` even when no sidecar entry exists (an interrupted
/// DROP left `.schema` alone), and `is_clean` must be false. A
/// compressed generation legitimately omits encoded raw files.
#[test]
fn verify_reports_missing_raw_column_without_sidecar_and_skips_compressed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
    let schema = schema();
    std::fs::remove_file(part.join("px")).expect("remove px");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert_eq!(report.sidecar, ChecksumsSidecarState::Absent);
    assert_eq!(
        column_status(&report, "px"),
        &ColumnChecksumStatus::MissingFile { recorded_len: 0 }
    );
    assert!(!report.is_clean(), "{report:?}");
    // Recovery gate semantics are unchanged (corruption() only):
    assert!(report.corruption().is_none(), "{report:?}");
    verify_partition_checksums(&part, &schema).expect("gate unaffected");

    // With a sidecar that recorded bytes for the deleted file:
    std::fs::write(
        part.join("px"),
        [1.5f64.to_le_bytes(), 2.5f64.to_le_bytes()].concat(),
    )
    .expect("restore px");
    write_partition_checksums(&part, &schema).expect("sidecar");
    std::fs::remove_file(part.join("px")).expect("remove px again");
    let report = verify_partition_checksums_report(&part, &schema).expect("report");
    assert!(matches!(
        column_status(&report, "px"),
        ColumnChecksumStatus::MissingFile { recorded_len: 16 }
    ));
    assert!(!report.is_clean(), "{report:?}");
    // #536: a recorded file gone missing is hard corruption at
    // the strict gate (expectation changed with this fix: it used
    // to ride recovery's missing-file logic only); recovery's
    // gate still tolerates it for its own reconciliation.
    assert!(
        matches!(&report.corruption(), Some(m) if m.contains("recorded in .checksums")),
        "{report:?}"
    );
    assert!(
        report.recovery_corruption().is_none(),
        "recovery gate tolerates recorded-missing: {report:?}"
    );

    // Compressed generation marker: no raw column files is expected,
    // so absence is NOT reported as missing-file.
    let comp = dir.path().join("2026.12.12").join("ct");
    std::fs::create_dir_all(&comp).expect("mkdir comp");
    std::fs::write(
        comp.join(crate::compress::MANIFEST_FILE_NAME),
        b"manifest-placeholder",
    )
    .expect("manifest");
    let report = verify_partition_checksums_report(&comp, &schema).expect("report");
    assert!(
        report
            .columns
            .iter()
            .all(|(_, s)| matches!(s, ColumnChecksumStatus::Unverified)),
        "compressed generation must not flag absent raw files: {report:?}"
    );
    assert!(report.is_clean(), "{report:?}");
}

fn write_repl_state(root: &Path, applied: u64, synced: u64) {
    std::fs::write(
            root.join(".repl_state"),
            format!("mode=manual\nrole=leader\nterm=1\nnode_id=t\napplied_seq={applied}\nsynced_seq={synced}\n"),
        )
        .expect("repl state");
    // Dictionary covering `write_raw_partition`'s symbol ids 0..2
    // (writer-written so it carries the v3 per-entry CRCs, #390).
    {
        let mut dict = crate::symbol::SymbolDictionary::open(root).expect("dict open");
        dict.intern("A").expect("intern A");
        dict.intern("B").expect("intern B");
        dict.flush().expect("flush");
    }
}

fn write_wal_frames(root: &Path, records: &[crate::repl::LogRecord]) {
    let wal_dir = root.join("wal");
    std::fs::create_dir_all(&wal_dir).expect("wal dir");
    let mut bytes = Vec::new();
    for rec in records {
        bytes.extend_from_slice(&crate::repl::log::encode_frame_bytes(rec).expect("encode frame"));
    }
    std::fs::write(wal_dir.join("00000000000000000001.seg"), bytes).expect("wal segment");
    // #405 step 2: a hand-built segment dir carries its BASE
    // header (genesis base 0) like every Wal::open-created dir.
    crate::repl::log::write_live_base_header(&wal_dir, 0, 0, 0).expect("wal base header");
}

fn create_rec(seq: u64, table: &str) -> crate::repl::LogRecord {
    crate::repl::LogRecord::new(
        seq,
        1,
        crate::repl::RecordKind::CreateTable {
            name: table.to_string(),
            schema: schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    )
}

fn append_rec(seq: u64, table: &str, start_row: u64) -> crate::repl::LogRecord {
    crate::repl::LogRecord::new(
        seq,
        1,
        crate::repl::RecordKind::Append {
            table: table.to_string(),
            date: Date::new(1970, 1, 1).expect("date"),
            start_row,
            columns: vec![
                crate::types::ColumnData::Timestamp(vec![1]),
                crate::types::ColumnData::SymbolStr(vec![Some("A".to_string())]),
                crate::types::ColumnData::Float(vec![1.0]),
            ],
        },
    )
}

/// F-R1: `verify_data_dir` flags a raw partition whose physical rows
/// are BEHIND a WAL Append's `start_row` (the exact startup LogGap
/// shape), even when its sidecar column files themselves verify Ok.
/// Rewrites that can legitimately reduce rows (e.g. seal) suppress
/// the cross-check.
#[test]
fn verify_data_dir_flags_partition_behind_wal_append() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let part = root.join("1970.01.01").join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    write_raw_partition(&part); // 2 physical rows
    crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
    write_partition_checksums(&part, &schema()).expect("sidecar");
    write_repl_state(&root, 1, 1);
    // seq1 CreateTable, seq2 Append start_row=5 (> 2 physical rows).
    write_wal_frames(&root, &[create_rec(1, "t"), append_rec(2, "t", 5)]);

    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports.len(), 1);
    let report = &reports[0].1;
    assert!(
        report
            .columns
            .iter()
            .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
        "column sidecars are healthy: {report:?}"
    );
    assert_eq!(report.wal_issues.len(), 1, "{report:?}");
    assert!(
        report.wal_issues[0].contains("start_row=5")
            && report.wal_issues[0].contains("ahead of physical rows=2"),
        "{report:?}"
    );
    assert!(!report.is_clean(), "{report:?}");

    // A rewrite record (SealPartition) makes row-count reduction
    // legitimate: the cross-check is skipped (no false positive).
    let root2 = dir.path().join("db2");
    let part2 = root2.join("1970.01.01").join("t");
    std::fs::create_dir_all(&part2).expect("mkdir");
    write_raw_partition(&part2);
    crate::types::write_schema_file(&part2.join(".schema"), &schema()).expect("schema");
    write_partition_checksums(&part2, &schema()).expect("sidecar");
    write_repl_state(&root2, 2, 2);
    let seal = crate::repl::LogRecord::new(
        2,
        1,
        crate::repl::RecordKind::SealPartition {
            table: "t".to_string(),
            date: Date::new(1970, 1, 1).expect("date"),
            target_rows: None,
            expected_epoch: None,
        },
    );
    write_wal_frames(&root2, &[create_rec(1, "t"), seal, append_rec(3, "t", 5)]);
    let reports = verify_data_dir(&root2).expect("verify");
    assert_eq!(reports.len(), 1);
    assert!(
        reports[0].1.wal_issues.is_empty(),
        "sealed/rewritten partition must not be flagged: {:?}",
        reports[0].1
    );
    assert!(reports[0].1.is_clean(), "{:?}", reports[0].1);
}

/// Issue #363: DROP TABLE + CREATE TABLE of the same name. WAL
/// appends of the dropped incarnation (start_row counted against
/// the OLD partition) must not be judged against the new
/// incarnation's physical files. The new incarnation's own
/// appends still are: truncating a column file of the live
/// partition must still fail verification (negative control).
#[test]
fn verify_data_dir_ignores_dropped_incarnation_appends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let part = root.join("1970.01.01").join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    write_raw_partition(&part); // 2 physical rows (new incarnation)
    crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
    write_partition_checksums(&part, &schema()).expect("sidecar");
    write_repl_state(&root, 6, 6);
    let drop_rec = crate::repl::LogRecord::new(
        4,
        1,
        crate::repl::RecordKind::DropTable {
            name: "t".to_string(),
        },
    );
    // Old incarnation: create@1, appends start_row 5 and 19.
    // Drop@4, recreate@5, new append start_row=0 (within 2 rows).
    write_wal_frames(
        &root,
        &[
            create_rec(1, "t"),
            append_rec(2, "t", 5),
            append_rec(3, "t", 19),
            drop_rec,
            create_rec(5, "t"),
            append_rec(6, "t", 0),
        ],
    );

    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports.len(), 1);
    let report = &reports[0].1;
    assert!(
        report.wal_issues.is_empty(),
        "dropped-incarnation appends must not be judged against the new \
             partition: {:?}",
        report.wal_issues
    );
    assert!(report.is_clean(), "{report:?}");

    // Negative control: real damage to the CURRENT incarnation is
    // still caught — truncate one row from the px column file.
    let px_path = part.join("px");
    let len = std::fs::metadata(&px_path).expect("px meta").len();
    let f = OpenOptions::new()
        .write(true)
        .open(&px_path)
        .expect("open px");
    f.set_len(len - 8).expect("truncate px by one row");
    drop(f);
    let reports = verify_data_dir(&root).expect("verify after truncate");
    let report = &reports[0].1;
    assert!(
        !report.is_clean(),
        "truncated current-incarnation column must still fail: {report:?}"
    );
    assert!(
        !report.length_issues.is_empty()
            || report
                .columns
                .iter()
                .any(|(_, s)| { matches!(s, ColumnChecksumStatus::ShorterThanRecorded { .. }) }),
        "expected a length/short-file finding after truncation: {report:?}"
    );
}

/// F3 (round 2): the startup heal's provenance marker makes
/// `verify_data_dir` skip WAL appends ABOVE the heal floor
/// (their rows were deliberately cut), while the same shape
/// WITHOUT a marker still fails, and appends at/below the
/// floor are never masked by a marker.
#[test]
#[allow(clippy::type_complexity)]
fn verify_data_dir_honours_heal_proof_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let build = |name: &str, applied: u64, marker: Option<&[(String, String, u64, u64, u64)]>| {
        let root = dir.path().join(name);
        let part = root.join("1970.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        write_raw_partition(&part); // 2 physical rows
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        write_partition_checksums(&part, &schema()).expect("sidecar");
        write_repl_state(&root, applied, applied);
        write_wal_frames(&root, &[create_rec(1, "t"), append_rec(2, "t", 5)]);
        if let Some(entries) = marker {
            write_heal_proof(&root, entries).expect("heal marker");
        }
        root
    };

    // A: marker floor=1 (the watermark), append seq 2 above
    // the floor -> skipped; report clean.
    let root = build(
        "dbA",
        1,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
    );
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports.len(), 1);
    assert!(
        reports[0].1.wal_issues.is_empty() && reports[0].1.is_clean(),
        "healed partition must verify clean: {:?}",
        reports[0].1
    );

    // B (negative): identical shape, NO marker -> still flagged.
    let root = build("dbB", 1, None);
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

    // C: marker floor=5 covers the append's seq (2) -> the
    // marker does NOT mask at/below-floor corruption.
    let root = build(
        "dbC",
        5,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 5, 2, 5)]),
    );
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

    // E (round 3, marker expiry by applied): the SM has since
    // applied past the append (applied=2 >= seq 2) — its rows
    // must have landed, so the marker no longer exempts it
    // even though the partition still sits at proven_end.
    // This is the post-convergence tamper shape: full check.
    let root = build(
        "dbE",
        2,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
    );
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

    // F (round 3, tamper right after heal): marker present,
    // append still unapplied, but zeroing the columns moves
    // the physical count off proven_end (2 -> 0), so the
    // bounded exemption no longer applies and the WAL
    // cross-check flags it (rc=1 shape, with marker present).
    let root = build(
        "dbF",
        1,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
    );
    let part = root.join("1970.01.01").join("t");
    for col in ["ts", "sym", "px"] {
        std::fs::write(part.join(col), b"").expect("zero column");
    }
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports[0].1.wal_issues.len(), 2, "{:?}", reports[0].1);
    assert!(
        reports[0]
            .1
            .wal_issues
            .iter()
            .any(|m| m.contains("heal-proven")),
        "{:?}",
        reports[0].1
    );
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

    // H (round 3, heal-proven floor): truncating ONE column
    // by a row moves physical rows (min across columns) below
    // proven_end -> flagged even though the append's
    // start_row is also ahead; the heal-proven message must
    // be present (the reviewer's truncate-16B tamper shape).
    let root = build(
        "dbH",
        1,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
    );
    let part = root.join("1970.01.01").join("t");
    std::fs::write(part.join("ts"), [1i64.to_le_bytes()].concat()).expect("truncate one col");
    let reports = verify_data_dir(&root).expect("verify");
    assert!(
        reports[0]
            .1
            .wal_issues
            .iter()
            .any(|m| m.contains("heal-proven")),
        "rows below heal-proven end must flag: {:?}",
        reports[0].1
    );
    assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

    // G (round 3, expiry): clearing the partition's entry
    // removes it (last entry -> marker file deleted), and the
    // cross-check then applies in full again.
    let root = build(
        "dbG",
        1,
        Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
    );
    clear_heal_proof_partitions(&root, &[("t".to_string(), "1970.01.01".to_string())])
        .expect("clear marker");
    assert!(
        !root.join("wal").join(HEAL_PROOF_FILE).exists(),
        "last entry cleared -> marker file must be gone"
    );
    let reports = verify_data_dir(&root).expect("verify");
    assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);

    // D: marker merge keeps the highest floor per partition.
    let root = build("dbD", 1, None);
    write_heal_proof(
        &root,
        &[("t".to_string(), "1970.01.01".to_string(), 3, 2, 3)],
    )
    .expect("marker 1");
    write_heal_proof(
        &root,
        &[("t".to_string(), "1970.01.01".to_string(), 7, 4, 7)],
    )
    .expect("marker 2");
    let proof = read_heal_proof(&root);
    assert_eq!(
        proof.get(&("t".to_string(), "1970.01.01".to_string())),
        Some(&(7, 4, 7)),
        "highest floor must win: {proof:?}"
    );
}

/// Offline length audit (issue #50): `verify_data_dir` must flag
/// columns with unequal row counts and partial rows even with NO
/// `.checksums` sidecar (an uncheckpointed/open partition), for
/// every column kind incl. the variable-numeric offsets/blob pair.
/// A healthy sidecar-less partition still passes and reports as
/// unprotected (issue #65 wording) — the negative control.
#[test]
fn verify_data_dir_flags_unequal_and_partial_column_lengths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let col = |name: &str, ty: ColumnType, typmod: i32| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod,
    };
    let schema = vec![
        col("ts", ColumnType::Timestamp, -1),
        col("sym", ColumnType::Symbol, -1),
        col("px", ColumnType::Float, -1),
        col("b", ColumnType::Bool, -1),
        col("sh", ColumnType::Short, -1),
        col("i", ColumnType::Int, -1),
        col("u", ColumnType::Uuid, -1),
        col(
            "nfix",
            ColumnType::Numeric,
            crate::types::encode_numeric_typmod(20, 2),
        ),
        col("nvar", ColumnType::Numeric, -1),
    ];
    let part = dir.path().join("2026.12.11").join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    let rows = 3u64;
    let mut orig: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut put = |name: &str, bytes: Vec<u8>| {
        std::fs::write(part.join(name), &bytes).expect("write col");
        orig.insert(name.to_string(), bytes);
    };
    put(
        "ts",
        (0..rows)
            .flat_map(|r| (1000 + r as i64).to_le_bytes())
            .collect(),
    );
    put(
        "sym",
        (0..rows).flat_map(|r| (r as u32).to_le_bytes()).collect(),
    );
    put(
        "px",
        (0..rows).flat_map(|r| (r as f64).to_le_bytes()).collect(),
    );
    put("b", vec![1, 0, 1]);
    put(
        "sh",
        (0..rows).flat_map(|r| (r as i16).to_le_bytes()).collect(),
    );
    put(
        "i",
        (0..rows).flat_map(|r| (r as i32).to_le_bytes()).collect(),
    );
    put("u", vec![7u8; 16 * rows as usize]);
    put("nfix", vec![3u8; 16 * rows as usize]);
    // Variable pair: offsets [0,3,7,7], blob of 7 bytes (row 3 is
    // an empty/NULL span, exactly like an all-NULL tail).
    put(
        "nvar",
        [0u64, 3, 7, 7]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect(),
    );
    put("nvar~var", vec![1, 2, 3, 4, 5, 6, 7]);
    crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema file");
    // Root symbol dictionary covering ids 0..3 (metadata audit;
    // writer-written v3 CRC format, #390).
    {
        let mut dict = crate::symbol::SymbolDictionary::open(dir.path()).expect("dict open");
        for s in ["A", "B", "C"] {
            dict.intern(s).expect("intern");
        }
        dict.flush().expect("flush");
    }
    let root = dir.path().to_path_buf();

    let mut n = 0usize;
    // Negative control: healthy, sidecar-less.
    let reports = verify_data_dir(&root).expect("verify baseline");
    n += 1;
    assert_eq!(reports.len(), 1);
    let report = &reports[0].1;
    assert!(
        report.length_issues.is_empty(),
        "healthy partition must have no length issues: {:?}",
        report.length_issues
    );
    assert!(report.is_clean(), "healthy partition: {report:?}");
    assert!(report.is_unprotected(), "no sidecar yet: {report:?}");

    let widths: [(&str, usize); 8] = [
        ("ts", 8),
        ("sym", 4),
        ("px", 8),
        ("b", 1),
        ("sh", 2),
        ("i", 4),
        ("u", 16),
        ("nfix", 16),
    ];
    let check = |tag: &str, file: &str, bytes: Vec<u8>, needle: &str| {
        std::fs::write(part.join(file), &bytes).expect("tamper");
        let reports = verify_data_dir(&root).expect("verify tampered");
        let report = &reports[0].1;
        assert!(
            !report.is_clean(),
            "{tag}: tampered partition must not be clean: {report:?}"
        );
        assert!(
            report
                .length_issues
                .iter()
                .any(|issue| issue.contains(needle)),
            "{tag}: expected length issue containing {needle:?}, got {:?}",
            report.length_issues
        );
        std::fs::write(part.join(file), orig[file].clone()).expect("restore");
    };
    for (name, width) in widths {
        let bytes = orig[name].clone();
        check(
            &format!("whole-row truncate {name}"),
            name,
            bytes[..bytes.len() - width].to_vec(),
            "unequal row counts",
        );
        n += 1;
        if width > 1 {
            check(
                &format!("partial-row truncate {name}"),
                name,
                bytes[..bytes.len() - 1].to_vec(),
                "partial row",
            );
            n += 1;
        }
    }
    // Extension is also unequal (a longer column, not just shorter).
    let mut extended = orig["px"].clone();
    extended.extend_from_slice(&9f64.to_le_bytes());
    check("extend px by a row", "px", extended, "unequal row counts");
    n += 1;
    // Variable numeric: whole offset entry, partial entry, blob
    // truncation, and a non-monotonic offsets rewrite.
    let nvar = orig["nvar"].clone();
    check(
        "nvar offsets whole-entry truncate",
        "nvar",
        nvar[..nvar.len() - 8].to_vec(),
        "unequal row counts",
    );
    n += 1;
    check(
        "nvar offsets partial-entry truncate",
        "nvar",
        nvar[..nvar.len() - 4].to_vec(),
        "partial offset entry",
    );
    n += 1;
    let blob = orig["nvar~var"].clone();
    check(
        "nvar blob truncate by 1",
        "nvar~var",
        blob[..blob.len() - 1].to_vec(),
        "disagrees with final offset",
    );
    n += 1;
    check(
        "nvar offsets non-monotonic",
        "nvar",
        [0u64, 7, 3, 7]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect(),
        "offsets decrease",
    );
    n += 1;

    // Restored tree verifies clean again (N printed for the gate).
    let reports = verify_data_dir(&root).expect("verify restored");
    assert!(reports[0].1.is_clean(), "restored: {:?}", reports[0].1);
    eprintln!("verify_data_dir length-audit cases examined: N={n}");
    assert!(n >= 20, "expected at least 20 tamper cases, got {n}");
}

/// Offline length audit on a compressed generation (issue #50):
/// the manifest declares the row count; truncating a raw sibling
/// or an encoded `.cz` container, flipping a payload byte, or
/// damaging the manifest itself must all be flagged. The healthy
/// compressed partition passes and is NOT unprotected (container
/// CRCs are its checksum protection).
#[test]
fn verify_data_dir_flags_compressed_length_and_crc_damage() {
    let _serial = crate::compression::compress_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11").join("ct");
    std::fs::create_dir_all(&root).expect("mkdir");
    let schema = all_types_schema();
    for (name, bytes) in &all_types_values() {
        std::fs::write(root.join(name), bytes).expect("write col");
    }
    std::fs::write(root.join(".closed"), b"").expect("closed marker");
    crate::types::write_schema_file(&root.join(".schema"), &schema).expect("schema file");
    let suite = crate::compress::SuiteConfig {
        min_bytes: 1024,
        ..crate::compress::DEFAULT_SUITE
    };
    crate::compression::compress_partition_dir(
        &root,
        &schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress");
    let data_root = dir.path().to_path_buf();
    // Root dictionary covering the fixture's ids 0..50 (metadata
    // audit; writer-written v3 CRC format, #390).
    {
        let mut dict = crate::symbol::SymbolDictionary::open(&data_root).expect("dict open");
        for i in 0..50 {
            dict.intern(&format!("S{i}")).expect("intern");
        }
        dict.flush().expect("flush");
    }
    let storage = resolve_storage_dir(&root);

    let mut n = 0usize;
    let reports = verify_data_dir(&data_root).expect("verify healthy compressed");
    n += 1;
    assert_eq!(reports.len(), 1, "{reports:?}");
    let report = &reports[0].1;
    assert!(
        report.length_issues.is_empty(),
        "healthy compressed generation: {:?}",
        report.length_issues
    );
    assert!(report.is_clean(), "{report:?}");
    assert!(!report.is_unprotected(), "container CRCs protect it");

    let tamper = |tag: &str, path: &Path, bytes: Vec<u8>, needle: &str| {
        let orig_bytes = std::fs::read(path).expect("read victim");
        std::fs::write(path, &bytes).expect("tamper");
        let reports = verify_data_dir(&data_root).expect("verify tampered");
        let report = &reports[0].1;
        assert!(
            !report.is_clean(),
            "{tag}: tampered compressed partition must not be clean: {report:?}"
        );
        assert!(
            report
                .length_issues
                .iter()
                .any(|issue| issue.contains(needle)),
            "{tag}: expected issue containing {needle:?}, got {:?}",
            report.length_issues
        );
        std::fs::write(path, &orig_bytes).expect("restore");
    };

    // Encoded container: truncate by one byte, then flip a byte.
    let cz = std::fs::read_dir(&storage)
        .expect("storage list")
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "cz"))
        .expect("an encoded .cz container");
    let cz_bytes = std::fs::read(&cz).expect("read cz");
    tamper(
        "cz truncate",
        &cz,
        cz_bytes[..cz_bytes.len() - 1].to_vec(),
        "payload_len",
    );
    n += 1;
    let mut flipped = cz_bytes.clone();
    let mid = flipped.len() / 2;
    flipped[mid] ^= 0xFF;
    tamper("cz flip", &cz, flipped, "CRC mismatch");
    n += 1;

    // Manifest itself: a flipped digit breaks its header CRC.
    let manifest = storage.join(crate::compress::MANIFEST_FILE_NAME);
    let mut mbytes = std::fs::read(&manifest).expect("read manifest");
    let pos = mbytes
        .iter()
        .position(|&b| b.is_ascii_digit())
        .expect("digit in manifest");
    mbytes[pos] = if mbytes[pos] == b'9' { b'0' } else { b'9' };
    tamper(
        "manifest flip",
        &manifest,
        mbytes,
        "compression manifest invalid",
    );
    n += 1;

    // A RAW sibling truncated by one byte (if the suite left one).
    if let Some(raw) = std::fs::read_dir(&storage)
        .expect("storage list")
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.is_file()
                && schema
                    .iter()
                    .any(|d| Some(d.name.as_str()) == p.file_name().and_then(|n| n.to_str()))
                && p.metadata().is_ok_and(|m| m.len() > 1)
        })
    {
        let raw_bytes = std::fs::read(&raw).expect("read raw");
        tamper(
            "raw sibling truncate",
            &raw,
            raw_bytes[..raw_bytes.len() - 1].to_vec(),
            "manifest rows",
        );
        n += 1;
    }

    let reports = verify_data_dir(&data_root).expect("verify restored");
    assert!(reports[0].1.is_clean(), "restored: {:?}", reports[0].1);
    eprintln!("verify_data_dir compressed-audit cases examined: N={n}");
    assert!(
        n >= 4,
        "expected at least 4 compressed tamper cases, got {n}"
    );
}

/// Offline metadata audit: damage to `.attrs`, `.layout`,
/// `sym.parted`, `<table>.cluster`, `.repl_state`, the `sym`
/// dictionary, and the `.schema` `#table` header must be flagged
/// (each is a shape the load paths refuse, silently misread, or
/// silently repair away from the operator's knowledge), while a
/// healthy sealed+clustered tree passes clean.
/// Issue #390: a same-length flip inside a symbol-dictionary entry
/// (still valid UTF-8) must be flagged by `verify_data_dir`, and a
/// trailer-less `.attrs` must be flagged rather than accepted. On
/// the base tree both shapes audit clean (the dictionary had no
/// checksum at all; the trailer was optional).
#[test]
fn verify_data_dir_flags_flipped_sym_entry_and_trailerless_attrs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk = |name: &str, ty: ColumnType| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    };
    let schema = vec![
        mk("ts", ColumnType::Timestamp),
        mk("sym", ColumnType::Symbol),
        mk("px", ColumnType::Float),
    ];
    let part = root.join("2026.01.02").join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    let ts = [10i64, 20, 30, 40];
    std::fs::write(
        part.join("ts"),
        ts.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
    )
    .expect("ts");
    std::fs::write(
        part.join("sym"),
        [0u32, 1, 0, 1]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("sym");
    std::fs::write(
        part.join("px"),
        [1f64, 2f64, 3f64, 4f64]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("px");
    crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema");
    {
        let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
        dict.intern("AAPL").expect("intern");
        dict.intern("MSFT").expect("intern");
        dict.flush().expect("flush");
    }
    let issues_of = |root: &Path| -> Vec<String> {
        verify_data_dir(root)
            .expect("verify")
            .iter()
            .flat_map(|(_, r)| {
                r.meta_issues
                    .iter()
                    .cloned()
                    .chain(r.wal_issues.iter().cloned())
            })
            .collect()
    };
    let healthy = issues_of(&root);
    assert!(
        healthy
            .iter()
            .all(|i| !i.contains("CRC") && !i.contains("checksum coverage")),
        "healthy dictionary must not be flagged: {healthy:?}"
    );
    // Flip one payload byte (`AAPL` -> `@APL`, same length).
    let mut bytes = std::fs::read(root.join("sym")).expect("read dict");
    let at = bytes
        .windows(4)
        .position(|w| w == b"AAPL")
        .expect("AAPL payload");
    bytes[at] = b'@';
    std::fs::write(root.join("sym"), &bytes).expect("write flipped dict");
    let issues = issues_of(&root);
    assert!(
        issues.iter().any(|i| i.contains("CRC")),
        "flipped dictionary entry must be CRC-flagged (N=1 flip): {issues:?}"
    );
    // Trailer-less `.attrs` (pre-CRC shape) is flagged.
    {
        let dict = crate::symbol::SymbolDictionary::open(&root);
        assert!(dict.is_err(), "writer open refuses the flipped dictionary");
    }
    // Restore a CRC-valid dictionary via a fresh writer file.
    let _ = std::fs::remove_file(root.join("sym"));
    {
        let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict reopen");
        dict.intern("AAPL").expect("intern");
        dict.intern("MSFT").expect("intern");
        dict.flush().expect("flush");
    }
    std::fs::write(part.join(".attrs"), "sorted ts 1\n").expect("trailerless attrs");
    let issues = issues_of(&root);
    assert!(
        issues.iter().any(|i| i.contains("no `#end` CRC trailer")),
        "trailer-less .attrs must be flagged (N=1 file): {issues:?}"
    );
}

#[test]
fn verify_data_dir_flags_metadata_damage() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk = |name: &str, ty: ColumnType| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    };
    let schema = vec![
        mk("ts", ColumnType::Timestamp),
        mk("sym", ColumnType::Symbol),
        mk("s2", ColumnType::Symbol),
        mk("px", ColumnType::Float),
    ];
    let part = root.join("2026.01.02").join("t");
    std::fs::create_dir_all(&part).expect("mkdir");
    // Physical ts is NOT sorted (seal clusters by symbol first);
    // sym ids are clustered [AAA AAA BBB CCC] = [0 0 1 2].
    let ts = [10i64, 20, 15, 40];
    let sym = [0u32, 0, 1, 2];
    std::fs::write(
        part.join("ts"),
        ts.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
    )
    .expect("ts");
    std::fs::write(
        part.join("sym"),
        sym.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
    )
    .expect("sym");
    std::fs::write(
        part.join("s2"),
        [0u32; 4]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("s2");
    std::fs::write(
        part.join("px"),
        [1f64, 2f64, 3f64, 4f64]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("px");
    crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema");
    // Dictionary, cluster config, repl state. The dictionary is
    // written through the writer open so it carries the v3
    // per-entry CRCs (#390) — a legacy-format fixture would now
    // audit-flag as unprotected.
    let dict_orig = {
        let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
        for s in ["AAA", "BBB", "CCC"] {
            dict.intern(s).expect("intern");
        }
        dict.flush().expect("flush");
        drop(dict);
        std::fs::read(root.join("sym")).expect("read dict")
    };
    std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg");
    // The `name_epoch` line (`74` = hex for "t") records t's
    // identity in the epoch map: it is the offline redundancy the
    // `#table` flip case below is caught against (#210 — the id
    // follows the table identity, so a bare wrong id in an
    // epoch-less single-partition tree is indistinguishable from
    // a completed rename and is accepted there).
    let repl_orig = format!(
        "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\n\
applied_seq=9\nsynced_seq=9\nseal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\n\
leader=\nneeds_snapshot_seq=0\nneeds_snapshot_reason=\nlineage_id=abc123\n\
name_epoch=74\t9\t{}\n",
        crate::types::stable_table_id("t")
    )
    .into_bytes();
    std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl state");
    // .attrs: sorted ts = 0 (truthful), cluster sym.
    let attrs_with = |sorted_ts: bool, cluster: Option<&str>| {
        let mut flags = BTreeMap::new();
        flags.insert("ts".to_string(), sorted_ts);
        attributes::format_attrs_full(&flags, &BTreeMap::new(), cluster)
    };
    let attrs_orig = attrs_with(false, Some("sym"));
    std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs");
    // .parted + .layout describing the sealed body.
    let offsets = vec![0u64, 2, 3, 4, 4];
    let pi = PartedIndex::new(offsets.clone(), 4, 3).expect("parted");
    pi.save(&part, "sym").expect("save parted");
    let parted_crc_of = |offs: &[u64]| {
        let mut buf = Vec::new();
        for o in offs {
            buf.extend_from_slice(&o.to_le_bytes());
        }
        crc32c_fast(&buf)
    };
    let body_crc = body_content_crc(&part, &schema, 4).expect("body crc");
    let layout_orig = LayoutDesc {
        epoch: 2,
        body_rows: 4,
        parted_crc: parted_crc_of(&offsets),
        body_crc,
        codec_crc: 0,
    };
    layout_orig.write_atomic(&part).expect("layout");

    let mut n = 0usize;
    let reports = verify_data_dir(&root).expect("verify healthy");
    n += 1;
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert!(
        reports[0].1.meta_issues.is_empty(),
        "healthy sealed+clustered tree must have no metadata issues: {:?}",
        reports[0].1.meta_issues
    );
    assert!(reports[0].1.is_clean(), "{:?}", reports[0].1);

    let check = |tag: &str, needle: &str| {
        let reports = verify_data_dir(&root).expect("verify tampered");
        let all: Vec<String> = reports
            .iter()
            .flat_map(|(_, r)| r.meta_issues.iter().cloned())
            .collect();
        assert!(
            all.iter().any(|i| i.contains(needle)),
            "{tag}: expected metadata issue containing {needle:?}, got {all:?}"
        );
        assert!(
            !reports[0].1.is_clean(),
            "{tag}: tampered tree must not be clean"
        );
    };
    // --- .attrs ---
    std::fs::write(part.join(".attrs"), attrs_with(true, Some("sym"))).expect("attrs");
    check(
        "attrs sorted=1 on unsorted ts",
        "not in non-decreasing order",
    );
    n += 1;
    let mut bad_trailer = attrs_orig.clone();
    let last = bad_trailer.len() - 2;
    bad_trailer.replace_range(
        last..last + 1,
        if &bad_trailer[last..last + 1] == "0" {
            "1"
        } else {
            "0"
        },
    );
    std::fs::write(part.join(".attrs"), &bad_trailer).expect("attrs");
    check("attrs trailer flip", "trailer CRC mismatch");
    n += 1;
    std::fs::write(
        part.join(".attrs"),
        "# esuyo-tsdb partition attributes v1\nsorted ts 0\nbogus x\n#end 00000000\n",
    )
    .expect("attrs");
    check("attrs malformed line", "malformed record");
    n += 1;
    std::fs::write(part.join(".attrs"), attrs_with(false, Some("nope"))).expect("attrs");
    check(
        "attrs cluster unknown column",
        "`cluster` record names column",
    );
    n += 1;
    std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs restore");
    // --- .layout ---
    let mut d = layout_orig;
    d.body_crc ^= 1;
    d.write_atomic(&part).expect("layout");
    check("layout body_crc flip", "body_crc=");
    n += 1;
    let mut d = layout_orig;
    d.body_rows = 3;
    d.write_atomic(&part).expect("layout");
    check(
        "layout body_rows shrink",
        "disagrees with the live parted index",
    );
    n += 1;
    std::fs::write(part.join(".layout"), b"v1 2 4").expect("layout");
    check("layout truncate", ".layout invalid");
    n += 1;
    layout_orig.write_atomic(&part).expect("layout restore");
    // --- .parted semantic boundary shift (layout updated to match,
    // so only the slice-content check can catch it) ---
    let shifted = vec![0u64, 1, 3, 4, 4];
    PartedIndex::new(shifted.clone(), 4, 3)
        .expect("parted")
        .save(&part, "sym")
        .expect("save shifted parted");
    let mut d = layout_orig;
    d.parted_crc = parted_crc_of(&shifted);
    d.write_atomic(&part).expect("layout");
    check("parted boundary shift", "parted slice");
    n += 1;
    // Restore parted + layout.
    pi.save(&part, "sym").expect("parted restore");
    layout_orig.write_atomic(&part).expect("layout restore");
    std::fs::write(part.join("sym.parted"), b"ESUYOPD1\0\0").expect("parted truncate");
    check("parted truncate", "parted index for");
    n += 1;
    pi.save(&part, "sym").expect("parted restore");
    // --- dictionary coverage / shape ---
    let mut bad_sym = sym
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect::<Vec<u8>>();
    bad_sym[12..16].copy_from_slice(&7u32.to_le_bytes());
    std::fs::write(part.join("sym"), &bad_sym).expect("sym col");
    check("dictionary coverage", "dictionary id 7");
    n += 1;
    std::fs::write(
        part.join("sym"),
        sym.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
    )
    .expect("sym col restore");
    std::fs::write(root.join("sym"), b"AAA\nBBB\nCCC\nAAA\n").expect("dict dup");
    check("dictionary duplicate", "duplicate entries");
    n += 1;
    std::fs::write(root.join("sym"), b"AAA\nBBB\nCC").expect("dict torn");
    check("dictionary torn final line", "trailing newline");
    n += 1;
    std::fs::remove_file(root.join("sym")).expect("dict delete");
    check("dictionary missing", "dictionary is missing");
    n += 1;
    std::fs::write(root.join("sym"), &dict_orig).expect("dict restore");
    // --- <table>.cluster ---
    std::fs::write(root.join("t.cluster"), b"nope\n").expect("cluster cfg");
    check("cluster cfg unknown column", "not in the schema");
    n += 1;
    std::fs::write(root.join("t.cluster"), b"s2\n").expect("cluster cfg");
    check(
        "cluster cfg wrong symbol column",
        "<table>.cluster names \"s2\"",
    );
    n += 1;
    std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg restore");
    // --- .repl_state (via verify; WAL-range via direct call) ---
    let repl_seal = String::from_utf8(repl_orig.to_vec())
        .expect("utf8")
        .replace("seal_synced_seq=9", "seal_synced_seq=99");
    std::fs::write(root.join(".repl_state"), &repl_seal).expect("repl");
    check("repl seal ahead of synced", "ahead of synced_seq");
    n += 1;
    let repl_bad_num = String::from_utf8(repl_orig.to_vec())
        .expect("utf8")
        .replace("applied_seq=9", "applied_seq=abc");
    std::fs::write(root.join(".repl_state"), &repl_bad_num).expect("repl");
    check("repl unparseable applied_seq", "is not a number");
    n += 1;
    std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");
    let ahead = repl_state_issues(&root, Some(9))
        .into_iter()
        .any(|i| i.contains("ahead of the retained"));
    assert!(!ahead, "healthy repl state must pass the WAL-range check");
    let mut many = String::from_utf8(repl_orig.to_vec()).expect("utf8");
    many = many.replace("applied_seq=9", "applied_seq=5000");
    std::fs::write(root.join(".repl_state"), &many).expect("repl");
    let issues = repl_state_issues(&root, Some(9));
    assert!(
        issues
            .iter()
            .any(|i| i.contains("ahead of the retained WAL")),
        "applied ahead of WAL must flag: {issues:?}"
    );
    n += 1;
    std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");
    // --- .schema #table header ---
    let schema_orig = std::fs::read(part.join(".schema")).expect("schema bytes");
    let want_id = crate::types::stable_table_id("t");
    std::fs::write(
        part.join(".schema"),
        crate::types::format_schema_with_header(&schema, want_id + 1, 1),
    )
    .expect("schema tamper");
    check("schema #table flip", "#table id");
    n += 1;
    std::fs::write(part.join(".schema"), &schema_orig).expect("schema restore");
    // --- truncated tails (writers always terminate lines) ---
    let mut short_schema = schema_orig.clone();
    short_schema.pop();
    std::fs::write(part.join(".schema"), &short_schema).expect("schema truncate");
    check(
        "schema truncated tail",
        ".schema does not end with a newline",
    );
    n += 1;
    std::fs::write(part.join(".schema"), &schema_orig).expect("schema restore");
    std::fs::write(root.join("t.cluster"), b"sym").expect("cluster cfg");
    check("cluster cfg truncated tail", "does not end with a newline");
    n += 1;
    std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg restore");
    std::fs::write(part.join(".attrs"), b"# esuyo-tsdb").expect("attrs truncate");
    check("attrs truncated tail", ".attrs does not end with a newline");
    n += 1;
    std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs restore");
    let repl_spliced = String::from_utf8(repl_orig.to_vec())
        .expect("utf8")
        .replace(
            "synced_seq=9\nseal_synced_seq=9",
            "synced_s\u{0}l_synced_seq=9",
        );
    std::fs::write(root.join(".repl_state"), &repl_spliced).expect("repl splice");
    check("repl spliced key", "malformed key");
    n += 1;
    std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");

    // Restored tree verifies clean again.
    let reports = verify_data_dir(&root).expect("verify restored");
    assert!(
        reports[0].1.is_clean(),
        "restored: {:?}",
        reports[0].1.meta_issues
    );
    eprintln!("verify_data_dir metadata-audit cases examined: N={n}");
    assert!(n >= 18, "expected at least 18 metadata cases, got {n}");
}

/// Issue #210: the `.schema` `#table` id is the table's identity,
/// carried across renames — a cleanly renamed table (or chain
/// a->b->c) keeps the genesis id and must verify clean, a fresh
/// table reusing the old name shares that genesis id legitimately
/// and must also verify clean, while a flipped digit caught
/// against redundancy (epoch line, or disagreeing siblings) is
/// still flagged.
#[test]
fn verify_table_id_audit_accepts_renamed_identity() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk = |name: &str, ty: ColumnType| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    };
    // No symbol columns: `metadata_issues` then needs no data
    // files, so crafted `.schema`-only partitions audit clean
    // apart from the `#table` header under test.
    let schema = vec![mk("ts", ColumnType::Timestamp), mk("n", ColumnType::Long)];
    let write_part = |date: &str, table: &str, id: u64| -> PathBuf {
        let part = root.join(date).join(table);
        fs::create_dir_all(&part).expect("mkdir");
        fs::write(
            part.join(".schema"),
            crate::types::format_schema_with_header(&schema, id, 1),
        )
        .expect("schema");
        part
    };
    let audit = |part: &Path, table: &str, accepted: &HashMap<String, Vec<u64>>| {
        let ids = accepted.get(table).map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(part, part, &schema, None, None, ids);
        issues
    };
    let stable = crate::types::stable_table_id;
    let mut n = 0usize;

    // Renamed t -> u: every partition still carries t's genesis
    // id, consistently. No `.repl_state` (standalone shape).
    let u1 = write_part("2026.01.01", "u", stable("t"));
    let u2 = write_part("2026.01.02", "u", stable("t"));
    let accepted = accepted_table_ids_by_table(&root);
    assert!(
        accepted["u"].contains(&stable("t")),
        "renamed identity must be accepted: {:?}",
        accepted["u"]
    );
    for part in [&u1, &u2] {
        let issues = audit(part, "u", &accepted);
        assert!(
            issues.is_empty(),
            "renamed partition must audit clean: {issues:?}"
        );
        n += 1;
    }
    // Name reuse: a fresh table under the old name `t` carries the
    // same genesis id. Both tables verify clean (replicated
    // consumers tell the generations apart by log position).
    let t1 = write_part("2026.01.03", "t", stable("t"));
    let accepted = accepted_table_ids_by_table(&root);
    let issues = audit(&t1, "t", &accepted);
    assert!(
        issues.is_empty(),
        "recreated-name table must audit clean: {issues:?}"
    );
    n += 1;
    // Rename chain shape a -> b -> c: c carries a's genesis id.
    let c1 = write_part("2026.01.04", "c", stable("a"));
    let accepted = accepted_table_ids_by_table(&root);
    let issues = audit(&c1, "c", &accepted);
    assert!(
        issues.is_empty(),
        "chain-renamed partition must audit clean: {issues:?}"
    );
    n += 1;
    // Flipped digit in ONE partition of u (epoch-less): the
    // siblings disagree and the flip matches neither the
    // name-derived id nor the consistent sibling id.
    let u3 = write_part("2026.01.05", "u", stable("t") + 1);
    let accepted = accepted_table_ids_by_table(&root);
    let issues = audit(&u3, "u", &accepted);
    assert!(
        issues.iter().any(|i| i.contains("#table id")),
        "flipped partition must be flagged: {issues:?}"
    );
    n += 1;
    fs::remove_dir_all(&u3).expect("remove flipped partition");
    // Epoch-proven identity: with a `name_epoch` line for u
    // recording t's id, a single partition carrying a flipped id
    // is flagged even though it is the table's only partition
    // (`75` = hex for "u`). Exercised on a fresh tree.
    let dir2 = tempfile::tempdir().expect("tempdir");
    let root2 = dir2.path().to_path_buf();
    let part2 = root2.join("2026.01.01").join("u");
    fs::create_dir_all(&part2).expect("mkdir2");
    fs::write(
        part2.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("t") + 1, 1),
    )
    .expect("schema2");
    fs::write(
        root2.join(".repl_state"),
        format!(
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
needs_snapshot_reason=\nname_epoch=75\t9\t{}\n",
            stable("t")
        ),
    )
    .expect("repl state2");
    let accepted2 = accepted_table_ids_by_table(&root2);
    let ids2 = accepted2.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part2, &part2, &schema, None, None, ids2);
    assert!(
        issues.iter().any(|i| i.contains("#table id")),
        "epoch-contradicting flip must be flagged: {issues:?}"
    );
    n += 1;
    // The epoch-proven id itself audits clean.
    fs::write(
        part2.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("t"), 1),
    )
    .expect("schema2 restore");
    let accepted2 = accepted_table_ids_by_table(&root2);
    let ids2 = accepted2.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part2, &part2, &schema, None, None, ids2);
    assert!(
        issues.is_empty(),
        "epoch-proven id must audit clean: {issues:?}"
    );
    n += 1;
    // #227: epoch evidence exists somewhere in the tree (a line
    // for `b`), but `a`'s own line is missing and `a`'s only
    // partition carries a foreign id. The consistent-id fallback
    // must NOT apply per table — a real rename into `a` always
    // writes a nonzero line for `a` — so the flip is flagged,
    // while the same shape carrying `a`'s name-derived id (the
    // no-line-but-clean sanity shape) still audits clean.
    let dir3 = tempfile::tempdir().expect("tempdir");
    let root3 = dir3.path().to_path_buf();
    let part3 = root3.join("2026.01.01").join("a");
    fs::create_dir_all(&part3).expect("mkdir3");
    fs::write(
        part3.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("a") + 99991, 1),
    )
    .expect("schema3");
    // `62` = hex for "b": evidence for other tables only.
    fs::write(
        root3.join(".repl_state"),
        format!(
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\nname_epoch=62\t9\t{}\n",
            stable("b")
        ),
    )
    .expect("repl state3");
    let accepted3 = accepted_table_ids_by_table(&root3);
    let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
    assert!(
        issues.iter().any(|i| i.contains("#table id")),
        "missing epoch line + foreign id (other evidence present) must be flagged: {issues:?}"
    );
    n += 1;
    fs::write(
        part3.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("a"), 1),
    )
    .expect("schema3 clean");
    let accepted3 = accepted_table_ids_by_table(&root3);
    let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
    assert!(
        issues.is_empty(),
        "missing epoch line + name-derived id must audit clean: {issues:?}"
    );
    n += 1;
    // #227 case 12: `a`'s epoch line exists but says 0 (absent)
    // while `a` has a partition with a foreign id — flagged;
    // with the name-derived id it audits clean.
    fs::write(
        root3.join(".repl_state"),
        format!(
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\nname_epoch=61\t9\t0\nname_epoch=62\t9\t{}\n",
            stable("b")
        ),
    )
    .expect("repl state3 zero");
    fs::write(
        part3.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("a") + 99991, 1),
    )
    .expect("schema3 zero flip");
    let accepted3 = accepted_table_ids_by_table(&root3);
    let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
    assert!(
        issues.iter().any(|i| i.contains("#table id")),
        "zero epoch line + foreign id must be flagged: {issues:?}"
    );
    n += 1;
    fs::write(
        part3.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("a"), 1),
    )
    .expect("schema3 zero clean");
    let accepted3 = accepted_table_ids_by_table(&root3);
    let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
    assert!(
        issues.is_empty(),
        "zero epoch line + name-derived id must audit clean: {issues:?}"
    );
    n += 1;
    // Legacy/epoch-less substance: `.repl_state` exists but
    // carries NO `name_epoch` line at all (a tree written before
    // epoch records existed). The tree-wide fallback applies:
    // a renamed table's consistent id (`u` carrying `t`'s
    // genesis id) audits clean.
    let dir4 = tempfile::tempdir().expect("tempdir");
    let root4 = dir4.path().to_path_buf();
    let part4 = root4.join("2026.01.01").join("u");
    fs::create_dir_all(&part4).expect("mkdir4");
    fs::write(
        part4.join(".schema"),
        crate::types::format_schema_with_header(&schema, stable("t"), 1),
    )
    .expect("schema4");
    fs::write(
        root4.join(".repl_state"),
        "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\n",
    )
    .expect("repl state4");
    let accepted4 = accepted_table_ids_by_table(&root4);
    let ids4 = accepted4.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
    let (issues, _warns) = metadata_issues(&part4, &part4, &schema, None, None, ids4);
    assert!(
        issues.is_empty(),
        "no epoch lines anywhere: renamed consistent id must audit clean: {issues:?}"
    );
    n += 1;
    eprintln!("verify #table renamed-identity cases examined: N={n}");
    assert!(n >= 12, "expected at least 12 cases, got {n}");
}

/// Regression (issue #187): `ALTER TABLE ... DROP COLUMN`
/// publishes the rebuilt generation WITHOUT rewriting either
/// `.layout` copy, so root and generation-marker descriptors
/// both still describe the pre-ALTER body while the live schema
/// no longer has the dropped column. The engine loads that
/// shape cleanly (`current_layout_desc` never recomputes
/// `body_crc`), so verify-data must WARN, not report corruption.
/// Breaking the pair (root-only damage, the seal/compress
/// damage shape) must stay META.
#[test]
fn verify_data_dir_warns_stale_layout_pair_after_drop_column() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mk = |name: &str, ty: ColumnType| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    };
    let schema_with_px = vec![
        mk("ts", ColumnType::Timestamp),
        mk("sym", ColumnType::Symbol),
        mk("px", ColumnType::Float),
    ];
    let schema_after_drop = vec![
        mk("ts", ColumnType::Timestamp),
        mk("sym", ColumnType::Symbol),
    ];
    let part = root.join("2026.01.02").join("t");
    let gen = part.join("gen-000001");
    std::fs::create_dir_all(&gen).expect("mkdir gen");
    std::fs::write(part.join("CURRENT"), b"gen-000001\n").expect("current");
    {
        let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
        dict.intern("AAA").expect("intern AAA");
        dict.intern("BBB").expect("intern BBB");
        dict.flush().expect("flush");
    }
    // Live generation files (pre-DROP column set still on disk).
    std::fs::write(
        gen.join("ts"),
        [10i64, 20, 15]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("ts");
    std::fs::write(
        gen.join("sym"),
        [0u32, 0, 1]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("sym");
    std::fs::write(
        gen.join("px"),
        [1f64, 2f64, 3f64]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    )
    .expect("px");
    let offsets = vec![0u64, 2, 3, 3];
    PartedIndex::new(offsets.clone(), 3, 2)
        .expect("parted")
        .save(&gen, "sym")
        .expect("save parted");
    // Descriptor pair written for the pre-DROP schema.
    let stored_body_crc = body_content_crc(&gen, &schema_with_px, 3).expect("body crc");
    let mut offset_bytes = Vec::new();
    for o in &offsets {
        offset_bytes.extend_from_slice(&o.to_le_bytes());
    }
    let desc = LayoutDesc {
        epoch: 1,
        body_rows: 3,
        parted_crc: crc32c_fast(&offset_bytes),
        body_crc: stored_body_crc,
        codec_crc: 0,
    };
    desc.write_atomic(&part).expect("root layout");
    desc.write_atomic(&gen).expect("marker layout");
    // DROP COLUMN lands: px file unlinked, schema version bumped.
    std::fs::remove_file(gen.join("px")).expect("drop px file");
    std::fs::write(
        part.join(".schema"),
        crate::types::format_schema_with_header(
            &schema_after_drop,
            crate::types::stable_table_id("t"),
            2,
        ),
    )
    .expect("schema after drop");

    let mut n = 0usize;
    let reports = verify_data_dir(&root).expect("verify");
    n += 1;
    assert_eq!(reports.len(), 1, "{reports:?}");
    let r = &reports[0].1;
    assert!(
        r.meta_issues.is_empty(),
        "stale descriptor pair must not be corruption: {:?}",
        r.meta_issues
    );
    assert!(
        r.meta_warns.iter().any(|w| w.contains(".layout body_crc=")),
        "expected a stale-pair WARN, got {:?}",
        r.meta_warns
    );
    assert!(r.is_clean(), "WARN must not dirty the report: {r:?}");

    // Root-only damage breaks the pair: META again.
    let mut damaged = desc;
    damaged.body_crc ^= 1;
    damaged.write_atomic(&part).expect("damaged root layout");
    let reports = verify_data_dir(&root).expect("verify damaged");
    n += 1;
    let r = &reports[0].1;
    assert!(
        r.meta_issues
            .iter()
            .any(|i| i.contains(".layout body_crc=")),
        "root-only body_crc damage must stay META: {:?}",
        r.meta_issues
    );
    assert!(
        r.meta_warns.is_empty(),
        "broken pair must not WARN: {:?}",
        r.meta_warns
    );
    assert!(!r.is_clean(), "damaged tree must not be clean");
    eprintln!("verify_data_dir stale-layout-pair cases examined: N={n}");
    assert!(n >= 2, "expected at least 2 cases, got {n}");
}

// -----------------------------------------------------------------
// #556 atomic publish: kill states of the start-0 flip publish must
// redo to the exact rows. Each case builds one on-disk crash state
// by hand, runs the product merge, and asserts the live generation
// through the strict partition open (row_count errors on any
// column-length disagreement — the boot-refusal oracle).

fn atomicpub_seg_bytes() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    (
        [1i64, 2, 3].iter().flat_map(|v| v.to_le_bytes()).collect(),
        [10u32, 11, 12].iter().flat_map(|v| v.to_le_bytes()).collect(),
        [1.5f64, 2.5, 3.5].iter().flat_map(|v| v.to_le_bytes()).collect(),
    )
}

fn atomicpub_write_segs(root: &Path, txid: u64) {
    let (ts, sym, px) = atomicpub_seg_bytes();
    std::fs::write(root.join(format!(".seg-{txid}--ts")), ts).expect("seg ts");
    std::fs::write(root.join(format!(".seg-{txid}--sym")), sym).expect("seg sym");
    std::fs::write(root.join(format!(".seg-{txid}--px")), px).expect("seg px");
}

fn atomicpub_assert_exact(root: &Path, schema: &[ColumnDef]) {
    let part = Partition::new(
        root.to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "t".to_string(),
        schema.to_vec(),
    );
    assert_eq!(
        part.row_count().expect("strict row count after redo"),
        3,
        "exactly the committed 3 rows"
    );
    let (ts, sym, px) = atomicpub_seg_bytes();
    let storage = resolve_storage_dir(root);
    assert_eq!(std::fs::read(storage.join("ts")).expect("live ts"), ts);
    assert_eq!(std::fs::read(storage.join("sym")).expect("live sym"), sym);
    assert_eq!(std::fs::read(storage.join("px")).expect("live px"), px);
    // Boot-form recovery must not truncate the published generation.
    let report = recover_partition_dir(root, schema).expect("recover");
    assert_eq!(report.row_count, 3, "recovery keeps all rows: {report:?}");
    assert_eq!(report.rows_dropped, 0, "recovery drops nothing: {report:?}");
}

#[test]
fn atomicpub_start0_crash_states_redo_exact() {
    let schema = schema();
    let (ts, sym, px) = atomicpub_seg_bytes();
    let mut cases = 0usize;

    // A: kill during staging build (partial .copy-tmp, no marker),
    // live generation empty (legacy root, no column files).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(root.join(".copy-tmp-9")).expect("staging");
        std::fs::write(root.join(".copy-tmp-9").join("ts"), &ts[..8]).expect("partial ts");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge A");
        atomicpub_assert_exact(&root, &schema);
        assert!(root.join(CURRENT_FILE).is_file(), "A: CURRENT flipped");
        assert!(
            !root.join(".seg-9--ts").exists(),
            "A: segment names unlinked after publish"
        );
        cases += 1;
    }

    // B: kill after staging complete (marker) before rename/flip.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        let staging = root.join(".copy-tmp-9");
        std::fs::create_dir_all(&staging).expect("staging");
        std::fs::write(staging.join("ts"), &ts).expect("ts");
        std::fs::write(staging.join("sym"), &sym).expect("sym");
        std::fs::write(staging.join("px"), &px).expect("px");
        std::fs::write(staging.join(".copy-published-9"), b"9 3\n").expect("marker");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge B");
        atomicpub_assert_exact(&root, &schema);
        assert!(!staging.exists(), "B: staging renamed away");
        cases += 1;
    }

    // C: kill after flip, before segment cleanup (segs still present).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        let gen = root.join("gen-000001");
        std::fs::create_dir_all(&gen).expect("gen");
        std::fs::write(gen.join("ts"), &ts).expect("ts");
        std::fs::write(gen.join("sym"), &sym).expect("sym");
        std::fs::write(gen.join("px"), &px).expect("px");
        std::fs::write(gen.join(".copy-published-9"), b"9 3\n").expect("marker");
        std::fs::write(root.join(CURRENT_FILE), b"gen-000001\n").expect("CURRENT");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge C");
        atomicpub_assert_exact(&root, &schema);
        assert!(
            !root.join(".seg-9--ts").exists(),
            "C: redo completes segment cleanup"
        );
        cases += 1;
    }

    // D: kill after flip + segment cleanup (no segs left).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        let gen = root.join("gen-000001");
        std::fs::create_dir_all(&gen).expect("gen");
        std::fs::write(gen.join("ts"), &ts).expect("ts");
        std::fs::write(gen.join("sym"), &sym).expect("sym");
        std::fs::write(gen.join("px"), &px).expect("px");
        std::fs::write(gen.join(".copy-published-9"), b"9 3\n").expect("marker");
        std::fs::write(root.join(CURRENT_FILE), b"gen-000001\n").expect("CURRENT");
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge D");
        atomicpub_assert_exact(&root, &schema);
        cases += 1;
    }

    // E: kill after rename to gen-N, before CURRENT flip (stray gen).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        let gen = root.join("gen-000007");
        std::fs::create_dir_all(&gen).expect("gen");
        std::fs::write(gen.join("ts"), &ts).expect("ts");
        std::fs::write(gen.join("sym"), &sym).expect("sym");
        std::fs::write(gen.join("px"), &px).expect("px");
        std::fs::write(gen.join(".copy-published-9"), b"9 3\n").expect("marker");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge E");
        atomicpub_assert_exact(&root, &schema);
        assert_eq!(
            std::fs::read_to_string(root.join(CURRENT_FILE))
                .expect("CURRENT")
                .trim(),
            "gen-000007",
            "E: stray marked generation flipped"
        );
        cases += 1;
    }

    // F: rollback-truncated marked generation (kill after flip,
    // commit then failed and rolled the gen back to 0 rows; segs
    // intact): redo rebuilds beside and flips a fresh generation.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        let gen = root.join("gen-000001");
        std::fs::create_dir_all(&gen).expect("gen");
        for name in ["ts", "sym", "px"] {
            std::fs::write(gen.join(name), b"").expect("empty col");
        }
        std::fs::write(gen.join(".copy-published-9"), b"9 3\n").expect("marker");
        std::fs::write(root.join(CURRENT_FILE), b"gen-000001\n").expect("CURRENT");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge F");
        atomicpub_assert_exact(&root, &schema);
        assert_ne!(
            std::fs::read_to_string(root.join(CURRENT_FILE))
                .expect("CURRENT")
                .trim(),
            "gen-000001",
            "F: rebuilt generation flipped"
        );
        cases += 1;
    }

    // G: old-code torn shape (first fixed column renamed full, the
    // rest missing) with complete segments: the in-place fallthrough
    // overwrites positionally to the exact rows.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::write(root.join("ts"), &ts).expect("live ts full");
        atomicpub_write_segs(&root, 9);
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge G");
        atomicpub_assert_exact(&root, &schema);
        cases += 1;
    }

    eprintln!("atomicpub_start0_crash_states_redo_exact: N={cases} cases exact");
    assert_eq!(cases, 7);
}

/// #556 var-kept-tail window: a kill after the blob rename but
/// before the offsets rename of `merge_var_segment_in_place` must
/// redo through the marker to the exact tail bytes. The no-marker
/// redo is the negative control: it garbles the tail (the pre-fix
/// behavior), proving the marker is what carries the redo.
#[test]
fn atomicpub_var_overwrite_blob_only_redo_exact() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    assert!(schema[1].is_text_var_column());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("t");
    std::fs::create_dir_all(&root).expect("root");

    fn write_text_seg(root: &Path, txid: u64, ts: &[i64], vals: &[&str]) {
        let tsb: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--ts")), tsb).expect("seg ts");
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in vals {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        let offb: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--txt")), offb).expect("seg offsets");
        std::fs::write(root.join(format!(".seg-{txid}--txt~var")), blob).expect("seg blob");
    }
    fn read_u64s(path: &Path) -> Vec<u64> {
        let raw = std::fs::read(path).expect("read u64s");
        raw.as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect()
    }

    // Live: 4 rows via a start-0 segment publish (txid 1).
    write_text_seg(&root, 1, &[10, 20, 30, 40], &["head", "aa", "bb", "tail"]);
    let mut noop = || Ok(());
    merge_segment_into_live(&root, &schema, 1, 0, 4, true, &mut noop).expect("seed merge");
    let storage = resolve_storage_dir(&root);
    let old_offsets = std::fs::read(storage.join("txt")).expect("old offsets");
    let old_blob = std::fs::read(storage.join("txt~var")).expect("old blob");
    let old_ts = std::fs::read(storage.join("ts")).expect("old ts");
    let old_off = read_u64s(&storage.join("txt"));

    // Overwrite window [1,3) with different-length values (txid 2):
    // row 3 ("tail") is the kept tail the blob-rename window endangers.
    write_text_seg(&root, 2, &[21, 31], &["longer-value", "z"]);
    merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("overwrite merge");
    let want_offsets = std::fs::read(storage.join("txt")).expect("want offsets");
    let want_blob = std::fs::read(storage.join("txt~var")).expect("want blob");
    let want_ts = std::fs::read(storage.join("ts")).expect("want ts");
    let new_off = read_u64s(&storage.join("txt"));
    assert_eq!(
        new_off.len(),
        5,
        "overwrite keeps 4 rows (5 offsets): {new_off:?}"
    );
    assert_eq!(
        new_off.last().copied(),
        Some(want_blob.len() as u64),
        "tail offsets must land exactly at the blob end: {new_off:?}"
    );

    // Rebuild the blob-only kill state: new blob live, old offsets
    // restored, old ts restored, redo marker present.
    let marker_path = root.join(".varmerge-2--txt.redo");
    let base = old_off[1];
    let seg_eff = new_off[3] - base;
    let old_span = old_off[3] - base;
    let paint_blob_only = |with_marker: bool| {
        std::fs::write(storage.join("txt"), &old_offsets).expect("restore old offsets");
        // blob stays at the new bytes (already written by the merge)
        std::fs::write(storage.join("ts"), &old_ts).expect("restore old ts");
        if with_marker {
            std::fs::write(
                &marker_path,
                format!(
                    "1 2 {base} {seg_eff} {old_span} {} {}\n",
                    old_blob.len(),
                    want_blob.len()
                ),
            )
            .expect("marker");
        } else {
            let _ = std::fs::remove_file(&marker_path);
        }
    };

    // Positive: marker redo reconstructs exactly.
    paint_blob_only(true);
    merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("marker redo");
    assert_eq!(
        std::fs::read(storage.join("txt")).expect("redo offsets"),
        want_offsets,
        "marker redo offsets exact"
    );
    assert_eq!(
        std::fs::read(storage.join("txt~var")).expect("redo blob"),
        want_blob,
        "marker redo blob exact (tail preserved)"
    );
    assert_eq!(
        std::fs::read(storage.join("ts")).expect("redo ts"),
        want_ts,
        "marker redo ts exact"
    );
    assert!(!marker_path.exists(), "marker spent after redo");

    // Negative control: without the marker the same redo garbles the
    // tail (pre-fix behavior) — the oracle can fail.
    paint_blob_only(false);
    merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("nomarker redo");
    let garbled = std::fs::read(storage.join("txt~var")).expect("nomarker blob");
    assert_ne!(
        garbled, want_blob,
        "no-marker redo must garble the kept tail (negative control)"
    );
    eprintln!(
        "atomicpub_var_overwrite_blob_only_redo_exact: N=2 (marker exact, no-marker garbled)"
    );

    // Same-total-length overwrite: per-row spans differ but the
    // window end offset coincides — the strengthened window check
    // must not skip the merge (the old length-only check would).
    let dir2 = tempfile::tempdir().expect("tempdir");
    let root2 = dir2.path().join("t");
    std::fs::create_dir_all(&root2).expect("root2");
    write_text_seg(&root2, 1, &[10, 20, 30, 40], &["h", "aaa", "bbb", "t"]);
    merge_segment_into_live(&root2, &schema, 1, 0, 4, true, &mut noop).expect("seed2");
    let storage2 = resolve_storage_dir(&root2);
    write_text_seg(&root2, 2, &[21, 31], &["a", "bbbbb"]);
    merge_segment_into_live(&root2, &schema, 2, 1, 2, true, &mut noop).expect("same-len merge");
    let off2 = read_u64s(&storage2.join("txt"));
    assert_eq!(
        off2,
        vec![0, 2, 4, 10, 12],
        "same-total overwrite must apply new per-row spans: {off2:?}"
    );
}

/// #543: every crash point of the zero-copy TEXT transform must
/// redo to the exact committed bytes through the REAL boot order
/// (per-partition recovery first, then the segment redo merge).
/// Crash states are painted by hand (the atomicpub precedent):
/// live bytes from a completed merge, rewound to the instant after
/// a named syscall of the transform publish. Boot recovery runs
/// BEFORE the redo, exactly as `Database::recover_all` +
/// journal/WAL replay do.
#[test]
fn copy543_transform_crash_states_redo_exact() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    assert!(schema[1].is_text_var_column());

    fn write_text_seg(root: &Path, txid: u64, ts: &[i64], vals: &[&str]) {
        let tsb: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--ts")), tsb).expect("seg ts");
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in vals {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        let offb: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--txt")), offb).expect("seg offsets");
        std::fs::write(root.join(format!(".seg-{txid}--txt~var")), blob).expect("seg blob");
    }
    fn read_u64s(path: &Path) -> Vec<u64> {
        let raw = std::fs::read(path).expect("read u64s");
        raw.as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect()
    }
    fn live_bytes(root: &Path) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        let storage = resolve_storage_dir(root);
        (
            std::fs::read(storage.join("ts")).expect("live ts"),
            std::fs::read(storage.join("txt")).expect("live offsets"),
            std::fs::read(storage.join("txt~var")).expect("live blob"),
        )
    }
    fn paint_marker(
        root: &Path,
        txid: u64,
        start: u64,
        rows: u64,
        old_off: &[u64],
        want_off: &[u64],
        old_blob_len: usize,
        want_blob: &[u8],
    ) {
        let base = old_off[start as usize];
        let end = (start + rows) as usize;
        let seg_eff = want_off[end] - base;
        let old_span = old_off.get(end).copied().unwrap_or(base) - base;
        std::fs::write(
            root.join(format!(".varmerge-{txid}--txt.redo")),
            format!(
                "{start} {rows} {base} {seg_eff} {old_span} {old_blob_len} {} {}\n",
                want_blob.len(),
                crc32c_fast(want_blob) as u64
            ),
        )
        .expect("marker");
    }
    fn boot_then_redo(
        root: &Path,
        schema: &[ColumnDef],
        txid: u64,
        start: u64,
        rows: u64,
    ) -> Result<()> {
        // Real boot order: per-partition recovery (may truncate /
        // refuse), then the committed segment redo merge.
        recover_partition_dir(root, schema)?;
        let mut noop = || Ok(());
        merge_segment_into_live(root, schema, txid, start, rows, true, &mut noop)
    }
    fn assert_exact(
        root: &Path,
        schema: &[ColumnDef],
        want: &(Vec<u8>, Vec<u8>, Vec<u8>),
        want_rows: u64,
        tag: &str,
    ) {
        let got = live_bytes(root);
        assert_eq!(&got.0, &want.0, "{tag}: ts exact");
        assert_eq!(&got.1, &want.1, "{tag}: txt offsets exact");
        assert_eq!(&got.2, &want.2, "{tag}: txt blob exact");
        let storage = resolve_storage_dir(root);
        let offs = read_u64s(&storage.join("txt"));
        assert_eq!(
            offs.len() as u64,
            want_rows + 1,
            "{tag}: row count from offsets"
        );
        assert_eq!(
            offs.last().copied(),
            Some(got.2.len() as u64),
            "{tag}: blob ends at last offset"
        );
        // A second boot pass must be a no-op (rows_dropped == 0).
        let report = recover_partition_dir(root, schema).expect("second recovery");
        assert_eq!(report.rows_dropped, 0, "{tag}: second boot drops nothing");
        assert_eq!(
            report.row_count as u64, want_rows,
            "{tag}: second boot keeps rows"
        );
    }
    let mut cases = 0usize;

    // ---- B4 kept-tail, blob grows: kill after blob rename, before
    // offsets rename (marker present). Recovery must not trim the
    // new blob to the old offsets' last entry.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20, 30, 40], &["head", "aa", "bb", "tail"]);
        merge_segment_into_live(&root, &schema, 1, 0, 4, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (old_ts, old_off_b, old_blob) = live_bytes(&root);
        let old_off = read_u64s(&storage.join("txt"));
        write_text_seg(&root, 2, &[21, 31], &["longer-value", "z"]);
        merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        let want_off = read_u64s(&storage.join("txt"));
        assert!(
            want.2.len() > old_blob.len(),
            "case setup: blob must grow (old {} want {})",
            old_blob.len(),
            want.2.len()
        );
        // Paint B4: old offsets + old ts, NEW blob, marker.
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        paint_marker(&root, 2, 1, 2, &old_off, &want_off, old_blob.len(), &want.2);
        boot_then_redo(&root, &schema, 2, 1, 2).expect("B4 kept-tail grow redo");
        assert_exact(&root, &schema, &want, 4, "B4 kept-tail grow");
        cases += 1;
    }

    // ---- B4 kept-tail, blob shrinks below old offsets' last
    // entry: kill after blob rename. Recovery must not cap the
    // var column at its honest prefix and cut the tail rows away.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(
            &root,
            1,
            &[10, 20, 30, 40],
            &["head", "longer-value", "another-long", "tail"],
        );
        merge_segment_into_live(&root, &schema, 1, 0, 4, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (old_ts, old_off_b, old_blob) = live_bytes(&root);
        let old_off = read_u64s(&storage.join("txt"));
        write_text_seg(&root, 2, &[21, 31], &["a", "b"]);
        merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        let want_off = read_u64s(&storage.join("txt"));
        assert!(
            want.2.len() < old_blob.len(),
            "case setup: blob must shrink (old {} want {})",
            old_blob.len(),
            want.2.len()
        );
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        paint_marker(&root, 2, 1, 2, &old_off, &want_off, old_blob.len(), &want.2);
        boot_then_redo(&root, &schema, 2, 1, 2).expect("B4 kept-tail shrink redo");
        assert_exact(&root, &schema, &want, 4, "B4 kept-tail shrink");
        cases += 1;
    }

    // ---- B4 kept-tail, same total blob length, different per-row
    // spans (delta 0): kill after blob rename. Recovery sees a
    // healthy-length pair; redo must rebuild from the segment.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20, 30, 40], &["h", "aaa", "bbb", "t"]);
        merge_segment_into_live(&root, &schema, 1, 0, 4, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (old_ts, old_off_b, old_blob) = live_bytes(&root);
        let old_off = read_u64s(&storage.join("txt"));
        write_text_seg(&root, 2, &[21, 31], &["a", "bbbbb"]);
        merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        let want_off = read_u64s(&storage.join("txt"));
        assert_eq!(
            want.2.len(),
            old_blob.len(),
            "case setup: delta-0 total length"
        );
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        paint_marker(&root, 2, 1, 2, &old_off, &want_off, old_blob.len(), &want.2);
        boot_then_redo(&root, &schema, 2, 1, 2).expect("B4 kept-tail delta0 redo");
        assert_exact(&root, &schema, &want, 4, "B4 kept-tail delta0");
        cases += 1;
    }

    // ---- B4 append with a checkpoint sidecar: kill after blob
    // rename, before offsets rename. The sidecar describes the
    // pre-COPY blob; recovery must not register the partition
    // damaged for the pending publish (that fences WAL replay),
    // and the fixed columns (already merged to the new row count)
    // truncate back to the append start for the redo.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20], &["head", "alpha"]);
        merge_segment_into_live(&root, &schema, 1, 0, 2, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        write_partition_checksums(&storage, &schema).expect("checkpoint sidecar");
        let (old_ts, old_off_b, old_blob) = live_bytes(&root);
        let old_off = read_u64s(&storage.join("txt"));
        write_text_seg(&root, 2, &[30, 40], &["new-value", "alpha"]);
        merge_segment_into_live(&root, &schema, 2, 2, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        let want_off = read_u64s(&storage.join("txt"));
        // Paint B4 append: NEW ts (merged first), old offsets,
        // NEW blob (head prefix + transformed segment), marker.
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        let _ = old_ts;
        paint_marker(&root, 2, 2, 2, &old_off, &want_off, old_blob.len(), &want.2);
        boot_then_redo(&root, &schema, 2, 2, 2).expect("B4 append sidecar redo");
        assert_exact(&root, &schema, &want, 4, "B4 append sidecar");
        cases += 1;
    }

    // ---- B4 append without sidecar and without marker (the
    // pre-fix product state): recovery trims the blob to the head
    // prefix and the redo rebuilds from the segment.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20], &["head", "alpha"]);
        merge_segment_into_live(&root, &schema, 1, 0, 2, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (_old_ts, old_off_b, _old_blob) = live_bytes(&root);
        write_text_seg(&root, 2, &[30, 40], &["new-value", "alpha"]);
        merge_segment_into_live(&root, &schema, 2, 2, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        // No marker painted: the old product wrote none for appends.
        boot_then_redo(&root, &schema, 2, 2, 2).expect("B4 append nomarker redo");
        assert_exact(&root, &schema, &want, 4, "B4 append nomarker");
        cases += 1;
    }

    // ---- M1 append, kill after the fixed column merged but
    // before the var publish started (old blob + old offsets,
    // new ts): recovery truncates ts to the append start, redo
    // merges exactly.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20], &["head", "alpha"]);
        merge_segment_into_live(&root, &schema, 1, 0, 2, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (old_ts, _old_off_b, _old_blob) = live_bytes(&root);
        write_text_seg(&root, 2, &[30, 40], &["new-value", "alpha"]);
        merge_segment_into_live(&root, &schema, 2, 2, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        std::fs::write(storage.join("txt"), &_old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("txt~var"), &_old_blob).expect("rewind blob");
        // ts back to NEW (the merged-first column), var pair old:
        std::fs::write(storage.join("ts"), &{
            let mut b = old_ts.clone();
            b.extend_from_slice(&want.0[old_ts.len()..]);
            b
        })
        .expect("ts merged only");
        boot_then_redo(&root, &schema, 2, 2, 2).expect("M1 redo");
        assert_exact(&root, &schema, &want, 4, "M1 fixed-only merged");
        cases += 1;
    }

    // ---- M2 append, kill after the var pair published but
    // before a later fixed column: here ts precedes txt, so paint
    // the mirror (old ts, new var pair) — recovery cuts the var
    // offsets to the ts row count and the redo rebuilds exactly.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20], &["head", "alpha"]);
        merge_segment_into_live(&root, &schema, 1, 0, 2, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let (old_ts, _o, _b) = live_bytes(&root);
        write_text_seg(&root, 2, &[30, 40], &["new-value", "alpha"]);
        merge_segment_into_live(&root, &schema, 2, 2, 2, true, &mut noop).expect("want merge");
        let want = live_bytes(&root);
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        boot_then_redo(&root, &schema, 2, 2, 2).expect("M2 redo");
        assert_exact(&root, &schema, &want, 4, "M2 var-only merged");
        cases += 1;
    }

    // ---- A-path start-0 TEXT staging crash states (the #543
    // shape): staging partial, staging complete unmarked,
    // staging complete + marker, stray renamed generation.
    // Reference bytes come from a clean merge of the same segs.
    let (ref_ts, ref_off, ref_blob) = {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 9, &[1, 2, 3], &["alpha", "beta", "alpha"]);
        merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("ref merge");
        live_bytes(&root)
    };
    let want_a = (ref_ts, ref_off, ref_blob);
    for variant in ["partial-staging", "complete-nomarker", "complete-marker", "stray-gen"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        write_text_seg(&root, 9, &[1, 2, 3], &["alpha", "beta", "alpha"]);
        match variant {
            "partial-staging" => {
                let staging = root.join(".copy-tmp-9");
                std::fs::create_dir_all(&staging).expect("staging");
                std::fs::write(staging.join("txt~var"), &want_a.2[..4]).expect("partial blob");
            }
            "complete-nomarker" => {
                let staging = root.join(".copy-tmp-9");
                std::fs::create_dir_all(&staging).expect("staging");
                std::fs::write(staging.join("ts"), &want_a.0).expect("staging ts");
                std::fs::write(staging.join("txt"), &want_a.1).expect("staging offsets");
                std::fs::write(staging.join("txt~var"), &want_a.2).expect("staging blob");
            }
            "complete-marker" => {
                let staging = root.join(".copy-tmp-9");
                std::fs::create_dir_all(&staging).expect("staging");
                std::fs::write(staging.join("ts"), &want_a.0).expect("staging ts");
                std::fs::write(staging.join("txt"), &want_a.1).expect("staging offsets");
                std::fs::write(staging.join("txt~var"), &want_a.2).expect("staging blob");
                std::fs::write(staging.join(".copy-published-9"), b"9 3\n").expect("marker");
            }
            _ => {
                let gen = root.join("gen-000007");
                std::fs::create_dir_all(&gen).expect("gen");
                std::fs::write(gen.join("ts"), &want_a.0).expect("gen ts");
                std::fs::write(gen.join("txt"), &want_a.1).expect("gen offsets");
                std::fs::write(gen.join("txt~var"), &want_a.2).expect("gen blob");
                std::fs::write(gen.join(".copy-published-9"), b"9 3\n").expect("marker");
            }
        }
        boot_then_redo(&root, &schema, 9, 0, 3)
            .unwrap_or_else(|e| panic!("A-path {variant} redo: {e}"));
        assert_exact(&root, &schema, &want_a, 3, &format!("A-path {variant}"));
        cases += 1;
    }

    eprintln!("copy543_transform_crash_states_redo_exact: N={cases} cases exact");
    assert_eq!(cases, 11);
}

/// #543 negative controls: the pending-publish guard must never
/// bless real damage. A flipped byte inside the pending window
/// refuses at boot recovery (round 2: the marker CRC disarms the
/// guard; round 1 refused at the redo window check instead); a
/// flipped byte in a fixed column still refuses at boot recovery
/// even with a pending marker present; a torn blob (length
/// matching neither the old nor the new layout) is never
/// preserved silently.
#[test]
fn copy543_transform_damage_still_refused() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    fn write_text_seg(root: &Path, txid: u64, ts: &[i64], vals: &[&str]) {
        let tsb: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--ts")), tsb).expect("seg ts");
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in vals {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        let offb: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--txt")), offb).expect("seg offsets");
        std::fs::write(root.join(format!(".seg-{txid}--txt~var")), blob).expect("seg blob");
    }
    fn read_u64s(path: &Path) -> Vec<u64> {
        let raw = std::fs::read(path).expect("read u64s");
        raw.as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect()
    }
    /// Seed 4 rows, checkpoint, apply tx2 overwrite [1,3), return
    /// (dir, root, want_blob) paused at the B4 blob-rename state
    /// (old offsets, new blob, marker painted).
    fn paint_b4_tail(schema: &[ColumnDef]) -> (tempfile::TempDir, PathBuf, Vec<u8>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20, 30, 40], &["head", "aa", "bb", "tail"]);
        merge_segment_into_live(&root, schema, 1, 0, 4, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        write_partition_checksums(&storage, schema).expect("sidecar");
        let old_ts = std::fs::read(storage.join("ts")).expect("old ts");
        let old_off_b = std::fs::read(storage.join("txt")).expect("old offsets");
        let old_blob = std::fs::read(storage.join("txt~var")).expect("old blob");
        let old_off = read_u64s(&storage.join("txt"));
        write_text_seg(&root, 2, &[21, 31], &["longer-value", "z"]);
        merge_segment_into_live(&root, schema, 2, 1, 2, true, &mut noop).expect("want merge");
        let want_blob = std::fs::read(storage.join("txt~var")).expect("want blob");
        let want_off = read_u64s(&storage.join("txt"));
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        let base = old_off[1];
        std::fs::write(
            root.join(".varmerge-2--txt.redo"),
            format!(
                "1 2 {base} {} {} {} {} {}\n",
                want_off[3] - base,
                old_off[3] - base,
                old_blob.len(),
                want_blob.len(),
                crc32c_fast(&want_blob) as u64
            ),
        )
        .expect("marker");
        (dir, root, want_blob)
    }

    let mut cases = 0usize;

    // Flipped byte inside the pending window: round-1 expectation
    // was refusal at the redo window check after recovery passed;
    // round 2 strengthens this — the marker's new-blob CRC no
    // longer matches, the guard never arms, and boot recovery
    // itself refuses on the checkpoint mismatch. Stronger
    // refusal (earlier, louder), same never-publish guarantee.
    {
        let (_dir, root, _want_blob) = paint_b4_tail(&schema);
        let storage = resolve_storage_dir(&root);
        let blob_path = storage.join("txt~var");
        let mut blob = std::fs::read(&blob_path).expect("blob");
        let offs = read_u64s(&storage.join("txt"));
        blob[offs[1] as usize] ^= 0xFF;
        std::fs::write(&blob_path, &blob).expect("flip window byte");
        let err = recover_partition_dir(&root, &schema)
            .expect_err("flipped window byte must refuse recovery (CRC disarms)");
        assert!(
            format!("{err:?}").contains("Corrupt"),
            "refusal names corruption: {err:?}"
        );
        cases += 1;
    }

    // Flipped byte in a FIXED column's checkpointed prefix, with a
    // pending marker present: boot recovery must still refuse
    // (the guard covers only the pending var blob).
    {
        let (_dir, root, want_blob) = paint_b4_tail(&schema);
        let storage = resolve_storage_dir(&root);
        let mut ts = std::fs::read(storage.join("ts")).expect("ts");
        ts[0] ^= 0xFF;
        std::fs::write(storage.join("ts"), &ts).expect("flip ts");
        let blob_before = std::fs::read(storage.join("txt~var")).expect("blob");
        let err = recover_partition_dir(&root, &schema)
            .expect_err("flipped fixed column must refuse recovery");
        assert!(
            format!("{err:?}").contains("Corrupt"),
            "refusal is corruption: {err:?}"
        );
        assert_eq!(
            std::fs::read(storage.join("txt~var")).expect("blob"),
            blob_before,
            "refused recovery leaves files untouched"
        );
        assert_eq!(blob_before, want_blob, "case setup: blob is the new blob");
        cases += 1;
    }

    // Torn blob: length matches neither marker layout. Recovery
    // must not preserve it as a pending publish; the outcome is
    // refusal or a redo that does not reproduce the want bytes
    // silently (never exact-by-luck).
    {
        let (_dir, root, want_blob) = paint_b4_tail(&schema);
        let storage = resolve_storage_dir(&root);
        let blob_path = storage.join("txt~var");
        let mut blob = std::fs::read(&blob_path).expect("blob");
        blob.truncate(blob.len() - 3);
        std::fs::write(&blob_path, &blob).expect("tear blob");
        let recovered = recover_partition_dir(&root, &schema);
        let redone = recovered.and_then(|_| {
            let mut noop = || Ok(());
            merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop)
        });
        if let Ok(()) = redone {
            let got = std::fs::read(storage.join("txt~var")).expect("blob after redo");
            assert_ne!(got, want_blob, "torn blob must not redo to exact bytes");
        }
        cases += 1;
    }

    eprintln!("copy543_transform_damage_still_refused: N={cases} cases refused/guarded");
    assert_eq!(cases, 3);
}

/// #543 round 2 (review NO-GO): a stale or forged `.varmerge-*.redo`
/// marker must never exempt certified bytes from verification.
/// Only a genuinely pending publish — live txid segment, offsets
/// exactly in the pre-publish layout, blob bound by the marker's
/// CRC and by the segment window — may arm the recovery guard,
/// and spent markers are removed by recovery. Every damaged
/// variant below must refuse at boot recovery.
#[test]
fn copy543_stale_or_forged_marker_never_exempts_damage() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    fn write_text_seg(root: &Path, txid: u64, ts: &[i64], vals: &[&str]) {
        let tsb: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--ts")), tsb).expect("seg ts");
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in vals {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        let offb: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(root.join(format!(".seg-{txid}--txt")), offb).expect("seg offsets");
        std::fs::write(root.join(format!(".seg-{txid}--txt~var")), blob).expect("seg blob");
    }
    fn read_u64s(path: &Path) -> Vec<u64> {
        let raw = std::fs::read(path).expect("read u64s");
        raw.as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect()
    }
    /// Seed 4 rows (tx1), apply tx2 overwrite [1,3); return
    /// (dir, root, want_blob, old_off, want_off, old_blob_len,
    /// old_ts, old_blob). Live state is the completed want state.
    #[allow(clippy::type_complexity)]
    fn seed_want(
        schema: &[ColumnDef],
    ) -> (
        tempfile::TempDir,
        PathBuf,
        Vec<u8>,
        Vec<u64>,
        Vec<u64>,
        usize,
        Vec<u8>,
        Vec<u8>,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        std::fs::create_dir_all(&root).expect("root");
        let mut noop = || Ok(());
        write_text_seg(&root, 1, &[10, 20, 30, 40], &["head", "aa", "bb", "tail"]);
        merge_segment_into_live(&root, schema, 1, 0, 4, true, &mut noop).expect("seed");
        let storage = resolve_storage_dir(&root);
        let old_off = read_u64s(&storage.join("txt"));
        let old_blob = std::fs::read(storage.join("txt~var")).expect("old blob");
        let old_blob_len = old_blob.len();
        let old_ts = std::fs::read(storage.join("ts")).expect("old ts");
        write_text_seg(&root, 2, &[21, 31], &["longer-value", "z"]);
        merge_segment_into_live(&root, schema, 2, 1, 2, true, &mut noop).expect("want merge");
        let want_blob = std::fs::read(storage.join("txt~var")).expect("want blob");
        let want_off = read_u64s(&storage.join("txt"));
        (
            dir,
            root,
            want_blob,
            old_off,
            want_off,
            old_blob_len,
            old_ts,
            old_blob,
        )
    }
    /// Rewind live files to the pre-tx2 state, certify THAT state
    /// (the checkpoint a B4 crash leaves behind), then restore the
    /// new blob: the genuine B4 crash instant.
    fn rewind_and_certify_old(
        root: &Path,
        schema: &[ColumnDef],
        old_ts: &[u8],
        old_off: &[u64],
        old_blob: &[u8],
        want_blob: &[u8],
    ) {
        let storage = resolve_storage_dir(root);
        std::fs::write(storage.join("ts"), old_ts).expect("rewind ts");
        let old_off_b: Vec<u8> = old_off.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("txt~var"), old_blob).expect("rewind blob");
        certify(root, schema);
        std::fs::write(storage.join("txt~var"), want_blob).expect("new blob live");
    }
    fn certify(root: &Path, schema: &[ColumnDef]) {
        write_partition_checksums_trusted(&resolve_storage_dir(root), schema).expect("certify");
    }
    fn flip_blob(root: &Path, at: usize) -> Vec<u8> {
        let storage = resolve_storage_dir(root);
        let mut blob = std::fs::read(storage.join("txt~var")).expect("blob");
        blob[at] ^= 0xFF;
        std::fs::write(storage.join("txt~var"), &blob).expect("flip");
        blob
    }

    let mut cases = 0usize;

    // C1 (reviewer A4): stale 7-field marker for the finished tx1,
    // field7 == live blob length, certified blob bit-flipped.
    // Recovery must refuse and remove the dead marker.
    {
        let (_dir, root, _want_blob, _old_off, want_off, _old_len, _old_ts, _old_blob) =
            seed_want(&schema);
        certify(&root, &schema);
        let storage = resolve_storage_dir(&root);
        let blob_len = std::fs::metadata(storage.join("txt~var")).expect("blob len").len();
        let marker = root.join(".varmerge-1--txt.redo");
        std::fs::write(
            &marker,
            format!("0 4 0 {} {} {} {}\n", want_off[4], want_off[4], 0, blob_len),
        )
        .expect("stale marker");
        flip_blob(&root, want_off[1] as usize);
        let err = recover_partition_dir(&root, &schema)
            .expect_err("C1 stale marker must not exempt bit rot");
        assert!(format!("{err:?}").contains("Corrupt"), "C1 err={err:?}");
        assert!(!marker.exists(), "C1 dead marker removed by recovery");
        cases += 1;
    }

    // C2: stale marker forged with a CRC over the flipped blob
    // (8 fields), still txid1 with no segment and inconsistent
    // offsets fields. Must refuse; dead marker removed.
    {
        let (_dir, root, _want_blob, _old_off, want_off, _old_len, _old_ts, _old_blob) =
            seed_want(&schema);
        certify(&root, &schema);
        let flipped = flip_blob(&root, want_off[1] as usize);
        let blob_len = flipped.len() as u64;
        let marker = root.join(".varmerge-1--txt.redo");
        std::fs::write(
            &marker,
            format!(
                "0 4 0 {} {} {} {} {}\n",
                want_off[4],
                want_off[4],
                0,
                blob_len,
                crc32c_fast(&flipped) as u64
            ),
        )
        .expect("forged marker");
        let err = recover_partition_dir(&root, &schema)
            .expect_err("C2 forged-CRC stale marker must not exempt bit rot");
        assert!(format!("{err:?}").contains("Corrupt"), "C2 err={err:?}");
        assert!(!marker.exists(), "C2 dead marker removed by recovery");
        cases += 1;
    }

    // C3: genuine-shaped B4 state (tx2 segment live, old offsets,
    // new blob) with an old-format 7-field marker, head byte
    // (untouched prefix) flipped. The untouched bytes are not
    // covered by any length-only guard: recovery must refuse.
    {
        let (_dir, root, want_blob, old_off, want_off, old_blob_len, old_ts, old_blob) =
            seed_want(&schema);
        rewind_and_certify_old(&root, &schema, &old_ts, &old_off, &old_blob, &want_blob);
        let base = old_off[1];
        let marker = root.join(".varmerge-2--txt.redo");
        std::fs::write(
            &marker,
            format!(
                "1 2 {base} {} {} {} {}\n",
                want_off[3] - base,
                old_off[3] - base,
                old_blob_len,
                want_blob.len()
            ),
        )
        .expect("marker");
        flip_blob(&root, 1); // first head literal byte, outside the window
        let err = recover_partition_dir(&root, &schema)
            .expect_err("C3 flipped untouched head byte must refuse");
        assert!(format!("{err:?}").contains("Corrupt"), "C3 err={err:?}");
        cases += 1;
    }

    // C4: genuine B4 shape, window byte flipped, marker field8
    // CRC forged to match the flipped blob. The segment window
    // check must catch what the CRC no longer can.
    {
        let (_dir, root, want_blob, old_off, want_off, old_blob_len, old_ts, old_blob) =
            seed_want(&schema);
        rewind_and_certify_old(&root, &schema, &old_ts, &old_off, &old_blob, &want_blob);
        let flipped = flip_blob(&root, old_off[1] as usize);
        let base = old_off[1];
        let marker = root.join(".varmerge-2--txt.redo");
        std::fs::write(
            &marker,
            format!(
                "1 2 {base} {} {} {} {} {}\n",
                want_off[3] - base,
                old_off[3] - base,
                old_blob_len,
                want_blob.len(),
                crc32c_fast(&flipped) as u64
            ),
        )
        .expect("forged crc marker");
        let err = recover_partition_dir(&root, &schema)
            .expect_err("C4 forged-CRC window flip must refuse");
        assert!(format!("{err:?}").contains("Corrupt"), "C4 err={err:?}");
        cases += 1;
    }

    // C5: B5 pair-complete with a genuine pending marker still
    // present (crash before marker removal), no sidecar: recovery
    // is a no-op and removes the spent marker; redo stays exact.
    {
        let (_dir, root, want_blob, old_off, want_off, old_blob_len, _old_ts, _old_blob) =
            seed_want(&schema);
        let base = old_off[1];
        let marker = root.join(".varmerge-2--txt.redo");
        std::fs::write(
            &marker,
            format!(
                "1 2 {base} {} {} {} {} {}\n",
                want_off[3] - base,
                old_off[3] - base,
                old_blob_len,
                want_blob.len(),
                crc32c_fast(&want_blob) as u64
            ),
        )
        .expect("marker");
        let rep = recover_partition_dir(&root, &schema).expect("C5 recovery");
        assert_eq!(rep.row_count, 4, "C5 rows kept");
        assert_eq!(rep.rows_dropped, 0, "C5 nothing dropped");
        assert!(!marker.exists(), "C5 spent marker removed by recovery");
        let mut noop = || Ok(());
        merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("C5 redo");
        let storage = resolve_storage_dir(&root);
        assert_eq!(
            std::fs::read(storage.join("txt~var")).expect("blob"),
            want_blob,
            "C5 blob exact after redo"
        );
        cases += 1;
    }

    // C6: B3 marker durable but blob rename lost (old blob live):
    // recovery keeps the marker for the redo, redo exact, marker
    // spent by the redo itself.
    {
        let (_dir, root, want_blob, old_off, want_off, old_blob_len, old_ts, old_blob) =
            seed_want(&schema);
        let storage = resolve_storage_dir(&root);
        // Rewind everything to the pre-tx2 live state and certify it
        // (the B3 instant: marker durable, blob rename lost).
        std::fs::write(storage.join("ts"), &old_ts).expect("rewind ts");
        let old_off_b: Vec<u8> = old_off.iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(storage.join("txt"), &old_off_b).expect("rewind offsets");
        std::fs::write(storage.join("txt~var"), &old_blob).expect("rewind blob");
        certify(&root, &schema);
        let mut noop = || Ok(());
        let base = old_off[1];
        let marker = root.join(".varmerge-2--txt.redo");
        std::fs::write(
            &marker,
            format!(
                "1 2 {base} {} {} {} {} {}\n",
                want_off[3] - base,
                old_off[3] - base,
                old_blob_len,
                want_blob.len(),
                crc32c_fast(&want_blob) as u64
            ),
        )
        .expect("marker");
        let rep = recover_partition_dir(&root, &schema).expect("C6 recovery");
        assert_eq!(rep.rows_dropped, 0, "C6 nothing dropped");
        assert!(marker.exists(), "C6 genuine B3 marker kept for redo");
        merge_segment_into_live(&root, &schema, 2, 1, 2, true, &mut noop).expect("C6 redo");
        assert_eq!(
            std::fs::read(storage.join("txt~var")).expect("blob"),
            want_blob,
            "C6 blob exact after redo"
        );
        assert!(!marker.exists(), "C6 marker spent by redo");
        cases += 1;
    }

    eprintln!("copy543_stale_or_forged_marker_never_exempts_damage: N={cases} cases refused/cleaned");
    assert_eq!(cases, 6);
}

/// #568 regression through the boot-recovery (user) path: a
/// standalone COPY journal COMMIT rolls forward at boot by
/// re-merging its segment at the recorded `[start, end)` window.
/// When INSERTs acked after the COPY appended a tail beyond `end`
/// (phys > end, journal still present), the redo must overwrite
/// only `[2, 4)` and preserve the kept tail row exactly. On base
/// the kept-tail TEXT offsets shifted by the full segment length
/// instead of the window delta, pointing the tail row past the
/// blob end.
#[test]
fn journal_rollforward_segment_kept_tail_text_exact_568() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    assert!(schema[1].is_text_var_column());
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    let part = dir.path().join(date.to_string()).join("trades");
    fs::create_dir_all(&part).expect("partition dir");
    crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema");

    fn text_pair(vals: &[&str]) -> (Vec<u8>, Vec<u8>) {
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in vals {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        (
            offsets.iter().flat_map(|o| o.to_le_bytes()).collect(),
            blob,
        )
    }
    fn ts_bytes(ts: &[i64]) -> Vec<u8> {
        ts.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    // Live: 5 rows — 2 head, the [2,4) window the segment will
    // overwrite, and 1 post-publish INSERT tail row.
    fs::write(part.join("ts"), ts_bytes(&[10, 20, 30, 40, 50])).expect("live ts");
    let (live_off, live_blob) = text_pair(&["h1", "h2", "old-aa", "old-b", "tailx"]);
    fs::write(part.join("txt"), live_off).expect("live offsets");
    fs::write(part.join("txt~var"), live_blob).expect("live blob");

    // Segment tx 12: replacement rows for [2, 4), different lengths.
    let seg = part.join(seg_file_name(12, &crate::types::column_file_name("ts")));
    fs::write(&seg, ts_bytes(&[200, 300])).expect("seg ts");
    let (seg_off, seg_blob) = text_pair(&["longer-value", "z"]);
    let seg_txt = part.join(seg_file_name(
        12,
        &crate::types::column_file_name("txt"),
    ));
    fs::write(&seg_txt, seg_off).expect("seg offsets");
    fs::write(crate::types::var_blob_path(&seg_txt), seg_blob).expect("seg blob");

    write_journal(
        dir.path(),
        12,
        &[
            journal_encode_begin(12, "trades", 1),
            journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
        ],
    );
    recover_copy_journals(dir.path()).expect("journal roll-forward");

    let storage = resolve_storage_dir(&part);
    assert_eq!(
        fs::read(storage.join("ts")).expect("merged ts"),
        ts_bytes(&[10, 20, 200, 300, 50]),
        "window replaced, head and INSERT tail ts preserved"
    );
    let raw_off = fs::read(storage.join("txt")).expect("merged offsets");
    let offsets: Vec<u64> = raw_off
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let blob = fs::read(storage.join("txt~var")).expect("merged blob");
    assert_eq!(offsets.len(), 6, "5 rows kept: {offsets:?}");
    assert_eq!(
        offsets.last().copied(),
        Some(blob.len() as u64),
        "tail offsets must land exactly at the blob end (#568): {offsets:?} blob={}",
        blob.len()
    );
    let decoded: Vec<Option<String>> = offsets
        .windows(2)
        .map(|w| {
            crate::types::text_var_decode_at(
                &blob[w[0] as usize..w[1] as usize],
                &blob,
            )
            .expect("decode row")
        })
        .collect();
    assert_eq!(
        decoded,
        vec![
            Some("h1".to_string()),
            Some("h2".to_string()),
            Some("longer-value".to_string()),
            Some("z".to_string()),
            Some("tailx".to_string()),
        ],
        "kept tail row must survive the roll-forward exactly (#568)"
    );
    assert!(
        fs::metadata(part.join(seg_file_name(
            12,
            &crate::types::column_file_name("ts")
        )))
        .is_err(),
        "segment staging spent after roll-forward"
    );
    eprintln!("journal_rollforward_segment_kept_tail_text_exact_568: N=5 rows exact");
}

/// mg78 regression: a rewound raft follower re-applies a start-0
/// COPY commit over the generation that same tx already flipped,
/// after later INSERTs appended a tail row. The in-generation
/// `.copy-published-<txid>` marker is the redo authority: the
/// reapply must finish in place (no second generation, tail
/// intact) so all nodes end with identical file sets. Pre-fix
/// the marker check required exact `row_count` completeness, so
/// the 4-row live generation fell through to a re-flip.
#[test]
fn atomicpub_marker_reapply_with_tail_no_second_generation() {
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("t");
    fs::create_dir_all(&root).expect("root");
    let mut blob: Vec<u8> = Vec::new();
    let mut offsets: Vec<u64> = vec![0];
    for v in ["a", "b", "c"] {
        crate::types::text_var_encode(Some(v), &mut blob);
        offsets.push(blob.len() as u64);
    }
    fs::write(
        root.join(".seg-1--ts"),
        [1i64, 2, 3].iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>(),
    )
    .expect("seg ts");
    fs::write(
        root.join(".seg-1--txt"),
        offsets.iter().flat_map(|o| o.to_le_bytes()).collect::<Vec<u8>>(),
    )
    .expect("seg offsets");
    fs::write(root.join(".seg-1--txt~var"), &blob).expect("seg blob");
    let mut noop = || Ok(());
    merge_segment_into_live(&root, &schema, 1, 0, 3, true, &mut noop).expect("seed publish");
    let storage = resolve_storage_dir(&root);
    assert!(
        storage.join(".copy-published-1").is_file(),
        "seed publish flipped a marked generation"
    );

    // Post-publish INSERT tail: append row 4 straight into the
    // live generation files, as an INSERT writer would.
    {
        use std::io::Write as _;
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(storage.join("ts"))
            .expect("open ts");
        f.write_all(&4i64.to_le_bytes()).expect("append ts");
        let mut tail: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("d"), &mut tail);
        let mut bf = fs::OpenOptions::new()
            .append(true)
            .open(storage.join("txt~var"))
            .expect("open blob");
        bf.write_all(&tail).expect("append blob");
        let new_end = blob.len() as u64 + tail.len() as u64;
        let mut of = fs::OpenOptions::new()
            .append(true)
            .open(storage.join("txt"))
            .expect("open offsets");
        of.write_all(&new_end.to_le_bytes()).expect("append offset");
    }

    // Reapply the same commit (rewound follower): marker must
    // short-circuit — no gen-000002, no error, tail intact.
    merge_segment_into_live(&root, &schema, 1, 0, 3, true, &mut noop)
        .expect("marker reapply with tail");
    let storage2 = resolve_storage_dir(&root);
    assert_eq!(storage2, storage, "reapply must not flip a new generation");
    assert!(
        !root.join("gen-000002").exists(),
        "no second generation minted by the reapply"
    );
    assert!(
        live_generation_has_copy_marker(&storage2, 1),
        "marker still the redo authority"
    );
    let ts_raw = fs::read(storage2.join("ts")).expect("ts after reapply");
    let ts: Vec<i64> = ts_raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_le_bytes(*c))
        .collect();
    assert_eq!(ts, vec![1, 2, 3, 4], "published window + INSERT tail intact");
    eprintln!("atomicpub_marker_reapply_with_tail_no_second_generation: N=4 rows exact, 1 generation");
}

/// mg78/#578 follow-through: startup heal must not leave an
/// emptied husk for a published COPY generation. Heal removes
/// the marked generation outright (`remove_live_marked_generation`)
/// instead of truncating its files in place; the replayed COPY
/// then flips a FRESH `gen-000001` — publishes always mint a
/// fresh name (same-name reuse is the non-atomic window in
/// #578) — landing on exactly the file set peers that never
/// rewound hold. An unmarked generation is untouched.
#[test]
fn atomicpub_heal_clears_marked_husk_reflip_fresh_generation() {
    let schema = atomicpub_test_schema();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("t");
    fs::create_dir_all(&root).expect("root");
    write_atomicpub_seg(&root, 1, &[1, 2, 3], &["a", "b", "c"]);
    let mut noop = || Ok(());
    merge_segment_into_live(&root, &schema, 1, 0, 3, true, &mut noop).expect("seed publish");
    let storage = resolve_storage_dir(&root);
    assert!(
        storage.file_name().expect("gen dir").to_string_lossy() == "gen-000001",
        "seed flipped into gen-000001"
    );

    // Negative control: an unmarked generation is never cleared.
    let plain = root.join("plain");
    let plain_gen = plain.join("gen-000003");
    fs::create_dir_all(&plain_gen).expect("plain gen");
    fs::write(plain.join(CURRENT_FILE), b"gen-000003\n").expect("CURRENT plain");
    fs::write(plain_gen.join("ts"), b"12345678").expect("plain ts");
    assert!(
        !remove_live_marked_generation(&plain).expect("plain clear check"),
        "unmarked generation must be left alone"
    );
    assert!(plain_gen.join("ts").exists(), "unmarked generation intact");
    assert!(plain.join(CURRENT_FILE).is_file(), "plain CURRENT intact");

    // Heal after a rewound applied position: marked husk removed
    // (dir + CURRENT), so no emptied generation remains behind.
    assert!(
        remove_live_marked_generation(&root).expect("heal clears marked husk"),
        "marked generation cleared by heal"
    );
    assert!(!storage.exists(), "husk generation dir removed");
    assert!(!root.join(CURRENT_FILE).exists(), "CURRENT removed with husk");
    assert_eq!(resolve_storage_dir(&root), root, "legacy root resolves empty");

    // Raft replays the chunk records (segments re-land), then the
    // commit re-merges at start 0: fresh gen-000001, exact rows.
    write_atomicpub_seg(&root, 1, &[1, 2, 3], &["a", "b", "c"]);
    merge_segment_into_live(&root, &schema, 1, 0, 3, true, &mut noop)
        .expect("reflip after heal");
    let storage2 = resolve_storage_dir(&root);
    assert_eq!(
        storage2
            .file_name()
            .expect("gen dir")
            .to_string_lossy(),
        "gen-000001",
        "re-flip mints a fresh gen-000001 like peers that never rewound"
    );
    assert!(
        !root.join("gen-000002").exists(),
        "no gen-000002 minted over a husk"
    );
    let ts_raw = fs::read(storage2.join("ts")).expect("ts after reflip");
    let ts: Vec<i64> = ts_raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_le_bytes(*c))
        .collect();
    assert_eq!(ts, vec![1, 2, 3], "published rows restored by the re-flip");
    eprintln!(
        "atomicpub_heal_clears_marked_husk_reflip_fresh_generation: N=3 rows, fresh gen-000001"
    );
}

fn atomicpub_test_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ]
}

fn write_atomicpub_seg(root: &Path, txid: u64, ts: &[i64], vals: &[&str]) {
    fs::write(
        root.join(format!(".seg-{txid}--ts")),
        ts.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>(),
    )
    .expect("seg ts");
    let mut blob: Vec<u8> = Vec::new();
    let mut offsets: Vec<u64> = vec![0];
    for v in vals {
        crate::types::text_var_encode(Some(v), &mut blob);
        offsets.push(blob.len() as u64);
    }
    fs::write(
        root.join(format!(".seg-{txid}--txt")),
        offsets.iter().flat_map(|o| o.to_le_bytes()).collect::<Vec<u8>>(),
    )
    .expect("seg offsets");
    fs::write(root.join(format!(".seg-{txid}--txt~var")), blob).expect("seg blob");
}

/// Issue #290: the TEXT sidecar audit flags an uncertified or
/// incomplete `.tid`/`.tdict`/`.tgi` triple, and accepts a triple
/// that `.checksums` certifies with matching length+CRC (the shape
/// a writer publishes in the same atomic publish). N = 4 cases
/// (absent, certified, uncertified, certified-but-damaged).
#[test]
fn text_sidecar_audit_certified_vs_uncertified_290() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.01.02").join("t");
    fs::create_dir_all(&part).expect("mkdir");
    let schema = vec![ColumnDef {
        name: "col".to_string(),
        ty: ColumnType::Symbol,
        id: 0,
        default: None,
        typmod: crate::types::SYMBOL_TEXT_TYPMOD,
    }];
    let sidecar_issues = |storage: &Path| -> Vec<String> {
        let (issues, _warns) = metadata_issues(storage, storage, &schema, None, None, &[]);
        issues
            .into_iter()
            .filter(|i| i.contains("sidecar"))
            .collect()
    };
    let mut n = 0usize;

    // Absent triple: never flagged.
    n += 1;
    assert!(
        sidecar_issues(&part).is_empty(),
        "absent triple must not flag"
    );

    // Plant a triple and certify it in `.checksums`: clean.
    let files: [(&str, Vec<u8>); 3] = [
        ("col.tid", vec![7u8; 16]),
        ("col.tdict", b"a\nb\n".to_vec()),
        ("col.tgi", vec![9u8; 8]),
    ];
    for (name, bytes) in &files {
        fs::write(part.join(name), bytes).expect("plant sidecar");
    }
    let mut content = String::from("# esuyo-checksums v1\n");
    for (name, bytes) in &files {
        content.push_str(&format!(
            "{name} {} {:08x}\n",
            bytes.len(),
            crc32c_fast(bytes)
        ));
    }
    let trailer = crc32c_fast(content.as_bytes());
    content.push_str(&format!("#end {trailer:08x}\n"));
    fs::write(part.join(CHECKSUMS_FILE), &content).expect("checksums");
    n += 1;
    assert!(
        sidecar_issues(&part).is_empty(),
        "certified triple must audit clean: {:?}",
        sidecar_issues(&part)
    );

    // Same triple, `.checksums` removed: uncertified, flagged.
    fs::remove_file(part.join(CHECKSUMS_FILE)).expect("remove checksums");
    n += 1;
    let flagged = sidecar_issues(&part);
    assert!(
        flagged.iter().any(|i| i.contains("col.tid")),
        "uncertified triple must flag col.tid: {flagged:?}"
    );

    // Certified listing but a flipped byte in `.tid`: flagged.
    fs::write(part.join(CHECKSUMS_FILE), &content).expect("restore checksums");
    let mut damaged = files[0].1.clone();
    damaged[0] ^= 0xFF;
    fs::write(part.join("col.tid"), &damaged).expect("damage tid");
    n += 1;
    let flagged = sidecar_issues(&part);
    assert!(
        flagged.iter().any(|i| i.contains("col.tid")),
        "damaged certified triple must flag col.tid: {flagged:?}"
    );

    eprintln!("text sidecar audit cases examined: N={n}");
    assert_eq!(n, 4);
}

/// Issue #289: a sealed low-cardinality TEXT partition's `.attrs`
/// carries a `text_dict <c1,c2>` line recording which TEXT columns
/// have a persisted sidecar. Every line kind the writers can
/// produce (header, `sorted`, `grouped`, `cluster`, `text_dict`,
/// `#end` trailer) must audit clean; damaged `text_dict` forms
/// (wrong/non-text/unknown column, duplicate or empty entries,
/// a second line, a bare or space-separated token, a stale CRC)
/// and unknown line kinds must still be flagged. N = 13 cases.
#[test]
fn attrs_text_dict_line_audits_clean_and_damaged_forms_flag_289() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.01.02").join("t");
    fs::create_dir_all(&part).expect("mkdir");
    let mk = |name: &str, ty: ColumnType, typmod: i32| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod,
    };
    let schema = vec![
        mk("ts", ColumnType::Timestamp, -1),
        mk("a", ColumnType::Symbol, crate::types::SYMBOL_TEXT_TYPMOD),
        mk(
            "b",
            ColumnType::Symbol,
            crate::types::SYMBOL_VARCHAR_TYPMOD,
        ),
        mk("sym", ColumnType::Symbol, -1),
        mk("n", ColumnType::Long, -1),
    ];
    let render = |lines: &[&str]| -> String {
        let mut out = String::from("# esuyo-tsdb partition attributes v1\n");
        for line in lines {
            out.push_str(line);
            out.push('\n');
        }
        let crc = crc32c_fast(out.as_bytes());
        out.push_str(&format!("#end {crc:08x}\n"));
        out
    };
    let audit = |text: &str| -> Vec<String> {
        fs::write(part.join(".attrs"), text).expect("write .attrs");
        let (issues, _warns) = metadata_issues(&part, &part, &schema, None, None, &[]);
        issues
            .into_iter()
            .filter(|i| i.contains(".attrs") || i.contains("text_dict"))
            .collect()
    };
    // Every writer line kind together, with a two-column
    // `text_dict` record: clean (pre-fix this fails with
    // `.attrs has a malformed record line "text_dict a,b"`).
    let mut n = 0usize;
    n += 1;
    let flagged = audit(&render(&[
        "sorted ts 0",
        "grouped sym 1",
        "cluster sym",
        "text_dict a,b",
    ]));
    assert!(
        flagged.is_empty(),
        "valid all-kinds .attrs with text_dict must audit clean: {flagged:?}"
    );
    // Single-column `text_dict`.
    n += 1;
    let flagged = audit(&render(&["text_dict a"]));
    assert!(
        flagged.is_empty(),
        "single-column text_dict must audit clean: {flagged:?}"
    );
    // `text_dict` naming a non-text column.
    n += 1;
    let flagged = audit(&render(&["text_dict a,n"]));
    assert!(
        flagged.iter().any(|i| i.contains("not a text column")),
        "text_dict naming a LONG column must flag: {flagged:?}"
    );
    // `text_dict` naming a plain SYMBOL column (not text-var).
    n += 1;
    let flagged = audit(&render(&["text_dict sym"]));
    assert!(
        flagged.iter().any(|i| i.contains("not a text column")),
        "text_dict naming a SYMBOL column must flag: {flagged:?}"
    );
    // `text_dict` naming a column that does not exist.
    n += 1;
    let flagged = audit(&render(&["text_dict ghost"]));
    assert!(
        flagged
            .iter()
            .any(|i| i.contains("text_dict") && i.contains("not in the schema")),
        "text_dict naming an unknown column must flag: {flagged:?}"
    );
    // Duplicate entry inside the one line.
    n += 1;
    let flagged = audit(&render(&["text_dict a,a"]));
    assert!(
        flagged.iter().any(|i| i.contains("duplicate `text_dict`")),
        "duplicate text_dict entry must flag: {flagged:?}"
    );
    // Empty entry (double comma).
    n += 1;
    let flagged = audit(&render(&["text_dict a,,b"]));
    assert!(
        flagged.iter().any(|i| i.contains("empty column name")),
        "empty text_dict entry must flag: {flagged:?}"
    );
    // Trailing comma (empty final entry).
    n += 1;
    let flagged = audit(&render(&["text_dict a,"]));
    assert!(
        flagged.iter().any(|i| i.contains("empty column name")),
        "trailing-comma text_dict must flag: {flagged:?}"
    );
    // A second `text_dict` record line.
    n += 1;
    let flagged = audit(&render(&["text_dict a", "text_dict b"]));
    assert!(
        flagged.iter().any(|i| i.contains("more than one `text_dict`")),
        "second text_dict line must flag: {flagged:?}"
    );
    // Bare `text_dict` with no column token.
    n += 1;
    let flagged = audit(&render(&["text_dict"]));
    assert!(
        flagged.iter().any(|i| i.contains("malformed record line")),
        "bare text_dict line must flag malformed: {flagged:?}"
    );
    // Space-separated columns (writers join with commas only).
    n += 1;
    let flagged = audit(&render(&["text_dict a b"]));
    assert!(
        flagged.iter().any(|i| i.contains("malformed record line")),
        "space-separated text_dict must flag malformed: {flagged:?}"
    );
    // Unknown record kind still malformed (control).
    n += 1;
    let flagged = audit(&render(&["bogus a 1"]));
    assert!(
        flagged.iter().any(|i| i.contains("malformed record line")),
        "unknown .attrs record kind must flag malformed: {flagged:?}"
    );
    // CRC-tampered: a byte flipped after the trailer was computed.
    n += 1;
    let mut tampered = render(&["sorted ts 0", "text_dict a,b"]);
    tampered = tampered.replace("text_dict a,b", "text_dict a,sym");
    let flagged = audit(&tampered);
    assert!(
        flagged.iter().any(|i| i.contains("CRC mismatch")),
        "CRC-tampered text_dict file must flag: {flagged:?}"
    );
    eprintln!("attrs text_dict audit cases examined: N={n}");
    assert_eq!(n, 13);
}

/// Issue #565: a derived sidecar name that is itself a schema
/// column file (legal quoted dotted column `"col.tid"` next to
/// `col TEXT`) must not be audited as a sidecar; the remaining
/// derived names (`.tdict`/`.tgi`) are still audited. N = 3 cases
/// (real column only, real column + planted `.tdict`, planted
/// `.tdict`+`.tgi` pair uncertified).
#[test]
fn text_sidecar_audit_skips_real_dotted_columns_565() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.01.02").join("t");
    fs::create_dir_all(&part).expect("mkdir");
    let schema = vec![
        ColumnDef {
            name: "col".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
        ColumnDef {
            name: "col.tid".to_string(),
            ty: ColumnType::Long,
            id: 0,
            default: None,
            typmod: -1,
        },
    ];
    let sidecar_issues = |storage: &Path| -> Vec<String> {
        let (issues, _warns) = metadata_issues(storage, storage, &schema, None, None, &[]);
        issues
            .into_iter()
            .filter(|i| i.contains("sidecar"))
            .collect()
    };
    let mut n = 0usize;

    // The real `col.tid` column file alone: clean. Its on-disk name
    // is the escaped stem (#566), never the derived-looking name.
    fs::write(
        part.join(crate::types::column_file_name("col.tid")),
        1i64.to_le_bytes(),
    )
    .expect("real column file");
    n += 1;
    assert!(
        sidecar_issues(&part).is_empty(),
        "real dotted column must not flag: {:?}",
        sidecar_issues(&part)
    );

    // A planted derived `.tdict` (not a column) beside it: the
    // remaining derived pair is incomplete, so it flags.
    fs::write(part.join("col.tdict"), b"planted\n").expect("planted tdict");
    n += 1;
    let flagged = sidecar_issues(&part);
    assert!(
        flagged.iter().any(|i| i.contains("incomplete") && i.contains("col.tgi missing")),
        "planted .tdict must flag as incomplete derived pair: {flagged:?}"
    );
    // (No negative name assertion here: the incomplete-triple
    // message lists missing derived names, which legitimately
    // includes the derived `col.tid` for column `col`; the real
    // dotted column's protection is case 1 above + the SQL-level
    // tests.)

    // Completing the derived triple (verbatim derived names,
    // distinct from the encoded real column file) without
    // `.checksums` flags every derived file.
    fs::write(part.join("col.tgi"), vec![9u8; 8]).expect("planted tgi");
    fs::write(part.join("col.tid"), vec![7u8; 16]).expect("planted derived tid");
    n += 1;
    let flagged = sidecar_issues(&part);
    assert!(
        flagged.iter().any(|i| i.contains("col.tdict"))
            && flagged.iter().any(|i| i.contains("col.tgi")),
        "uncertified derived pair must flag: {flagged:?}"
    );

    eprintln!("text sidecar dotted-column cases examined: N={n}");
    assert_eq!(n, 3);
}

/// #556 × #565/#569: the start-0 flip publish must address column
/// files by their encoded `FileStem`, so a dotted column name
/// (`"a.b"`) lands as `a%2Eb` — never as the raw `a.b`, which the
/// v12 format reserves for derived files. Exercises the branch's
/// staging build, generation completeness checks and recovery with
/// the escaped stem end to end.
#[test]
fn atomicpub_start0_dotted_column_lands_under_encoded_stem() {
    let schema = vec![ColumnDef {
        name: "a.b".to_string(),
        ty: ColumnType::Long,
        id: 0,
        default: None,
        typmod: -1,
    }];
    let bytes: Vec<u8> = [1i64, 2, 3]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("t");
    fs::create_dir_all(&root).expect("root");
    let seg_name = seg_file_name(9, &crate::types::column_file_name("a.b"));
    assert_eq!(seg_name, ".seg-9--a%2Eb");
    fs::write(root.join(&seg_name), &bytes).expect("seg");
    let mut noop = || Ok(());
    merge_segment_into_live(&root, &schema, 9, 0, 3, true, &mut noop).expect("merge");
    let part = Partition::new(
        root.clone(),
        Date::new(2026, 12, 11).expect("date"),
        "t".to_string(),
        schema.clone(),
    );
    assert_eq!(part.row_count().expect("strict row count"), 3);
    let storage = resolve_storage_dir(&root);
    assert_eq!(
        fs::read(storage.join(crate::types::column_file_name("a.b"))).expect("live encoded"),
        bytes
    );
    assert!(
        !storage.join("a.b").exists(),
        "raw dotted name must not be a column file"
    );
    let report = recover_partition_dir(&root, &schema).expect("recover");
    assert_eq!(
        (report.row_count, report.rows_dropped),
        (3, 0),
        "recovery exact: {report:?}"
    );
}
