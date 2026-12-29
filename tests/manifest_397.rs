//! #397 Step 1a: `PartitionManifest` / `TableDurableRecord` format
//! tests. Format and types only — no behaviour is wired to these
//! records yet, so these tests pin the byte format: canonical
//! round-trip, refusal of every truncation, every single-bit flip,
//! torn and zero-filled tails (#408 class), and old-version refusal.

use std::collections::BTreeMap;
use std::fs;

use esuyo_tsdb::repl::log::crc32c;
use esuyo_tsdb::{
    Date, ManifestColumn, ManifestColumnKind, ManifestOverlay, ManifestState, PartitionManifest,
    PartitionRemoval, TableDurableRecord, DISK_FORMAT_VERSION,
};

/// CRC of the canonical `.attrs` rendering (`format_attrs_full` shape),
/// computed independently of the product helper.
fn attrs_crc_of(
    sorted: &BTreeMap<String, bool>,
    grouped: &BTreeMap<String, bool>,
    cluster: Option<&str>,
) -> u32 {
    let mut text = "# esuyo-tsdb partition attributes v1\n".to_string();
    for (col, on) in sorted {
        text.push_str(&format!("sorted {col} {}\n", if *on { 1 } else { 0 }));
    }
    for (col, on) in grouped {
        text.push_str(&format!("grouped {col} {}\n", if *on { 1 } else { 0 }));
    }
    if let Some(col) = cluster {
        text.push_str(&format!("cluster {col}\n"));
    }
    // attrs_crc is the CRC-32C over the whole canonical `.attrs` file
    // (header + flag lines + `#end` trailer), matching the product
    // validate() definition.
    let body_crc = crc32c(text.as_bytes());
    text.push_str(&format!("#end {body_crc:08x}\n"));
    crc32c(text.as_bytes())
}

fn sample_manifest() -> PartitionManifest {
    let mut m = PartitionManifest {
        table: "trades".to_string(),
        table_id: 42,
        lineage: "abc123".to_string(),
        name_epoch_seq: 7,
        disk_format: DISK_FORMAT_VERSION,
        date: Date::new(2026, 12, 11).expect("date"),
        lsn: 1234,
        lsn_term: 3,
        state: ManifestState::Live,
        generation: Some("gen-000002".to_string()),
        schema_version: 5,
        schema_crc: 0xdead_beef,
        cluster_col: Some("sym".to_string()),
        attrs_crc: 0x0123_4567,
        layout: Default::default(),
        rows: 900,
        closed: false,
        sym_len: 64,
        sym_crc: 0x89ab_cdef,
        sorted_attrs: BTreeMap::from([("ts".to_string(), true)]),
        grouped_attrs: BTreeMap::from([("sym".to_string(), true)]),
        columns: vec![
            ManifestColumn {
                name: esuyo_tsdb::column_file_name("ts"),
                kind: ManifestColumnKind::Fixed,
                len: 7200,
                crc: 0x1111_2222,
            },
            ManifestColumn {
                name: esuyo_tsdb::column_file_name("sym"),
                kind: ManifestColumnKind::Fixed,
                len: 3600,
                crc: 0x5555_6666,
            },
            ManifestColumn {
                name: esuyo_tsdb::column_file_name("tag"),
                kind: ManifestColumnKind::VarOffset,
                len: 7208,
                crc: 0x3333_4444,
            },
            ManifestColumn {
                // `tag~var` contains no escapable characters, so its
                // file stem is itself.
                name: esuyo_tsdb::column_file_name("tag~var"),
                kind: ManifestColumnKind::VarBlob,
                len: 123,
                crc: 0x7777_8888,
            },
        ],
        deleted: Some(ManifestOverlay {
            txid: 99,
            gen_name: "gen-000002".to_string(),
            snapshot_end: 900,
            pointer_bytes: b"v1 99 gen-000002 4 800 aaaabbbb ccccdddd 900 3 113 0123abcd\n"
                .to_vec(),
            payload_len: 113,
            payload_crc: 0x0123_abcd,
        }),
        updated: None,
    };
    m.layout.epoch = 4;
    m.layout.body_rows = 800;
    m.layout.parted_crc = 0xaaaa_bbbb;
    m.layout.body_crc = 0xcccc_dddd;
    m.layout.codec_crc = 0;
    m.attrs_crc = attrs_crc_of(&m.sorted_attrs, &m.grouped_attrs, m.cluster_col.as_deref());
    m
}

fn sample_table_record() -> TableDurableRecord {
    TableDurableRecord {
        table: "trades".to_string(),
        table_id: 42,
        lineage: "abc123".to_string(),
        name_epoch_seq: 7,
        disk_format: DISK_FORMAT_VERSION,
        removal_lsn: 5000,
        removals: vec![
            PartitionRemoval {
                date: Date::new(2026, 1, 1).expect("date"),
                lsn: 4000,
            },
            PartitionRemoval {
                date: Date::new(2026, 12, 11).expect("date"),
                lsn: 4500,
            },
        ],
        coverage_lsn: 4500,
    }
}

/// Recompute the CRC trailer after a deliberate mutation, so the
/// version-refusal tests isolate the version check from the CRC check.
fn refix_crc(bytes: &mut Vec<u8>) {
    let text = String::from_utf8(bytes.clone()).expect("utf8");
    let body_end = text.rfind("\ncrc=").expect("crc trailer") + 1;
    let crc = crc32c(&bytes[..body_end]);
    let trailer = format!("crc={crc:08x}\n");
    bytes.truncate(body_end);
    bytes.extend_from_slice(trailer.as_bytes());
}

#[test]
fn manifest_round_trips_and_is_canonical() {
    let m = sample_manifest();
    let bytes = m.to_bytes().expect("encode");
    let text = String::from_utf8(bytes.clone()).expect("text");
    assert!(
        text.starts_with("# esuyo-partition-manifest v1\n"),
        "{text}"
    );
    assert!(
        text.contains(&format!("disk_format={DISK_FORMAT_VERSION}\n")),
        "{text}"
    );
    assert!(text.contains("state=live\n"), "{text}");
    assert!(text.ends_with("\n"), "{text}");
    let parsed = PartitionManifest::parse_bytes(&bytes).expect("parse");
    assert_eq!(parsed, m);
    // Re-encoding the parsed value is byte-identical (canonical).
    assert_eq!(parsed.to_bytes().expect("re-encode"), bytes);
    eprintln!(
        "manifest round-trip cases examined: N=1 ({} bytes)",
        bytes.len()
    );
}

#[test]
fn manifest_removed_and_empty_shapes_round_trip() {
    // Removed partition, no generation, no cluster column, no columns,
    // no overlays — the fresh/removed shape of §5.3.
    let mut m = sample_manifest();
    m.state = ManifestState::Removed;
    m.generation = None;
    m.cluster_col = None;
    m.columns.clear();
    m.deleted = None;
    m.rows = 0;
    // Round-2 invariant: closed=1 requires a named generation (the
    // round-1 fixture had closed=true with generation=None).
    m.closed = false;
    m.sorted_attrs.clear();
    m.grouped_attrs.clear();
    m.attrs_crc = attrs_crc_of(&m.sorted_attrs, &m.grouped_attrs, None);
    m.lineage = String::new();
    let bytes = m.to_bytes().expect("encode removed");
    let parsed = PartitionManifest::parse_bytes(&bytes).expect("parse removed");
    assert_eq!(parsed, m);

    // Empty lineage + updated overlay round-trip too.
    let mut m2 = sample_manifest();
    m2.updated = Some(ManifestOverlay {
        txid: 7,
        gen_name: "gen-000002".to_string(),
        snapshot_end: 10,
        pointer_bytes: b"v1 7 gen-000002 4 800 aaaabbbb ccccdddd 10 0 0 00000000\n".to_vec(),
        payload_len: 0,
        payload_crc: 0,
    });
    let bytes2 = m2.to_bytes().expect("encode updated");
    assert_eq!(PartitionManifest::parse_bytes(&bytes2).expect("parse"), m2);
    eprintln!("manifest shape cases examined: N=2");
}

#[test]
fn every_truncation_is_refused() {
    let bytes = sample_manifest().to_bytes().expect("encode");
    let mut refused = 0usize;
    for len in 0..bytes.len() {
        assert!(
            PartitionManifest::parse_bytes(&bytes[..len]).is_err(),
            "truncation to {len} bytes must be refused"
        );
        refused += 1;
    }
    assert_eq!(refused, bytes.len());
    eprintln!("truncation cases examined: N={refused} (all refused)");

    let tbytes = sample_table_record().to_bytes().expect("encode table");
    let mut refused = 0usize;
    for len in 0..tbytes.len() {
        assert!(
            TableDurableRecord::parse_bytes(&tbytes[..len]).is_err(),
            "table-record truncation to {len} bytes must be refused"
        );
        refused += 1;
    }
    assert_eq!(refused, tbytes.len());
    eprintln!("table-record truncation cases examined: N={refused} (all refused)");
}

#[test]
fn every_single_bit_flip_is_refused() {
    let bytes = sample_manifest().to_bytes().expect("encode");
    let mut refused = 0usize;
    for pos in 0..bytes.len() {
        for bit in 0..8u32 {
            let mut flipped = bytes.clone();
            flipped[pos] ^= 1u8 << bit;
            assert!(
                PartitionManifest::parse_bytes(&flipped).is_err(),
                "bit flip at byte {pos} bit {bit} must be refused"
            );
            refused += 1;
        }
    }
    assert_eq!(refused, bytes.len() * 8);
    eprintln!("bit-flip cases examined: N={refused} (all refused)");

    let tbytes = sample_table_record().to_bytes().expect("encode table");
    let mut refused = 0usize;
    for pos in 0..tbytes.len() {
        for bit in 0..8u32 {
            let mut flipped = tbytes.clone();
            flipped[pos] ^= 1u8 << bit;
            assert!(
                TableDurableRecord::parse_bytes(&flipped).is_err(),
                "table-record bit flip at byte {pos} bit {bit} must be refused"
            );
            refused += 1;
        }
    }
    assert_eq!(refused, tbytes.len() * 8);
    eprintln!("table-record bit-flip cases examined: N={refused} (all refused)");
}

#[test]
fn torn_and_zero_filled_tails_are_refused() {
    let bytes = sample_manifest().to_bytes().expect("encode");
    let mut cases = 0usize;
    // Torn second write: a prefix of a new manifest appended after the
    // complete record (writer died mid-rewrite of the staging file —
    // the live file must never look like this, and if it does, refuse).
    for extra in [
        &b"garbage"[..],
        &bytes[..40],
        &bytes[..],
        b"\n",
        b"crc=00000000\n",
    ] {
        let mut torn = bytes.clone();
        torn.extend_from_slice(extra);
        assert!(
            PartitionManifest::parse_bytes(&torn).is_err(),
            "appended torn tail ({:?}…) must be refused",
            String::from_utf8_lossy(&extra[..extra.len().min(16)])
        );
        cases += 1;
    }
    // Zero-filled tails (#408): zeros after the trailer, a half-zeroed
    // file, and an all-zero file.
    let mut zero_tail = bytes.clone();
    zero_tail.extend_from_slice(&[0u8; 512]);
    assert!(PartitionManifest::parse_bytes(&zero_tail).is_err());
    cases += 1;
    let mut half_zero = bytes.clone();
    let mid = half_zero.len() / 2;
    for b in &mut half_zero[mid..] {
        *b = 0;
    }
    assert!(PartitionManifest::parse_bytes(&half_zero).is_err());
    cases += 1;
    assert!(PartitionManifest::parse_bytes(&[0u8; 256]).is_err());
    cases += 1;
    // Zero-filled tail on the table record too.
    let tbytes = sample_table_record().to_bytes().expect("encode table");
    let mut zt = tbytes.clone();
    zt.extend_from_slice(&[0u8; 128]);
    assert!(TableDurableRecord::parse_bytes(&zt).is_err());
    cases += 1;
    eprintln!("torn/zero-tail cases examined: N={cases} (all refused)");
}

#[test]
fn old_versions_are_refused_with_clear_message() {
    // Manifest header v2 (CRC re-fixed so only the version gate fires).
    let mut bytes = sample_manifest().to_bytes().expect("encode");
    let text = String::from_utf8(bytes.clone()).expect("text");
    bytes = text
        .replace("esuyo-partition-manifest v1", "esuyo-partition-manifest v2")
        .into_bytes();
    refix_crc(&mut bytes);
    let err = PartitionManifest::parse_bytes(&bytes).expect_err("v2 manifest refused");
    let msg = err.to_string();
    assert!(msg.contains("unsupported on-disk format"), "{msg}");
    assert!(msg.contains("v2"), "{msg}");

    // Old disk_format values (v7, the v8 another branch owns, v9,
    // and v10 — taken by #405 step 1 on main, superseded here by v11
    // for #404 F1+#456's kind-21 payload change):
    // encode now refuses them outright (#416 A1 — round 1 encoded bytes
    // its own parser then refused), and hand-crafted old bytes are
    // refused at decode with the clear message.
    for old in [7u32, 8, 9, 10] {
        let mut m = sample_manifest();
        m.disk_format = old;
        assert!(
            m.to_bytes().is_err(),
            "encode of disk_format={old} must be refused (A1)"
        );
        let mut bytes = sample_manifest().to_bytes().expect("encode");
        let text = String::from_utf8(bytes.clone()).expect("text");
        bytes = text
            .replace(
                &format!("disk_format={DISK_FORMAT_VERSION}"),
                &format!("disk_format={old}"),
            )
            .into_bytes();
        refix_crc(&mut bytes);
        let err = PartitionManifest::parse_bytes(&bytes).expect_err("old disk_format refused");
        let msg = err.to_string();
        assert!(msg.contains("unsupported on-disk format"), "{msg}");
        assert!(msg.contains(&format!("disk_format={old}")), "{msg}");
        assert!(
            msg.contains(&format!("version {DISK_FORMAT_VERSION} exactly")),
            "{msg}"
        );

        let mut r = sample_table_record();
        r.disk_format = old;
        assert!(
            r.to_bytes().is_err(),
            "table encode of disk_format={old} must be refused (A1)"
        );
        let mut tbytes = sample_table_record().to_bytes().expect("encode table");
        let ttext = String::from_utf8(tbytes.clone()).expect("text");
        tbytes = ttext
            .replace(
                &format!("disk_format={DISK_FORMAT_VERSION}"),
                &format!("disk_format={old}"),
            )
            .into_bytes();
        refix_crc(&mut tbytes);
        let terr = TableDurableRecord::parse_bytes(&tbytes).expect_err("old table refused");
        assert!(
            terr.to_string().contains("unsupported on-disk format"),
            "{terr}"
        );
    }
    eprintln!("old-version cases examined: N=17 (header v2; disk_format 7/8/9/10 x2 records x encode+decode)");
}

#[test]
fn table_record_round_trips_and_floors() {
    let r = sample_table_record();
    let bytes = r.to_bytes().expect("encode");
    let parsed = TableDurableRecord::parse_bytes(&bytes).expect("parse");
    assert_eq!(parsed, r);
    // §5.3 floor: max(whole-table, per-date).
    assert_eq!(
        r.floor_for(Date::new(2026, 12, 11).expect("date")),
        5000,
        "whole-table removal dominates the per-date entry"
    );
    assert_eq!(
        r.floor_for(Date::new(2026, 6, 1).expect("date")),
        5000,
        "dates without an entry keep the whole-table floor"
    );
    let mut r2 = sample_table_record();
    r2.removal_lsn = 0;
    assert_eq!(
        r2.floor_for(Date::new(2026, 12, 11).expect("date")),
        4500,
        "per-date entry applies when no whole-table removal"
    );
    assert_eq!(r2.floor_for(Date::new(2026, 6, 1).expect("date")), 0);
    // Empty removals encode as `none` and round-trip.
    r2.removals.clear();
    let b2 = r2.to_bytes().expect("encode empty");
    assert!(String::from_utf8(b2.clone())
        .expect("text")
        .contains("removals=none\n"));
    assert_eq!(TableDurableRecord::parse_bytes(&b2).expect("parse"), r2);
    eprintln!("table-record cases examined: N=1 round-trip + 3 floor checks");
}

#[test]
fn validate_rejects_unsorted_removals_and_duplicate_columns() {
    let mut r = sample_table_record();
    r.removals.reverse();
    assert!(
        r.to_bytes().is_err(),
        "unsorted removals must be refused at encode"
    );

    let mut m = sample_manifest();
    m.columns.push(m.columns[0].clone());
    assert!(m.to_bytes().is_err(), "duplicate column must be refused");

    let mut m = sample_manifest();
    m.generation = Some("-".to_string());
    assert!(
        m.to_bytes().is_err(),
        "`-` generation is the wire encoding of None, not a value"
    );
    eprintln!("validate cases examined: N=3 (all refused at encode)");
}

#[test]
fn atomic_write_round_trip_and_staging_cleanup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11/trades");
    fs::create_dir_all(&root).expect("partition dir");
    let m = sample_manifest();
    assert_eq!(
        PartitionManifest::read_from(&root).expect("read missing"),
        None
    );
    m.write_atomic(&root).expect("write manifest");
    let read = PartitionManifest::read_from(&root)
        .expect("read")
        .expect("present");
    assert_eq!(read, m);
    // No staging files left behind.
    let leftovers: Vec<String> = fs::read_dir(&root)
        .expect("list")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".tmp-"))
        .collect();
    assert!(leftovers.is_empty(), "staging leftovers: {leftovers:?}");

    // Overwrite publishes the new value atomically.
    let mut m2 = sample_manifest();
    m2.lsn = 2000;
    m2.write_atomic(&root).expect("rewrite");
    assert_eq!(
        PartitionManifest::read_from(&root)
            .expect("read")
            .expect("present")
            .lsn,
        2000
    );

    // A torn on-disk file is refused, never guessed at.
    let path = root.join(".manifest");
    let mut torn = fs::read(&path).expect("read bytes");
    torn.truncate(torn.len() / 2);
    fs::write(&path, &torn).expect("write torn");
    assert!(PartitionManifest::read_from(&root).is_err());

    // Table record: write/read by table name; wrong-name file refused.
    let rec = sample_table_record();
    assert_eq!(
        TableDurableRecord::read_from(dir.path(), "trades").expect("read missing"),
        None
    );
    rec.write_atomic(dir.path()).expect("write table record");
    assert_eq!(
        TableDurableRecord::read_from(dir.path(), "trades")
            .expect("read")
            .expect("present"),
        rec
    );
    assert_eq!(
        TableDurableRecord::file_name_for_table("trades"),
        "trades.durable"
    );
    // A record filed under another table's name names that table in its
    // bytes; reading it as "trades" after a copy must refuse.
    fs::copy(
        dir.path().join("trades.durable"),
        dir.path().join("other.durable"),
    )
    .expect("copy");
    assert!(TableDurableRecord::read_from(dir.path(), "other").is_err());
    eprintln!("atomic-write cases examined: N=1 manifest cycle + 1 torn refuse + 1 table cycle");
}

#[test]
fn repeat_date_removals_log_round_trips_and_floors() {
    // #415 A3: remove -> recreate -> remove again must encode.
    let mut r = sample_table_record();
    r.removal_lsn = 0;
    r.removals = vec![
        PartitionRemoval {
            date: Date::new(2026, 12, 11).expect("date"),
            lsn: 4000,
        },
        PartitionRemoval {
            date: Date::new(2026, 1, 1).expect("date"),
            lsn: 4500,
        },
        PartitionRemoval {
            date: Date::new(2026, 12, 11).expect("date"),
            lsn: 5000,
        },
    ];
    let bytes = r.to_bytes().expect("encode repeat-date log");
    assert_eq!(TableDurableRecord::parse_bytes(&bytes).expect("parse"), r);
    assert_eq!(
        r.floor_for(Date::new(2026, 12, 11).expect("date")),
        5000,
        "latest entry for the date dominates"
    );
    assert_eq!(r.floor_for(Date::new(2026, 1, 1).expect("date")), 4500);
    // Log order is by lsn: decreasing lsn refused at encode.
    r.removals.swap(0, 2);
    assert!(r.to_bytes().is_err(), "non-increasing removal log refused");
    eprintln!("repeat-removal cases examined: N=3 entries round-trip + 2 floors + 1 refuse");
}

#[test]
fn overlay_pointer_mismatch_is_refused_at_encode() {
    // #416 A2: pointer bytes vs overlay fields must agree.
    let mut m = sample_manifest();
    m.deleted.as_mut().expect("deleted").payload_len = 999;
    assert!(m.to_bytes().is_err(), "payload_len mismatch refused");

    let mut m = sample_manifest();
    m.deleted.as_mut().expect("deleted").payload_crc = 0xdead_beef;
    assert!(m.to_bytes().is_err(), "payload_crc mismatch refused");

    let mut m = sample_manifest();
    m.deleted.as_mut().expect("deleted").snapshot_end = 901;
    assert!(
        m.to_bytes().is_err(),
        "snapshot_end > rows refused (also disagrees with pointer)"
    );

    // Pointer layout disagrees with manifest layout.
    let mut m = sample_manifest();
    m.deleted.as_mut().expect("deleted").pointer_bytes =
        b"v1 99 gen-000002 1 0 00000000 00000000 900 3 113 0123abcd\n".to_vec();
    assert!(m.to_bytes().is_err(), "pointer layout mismatch refused");
    eprintln!("overlay-mismatch cases examined: N=4 (all refused at encode)");
}

#[test]
fn attrs_flags_and_crc_are_cross_checked() {
    let mut m = sample_manifest();
    m.attrs_crc = 0;
    assert!(m.to_bytes().is_err(), "attrs_crc mismatch refused");

    let mut m = sample_manifest();
    m.sorted_attrs.insert("nope".to_string(), true);
    m.attrs_crc = attrs_crc_of(&m.sorted_attrs, &m.grouped_attrs, m.cluster_col.as_deref());
    assert!(m.to_bytes().is_err(), "sorted flag for non-column refused");

    // Flag round-trip is already covered by the main round-trip; here a
    // changed flag with a recomputed CRC encodes and parses.
    let mut m = sample_manifest();
    m.sorted_attrs.insert("ts".to_string(), false);
    m.attrs_crc = attrs_crc_of(&m.sorted_attrs, &m.grouped_attrs, m.cluster_col.as_deref());
    let bytes = m.to_bytes().expect("encode flipped flag");
    assert_eq!(PartitionManifest::parse_bytes(&bytes).expect("parse"), m);
    eprintln!("attrs cases examined: N=3 (2 refused, 1 round-trip)");
}

#[test]
fn column_kind_and_shape_rules() {
    // varoff length must be 8*(rows+1) for a raw generation.
    let mut m = sample_manifest();
    m.columns[2].len = 7200;
    assert!(m.to_bytes().is_err(), "varoff len != 8*(rows+1) refused");

    // Bad kind token refused at decode (CRC re-fixed).
    let mut bytes = sample_manifest().to_bytes().expect("encode");
    let text = String::from_utf8(bytes.clone()).expect("text");
    bytes = text.replace("kind=fixed", "kind=bogus").into_bytes();
    refix_crc(&mut bytes);
    assert!(
        PartitionManifest::parse_bytes(&bytes).is_err(),
        "bogus kind token refused"
    );

    // closed=1 without a generation refused; removed with rows refused.
    let mut m = sample_manifest();
    m.closed = true;
    m.generation = None;
    m.deleted = None;
    assert!(m.to_bytes().is_err(), "closed without generation refused");

    let mut m = sample_manifest();
    m.state = ManifestState::Removed;
    assert!(m.to_bytes().is_err(), "removed with rows>0 refused");
    eprintln!("column/shape cases examined: N=4 (all refused)");
}

#[test]
fn path_and_identity_verification() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("2026.12.11/trades");
    let m = sample_manifest();
    m.verify_partition_path(&root).expect("matching path");
    assert!(
        m.verify_partition_path(&dir.path().join("2026.12.12/trades"))
            .is_err(),
        "date mismatch refused"
    );
    assert!(
        m.verify_partition_path(&dir.path().join("2026.12.11/other"))
            .is_err(),
        "table mismatch refused"
    );

    let r = sample_table_record();
    r.verify_identity(42, "abc123", 7)
        .expect("matching identity");
    assert!(
        r.verify_identity(43, "abc123", 7).is_err(),
        "stale table_id refused"
    );
    assert!(
        r.verify_identity(42, "zzz", 7).is_err(),
        "stale lineage refused"
    );
    assert!(
        r.verify_identity(42, "abc123", 8).is_err(),
        "stale name_epoch_seq refused"
    );
    eprintln!("path/identity cases examined: N=7 (1+3 manifest/record pass, 5 refused)");
}

#[test]
fn uncertain_publish_is_a_distinct_error() {
    // #416 A4: dir-fsync failure after the rename must surface as
    // UncertainPublish (target may already hold new bytes), never a
    // clean "not published" Err.
    use esuyo_tsdb::set_sync_dir_fault;
    let dir = tempfile::tempdir().expect("tempdir");
    let m = sample_manifest();
    set_sync_dir_fault(true);
    let err = m.write_atomic(dir.path());
    set_sync_dir_fault(false);
    let err = err.expect_err("faulted dir sync must fail the publish");
    let msg = err.to_string();
    assert!(msg.contains("uncertain atomic publish"), "{msg}");
    assert!(msg.contains("re-read"), "{msg}");
    // The new bytes ARE on disk (that is precisely the uncertainty).
    let on_disk = fs::read(dir.path().join(".manifest")).expect("target present");
    assert_eq!(on_disk, m.to_bytes().expect("encode"));
    // Disarmed, the idempotent retry succeeds.
    m.write_atomic(dir.path()).expect("retry succeeds");
    eprintln!("uncertain-publish cases examined: N=1 faulted publish + 1 retry");
}

#[test]
fn concurrent_atomic_writes_do_not_collide() {
    // #416 A5 regression: 8 threads x 4 writes, no temp collisions,
    // final file valid, no staging leftovers.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::sync::Arc::new(dir.path().to_path_buf());
    let mut handles = Vec::new();
    for t in 0..8u64 {
        let root = std::sync::Arc::clone(&root);
        handles.push(std::thread::spawn(move || {
            for i in 0..4u64 {
                let bytes = format!("payload-{t}-{i}");
                esuyo_tsdb::manifest::write_atomic_file(&root, ".manifest", bytes.as_bytes())
                    .expect("concurrent write");
            }
        }));
    }
    for h in handles {
        h.join().expect("thread");
    }
    let leftovers: Vec<String> = fs::read_dir(dir.path())
        .expect("list")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".tmp-"))
        .collect();
    assert!(leftovers.is_empty(), "staging leftovers: {leftovers:?}");
    let final_bytes = fs::read(dir.path().join(".manifest")).expect("final");
    assert!(
        final_bytes.starts_with(b"payload-"),
        "final file is one whole write: {:?}",
        String::from_utf8_lossy(&final_bytes)
    );
    eprintln!("concurrent-write cases examined: N=32 (8 threads x 4)");
}
