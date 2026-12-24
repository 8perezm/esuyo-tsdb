//! #397 Step 1a: `PartitionManifest` / `TableDurableRecord` format
//! tests. Format and types only — no behaviour is wired to these
//! records yet, so these tests pin the byte format: canonical
//! round-trip, refusal of every truncation, every single-bit flip,
//! torn and zero-filled tails (#408 class), and old-version refusal.

use std::fs;

use esuyo_tsdb::repl::log::crc32c;
use esuyo_tsdb::{
    Date, ManifestColumn, ManifestOverlay, ManifestState, PartitionManifest, PartitionRemoval,
    TableDurableRecord, DISK_FORMAT_VERSION,
};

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
        sym_epoch: 2,
        columns: vec![
            ManifestColumn {
                name: "ts".to_string(),
                len: 7200,
                crc: 0x1111_2222,
            },
            ManifestColumn {
                name: "tag.blob".to_string(),
                len: 123,
                crc: 0x3333_4444,
            },
        ],
        deleted: Some(ManifestOverlay {
            txid: 99,
            gen_name: "gen-000002".to_string(),
            snapshot_end: 900,
            pointer_bytes: b"v1 99 gen-000002 1 0 00000000 00000000 900 3 113 0123abcd\n".to_vec(),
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
    assert!(text.contains("disk_format=9\n"), "{text}");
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
    m.closed = true;
    m.lineage = String::new();
    let bytes = m.to_bytes().expect("encode removed");
    let parsed = PartitionManifest::parse_bytes(&bytes).expect("parse removed");
    assert_eq!(parsed, m);

    // Empty lineage + updated overlay round-trip too.
    let mut m2 = sample_manifest();
    m2.updated = Some(ManifestOverlay {
        txid: 7,
        gen_name: "-".to_string(),
        snapshot_end: 10,
        pointer_bytes: b"v1 7 - 0 0 00000000 00000000 10 0 0 00000000\n".to_vec(),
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

    // Old disk_format values (v7, and the v8 another branch owns).
    for old in [7u32, 8, 10] {
        let mut m = sample_manifest();
        m.disk_format = old;
        let bytes = m.to_bytes().expect("encode old disk_format");
        let err = PartitionManifest::parse_bytes(&bytes).expect_err("old disk_format refused");
        let msg = err.to_string();
        assert!(msg.contains("unsupported on-disk format"), "{msg}");
        assert!(msg.contains(&format!("disk_format={old}")), "{msg}");
        assert!(msg.contains("version 9 exactly"), "{msg}");

        let mut r = sample_table_record();
        r.disk_format = old;
        let tbytes = r.to_bytes().expect("encode old table disk_format");
        let terr = TableDurableRecord::parse_bytes(&tbytes).expect_err("old table refused");
        assert!(
            terr.to_string().contains("unsupported on-disk format"),
            "{terr}"
        );
    }
    eprintln!("old-version cases examined: N=7 (header v2; disk_format 7/8/10 x2 records)");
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
