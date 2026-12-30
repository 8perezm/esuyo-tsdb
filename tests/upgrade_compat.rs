//! Upgrade compatibility: data written by an earlier build must open
//! unchanged with the current one, and the current build must be able to
//! keep writing to it. The cross-build matrix is exercised against real
//! older binaries on the Linux test node (see <https://tsdb.esuyo.com/docs/run/upgrading/>); these
//! small, self-contained tests guard the on-disk contract itself so a
//! future format change cannot silently break it.

use std::fs;
use std::path::Path;

use esuyo_tsdb::{
    disk_format_marker_line, format_schema_with_header, parse_schema_file_text, Batch, ColumnData,
    ColumnDef, ColumnType, Database, Date, DISK_FORMAT_VERSION,
};

/// Write a minimal pre-v2 data directory: one `name:type` line per column,
/// no `#table`/`#version` headers and no typmods, exactly as early builds
/// wrote it. Column files are flat little-endian and the symbol dictionary
/// is one symbol per line.
fn write_old_dir(root: &Path) {
    fs::create_dir_all(root.join("2026.12.11/t")).expect("dirs");
    fs::write(root.join("sym"), "AAA\nBBB\n").expect("sym");
    fs::write(
        root.join("2026.12.11/t/.schema"),
        "ts:timestamp\nsym:symbol\npx:float\n",
    )
    .expect("schema");
    let ts = [1_700_000_000_000_000_000i64, 1_700_000_001_000_000_000i64];
    let sym = [0u32, 1u32];
    let px = [1.5f64, 2.5f64];
    let bytes: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(root.join("2026.12.11/t/ts"), bytes).expect("ts");
    let bytes: Vec<u8> = sym.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(root.join("2026.12.11/t/sym"), bytes).expect("sym col");
    let bytes: Vec<u8> = px.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(root.join("2026.12.11/t/px"), bytes).expect("px");
}

#[test]
fn pre_v2_data_dir_opens_and_keeps_writing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    write_old_dir(&root);
    let date = Date::new(2026, 12, 11).expect("date");

    {
        let db = Database::open(&root).expect("open old dir");
        let table = db.table("t").expect("table t");
        let part = table.partition(date).expect("partition");
        assert_eq!(part.row_count().expect("row count"), 2);
        assert_eq!(part.float_column("px").expect("px"), &[1.5f64, 2.5f64]);
        assert_eq!(part.symbol_column("sym").expect("sym"), &[0u32, 1u32]);
        assert_eq!(db.symbol(0).as_deref(), Some("AAA"));
        assert_eq!(db.symbol(1).as_deref(), Some("BBB"));

        // Keep writing to the old-format directory with the new build.
        let mut table = table;
        table
            .append(
                date,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![1_700_000_002_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("CCC".to_string())]),
                    ColumnData::Float(vec![3.5]),
                ]),
            )
            .expect("append to old dir");
        table.flush().expect("flush");
    }

    // Reopen after the write: all three rows must be visible and correct.
    let db = Database::open(&root).expect("reopen");
    let table = db.table("t").expect("table");
    let part = table.partition(date).expect("partition");
    assert_eq!(part.row_count().expect("row count"), 3);
    assert_eq!(part.float_column("px").expect("px").len(), 3);
}

#[test]
fn legacy_sym_file_migrates_and_accepts_multiline_values() {
    // Disk format v5 (issue #214): a pre-v5 line-format dictionary opens
    // with identical symbols, is migrated in place on writer open
    // (indexes preserved), and then accepts multi-line values that the
    // old format rejected.
    use esuyo_tsdb::{ColumnData, SYMBOL_NULL};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    write_old_dir(&root);
    let date = Date::new(2026, 12, 11).expect("date");

    {
        let db = Database::open(&root).expect("open old dir");
        assert_eq!(db.symbol(0).as_deref(), Some("AAA"));
        assert_eq!(db.symbol(1).as_deref(), Some("BBB"));
        let table = db.table("t").expect("table t");
        let mut table = table;
        table
            .append(
                date,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![1_700_000_002_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("line1\r\nline2".to_string())]),
                    ColumnData::Float(vec![3.5]),
                ]),
            )
            .expect("append multi-line value to migrated dir");
        table.flush().expect("flush");
        // The migrated dictionary indexes the new value at 2 and keeps
        // the backslash-bearing legacy entries byte-identical.
        assert_eq!(db.symbol(2).as_deref(), Some("line1\r\nline2"));
        assert_eq!(db.symbol(SYMBOL_NULL), None);
    }

    // The file on disk is now the v3 length-prefixed CRC format
    // (disk format v8, issue #390: legacy migration lands directly in
    // the per-entry-CRC format instead of CRC-less v2).
    let bytes = fs::read(root.join("sym")).expect("read migrated sym");
    assert!(
        bytes.starts_with(b"\xffESUYO-SYM\x03\x00"),
        "sym migrated to v3 CRC magic"
    );

    // Reopen: identical data, multi-line value round-trips.
    let db = Database::open(&root).expect("reopen migrated dir");
    assert_eq!(db.symbol(0).as_deref(), Some("AAA"));
    assert_eq!(db.symbol(2).as_deref(), Some("line1\r\nline2"));
    let table = db.table("t").expect("table");
    let part = table.partition(date).expect("partition");
    assert_eq!(part.row_count().expect("row count"), 3);
    assert_eq!(
        part.symbol_column("sym").expect("sym col"),
        &[0u32, 1u32, 2u32]
    );
}

#[test]
fn old_schema_text_variants_parse_without_typmod() {
    // Pure v1: no headers, no ids.
    let v1 = parse_schema_file_text("ts:timestamp\nsym:symbol\npx:float\n").expect("v1");
    assert_eq!(v1.table_id, None);
    assert_eq!(v1.version, 1);
    assert_eq!(v1.columns.len(), 3);
    assert_eq!(v1.columns[2].ty, ColumnType::Float);
    assert_eq!(v1.columns[0].id, 1);

    // v2 headers with explicit ids but no typmod: as earlier builds wrote.
    let v2 = parse_schema_file_text(
        "#table 42\n#version 1\nts:timestamp#1\namt:numeric#2\nsym:symbol#3\n",
    )
    .expect("v2 no typmod");
    assert_eq!(v2.table_id, Some(42));
    assert_eq!(v2.version, 1);
    assert_eq!(v2.columns[1].ty, ColumnType::Numeric);
    assert_eq!(v2.columns[1].id, 2);

    // Unknown `#` comment lines are ignored (forward compatibility).
    let commented =
        parse_schema_file_text("#some future header\nts:timestamp\npx:float\n").expect("comment");
    assert_eq!(commented.columns.len(), 2);
}

#[test]
fn repl_state_missing_new_fields_defaults_to_full_replay() {
    // `.repl_state` written by an earlier build: it has no `synced_seq`,
    // `needs_snapshot_seq` or `needs_snapshot_reason` fields. The current
    // build must default those to zero (full WAL replay, no fence).
    // The CRC trailer is required (#448 follow-up: no legacy
    // trailer-less shape), so the fixture seals its body with a
    // fresh trailer — the missing-fields intent is unchanged.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let body = "mode=manual\nrole=leader\nterm=3\nnode_id=old-leader\n\
                applied_seq=12\nlast_write_seq=12\nleader=\n";
    let sealed = format!(
        "{body}crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(body.as_bytes())
    );
    fs::write(root.join(".repl_state"), sealed).expect("state");
    let state = esuyo_tsdb::ReplState::new(root, Default::default()).expect("reopen state");
    assert_eq!(state.applied_seq(), 12);
    assert!(!state.needs_snapshot());
    assert!(
        state.is_write_allowed(),
        "a persisted leader stays writable"
    );
}

#[test]
fn current_disk_format_marker_roundtrips() {
    // Every `.schema` file written by this build declares the on-disk
    // format. A directory without the marker (written by an older
    // build) is still accepted as format 1 — see the tests above.
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("def"),
        ColumnDef::new("px", ColumnType::Float).expect("def"),
    ];
    let text = format_schema_with_header(&schema, 42, 7);
    assert!(text.starts_with(&format!("{}\n", disk_format_marker_line())));
    assert!(text.contains("#table 42\n#version 7\n"));

    let parsed = parse_schema_file_text(&text).expect("marked schema parses");
    assert_eq!(parsed.table_id, Some(42));
    assert_eq!(parsed.version, 7);
    assert_eq!(parsed.columns.len(), 2);
    assert_eq!(parsed.columns[1].ty, ColumnType::Float);
    // v3 adds the NULL boolean sentinel (BOOL_NULL = 2); v4 adds
    // materialized views (kinds 34-36); v5 length-prefixes the symbol
    // dictionary so TEXT values may contain newlines (issue #214);
    // v6 moves declared TEXT/VARCHAR columns out of the dictionary
    // into per-partition offsets+blob storage (issue #226); v7 adds
    // in-blob dictionary-reference text records (issue #226 round 2);
    // v8 gives the dictionary per-entry CRC32C (format v3, issues
    // #390/#395); v9 reserves the per-partition `.manifest` and
    // per-table `<table>.durable` records (issue #397); v10 was taken
    // by #405 step 1 (WAL frames) on main; v11 changes the kind-21
    // VacuumPartition payload (issue #404 F1+#456). An older
    // binary refuses a directory written by this build (see the fence
    // test below), and this build refuses older marked dirs (v7 and
    // v8 alike — `older_disk_format_markers_are_refused`).
    assert_eq!(DISK_FORMAT_VERSION, 12);
}

#[test]
fn materialized_view_format_bump_fences_older_binaries() {
    // An old binary used to open a matview-bearing data dir and
    // answer `table not found: "mv"` with no fence. The on-disk
    // format marker is the standalone feature gate: every schema file
    // this build writes declares a version a v1/v2/v3 binary cannot
    // decode, so such a binary refuses to open the directory at all.
    // Streaming peers get the equivalent fence from the WAL kind
    // decode / protocol handshake. v4 = materialized views (kinds
    // 34-36); v3 = the NULL boolean sentinel (BOOL_NULL = 2).
    let line = disk_format_marker_line();
    let token: u32 = line["ESUYO-FORMAT-".len()..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .expect("marker carries a numeric version");
    assert_eq!(token, DISK_FORMAT_VERSION, "{line}");
    assert!(
        token >= 5,
        "a v4 binary (max format 4) must refuse this marker: {line}"
    );
}

#[test]
fn future_disk_format_is_refused_with_clear_message() {
    // A build that writes a format we cannot decode must be refused,
    // never guessed at: the UPDATE overlay (kind 22) that a v1 binary
    // silently ignored is exactly the failure this marker prevents.
    let text = format!(
        "ESUYO-FORMAT-{}-REQUIRES-NEWER\n\
         #version 1\nts:timestamp\npx:float\n",
        DISK_FORMAT_VERSION + 1
    );
    let err = parse_schema_file_text(&text).expect_err("future format must be refused");
    let msg = err.to_string();
    assert!(msg.contains("unsupported on-disk format"), "{msg}");
    assert!(
        msg.contains(&format!("version {}", DISK_FORMAT_VERSION + 1)),
        "{msg}"
    );
    assert!(msg.contains("upgrade all binaries"), "{msg}");
}

#[test]
fn older_disk_format_markers_are_refused() {
    // #397 Step 1a: format 9 (8 is taken by another branch); #405
    // step 1 took format 10 on main; #404 F1+#456: format 11. A
    // marked v7/v8/v9/v10 directory is refused exactly like
    // a future one — no conversion, no guessing (WORKER-RULES v4.12).
    for marked in [7u32, 8, 9, 10] {
        let text = format!(
            "ESUYO-FORMAT-{marked}-REQUIRES-V{marked}-OR-NEWER\n#version 1\nts:timestamp\npx:float\n"
        );
        let err = parse_schema_file_text(&text).expect_err("older format must be refused");
        let msg = err.to_string();
        assert!(msg.contains("unsupported on-disk format"), "{msg}");
        assert!(msg.contains(&format!("version {marked}")), "{msg}");
        assert!(
            msg.contains(&format!("version {DISK_FORMAT_VERSION} exactly")),
            "{msg}"
        );
    }
    eprintln!("older-marker cases examined: N=4 (v7, v8, v9, v10)");
}

#[test]
fn future_disk_format_directory_cannot_be_read() {
    // End-to-end: even when the data directory opens far enough to
    // enumerate partitions, its table cannot be read as a healthy one.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    write_old_dir(&root);
    let schema_path = root.join("2026.12.11/t/.schema");
    fs::write(
        &schema_path,
        format!(
            "ESUYO-FORMAT-{}-REQUIRES-NEWER\nts:timestamp\nsym:symbol\npx:float\n",
            DISK_FORMAT_VERSION + 1
        ),
    )
    .expect("future marker");
    let db = Database::open(&root).expect("directory open still reports the table");
    let err = db.table("t").expect_err("table must not be readable");
    let msg = err.to_string();
    assert!(msg.contains("unsupported on-disk format"), "{msg}");
}

/// Issue #232: a tree whose rename pre-dates `name_epoch` records
/// (simulated by stripping every epoch line) must survive an upgrade:
/// the first writer open backfills a line for every live table from
/// its catalog identity, so ordinary later DDL no longer turns the
/// tree "mixed" and makes verify-data / the offline-backup pre-check
/// falsely refuse the renamed table.
#[test]
fn epochless_renamed_tree_backfills_name_epochs_on_writer_open() {
    use esuyo_tsdb::ops::backup_data_dir;
    use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState};

    fn replicated_engine(root: &Path) -> Engine {
        let cfg = ReplConfig {
            node_id: "leader".to_string(),
            initial_role: Some(esuyo_tsdb::repl::state::Role::Leader),
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
        let _ = state.set_role(esuyo_tsdb::repl::state::Role::Leader);
        let opts = EngineOptions {
            replication: Some(state),
            ..Default::default()
        };
        Engine::open_with_options(root, opts).expect("replicated engine")
    }
    fn ok(engine: &Engine, sql: &str) {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
    }
    fn epoch_lines(root: &Path) -> Vec<String> {
        let text = fs::read_to_string(root.join(".repl_state")).expect("repl state");
        text.lines()
            .filter(|l| l.starts_with("name_epoch="))
            .map(str::to_string)
            .collect()
    }
    fn header_id(part: &Path) -> u64 {
        let text = fs::read_to_string(part.join(".schema")).expect("schema");
        text.lines()
            .find_map(|l| l.strip_prefix("#table "))
            .expect("#table line")
            .trim()
            .parse()
            .expect("#table id")
    }
    fn verify_clean(root: &Path) -> bool {
        let reports = esuyo_tsdb::verify_data_dir(root).expect("verify-data");
        !reports.is_empty()
            && reports.iter().all(|(_, r)| {
                r.is_clean() && !r.meta_issues.iter().any(|i| i.contains("#table id"))
            })
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    // Phase 1: product-made tree with a rename (writes epoch lines).
    {
        let engine = replicated_engine(&root);
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "CREATE TABLE keep (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1)",
        );
        ok(
            &engine,
            "INSERT INTO keep VALUES ('2026-12-11 10:00:00', 'K', 2.5, 2)",
        );
        ok(&engine, "ALTER TABLE t RENAME TO t2");
    }
    assert!(
        epoch_lines(&root)
            .iter()
            .any(|l| l.starts_with("name_epoch=7432\t")),
        "phase 1 must record t2's epoch line: {:?}",
        epoch_lines(&root)
    );
    let t2_id = header_id(&root.join("1970.01.01/t2"));
    // Simulate the pre-epoch tree: strip every name_epoch line.
    // The stale crc= trailer is stripped with them and a fresh
    // one recomputed over the stripped body (the loader requires
    // a verifying trailer; epoch-less state still loads).
    {
        let path = root.join(".repl_state");
        let text = fs::read_to_string(&path).expect("state");
        let kept: Vec<&str> = text
            .lines()
            .filter(|l| !l.starts_with("name_epoch=") && !l.starts_with("crc="))
            .collect();
        let body = kept.join("\n") + "\n";
        let sealed = format!(
            "{body}crc={:08x}\n",
            esuyo_tsdb::repl::log::crc32c(body.as_bytes())
        );
        fs::write(&path, sealed).expect("strip lines");
    }
    assert!(epoch_lines(&root).is_empty(), "lines stripped");
    // Untouched pre-epoch tree: offline verify still rc=0 (fallback).
    assert!(
        verify_clean(&root),
        "epoch-less tree must verify clean before upgrade"
    );

    // Phase 2: first writer open backfills every live table's line.
    {
        let engine = replicated_engine(&root);
        let lines = epoch_lines(&root);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with(&format!("name_epoch=7432\t0\t{t2_id}"))),
            "t2 backfilled with its carried identity {t2_id}: {lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.starts_with("name_epoch=6b656570\t")),
            "keep backfilled too (6b656570 = hex for keep): {lines:?}"
        );
        // Ordinary post-upgrade work that used to trip the mixed tree.
        ok(
            &engine,
            "CREATE TABLE fresh (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "INSERT INTO fresh VALUES ('2026-12-12 10:00:00', 'F', 3.5, 3)",
        );
        ok(
            &engine,
            "INSERT INTO t2 VALUES ('2026-12-12 11:00:00', 'B', 4.5, 4)",
        );
    }
    // Phase 3: reopen (backfill idempotent) and audit + backup clean.
    let before = epoch_lines(&root);
    {
        let _engine = replicated_engine(&root);
    }
    let after = epoch_lines(&root);
    assert_eq!(
        before, after,
        "second writer open must not rewrite epoch lines"
    );
    assert!(
        verify_clean(&root),
        "upgraded tree must verify clean after backfill + DDL"
    );
    backup_data_dir(&root, &dir.path().join("bak")).expect("offline backup of upgraded tree");
    eprintln!("epoch backfill cases examined: N=1 strip/backfill/DDL/verify/backup cycle");
}

#[cfg(feature = "server")]
#[test]
fn replication_protocol_covers_layout_record_kinds() {
    // v4 peers cannot decode record kinds 20/21/22; the handshake must
    // demand v5 so a mixed-version session never starts (Raft uses the
    // same Challenge/Hello/Welcome handshake). v6 (snap1) replaces the
    // single-frame Raft snapshot transport with chunked streaming; a
    // v5 peer cannot speak it, so the handshake must demand v6. v7
    // (disk format v5, issue #214) fences the length-prefixed symbol
    // dictionary: a v6 peer cannot decode WAL records carrying
    // multi-line symbols into its line-format dictionary. v8 (disk
    // format v6, issue #226) fences per-partition TEXT storage: a v7
    // peer would misread the new partition files. v9 (disk format v7,
    // issue #226 round 2) fences in-blob dictionary-reference text
    // records: a v8 peer would reject/misread such partition files.
    // v10 (disk format v10, issue #405) fences WAL frame v3, which
    // carries the proposing leader id in every frame. v11 (disk
    // format v11, issue #404 F1+#456) fences the changed kind-21
    // VacuumPartition payload: a v10 peer would misdecode it. v12
    // (disk format stays v11, issue #485 round 2) fences the
    // trailing optional `deleted_min_pos` on kind 21: a v11 peer
    // cannot decode the appended field (exact-consumption refusal).
    assert_eq!(
        esuyo_tsdb::repl::net::PROTO_VERSION,
        12,
        "bump PROTO_VERSION whenever a new WAL kind/tag is added or the wire transport changes incompatibly"
    );
}
