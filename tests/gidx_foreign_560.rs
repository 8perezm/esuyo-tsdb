//! Issue #560: a foreign-generation `<col>.gidx` (same row count, valid
//! position permutation, different row-to-symbol mapping) copied beside
//! a closed partition's data must never decide which rows a grouped
//! query returns. The persisted index must be verified against the
//! column slice and rebuilt (or ignored) when it does not belong to
//! the data; a damaged/foreign index must not refuse the open.
use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date};

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ColumnDef::new("px", ColumnType::Float).expect("col"),
    ]
}

fn append_syms(table: &mut esuyo_tsdb::Table, date: Date, syms: &[&str]) {
    let n = syms.len();
    let batch = Batch::new(vec![
        ColumnData::Timestamp((0..n as i64).collect()),
        ColumnData::SymbolStr(syms.iter().map(|s| Some(s.to_string())).collect()),
        ColumnData::Float((0..n).map(|i| i as f64).collect()),
    ]);
    table.append(date, batch).expect("append");
}

/// Build two closed partitions with the same row count and symbol ids
/// but different groupings, then plant partition A's `.gidx` into
/// partition B (dropping B's `.checksums`, as in the #560 probe).
/// Returns (dir, date_b, aaa_id, bbb_id) with the planted file in place
/// and every handle dropped.
fn planted_foreign_gidx() -> (tempfile::TempDir, Date, u32, u32) {
    let dir = tempfile::tempdir().expect("tempdir");
    let date_a = Date::new(2026, 1, 1).expect("date");
    let date_b = Date::new(2026, 1, 2).expect("date");
    let aaa;
    let bbb;
    let gidx_a;
    let storage_b;
    {
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db.create_table("t", schema()).expect("create table");
        // A: AAA BBB AAA BBB  -> pos(AAA)=[0,2], pos(BBB)=[1,3]
        append_syms(&mut table, date_a, &["AAA", "BBB", "AAA", "BBB"]);
        // B: AAA AAA BBB BBB  -> pos(AAA)=[0,1], pos(BBB)=[2,3]
        append_syms(&mut table, date_b, &["AAA", "AAA", "BBB", "BBB"]);
        aaa = table.intern_symbol("AAA").expect("intern AAA");
        bbb = table.intern_symbol("BBB").expect("intern BBB");
        table.close_partition(date_a).expect("close A");
        table.close_partition(date_b).expect("close B");
        // Persist each partition's own `.gidx` (closed partitions write
        // it on first `group_index` use).
        let pa = table.partition(date_a).expect("partition A");
        let ga = pa.group_index("sym").expect("group_index A");
        assert_eq!(ga.positions(aaa), &[0, 2], "setup A AAA");
        assert_eq!(ga.positions(bbb), &[1, 3], "setup A BBB");
        let pb = table.partition(date_b).expect("partition B");
        let gb = pb.group_index("sym").expect("group_index B");
        assert_eq!(gb.positions(aaa), &[0, 1], "setup B AAA");
        assert_eq!(gb.positions(bbb), &[2, 3], "setup B BBB");
        gidx_a = std::fs::read(esuyo_tsdb::GroupIndex::file_path(pa.storage_dir(), "sym"))
            .expect("read A gidx");
        storage_b = pb.storage_dir().to_path_buf();
        drop(gb);
        drop(pb);
        drop(ga);
        drop(pa);
    }
    // Plant A's index beside B's data; remove B's `.checksums` so no
    // certification sidecar can vouch for anything (the #560 shape).
    std::fs::write(
        esuyo_tsdb::GroupIndex::file_path(&storage_b, "sym"),
        &gidx_a,
    )
    .expect("plant foreign gidx");
    let _ = std::fs::remove_file(storage_b.join(".checksums"));
    (dir, date_b, aaa, bbb)
}

#[test]
fn foreign_gidx_is_rebuilt_not_served() {
    let (dir, date_b, aaa, bbb) = planted_foreign_gidx();
    // Reopen must succeed: a foreign derived index is rebuildable.
    let db = Database::open(dir.path()).expect("reopen with foreign gidx");
    let table = db.table("t").expect("table");
    let part = table.partition(date_b).expect("partition B");
    let slice = part.symbol_column("sym").expect("sym slice");
    assert_eq!(slice, &[aaa, aaa, bbb, bbb], "B true slice");
    let gi = part.group_index("sym").expect("group_index B");
    let builds = part.group_index_build_count();
    eprintln!(
        "PROBE560 foreign_gidx builds={builds} pos_aaa={:?} pos_bbb={:?} expected_if_correct pos_aaa=[0, 1] pos_bbb=[2, 3]",
        gi.positions(aaa),
        gi.positions(bbb)
    );
    assert_eq!(gi.positions(aaa), &[0, 1], "foreign gidx served AAA rows");
    assert_eq!(gi.positions(bbb), &[2, 3], "foreign gidx served BBB rows");
    assert!(
        builds >= 1,
        "foreign gidx must be rebuilt, not trusted (builds={builds})"
    );
    // Every served position must name a row carrying that symbol.
    for &p in gi.positions(aaa) {
        assert_eq!(slice[p as usize], aaa);
    }
    for &p in gi.positions(bbb) {
        assert_eq!(slice[p as usize], bbb);
    }
}

#[test]
fn healthy_gidx_with_nulls_is_reused_without_rebuild() {
    // Guard against over-rejection: a persisted index that *does*
    // belong to the column (NULL-symbol rows included) must load
    // without a rebuild.
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 1, 1).expect("date");
    let aaa;
    let bbb;
    {
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db.create_table("t", schema()).expect("create table");
        let batch = Batch::new(vec![
            ColumnData::Timestamp(vec![0, 1, 2, 3]),
            ColumnData::SymbolStr(vec![
                Some("AAA".to_string()),
                None,
                Some("BBB".to_string()),
                Some("AAA".to_string()),
            ]),
            ColumnData::Float(vec![0.0, 1.0, 2.0, 3.0]),
        ]);
        table.append(date, batch).expect("append");
        aaa = table.intern_symbol("AAA").expect("intern AAA");
        bbb = table.intern_symbol("BBB").expect("intern BBB");
        table.close_partition(date).expect("close");
        let part = table.partition(date).expect("partition");
        let gi = part.group_index("sym").expect("group_index");
        assert_eq!(gi.positions(aaa), &[0, 3]);
        assert_eq!(gi.positions(bbb), &[2]);
        assert_eq!(gi.null_positions(), &[1]);
    }
    let db = Database::open(dir.path()).expect("reopen");
    let table = db.table("t").expect("table");
    let part = table.partition(date).expect("partition");
    let gi = part.group_index("sym").expect("group_index after reopen");
    assert_eq!(gi.positions(aaa), &[0, 3]);
    assert_eq!(gi.null_positions(), &[1]);
    assert_eq!(
        part.group_index_build_count(),
        0,
        "healthy persisted gidx must be reused, not rebuilt"
    );
}

/// Craft a `.parted` file (format in `src/attributes.rs`) with the
/// given offsets/body/num_symbols.
fn write_parted(path: &std::path::Path, offsets: &[u64], body_rows: u64, num_symbols: u64) {
    let mut bytes = Vec::new();
    let mut header = [0u8; 64];
    header[0..8].copy_from_slice(b"ESUYOPD1");
    header[8..12].copy_from_slice(&1u32.to_le_bytes());
    header[12..16].copy_from_slice(&64u32.to_le_bytes());
    header[16..24].copy_from_slice(&body_rows.to_le_bytes());
    header[24..32].copy_from_slice(&num_symbols.to_le_bytes());
    bytes.extend_from_slice(&header);
    for &o in offsets {
        bytes.extend_from_slice(&o.to_le_bytes());
    }
    std::fs::write(path, bytes).expect("write parted");
}

#[test]
fn foreign_parted_never_serves_wrong_slices() {
    // Same class as .gidx: a structurally valid `.parted` whose
    // boundaries do not match the column must not decide rows.
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path()).expect("open db");
    let mut table = db
        .create_table_with_options("trades", schema(), Some("sym".to_string()))
        .expect("create clustered");
    let date = Date::new(2026, 1, 1).expect("date");
    append_syms(&mut table, date, &["AAA", "AAA", "BBB", "BBB"]);
    let aaa = table.intern_symbol("AAA").expect("intern AAA");
    let bbb = table.intern_symbol("BBB").expect("intern BBB");
    table.seal_partition(date).expect("seal");
    let part = table.partition(date).expect("partition");
    let pi = part
        .parted_index("sym")
        .expect("parted load")
        .expect("parted present");
    assert_eq!(pi.slice(aaa), 0..2, "setup AAA slice");
    assert_eq!(pi.slice(bbb), 2..4, "setup BBB slice");
    let parted_path = part.storage_dir().join("sym.parted");
    drop(pi);
    drop(part);
    // Plant a shifted boundary: AAA 0..1, BBB 1..4 (row 1 is AAA).
    write_parted(&parted_path, &[0, 1, 4, 4], 4, 2);
    let fresh = table.partition(date).expect("fresh partition");
    let served = fresh.parted_index("sym").expect("parted after plant");
    eprintln!(
        "PROBE560 foreign_parted served={:?}",
        served.as_ref().map(|p| (p.slice(aaa), p.slice(bbb)))
    );
    match served {
        Some(pi) => {
            assert_eq!(pi.slice(aaa), 0..2, "foreign parted AAA slice");
            assert_eq!(pi.slice(bbb), 2..4, "foreign parted BBB slice");
        }
        None => {
            // Ignoring the foreign index (scan fallback) is also safe.
        }
    }
    // The symbol slice itself pins the truth every slice must satisfy.
    let slice = fresh.symbol_column("sym").expect("sym slice");
    assert_eq!(slice, &[aaa, aaa, bbb, bbb]);
}

#[test]
fn damaged_parted_is_ignored_not_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path()).expect("open db");
    let mut table = db
        .create_table_with_options("trades", schema(), Some("sym".to_string()))
        .expect("create clustered");
    let date = Date::new(2026, 1, 1).expect("date");
    append_syms(&mut table, date, &["AAA", "BBB"]);
    table.seal_partition(date).expect("seal");
    let part = table.partition(date).expect("partition");
    let parted_path = part.storage_dir().join("sym.parted");
    let mut bytes = std::fs::read(&parted_path).expect("read parted");
    bytes.truncate(bytes.len() - 3);
    std::fs::write(&parted_path, &bytes).expect("corrupt parted");
    drop(part);
    let fresh = table.partition(date).expect("fresh partition");
    let served = fresh
        .parted_index("sym")
        .expect("damaged parted must be ignored, not refuse");
    assert!(served.is_none(), "damaged parted must not be served");
}

#[test]
fn damaged_gidx_rebuilds_and_open_succeeds() {
    let (dir, date_b, aaa, bbb) = planted_foreign_gidx();
    // Damage nature doc: truncate the planted file too.
    // Round-2 note: recovery now discards a stamp-mismatched
    // (foreign) `.gidx` at open, so after this first open the
    // planted file may already be gone — truncating is conditional,
    // the rebuild-and-answer correctly assertions below are not.
    let db = Database::open(dir.path()).expect("open");
    let table = db.table("t").expect("table");
    let part = table.partition(date_b).expect("partition B");
    let path = part.storage_dir().join("sym.gidx");
    if let Ok(bytes) = std::fs::read(&path) {
        std::fs::write(&path, &bytes[..bytes.len() / 2]).expect("truncate gidx");
    }
    drop(part);
    drop(table);
    drop(db);
    // A truncated index is rebuilt, never a refusal to open.
    let db = Database::open(dir.path()).expect("reopen with truncated gidx");
    let table = db.table("t").expect("table");
    let part = table.partition(date_b).expect("partition B");
    let gi = part.group_index("sym").expect("group_index B");
    assert_eq!(gi.positions(aaa), &[0, 1]);
    assert_eq!(gi.positions(bbb), &[2, 3]);
}

/// Find `name` under `dir` (callers scope it to one partition).
///
/// Deterministic pick (#679, same fix as `text_storage.rs`):
/// collect every match, then prefer a non-empty file over a
/// zero-length one and the greatest path (newest generation)
/// among the rest — never the first entry the directory
/// happens to list, which on disk may be an empty stale copy.
fn find_file_named(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    let mut matches: Vec<std::path::PathBuf> = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().and_then(|n| n.to_str()) == Some(name) {
                matches.push(path);
            }
        }
    }
    if matches.is_empty() {
        return None;
    }
    matches.sort();
    let non_empty: Vec<std::path::PathBuf> = matches
        .iter()
        .filter(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
        .cloned()
        .collect();
    let pool = if non_empty.is_empty() {
        matches
    } else {
        non_empty
    };
    pool.into_iter().last()
}

#[test]
fn foreign_sidx_is_rejected_and_rebuilt() {
    // Same class on the secondary-index sidecar: partition A's
    // `ix_a.sidx` (same generation name, same row count, valid
    // self-checksum, different key->position mapping) planted beside
    // partition B must not serve B's rows.
    use esuyo_tsdb::{Engine, QueryResult, Value};
    let dir = tempfile::tempdir().expect("tempdir");
    let sidx_a;
    let sidx_b_path;
    {
        let engine = Engine::open(dir.path()).expect("open engine");
        let ok = |sql: &str| {
            engine
                .execute(sql)
                .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
        };
        ok("CREATE TABLE t (ts TIMESTAMP, a LONG, v LONG)");
        // 1000 rows/day so a single-key seek passes the <=10%
        // selectivity gate. A: a=i at pos i (v=100000+i).
        // B: a=999-i at pos i (v=200000+i) -- reversed mapping.
        for (day, base_v, rev) in [
            ("2026-01-01", 100_000i64, false),
            ("2026-01-02", 200_000i64, true),
        ] {
            let mut sql = String::from("INSERT INTO t VALUES ");
            for i in 0..1000i64 {
                if i > 0 {
                    sql.push(',');
                }
                let a = if rev { 999 - i } else { i };
                sql.push_str(&format!(
                    "('{day} 00:{:02}:{:02}', {a}, {})",
                    (i / 60) % 60,
                    i % 60,
                    base_v + i
                ));
            }
            ok(&sql);
        }
        ok("CREATE INDEX ix_a ON t (a)");
        // Wait for the background build of both partitions.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let _ = engine.execute("SELECT v FROM t WHERE a = 10");
            let plan = match engine.execute("EXPLAIN SELECT v FROM t WHERE a = 10") {
                Ok(QueryResult::Rows(rs)) => rs
                    .to_text_rows()
                    .iter()
                    .map(|r| r[0].clone().unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("\n"),
                other => panic!("explain: {other:?}"),
            };
            if !plan.contains("index ix_a building") {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "plan:\n{plan}");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let pa = find_file_named(&dir.path().join("2026.01.01"), "ix_a.sidx")
            .expect("A sidx written by background build");
        sidx_a = std::fs::read(&pa).expect("read A sidx");
        sidx_b_path = find_file_named(&dir.path().join("2026.01.02"), "ix_a.sidx")
            .expect("B sidx written by background build");
    }
    std::fs::write(&sidx_b_path, &sidx_a).expect("plant foreign sidx");
    let engine = Engine::open(dir.path()).expect("reopen engine");
    // B: a=10 sits at pos 989 -> v = 200989.
    let rows = match engine
        .execute("SELECT v FROM t WHERE ts >= '2026-01-02' AND a = 10")
        .expect("query B a=10")
    {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    eprintln!("PROBE560 foreign_sidx rows={rows:?} expected_if_correct [[200989]]");
    assert_eq!(
        rows,
        vec![vec![Value::Long(200_989)]],
        "foreign sidx must not decide B's rows"
    );
}

/// Round 2 (issue #560): build a closed partition whose persisted
/// `.gidx` is writer-stamped; returns (dir, date, aaa, bbb,
/// gidx_path) with all handles dropped.
fn stamped_gidx_setup() -> (tempfile::TempDir, Date, u32, u32, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 1, 2).expect("date");
    let aaa;
    let bbb;
    let gidx_path;
    {
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db.create_table("t", schema()).expect("create table");
        // B: AAA AAA BBB BBB -> storage positions [0,1,2,3].
        append_syms(&mut table, date, &["AAA", "AAA", "BBB", "BBB"]);
        aaa = table.intern_symbol("AAA").expect("intern AAA");
        bbb = table.intern_symbol("BBB").expect("intern BBB");
        table.close_partition(date).expect("close B");
        let part = table.partition(date).expect("partition B");
        let gi = part.group_index("sym").expect("group_index B");
        assert_eq!(gi.positions(aaa), &[0, 1], "setup AAA");
        assert_eq!(gi.positions(bbb), &[2, 3], "setup BBB");
        gidx_path = esuyo_tsdb::GroupIndex::file_path(part.storage_dir(), "sym");
        drop(gi);
        // Stamp sanity: the persisted file must carry a round-5
        // source-CRC stamp (issue #560).
        let on_disk =
            esuyo_tsdb::GroupIndex::load(part.storage_dir(), "sym", 4).expect("load persisted");
        assert_ne!(on_disk.stamp(), 0, "saved index must be stamped");
        assert!(
            on_disk.source_crc().is_some(),
            "saved stamp must carry the source-column CRC"
        );
        drop(on_disk);
        // As in the #560 probe, no certification sidecar may vouch
        // for bytes tampered below.
        let _ = std::fs::remove_file(part.storage_dir().join(".checksums"));
        drop(part);
    }
    (dir, date, aaa, bbb, gidx_path)
}

/// Round 5 (issue #560): a pre-stamp (zero stamp+hash) `.gidx` —
/// the upgrade path for files written by main or rounds 2-4 —
/// carries no source CRC, so the serving gate rebuilds it once
/// (correct rows throughout) and the rebuild re-stamps the file
/// with the live column CRC for later cold loads.
#[test]
fn unstamped_gidx_is_rebuilt_once_and_restamped() {
    let (dir, date, aaa, bbb, gidx_path) = stamped_gidx_setup();
    let mut bytes = std::fs::read(&gidx_path).expect("read gidx");
    bytes[32..48].copy_from_slice(&[0u8; 16]);
    std::fs::write(&gidx_path, &bytes).expect("zero stamp+hash");

    let db = Database::open(dir.path()).expect("reopen with unstamped gidx");
    let table = db.table("t").expect("table");
    let part = table.partition(date).expect("partition B");
    let gi = part.group_index("sym").expect("group_index B");
    let builds = part.group_index_build_count();
    let storage = part.storage_dir().to_path_buf();
    eprintln!(
        "PROBE560 unstamped_valid_gidx builds={builds} pos_aaa={:?} pos_bbb={:?}",
        gi.positions(aaa),
        gi.positions(bbb)
    );
    assert_eq!(gi.positions(aaa), &[0, 1]);
    assert_eq!(gi.positions(bbb), &[2, 3]);
    assert_eq!(
        builds, 1,
        "unstamped index has no source CRC: rebuilt exactly once (builds={builds})"
    );
    drop(gi);
    // The rebuild re-stamps the file with the live CRC.
    let restamped = esuyo_tsdb::GroupIndex::load(&storage, "sym", 4).expect("load after restamp");
    assert_ne!(restamped.stamp(), 0, "rebuild must re-stamp the file");
    assert!(
        restamped.source_crc().is_some(),
        "rebuilt file must carry the source CRC"
    );
}

/// Round 2 (issue #560): a stamped `.gidx` whose offsets table was
/// damaged after saving (boundary moved, still monotone/structural
/// and still a valid permutation) fails the header/offsets hash on
/// the fast path, falls back to slice validation, and is rebuilt.
#[test]
fn tampered_offsets_gidx_falls_back_to_rebuild() {
    let (dir, date, aaa, bbb, gidx_path) = stamped_gidx_setup();
    // Offsets at 64.. : [0, 2, 4, 4] (num_symbols=2). Move the first
    // boundary 2 -> 3: AAA would claim rows [0,1,2], but row 2 is BBB.
    let mut bytes = std::fs::read(&gidx_path).expect("read gidx");
    bytes[64 + 8..64 + 16].copy_from_slice(&3u64.to_le_bytes());
    std::fs::write(&gidx_path, &bytes).expect("write tampered offsets");

    let db = Database::open(dir.path()).expect("reopen with tampered offsets gidx");
    let table = db.table("t").expect("table");
    let part = table.partition(date).expect("partition B");
    let gi = part.group_index("sym").expect("group_index B");
    let builds = part.group_index_build_count();
    eprintln!(
        "PROBE560 tampered_offsets_gidx builds={builds} pos_aaa={:?} pos_bbb={:?}",
        gi.positions(aaa),
        gi.positions(bbb)
    );
    assert_eq!(gi.positions(aaa), &[0, 1], "tampered gidx must not serve");
    assert_eq!(gi.positions(bbb), &[2, 3], "tampered gidx must not serve");
    assert!(
        builds >= 1,
        "hash-mismatched stamped gidx must be rebuilt (builds={builds})"
    );
}

/// Round 3 (issue #560 review NO-GO): a `.gidx` from a *different
/// data root* at the same relative path (`2026.01.02/t/.../sym.gidx`)
/// with identical offsets must not pass the stamp. Root A interns
/// AAA first (AAA=0 → [0,1]); root B interns BBB first (BBB=0,
/// AAA=1 → AAA=[0,1], BBB=[2,3]). Both offsets tables are
/// `[0, 2, 4, 4]`, so path/dictionary/count-based stamps collide;
/// the round-5 source-column CRC separates them because the
/// column bytes themselves differ.
#[test]
fn cross_root_foreign_gidx_is_rejected_not_served() {
    let date = Date::new(2026, 1, 2).expect("date");
    // Root A.
    let root_a = tempfile::tempdir().expect("rootA");
    let gidx_a;
    let storage_a;
    {
        let db = Database::open(root_a.path()).expect("open A");
        let mut table = db.create_table("t", schema()).expect("create A");
        append_syms(&mut table, date, &["AAA", "AAA", "BBB", "BBB"]);
        table.close_partition(date).expect("close A");
        let part = table.partition(date).expect("partition A");
        let gi = part.group_index("sym").expect("group_index A");
        storage_a = part.storage_dir().to_path_buf();
        gidx_a = std::fs::read(esuyo_tsdb::GroupIndex::file_path(&storage_a, "sym"))
            .expect("read A gidx");
        drop(gi);
        drop(part);
    }
    // Root B: BBB interned first, so AAA has id 1 with rows [0,1].
    let root_b = tempfile::tempdir().expect("rootB");
    let aaa_b;
    let storage_b;
    {
        let db = Database::open(root_b.path()).expect("open B");
        let mut table = db.create_table("t", schema()).expect("create B");
        table.intern_symbol("BBB").expect("intern BBB first");
        append_syms(&mut table, date, &["AAA", "AAA", "BBB", "BBB"]);
        aaa_b = table.intern_symbol("AAA").expect("intern AAA");
        table.close_partition(date).expect("close B");
        let part = table.partition(date).expect("partition B");
        let gi = part.group_index("sym").expect("group_index B");
        assert_eq!(gi.positions(aaa_b), &[0, 1], "setup B AAA rows");
        storage_b = part.storage_dir().to_path_buf();
        drop(gi);
        drop(part);
    }
    // Direct stamp evidence (round 5): the two files' source
    // CRCs differ because the symbol-ID assignment differs, so
    // the columns' bytes differ.
    let loaded_a = esuyo_tsdb::GroupIndex::load(&storage_a, "sym", 4).expect("load A gidx bytes");
    let loaded_b = esuyo_tsdb::GroupIndex::load(&storage_b, "sym", 4).expect("load B gidx bytes");
    assert_ne!(
        loaded_a.source_crc(),
        loaded_b.source_crc(),
        "cross-root source CRCs must differ (different dictionary assignment)"
    );
    assert!(loaded_a.source_crc().is_some() && loaded_b.source_crc().is_some());
    drop(loaded_a);
    drop(loaded_b);
    // Plant A's index over B's at the same relative path.
    std::fs::write(
        esuyo_tsdb::GroupIndex::file_path(&storage_b, "sym"),
        &gidx_a,
    )
    .expect("plant cross-root gidx");
    let _ = std::fs::remove_file(storage_b.join(".checksums"));

    let db = Database::open(root_b.path()).expect("reopen B");
    let table = db.table("t").expect("table B");
    let part = table.partition(date).expect("partition B");
    let gi = part.group_index("sym").expect("group_index B");
    let builds = part.group_index_build_count();
    eprintln!(
        "PROBE560 cross_root_gidx builds={builds} pos_aaa={:?} expected=[0, 1]",
        gi.positions(aaa_b)
    );
    assert_eq!(
        gi.positions(aaa_b),
        &[0, 1],
        "cross-root foreign gidx must not serve (review NO-GO: 0 rows for AAA)"
    );
    assert!(
        builds >= 1,
        "cross-root foreign gidx must be rebuilt (builds={builds})"
    );
}

/// Seed one root with primed dictionary order AAA,BBB,CCC,DDD and
/// the given row order; returns (dir, date, storage, gidx bytes,
/// aaa_id). Counts per symbol are the caller's to keep equal.
fn seed_primed_root(order: &[&str]) -> (tempfile::TempDir, Date, std::path::PathBuf, Vec<u8>, u32) {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 1, 2).expect("date");
    let aaa;
    let storage;
    let gidx;
    {
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db.create_table("t", schema()).expect("create table");
        // Prime the dictionary in the SAME order in every root, so
        // the dictionary files are byte-identical across roots.
        for s in ["AAA", "BBB", "CCC", "DDD"] {
            table.intern_symbol(s).expect("prime dictionary");
        }
        append_syms(&mut table, date, order);
        aaa = table.intern_symbol("AAA").expect("AAA id");
        table.close_partition(date).expect("close");
        let part = table.partition(date).expect("partition");
        let gi = part.group_index("sym").expect("materialize gidx");
        drop(gi);
        storage = part.storage_dir().to_path_buf();
        gidx = std::fs::read(esuyo_tsdb::GroupIndex::file_path(&storage, "sym"))
            .expect("read own gidx");
        drop(part);
    }
    (dir, date, storage, gidx, aaa)
}

/// Review3 (issue #560 round 5): two databases with IDENTICAL
/// dictionaries and IDENTICAL per-symbol counts (hence identical
/// offsets tables) but different row order. Planting A's `.gidx`
/// over B's must not serve wrong rows — with the `.checksums`
/// sidecar removed (the #560 probe shape) and with it left in
/// place when present (certified path). Negative control: on the
/// round-4 tree both variants return 0 AAA rows instead of 4.
#[test]
fn same_dictionary_foreign_gidx_is_rejected() {
    let mut order_a: Vec<&str> = Vec::new();
    order_a.extend(["AAA"; 4]);
    order_a.extend(["BBB"; 4]);
    order_a.extend(["CCC"; 16]);
    order_a.extend(["DDD"; 16]);
    let mut order_b: Vec<&str> = Vec::new();
    order_b.extend(["BBB"; 4]);
    order_b.extend(["AAA"; 4]);
    order_b.extend(["CCC"; 16]);
    order_b.extend(["DDD"; 16]);
    let (_dir_a, _date_a, storage_a, gidx_a, _aaa_a) = seed_primed_root(&order_a);
    let (dir_b, date_b, storage_b, gidx_b, aaa_b) = seed_primed_root(&order_b);

    // Evidence: identical offsets/hash shape, different source CRCs
    // and different positions payloads.
    let loaded_a = esuyo_tsdb::GroupIndex::load(&storage_a, "sym", 40).expect("load A");
    let loaded_b = esuyo_tsdb::GroupIndex::load(&storage_b, "sym", 40).expect("load B");
    assert_eq!(
        loaded_a.content_hash(),
        loaded_b.content_hash(),
        "setup: offsets tables identical (the round-4 collision shape)"
    );
    assert_ne!(
        loaded_a.source_crc(),
        loaded_b.source_crc(),
        "setup: source CRCs must differ (different row order)"
    );
    assert_ne!(gidx_a, gidx_b, "setup: positions payloads differ");
    drop(loaded_a);
    drop(loaded_b);

    for remove_sidecar in [true, false] {
        // (Re)plant A's index over B's.
        std::fs::write(
            esuyo_tsdb::GroupIndex::file_path(&storage_b, "sym"),
            &gidx_a,
        )
        .expect("plant A gidx over B");
        if remove_sidecar {
            let _ = std::fs::remove_file(storage_b.join(".checksums"));
        }
        let db = Database::open(dir_b.path()).expect("reopen B");
        let table = db.table("t").expect("table B");
        let part = table.partition(date_b).expect("partition B");
        let gi = part.group_index("sym").expect("group_index B");
        let builds = part.group_index_build_count();
        eprintln!(
            "PROBE560 same_dict_foreign remove_sidecar={remove_sidecar} builds={builds} pos_aaa={:?} expected=[4, 5, 6, 7]",
            gi.positions(aaa_b)
        );
        assert_eq!(
            gi.positions(aaa_b),
            &[4, 5, 6, 7],
            "same-dictionary foreign gidx must not hide B's AAA rows (remove_sidecar={remove_sidecar})"
        );
        assert!(
            builds >= 1,
            "foreign gidx must be rebuilt (builds={builds}, remove_sidecar={remove_sidecar})"
        );
        drop(gi);
    }
}

/// Review3 whole-copy variant: a recursive copy of A with B's
/// stamped `.gidx` planted at the same relative path must answer
/// A's rows. Negative control: fails on the round-4 tree.
#[test]
fn whole_copy_with_foreign_gidx_is_rejected() {
    let mut order_a: Vec<&str> = Vec::new();
    order_a.extend(["AAA"; 4]);
    order_a.extend(["BBB"; 4]);
    order_a.extend(["CCC"; 16]);
    order_a.extend(["DDD"; 16]);
    let mut order_b: Vec<&str> = Vec::new();
    order_b.extend(["BBB"; 4]);
    order_b.extend(["AAA"; 4]);
    order_b.extend(["CCC"; 16]);
    order_b.extend(["DDD"; 16]);
    let (dir_a, date_a, _storage_a, _gidx_a, aaa_a) = seed_primed_root(&order_a);
    let (_dir_b, _date_b, _storage_b, gidx_b, _aaa_b) = seed_primed_root(&order_b);

    let copy_root = tempfile::tempdir().expect("copy root");
    copy_dir_all(dir_a.path(), copy_root.path());
    let copy_storage = copy_root
        .path()
        .join("2026.01.02")
        .join("t")
        .join("gen-000001");
    // The live generation dir name is discovered, not assumed:
    // find the planted target by locating A's own sym.gidx.
    let target = find_file_named(&copy_root.path().join("2026.01.02"), "sym.gidx")
        .expect("copied gidx present");
    let _ = copy_storage;
    std::fs::write(&target, &gidx_b).expect("plant B gidx into A copy");
    let _ = std::fs::remove_file(target.parent().expect("parent").join(".checksums"));

    let db = Database::open(copy_root.path()).expect("open A copy");
    let table = db.table("t").expect("table");
    let part = table.partition(date_a).expect("partition");
    let gi = part.group_index("sym").expect("group_index copy");
    let builds = part.group_index_build_count();
    eprintln!(
        "PROBE560 whole_copy_foreign builds={builds} pos_aaa={:?} expected=[0, 1, 2, 3]",
        gi.positions(aaa_a)
    );
    assert_eq!(
        gi.positions(aaa_a),
        &[0, 1, 2, 3],
        "whole-copy foreign gidx must not hide A's AAA rows"
    );
    assert!(
        builds >= 1,
        "whole-copy foreign gidx must be rebuilt (builds={builds})"
    );
}

/// Replica identity under the round-5 stamp: identical columns
/// (same dictionary, same rows) in two independent roots produce
/// byte-identical `.gidx` files — no path/generation/random bits.
#[test]
fn identical_columns_produce_byte_identical_gidx_across_roots() {
    let order: Vec<&str> = vec!["AAA", "BBB", "AAA", "CCC", "BBB", "AAA"];
    let (_d1, _dt1, _s1, g1, _) = seed_primed_root(&order);
    let (_d2, _dt2, _s2, g2, _) = seed_primed_root(&order);
    assert_eq!(
        g1, g2,
        "same column bytes must produce byte-identical .gidx anywhere"
    );
}

/// `.parted` analogue of the review3 case: two clustered roots
/// with the same dictionary but different per-symbol counts seal
/// to different bodies; planting A's `.parted` over B's must not
/// serve A's slices for B's rows.
#[test]
fn same_dictionary_foreign_parted_is_rejected() {
    fn clustered_root(
        order: &[&str],
    ) -> (
        tempfile::TempDir,
        Date,
        std::path::PathBuf,
        Vec<u8>,
        u32,
        u32,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 1, 1).expect("date");
        let aaa;
        let bbb;
        let storage;
        let parted;
        {
            let db = Database::open(dir.path()).expect("open db");
            let mut table = db
                .create_table_with_options("trades", schema(), Some("sym".to_string()))
                .expect("create clustered");
            for s in ["AAA", "BBB"] {
                table.intern_symbol(s).expect("prime dictionary");
            }
            append_syms(&mut table, date, order);
            aaa = table.intern_symbol("AAA").expect("AAA id");
            bbb = table.intern_symbol("BBB").expect("BBB id");
            table.seal_partition(date).expect("seal");
            let part = table.partition(date).expect("partition");
            storage = part.storage_dir().to_path_buf();
            parted = std::fs::read(storage.join("sym.parted")).expect("read own parted");
            drop(part);
        }
        (dir, date, storage, parted, aaa, bbb)
    }
    // A: AAAx3 BBBx1 -> AAA slice 0..3. B: AAAx1 BBBx3 -> AAA 0..1, BBB 1..4.
    let (_da, _dta, _sa, parted_a, _aaa_a, _bbb_a) = clustered_root(&["AAA", "AAA", "AAA", "BBB"]);
    let (dir_b, date_b, storage_b, _parted_b, aaa_b, bbb_b) =
        clustered_root(&["AAA", "BBB", "BBB", "BBB"]);

    std::fs::write(storage_b.join("sym.parted"), &parted_a).expect("plant A parted over B");
    let db = Database::open(dir_b.path()).expect("reopen B");
    let table = db.table("trades").expect("table B");
    let part = table.partition(date_b).expect("partition B");
    let served = part
        .parted_index("sym")
        .expect("parted load must not refuse");
    match served {
        Some(pi) => {
            eprintln!(
                "PROBE560 same_dict_foreign_parted slices=({:?}, {:?}) expected AAA 0..1 BBB 1..4",
                pi.slice(aaa_b),
                pi.slice(bbb_b)
            );
            assert_eq!(
                pi.slice(aaa_b),
                0..1,
                "foreign parted AAA slice must not serve"
            );
            assert_eq!(
                pi.slice(bbb_b),
                1..4,
                "foreign parted BBB slice must not serve"
            );
        }
        None => {
            // Ignoring the foreign index (scan fallback) is also safe.
        }
    }
    let slice = part.symbol_column("sym").expect("sym slice");
    assert_eq!(slice, &[aaa_b, bbb_b, bbb_b, bbb_b], "B true slice");
}

/// Tail beyond the sealed body: appends after clustering extend
/// the unordered tail; the `.parted` body slices and the grouped
/// index over all rows must stay correct.
#[test]
fn parted_body_and_tail_stay_correct_after_append() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path()).expect("open db");
    let mut table = db
        .create_table_with_options("trades", schema(), Some("sym".to_string()))
        .expect("create clustered");
    let date = Date::new(2026, 1, 1).expect("date");
    append_syms(&mut table, date, &["AAA", "AAA", "BBB", "BBB"]);
    let aaa = table.intern_symbol("AAA").expect("AAA id");
    let bbb = table.intern_symbol("BBB").expect("BBB id");
    table.seal_partition(date).expect("seal");
    // Append a tail (BBB, AAA) after the clustered body.
    append_syms(&mut table, date, &["BBB", "AAA"]);
    let part = table.partition(date).expect("partition");
    let pi = part
        .parted_index("sym")
        .expect("parted load")
        .expect("parted present");
    assert_eq!(pi.body_rows(), 4, "body stays the sealed prefix");
    assert_eq!(pi.slice(aaa), 0..2, "AAA body slice");
    assert_eq!(pi.slice(bbb), 2..4, "BBB body slice");
    let gi = part.group_index("sym").expect("group_index over body+tail");
    assert_eq!(gi.positions(aaa), &[0, 1, 5], "AAA positions incl. tail");
    assert_eq!(gi.positions(bbb), &[2, 3, 4], "BBB positions incl. tail");
}

fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).expect("mkdir dst");
    for entry in std::fs::read_dir(src).expect("read_dir") {
        let entry = entry.expect("entry");
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir_all(&path, &target);
        } else {
            std::fs::copy(&path, &target).expect("copy file");
        }
    }
}

/// Round 3/4 (issue #560): a whole-tree copy of a database (the
/// backup/restore and snapshot shape) carries the symbol
/// dictionary with the data, so its stamped indexes stay
/// fast-path valid at the new root — builds=0, correct rows.
/// (Round 4: identity is dictionary-derived, so the copy's stamps
/// are also byte-identical to the source's.)
#[test]
fn whole_db_copy_keeps_stamped_index_valid() {
    let (dir, date, aaa, bbb, _gidx_path) = stamped_gidx_setup();
    let copy_root = tempfile::tempdir().expect("copy root");
    copy_dir_all(dir.path(), copy_root.path());
    assert!(
        copy_root.path().join("sym").exists(),
        "dictionary must travel with a whole-tree copy"
    );
    let db = Database::open(copy_root.path()).expect("open copy");
    let table = db.table("t").expect("table in copy");
    let part = table.partition(date).expect("partition in copy");
    let gi = part.group_index("sym").expect("group_index in copy");
    let builds = part.group_index_build_count();
    eprintln!(
        "PROBE560 whole_copy builds={builds} pos_aaa={:?} pos_bbb={:?}",
        gi.positions(aaa),
        gi.positions(bbb)
    );
    assert_eq!(gi.positions(aaa), &[0, 1]);
    assert_eq!(gi.positions(bbb), &[2, 3]);
    assert_eq!(
        builds, 0,
        "copied dictionary must keep the stamped index valid"
    );
}
