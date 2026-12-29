//! Issue #317: standalone COPY journal roll-forward must resolve the
//! partition schema whose version EQUALS the journal COMMIT's
//! `schema_version`, searched across every tier root — not the
//! lexicographically first `.schema` under the journal's own root.
//!
//! The journal frame encoding below replicates the on-disk format
//! written by `partition::journal_append_record` (length + crc32c +
//! payload; BEGIN tag 1, COMMIT tag 3) so the tests can craft the
//! exact post-crash trees the #303 review probes used, then drive
//! recovery through the public `Database::open` path.

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use esuyo_tsdb::repl::log::crc32c;
use esuyo_tsdb::{
    format_schema_with_header, parse_schema_file_text, ColumnDef, ColumnType, Database, Date,
};

fn cols1() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ]
}

fn cols2() -> Vec<ColumnDef> {
    let mut c = cols1();
    c.push(ColumnDef::new("extra", ColumnType::Long).expect("extra"));
    c
}

fn put_schema(part: &Path, cols: &[ColumnDef], version: u64) {
    fs::create_dir_all(part).expect("partition dir");
    fs::write(
        part.join(".schema"),
        format_schema_with_header(cols, 0, version),
    )
    .expect("write schema");
}

/// A live (schema-only, zero-row) partition of `table` at `date` under `root`.
fn make_live(root: &Path, date: &str, table: &str, cols: &[ColumnDef], version: u64) -> PathBuf {
    let part = root.join(date).join(table);
    put_schema(&part, cols, version);
    for def in cols {
        fs::write(part.join(&def.name), b"").expect("col file");
    }
    part
}

fn seg_name(txid: u64, col: &str) -> String {
    format!(".seg-{txid}--{col}")
}

/// Live column file for `part`, resolving `CURRENT` the way
/// `resolve_storage_dir` does (generation dir when flipped, else
/// the legacy root). #556: the start-0 segment roll-forward now
/// publishes by CURRENT flip, so merged columns sit in `gen-N`,
/// not the partition root — the assertions below check the
/// resolved live file, same intent as before.
fn live_file(part: &Path, col: &str) -> PathBuf {
    if let Ok(text) = fs::read_to_string(part.join("CURRENT")) {
        let name = text.trim();
        if name
            .strip_prefix("gen-")
            .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        {
            return part.join(name).join(col);
        }
    }
    part.join(col)
}

fn write_segments(part: &Path, txid: u64, cols: &[ColumnDef]) {
    fs::create_dir_all(part).expect("seg partition dir");
    for def in cols {
        fs::write(part.join(seg_name(txid, &def.name)), vec![0u8; def.width()]).expect("seg file");
    }
}

fn jw_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn jw_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn jw_str(out: &mut Vec<u8>, s: &str) {
    jw_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

fn frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 8);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32c(payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

fn write_copy_journal(root: &Path, txid: u64, table: &str, version: u64, date: Date) -> PathBuf {
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir).expect("tx dir");
    let path = tx_dir.join(format!("copy-{txid}"));
    let mut begin = vec![1u8];
    jw_u64(&mut begin, txid);
    jw_str(&mut begin, table);
    jw_u64(&mut begin, version);
    let mut commit = vec![3u8];
    jw_u64(&mut commit, txid);
    jw_str(&mut commit, table);
    jw_u64(&mut commit, version);
    jw_u32(&mut commit, 1);
    jw_str(&mut commit, &date.to_string());
    commit.push(2); // Segment placement
    jw_u64(&mut commit, 0);
    jw_u64(&mut commit, 1);
    let mut f = fs::File::create(&path).expect("journal file");
    f.write_all(&frame(&begin)).expect("begin frame");
    f.write_all(&frame(&commit)).expect("commit frame");
    f.sync_all().expect("sync journal");
    path
}

fn schema_of(part: &Path) -> (u64, Vec<String>) {
    let text = fs::read_to_string(part.join(".schema")).expect("published .schema");
    let parsed = parse_schema_file_text(&text).expect("parse .schema");
    (
        parsed.version,
        parsed.columns.iter().map(|c| c.name.clone()).collect(),
    )
}

/// Review probe `rev303_journal_schema_fallback_after_alter`: the
/// epoch partition still holds v1 (3 columns), another date holds
/// v2 (4 columns), and a v2 journal COMMIT rolls forward into a new
/// `.schema`-less day. Recovery must publish the v2 schema and merge
/// all four columns (pre-fix it published v1 and dropped `extra`).
#[test]
fn stale_epoch_v2_journal_picks_matching_version() {
    let d = tempfile::tempdir().expect("tempdir");
    let hot = d.path();
    make_live(hot, "1970.01.01", "trades", &cols1(), 1);
    make_live(hot, "2024.01.02", "trades", &cols2(), 2);
    let d3 = Date::new(2024, 1, 3).expect("date");
    let p3 = hot.join(d3.to_string()).join("trades");
    write_segments(&p3, 42, &cols2());
    let journal = write_copy_journal(hot, 42, "trades", 2, d3);

    let _db = Database::open(hot).expect("open rolls the v2 journal forward");

    let (version, names) = schema_of(&p3);
    assert_eq!(version, 2, "journal schema version must be honoured");
    assert_eq!(names, vec!["ts", "sym", "px", "extra"]);
    let extra = live_file(&p3, "extra");
    assert_eq!(
        fs::metadata(&extra).expect("extra live file").len() as usize,
        cols2()[3].width(),
        "committed extra column must survive the merge"
    );
    assert!(!p3.join(seg_name(42, "extra")).exists());
    assert!(!journal.exists(), "journal deleted after roll-forward");
}

/// Review probe `rev303_journal_fallback_cold_tier`: the only schema
/// lives under a separate cold tier root; the hot root holds just the
/// new day's segment staging and the durable COMMIT journal. Open
/// with the cold tier configured must find the schema and roll
/// forward (pre-fix, hot-root-only recovery refused the open).
#[test]
fn cold_tier_only_schema_found_across_roots() {
    let d = tempfile::tempdir().expect("tempdir");
    let hot = d.path().join("hot");
    let cold = d.path().join("cold");
    fs::create_dir_all(&hot).expect("hot");
    fs::create_dir_all(&cold).expect("cold");
    make_live(&cold, "1970.01.01", "trades", &cols1(), 1);
    let d3 = Date::new(2024, 1, 3).expect("date");
    let p3 = hot.join(d3.to_string()).join("trades");
    write_segments(&p3, 43, &cols1());
    let journal = write_copy_journal(&hot, 43, "trades", 1, d3);

    let _db = Database::open_with_tiers(&hot, &[("cold".to_string(), cold.clone())])
        .expect("open finds the cold-tier schema");

    let (version, names) = schema_of(&p3);
    assert_eq!(version, 1);
    assert_eq!(names, vec!["ts", "sym", "px"]);
    assert!(
        live_file(&p3, "ts").exists(),
        "segment merged into live file"
    );
    assert!(!journal.exists(), "journal deleted after roll-forward");
}

/// No partition anywhere holds the journal's version and the
/// table-level (epoch sentinel) record does not match either:
/// roll-forward must refuse loudly — naming table, txid and version
/// — and leave the journal and staged segment files in place.
#[test]
fn no_matching_version_refuses_and_keeps_journal() {
    let d = tempfile::tempdir().expect("tempdir");
    let hot = d.path();
    make_live(hot, "1970.01.01", "trades", &cols1(), 1);
    make_live(hot, "2024.01.02", "trades", &cols1(), 1);
    let d3 = Date::new(2024, 1, 3).expect("date");
    let p3 = hot.join(d3.to_string()).join("trades");
    write_segments(&p3, 44, &cols2());
    let journal = write_copy_journal(hot, 44, "trades", 2, d3);

    let err =
        Database::open(hot).expect_err("open must refuse a journal whose version matches nothing");
    let msg = err.to_string();
    assert!(
        msg.contains("trades") && msg.contains("44") && msg.contains('2'),
        "refusal must name table, txid and version: {msg}"
    );
    assert!(journal.exists(), "journal kept for the operator");
    assert!(
        p3.join(seg_name(44, "extra")).exists(),
        "staged segment files kept"
    );
    assert!(!p3.join(".schema").exists(), "nothing published");
}

/// When no real partition holds the journal version, the table-level
/// schema record (the `1970.01.01` schema-stamp sentinel) is used —
/// but only because it carries the exact version.
#[test]
fn table_level_sentinel_schema_used_on_exact_match() {
    let d = tempfile::tempdir().expect("tempdir");
    let hot = d.path();
    make_live(hot, "1970.01.01", "trades", &cols2(), 2);
    make_live(hot, "2024.01.02", "trades", &cols1(), 1);
    let d3 = Date::new(2024, 1, 3).expect("date");
    let p3 = hot.join(d3.to_string()).join("trades");
    write_segments(&p3, 45, &cols2());
    write_copy_journal(hot, 45, "trades", 2, d3);

    let _db = Database::open(hot).expect("open rolls forward from the sentinel schema");

    let (version, names) = schema_of(&p3);
    assert_eq!(version, 2);
    assert_eq!(names, vec!["ts", "sym", "px", "extra"]);
    assert!(
        live_file(&p3, "extra").exists(),
        "segment merged into live file"
    );
}

/// Fast path: the target partition already holds a `.schema` at the
/// journal's version — it is used directly even though the epoch
/// partition sorts first and holds an older version.
#[test]
fn fast_path_target_partition_schema_matches() {
    let d = tempfile::tempdir().expect("tempdir");
    let hot = d.path();
    make_live(hot, "1970.01.01", "trades", &cols1(), 1);
    let d3 = Date::new(2024, 1, 3).expect("date");
    let p3 = hot.join(d3.to_string()).join("trades");
    put_schema(&p3, &cols2(), 2);
    write_segments(&p3, 46, &cols2());
    write_copy_journal(hot, 46, "trades", 2, d3);

    let _db = Database::open(hot).expect("open rolls forward on the fast path");

    let (version, names) = schema_of(&p3);
    assert_eq!(version, 2);
    assert_eq!(names, vec!["ts", "sym", "px", "extra"]);
    assert!(
        live_file(&p3, "extra").exists(),
        "segment merged into live file"
    );
}
