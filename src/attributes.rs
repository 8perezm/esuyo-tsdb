//! Storage-side attributes.
//!
//! * **Sorted attribute**: a persisted per-partition flag (`.attrs` text
//!   file next to `.schema`) recording that the designated timestamp
//!   column is non-decreasing. Maintained incrementally on append in
//!   O(batch); once false it stays false.
//! * **Grouped attribute**: on symbol columns, an index
//!   `symbol -> sorted row positions` per partition, persisted for
//!   closed partitions as `<col>.gidx` (see [`GroupIndex`] for the file
//!   format) and validated on load (a stale/corrupt file is rebuilt,
//!   never trusted).
//!
//! Attributes never change query results, only speed; the SQL engine
//! can disable them entirely via `EngineOptions { use_attributes: false }`.

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Verify that a timestamp column is non-decreasing (the `sorted` attribute).
///
/// Null timestamps are `i64::MIN`, which sorts before every real timestamp, so a
/// leading run of nulls still passes this check.
pub fn is_sorted(timestamps: &[i64]) -> bool {
    timestamps.windows(2).all(|pair| pair[0] <= pair[1])
}

/// Alias for [`is_sorted`]: verify a timestamp column is non-decreasing.
pub fn check_sorted(timestamps: &[i64]) -> bool {
    is_sorted(timestamps)
}

/// Return the index range `[lo, hi)` of timestamps `t` with `ts_from <= t <= ts_to`
/// (both bounds inclusive), found by binary search.
///
/// The column must be sorted (see [`is_sorted`]); on unsorted input the result
/// is unspecified but the function never panics. An inverted range
/// (`ts_from > ts_to`) yields an empty range at the insertion point of
/// `ts_from`. Bounds outside the data clamp to `0..len`.
pub fn binary_search_range(timestamps: &[i64], ts_from: i64, ts_to: i64) -> Range<usize> {
    let start = timestamps.partition_point(|&t| t < ts_from);
    if ts_from > ts_to {
        return start..start;
    }
    let end = timestamps.partition_point(|&t| t <= ts_to);
    if end < start {
        return start..start;
    }
    start..end
}

// ---------------------------------------------------------------------------
// `.attrs` file: persisted per-column `sorted` flags
// ---------------------------------------------------------------------------

/// Parse `.attrs` file contents: lines `sorted <column> <0|1>` (other
/// lines, including `#` comments, are ignored).
pub fn parse_attrs(text: &str) -> BTreeMap<String, bool> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some("sorted"), Some(col), Some(flag)) = (parts.next(), parts.next(), parts.next())
        {
            if flag == "1" || flag == "0" {
                out.insert(col.to_string(), flag == "1");
            }
        }
    }
    out
}

/// Parse `.attrs` file contents: lines `grouped <column> <0|1>`
/// (design §4.4 SET/DROP GROUPED; other lines ignored).
pub fn parse_grouped(text: &str) -> BTreeMap<String, bool> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some("grouped"), Some(col), Some(flag)) = (parts.next(), parts.next(), parts.next())
        {
            if flag == "1" || flag == "0" {
                out.insert(col.to_string(), flag == "1");
            }
        }
    }
    out
}

/// Read `.attrs` text only when it is a complete, CRC-valid rendering
/// (`attrs_text_well_formed`, issue #390): a torn, truncated or
/// byte-flipped `.attrs` is never trusted at open — callers fall back
/// to recomputed/default flags, and `admin verify-data` / backups flag
/// the file itself. Pre-trailer hand-written files are likewise
/// distrusted (no on-disk compatibility is owed, v4.12).
fn read_attrs_text(dir: &Path) -> Option<String> {
    let text = std::fs::read_to_string(dir.join(".attrs")).ok()?;
    attrs_text_well_formed(&text).then_some(text)
}

/// Read the grouped flags in `dir` (`None` when the file is absent or
/// not a complete CRC-valid rendering).
pub fn read_grouped(dir: &Path) -> Option<BTreeMap<String, bool>> {
    let text = read_attrs_text(dir)?;
    Some(parse_grouped(&text))
}

/// Render `.attrs` file contents for the given sorted flags.
#[allow(dead_code)] // public surface/format helper used by tests
pub fn format_attrs(flags: &BTreeMap<String, bool>) -> String {
    format_attrs_cluster(flags, None)
}

/// Render `.attrs` contents including an optional `cluster <col>` line
/// (Phase 7a: marks the partition's body rows as symbol-clustered).
pub fn format_attrs_cluster(flags: &BTreeMap<String, bool>, cluster: Option<&str>) -> String {
    format_attrs_full(flags, &BTreeMap::new(), cluster)
}

/// Render `.attrs` contents with sorted flags, grouped flags and an
/// optional `cluster <col>` line (design §4.4).
pub fn format_attrs_full(
    flags: &BTreeMap<String, bool>,
    grouped: &BTreeMap<String, bool>,
    cluster: Option<&str>,
) -> String {
    format_attrs_full_text(flags, grouped, cluster, &[])
}

/// Render `.attrs` contents with sorted flags, grouped flags, an
/// optional `cluster <col>` line and the optional
/// `text_dict <c1,c2>` line recording which TEXT columns carry a
/// persisted dense-id sidecar in the live generation (#273/#289).
/// The column list is comma-joined with no spaces, and the line is
/// emitted only when the list is non-empty.
pub fn format_attrs_full_text(
    flags: &BTreeMap<String, bool>,
    grouped: &BTreeMap<String, bool>,
    cluster: Option<&str>,
    text_dict: &[String],
) -> String {
    let mut out = String::from("# esuyo-tsdb partition attributes v1\n");
    for (col, sorted) in flags {
        out.push_str(&format!("sorted {col} {}\n", if *sorted { 1 } else { 0 }));
    }
    for (col, on) in grouped {
        out.push_str(&format!("grouped {col} {}\n", if *on { 1 } else { 0 }));
    }
    if let Some(col) = cluster {
        out.push_str(&format!("cluster {col}\n"));
    }
    if !text_dict.is_empty() {
        out.push_str(&format!("text_dict {}\n", text_dict.join(",")));
    }
    // Integrity trailer: CRC32C over every preceding byte. The
    // `.attrs.tmp` recovery (`attrs_text_well_formed`) requires it,
    // so a torn temp that happens to end exactly at a line boundary
    // (a prefix of the record lines, which the line-shape check
    // alone cannot distinguish from a complete file) is discarded
    // instead of installed over a healthy `.attrs`. Generic parsers
    // skip `#` lines, so older readers ignore the trailer.
    let crc = crate::partition::crc32c_fast(out.as_bytes());
    out.push_str(&format!("#end {crc:08x}\n"));
    out
}

/// Cluster column recorded in `.attrs` text (`cluster <col>` line), if any.
pub fn parse_cluster(text: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some("cluster"), Some(col)) = (parts.next(), parts.next()) {
            if !col.is_empty() {
                return Some(col.to_string());
            }
        }
    }
    None
}

/// Read the cluster column from `dir/.attrs`, if recorded in a
/// complete CRC-valid rendering.
pub fn read_cluster(dir: &Path) -> Option<String> {
    let text = read_attrs_text(dir)?;
    parse_cluster(&text)
}

/// TEXT columns recorded in `.attrs` text (`text_dict <c1,c2>` line,
/// issue #273/#289), if the line is present at all.
pub fn parse_text_dict(text: &str) -> Option<Vec<String>> {
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some("text_dict"), Some(cols)) = (parts.next(), parts.next()) {
            if !cols.is_empty() {
                let cols: Vec<String> = cols
                    .split(',')
                    .filter(|c| !c.is_empty())
                    .map(str::to_string)
                    .collect();
                if !cols.is_empty() {
                    return Some(cols);
                }
            }
        }
    }
    None
}

/// Read the recorded TEXT sidecar columns from `dir/.attrs`, if
/// recorded in a complete CRC-valid rendering (`None` when the line
/// is absent or the file is not trusted at open).
pub fn read_text_dict(dir: &Path) -> Option<Vec<String>> {
    let text = read_attrs_text(dir)?;
    parse_text_dict(&text)
}

/// Read the `.attrs` flags in `dir` (`None` when the file is absent or
/// not a complete CRC-valid rendering).
pub fn read_attrs(dir: &Path) -> Option<BTreeMap<String, bool>> {
    let text = read_attrs_text(dir)?;
    Some(parse_attrs(&text))
}

/// Write `.attrs` in `dir` atomically (temp file + rename, so a crash
/// mid-write cannot leave a torn file behind). A pre-existing
/// `cluster <col>` line is preserved (sorted-flag maintenance must
/// not silently un-mark a clustered partition), as is a pre-existing
/// `text_dict <cols>` line (#289: flag maintenance must not silently
/// drop the sealed-TEXT sidecar record).
pub fn write_attrs_atomic(dir: &Path, flags: &BTreeMap<String, bool>) -> Result<()> {
    let cluster = read_cluster(dir);
    write_attrs_atomic_cluster(dir, flags, cluster.as_deref())
}

/// Write `.attrs` atomically with an explicit cluster column. A
/// pre-existing `text_dict` line is preserved (#289).
pub fn write_attrs_atomic_cluster(
    dir: &Path,
    flags: &BTreeMap<String, bool>,
    cluster: Option<&str>,
) -> Result<()> {
    let text_dict = read_text_dict(dir).unwrap_or_default();
    write_attrs_atomic_cluster_text(dir, flags, cluster, &text_dict)
}

/// Write `.attrs` atomically with explicit cluster + `text_dict`
/// lines (seal publishes set the record authoritatively).
pub fn write_attrs_atomic_cluster_text(
    dir: &Path,
    flags: &BTreeMap<String, bool>,
    cluster: Option<&str>,
    text_dict: &[String],
) -> Result<()> {
    let tmp = dir.join(".attrs.tmp");
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(
            format_attrs_full_text(flags, &BTreeMap::new(), cluster, text_dict).as_bytes(),
        )?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(".attrs"))?;
    // F-06: journal the rename so a flag repair is durable as a
    // unit with the truncation that required it.
    crate::partition::sync_dir(dir)?;
    Ok(())
}

/// Write `.attrs` atomically with sorted + grouped flags and an
/// explicit cluster column (design §4.4; ALTER publish rewrites
/// attributes from the final schema, so every line kind is explicit
/// — including the absence of a `text_dict` line: the rebuilt
/// generation carries no certified TEXT sidecar record here).
pub fn write_attrs_atomic_full(
    dir: &Path,
    flags: &BTreeMap<String, bool>,
    grouped: &BTreeMap<String, bool>,
    cluster: Option<&str>,
) -> Result<()> {
    let tmp = dir.join(".attrs.tmp");
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(format_attrs_full(flags, grouped, cluster).as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(".attrs"))?;
    // F5 (durability audit): strict dir sync, mirroring
    // `write_attrs_atomic_cluster`. ALTER publish rewrites `.attrs`
    // alongside the CURRENT/`.schema` flips; without the dir sync
    // the rename could revert after power loss while the other
    // publish steps survive, resurrecting stale sorted/grouped/
    // cluster flags.
    crate::partition::sync_dir(dir)?;
    Ok(())
}

/// Strict shape check for a complete `.attrs` rendering: exact
/// header line, then only complete `sorted`/`grouped`/`cluster`/
/// `text_dict` record lines, each newline-terminated, then the
/// `#end <crc>`
/// integrity trailer over all preceding bytes (see
/// `format_attrs_full`). The trailer is what separates a complete
/// temp from a torn write that happens to end at a line boundary:
/// a newline-terminated prefix of the record lines passes the
/// shape check alone and must NOT be installed over a healthy
/// `.attrs`. Temps written before the trailer existed fail here
/// and are discarded (the previous `.attrs` stands and the repair
/// path recomputes flags as needed) — safe, if conservative.
fn attrs_text_well_formed(text: &str) -> bool {
    const HEADER: &str = "# esuyo-tsdb partition attributes v1\n";
    let Some(rest) = text.strip_prefix(HEADER) else {
        return false;
    };
    if !rest.ends_with('\n') {
        return false;
    }
    // Locate the trailer: the last line, `#end <8 hex>`.
    let (body, trailer_hex) = if let Some(hex) = rest.strip_prefix("#end ") {
        ("", hex.trim_end_matches('\n'))
    } else if let Some(idx) = rest.rfind("\n#end ") {
        (&rest[..idx + 1], rest[idx + 6..].trim_end_matches('\n'))
    } else {
        return false;
    };
    let Ok(want) = u32::from_str_radix(trailer_hex, 16) else {
        return false;
    };
    if trailer_hex.len() != 8 {
        return false;
    }
    let covered = &text.as_bytes()[..HEADER.len() + body.len()];
    if crate::partition::crc32c_fast(covered) != want {
        return false;
    }
    body.lines().all(|line| {
        let mut p = line.split_whitespace();
        match (p.next(), p.next(), p.next(), p.next()) {
            (Some("sorted" | "grouped"), Some(_col), Some("0" | "1"), None) => true,
            (Some("cluster"), Some(_col), None, None) => true,
            // #289: the sealed-TEXT writer's record — one
            // comma-joined token whose entries are all non-empty
            // (a bare `text_dict`, an empty entry from a leading,
            // trailing or doubled comma, or a second
            // space-separated token is not a writer shape).
            (Some("text_dict"), Some(cols), None, None) => {
                !cols.is_empty() && cols.split(',').all(|c| !c.is_empty())
            }
            _ => false,
        }
    })
}

/// Recover from a crash inside `write_attrs_atomic*`: the temp file
/// is fully written and synced before the rename, so a kill between
/// sync and rename leaves a complete `.attrs.tmp` beside a missing
/// or stale `.attrs`. Recovery completes the rename when the temp
/// is well-formed (see `attrs_text_well_formed`); a torn temp is
/// deleted (the previous `.attrs`, if any, stands and the recovery
/// repair path recomputes flags as needed). Without this, a killed
/// node's file set diverges from peers that completed the rename
/// forever — nothing rewrites `.attrs` for an untouched partition.
pub fn recover_attrs_tmp(dir: &Path) -> Result<()> {
    let tmp = dir.join(".attrs.tmp");
    if !tmp.exists() {
        return Ok(());
    }
    let valid = std::fs::read_to_string(&tmp)
        .map(|text| attrs_text_well_formed(&text))
        .unwrap_or(false);
    if valid {
        std::fs::rename(&tmp, dir.join(".attrs"))?;
    } else {
        std::fs::remove_file(&tmp)?;
    }
    crate::partition::sync_dir(dir)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Grouped attribute: symbol -> sorted row positions (`<col>.gidx`)
// ---------------------------------------------------------------------------

/// Magic bytes at the start of a `.gidx` file.
pub const GIDX_MAGIC: &[u8; 8] = b"ESUYOGI1";
/// `.gidx` header size in bytes (magic + fields, zero-padded).
pub const GIDX_HEADER_LEN: usize = 64;

/// In-memory grouped index for one symbol column of one partition:
/// row positions grouped by symbol id, each group in storage order.
///
/// File format (`<col>.gidx`, all little-endian):
/// ```text
/// header (64 B): magic "ESUYOGI1" | version u32 = 1 | header_len u32 = 64
///                | row_count u64 | num_symbols u64 | (zero padding)
/// offsets: (num_symbols + 2) u64 — offsets[s] is the start of symbol
///          s's positions; offsets[num_symbols] is the start of the
///          NULL-symbol group; offsets[num_symbols + 1] == row_count.
/// positions: row_count u32 — groups concatenated in symbol order,
///          each group's positions in ascending storage order.
/// ```
/// A file is trusted only when the magic/version match, the file length
/// is exactly `header_len + (num_symbols + 2) * 8 + row_count * 4`, the
/// recorded row count matches the partition, and offsets are monotone
/// starting at 0 and ending at `row_count`. Anything else is treated as
/// absent and rebuilt.
/// Position storage for a [`GroupIndex`]: either owned (built /
/// extended in memory) or a read-only mmap of the persisted `.gidx`
/// file (loaded at open). Holding the positions in an mmap means
/// opening an index touches only the small offsets table — the
/// position array (4 bytes/row) is paged in on demand by the OS for
/// the few symbols a query actually touches, so a per-symbol probe
/// costs O(symbols), not O(rows) (Phase 7a B1).
#[derive(Debug, Clone)]
enum PosStorage {
    Owned(Vec<u32>),
    Mapped {
        map: std::sync::Arc<memmap2::Mmap>,
        byte_offset: usize,
        len: usize,
    },
}

impl PosStorage {
    fn as_slice(&self) -> &[u32] {
        match self {
            PosStorage::Owned(v) => v,
            PosStorage::Mapped {
                map,
                byte_offset,
                len,
            } => {
                // `byte_offset` is 64 + (num_symbols+2)*8, hence 8-byte
                // aligned; the mmap base is page-aligned, so the cast
                // target is 4-byte aligned. Length was validated
                // against the file size at load time.
                debug_assert_eq!(byte_offset % 4, 0);
                let ptr = unsafe { map.as_ptr().add(*byte_offset) } as *const u32;
                debug_assert_eq!(ptr.align_offset(4), 0);
                if ptr.align_offset(4) != 0 || map.len() < byte_offset.saturating_add(len * 4) {
                    return &[];
                }
                unsafe { std::slice::from_raw_parts(ptr, *len) }
            }
        }
    }
    fn len(&self) -> usize {
        match self {
            PosStorage::Owned(v) => v.len(),
            PosStorage::Mapped { len, .. } => *len,
        }
    }
}

/// Upper bound on the dense symbol-id span materialized by
/// [`GroupIndex`] / cluster permutation builders (Finding 7).
/// Symbol ids at or above this cap (only reachable from corrupt
/// column files — dictionary ids are sequential) are grouped with
/// the NULL segment instead of driving a multi-gigabyte dense
/// allocation that aborts the process.
pub(crate) const MAX_DENSE_SYMBOLS: usize = 1 << 24;

/// Row block size for the blocked-sequential
/// [`GroupIndex::validate_against`] scan (256 KiB of symbol ids —
/// cache-resident per block).
const GROUP_VALIDATE_BLOCK_ROWS: usize = 1 << 16;

/// Checked conversion of a row position to the `u32` position
/// format (audit F-13): positions at or beyond 2^32 cannot be
/// represented and must error at build time instead of wrapping
/// via a truncating `as u32` cast.
pub(crate) fn checked_position(pos: usize) -> Result<u32> {
    u32::try_from(pos).map_err(|_| {
        Error::Unsupported(format!(
            "row position {pos} exceeds the u32 position format (max {} rows)",
            u32::MAX as u64 + 1
        ))
    })
}

/// FNV-1a step shared by the derived-index stamps below.
fn stamp_mix(mut h: u64, v: u64) -> u64 {
    h ^= v;
    h = h.wrapping_mul(0x0000_0100_0000_01b3);
    h
}

/// Per-entry prefix hashes of a symbol dictionary file
/// (`<root>/sym`): `out[i]` is the FNV hash of the magic plus the
/// raw bytes of entries `0..i` (entry bytes exactly as persisted:
/// length+payload+CRC for v3, length+payload for v2, line plus
/// newline for legacy). Torn trailing entries are excluded (boundary walk
/// stops at the first incomplete entry, mirroring
/// `parse_sym_bytes`). This is the round-4 identity source for
/// derived-index stamps (issue #560): the dictionary is replicated
/// data — replicas converge to byte-identical `sym` files — so a
/// stamp mixed with a dictionary-prefix hash stays byte-identical
/// across leader/replicas exactly where main's index files are,
/// while an index copied from a database whose symbol-ID assignment
/// differs (the review NO-GO shape) stamps differently. The prefix
/// for the index's own `num_symbols` is append-stable: later
/// interning appends entries beyond it and cannot change it.
fn sym_prefix_hashes(bytes: &[u8]) -> Vec<u64> {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut out: Vec<u64> = Vec::new();
    let mix_bytes = |h: &mut u64, chunk: &[u8]| {
        for &b in chunk {
            *h = stamp_mix(*h, b as u64);
        }
    };
    if bytes.starts_with(crate::symbol::SYM_MAGIC_V3) {
        let magic = crate::symbol::SYM_MAGIC_V3.len();
        mix_bytes(&mut h, &bytes[..magic]);
        out.push(h);
        let mut offset = magic;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            if remaining.len() < 8 {
                break;
            }
            let len = u32::from_le_bytes(remaining[..4].try_into().unwrap()) as usize;
            if len > remaining.len() - 8 {
                break;
            }
            mix_bytes(&mut h, &remaining[..8 + len]);
            out.push(h);
            offset += 8 + len;
        }
        return out;
    }
    if bytes.starts_with(crate::symbol::SYM_MAGIC) {
        let magic = crate::symbol::SYM_MAGIC.len();
        mix_bytes(&mut h, &bytes[..magic]);
        out.push(h);
        let mut offset = magic;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            if remaining.len() < 4 {
                break;
            }
            let len = u32::from_le_bytes(remaining[..4].try_into().unwrap()) as usize;
            if len > remaining.len() - 4 {
                break;
            }
            mix_bytes(&mut h, &remaining[..4 + len]);
            out.push(h);
            offset += 4 + len;
        }
        return out;
    }
    // Legacy line format: one entry per line (boundary at each
    // newline, plus a final unterminated line as the last entry).
    out.push(h);
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if b == b'\n' {
            mix_bytes(&mut h, &bytes[start..=i]);
            out.push(h);
            start = i + 1;
        }
    }
    if start < bytes.len() {
        mix_bytes(&mut h, &bytes[start..]);
        out.push(h);
    }
    out
}

struct DictIdentityCache {
    len: u64,
    modified: std::time::SystemTime,
    prefixes: Vec<u64>,
}

static DICT_IDENTITY_CACHE: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<PathBuf, DictIdentityCache>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// Dictionary identity governing `dir` for an index spanning
/// `num_symbols` symbol IDs: the nearest ancestor carrying a
/// `sym` dictionary file defines the root; the returned hash is
/// the prefix hash over entries `0..min(num_symbols, entries)`
/// (over ALL entries when `num_symbols == 0`, the degenerate
/// all-NULL index, so an all-NULL foreign index cannot hide
/// behind an empty prefix in a database that has symbols).
/// Cached per dictionary path keyed by (len, mtime) — appends
/// change the length, so a cached prefix never survives a changed
/// file. `None` when no ancestor carries a dictionary (bare
/// directories outside a `Database`): stamps then mix a sentinel
/// identity, which never collides with a dictionary-derived one.
pub(crate) fn dictionary_identity(dir: &Path, num_symbols: usize) -> Option<(u64, u64, bool)> {
    // The dictionary is `<root>/sym`, but a partition/generation
    // directory ALSO contains a `sym` column file (raw symbol IDs).
    // Taking the nearest `sym` file would hash 20MB of column data
    // per partition per process (measured +356% cold load, round 4)
    // and bind stamps to the wrong content. Accept the first
    // ancestor candidate carrying a dictionary magic (v2/v3); for
    // legacy line-format dictionaries (no magic), fall back to the
    // topmost candidate, which is the root's dictionary — column
    // files only ever sit at the two lowest levels.
    let candidates: Vec<PathBuf> = dir
        .ancestors()
        .map(|a| a.join("sym"))
        .filter(|p| p.is_file())
        .collect();
    let has_dict_magic = |p: &Path| -> bool {
        use std::io::Read;
        let mut head = [0u8; 16];
        let Ok(mut f) = std::fs::File::open(p) else {
            return false;
        };
        let Ok(n) = f.read(&mut head) else {
            return false;
        };
        head[..n].starts_with(crate::symbol::SYM_MAGIC_V3)
            || head[..n].starts_with(crate::symbol::SYM_MAGIC)
    };
    let sym_path = candidates
        .iter()
        .find(|p| has_dict_magic(p))
        .cloned()
        .or_else(|| candidates.last().cloned())?;
    let meta = std::fs::metadata(&sym_path).ok()?;
    let (len, modified) = (
        meta.len(),
        meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
    );
    let mut cache = DICT_IDENTITY_CACHE
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let hit = cache
        .get(&sym_path)
        .is_some_and(|c| c.len == len && c.modified == modified);
    if !hit {
        let bytes = std::fs::read(&sym_path).ok()?;
        let prefixes = sym_prefix_hashes(&bytes);
        if cache.len() >= 128 {
            cache.clear();
        }
        cache.insert(
            sym_path.clone(),
            DictIdentityCache {
                len,
                modified,
                prefixes,
            },
        );
    }
    let prefixes = &cache.get(&sym_path)?.prefixes;
    let entries = prefixes.len() - 1;
    if num_symbols == 0 {
        Some((prefixes[entries], entries as u64, true))
    } else {
        let eff = num_symbols.min(entries);
        Some((prefixes[eff], eff as u64, false))
    }
}

/// Source-column CRC stamp encoding for derived index headers
/// (issue #560 round 5): a `.gidx` / `.parted` is a pure function
/// of the symbol column it was built from, so the header stamp
/// identifies the INPUT, not the file's provenance: bytes 32..40
/// hold `(1 << 32) | crc32c(source column bytes)` (0 = none:
/// in-memory extended indexes and pre-round-5 files, which the
/// serving path rebuilds once). Rounds 2-4 stamped path /
/// generation / dictionary identity instead; two databases with
/// identical dictionaries and per-symbol counts but different row
/// order then collided (review3 NO-GO: foreign `.gidx` served,
/// 0 rows instead of 4). The CRC is over replicated bytes, so
/// leader/replica files stay byte-identical. Collision odds are
/// ~2^-32 per mismatched pair; forged headers stay with #663.
pub(crate) const SOURCE_CRC_STAMP_FLAG: u64 = 1 << 32;

pub(crate) fn encode_source_crc_stamp(crc: Option<u32>) -> u64 {
    SOURCE_CRC_STAMP_FLAG | u64::from(crc.unwrap_or(0))
}

pub(crate) fn decode_source_crc_stamp(stamp: u64) -> Option<u32> {
    if stamp & SOURCE_CRC_STAMP_FLAG != 0 {
        Some(stamp as u32)
    } else {
        None
    }
}

/// CRC32C over a symbol slice's on-disk (little-endian) bytes —
/// the same bytes a certified `.checksums` sidecar entry covers
/// for the column file. Column slices borrow the mmap directly
/// (the codebase's LE cast), so on little-endian targets this is
/// a zero-copy reinterpretation; big-endian hosts convert.
pub(crate) fn symbol_slice_crc(symbols: &[u32]) -> u32 {
    #[cfg(target_endian = "little")]
    {
        let bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(symbols.as_ptr().cast::<u8>(), symbols.len() * 4) };
        crate::partition::crc32c_fast(bytes)
    }
    #[cfg(not(target_endian = "little"))]
    {
        let mut bytes = Vec::with_capacity(symbols.len() * 4);
        for &v in symbols {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        crate::partition::crc32c_fast(&bytes)
    }
}

/// Content hash over a group index's header fields + offsets
/// table (NOT the positions payload). Computed at save time and
/// stored in the header; at load it is recomputed over the
/// already-loaded offsets in O(num_symbols).
///
/// The positions payload is deliberately excluded: measured on
/// latitude at 20M rows/process, fusing any per-position hash
/// into the permutation walk cost +5.3% (serial FNV chain) to
/// +6.6% (four-lane) over main — over the +2% cold budget, since
/// main's walk is memory-bound at ~2 ns/row. Positions integrity
/// on the fast path is the permutation walk itself (main's
/// existing check: range, per-group ascending, exact cover);
/// provenance (foreign/stale copy) is the source-column CRC
/// stamp (round 5). A same-directory adversary who swaps
/// positions keeping a valid permutation *and* forges the
/// stamp is outside the accidental corruption class this
/// design targets (#663).
fn group_content_hash(offsets: &[u64], row_count: usize, num_symbols: usize) -> u64 {
    let mut lanes = HASH_LANE_SEEDS;
    lanes[0] = stamp_mix(lanes[0], row_count as u64);
    lanes[1] = stamp_mix(lanes[1], num_symbols as u64);
    for (i, &o) in offsets.iter().enumerate() {
        lanes[i & 3] = stamp_mix(lanes[i & 3], o);
    }
    combine_hash_lanes(&lanes)
}

/// Per-lane FNV seeds for `group_content_hash` (distinct so lane
/// permutations cannot collide trivially).
const HASH_LANE_SEEDS: [u64; 4] = [
    0xcbf2_9ce4_8422_2325,
    0x9e37_79b9_7f4a_7c15,
    0xc2b2_ae3d_27d4_eb4f,
    0x1656_6773_19e3_7799,
];

fn combine_hash_lanes(lanes: &[u64; 4]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &lane in lanes {
        h = stamp_mix(h, lane);
    }
    if h == 0 {
        1
    } else {
        h
    }
}

/// Content hash over a parted index's offsets table (its entire
/// payload), stored in the header at save time.
pub(crate) fn parted_offsets_hash(offsets: &[u64]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &o in offsets {
        h = stamp_mix(h, o);
    }
    if h == 0 {
        1
    } else {
        h
    }
}

#[derive(Debug, Clone)]
pub struct GroupIndex {
    /// Cumulative counts: `offsets[s]..offsets[s+1]` are symbol `s`'s
    /// positions; the last group (`num_symbols`) holds NULL symbols.
    offsets: Vec<u64>,
    /// Row positions grouped by symbol.
    positions: PosStorage,
    /// Rows indexed (== `offsets.last()`).
    row_count: usize,
    /// Number of distinct symbol ids spanned (max symbol id + 1).
    num_symbols: usize,
    /// CRC32C of the source symbol column this index was built
    /// from (`None` for extended in-memory indexes and
    /// pre-round-5 files). The header stamp encodes it as
    /// `(1 << 32) | crc` (issue #560 round 5).
    source_crc: Option<u32>,
    /// Content hash (offsets+positions) from the file header
    /// (0 likewise).
    content_hash: u64,
}

impl GroupIndex {
    /// Build an index over a symbol column slice. O(rows + symbols).
    /// Errors (F-13) instead of truncating when a row position does
    /// not fit the `u32` position format.
    pub fn build(symbols: &[u32]) -> Result<GroupIndex> {
        let null_id = crate::types::SYMBOL_NULL;
        let mut max_sym: i64 = -1;
        for &s in symbols {
            if s != null_id && (s as i64) > max_sym {
                max_sym = s as i64;
            }
        }
        let num_symbols = if max_sym < 0 {
            0
        } else {
            ((max_sym as usize) + 1).min(MAX_DENSE_SYMBOLS)
        };
        // Dense counts when the span is sane relative to row count;
        // otherwise fall back to a hash map of counts.
        let mut offsets = vec![0u64; num_symbols + 2];
        if num_symbols <= symbols.len().saturating_mul(2).max(1024) {
            for &s in symbols {
                if s == null_id {
                    offsets[num_symbols] += 1;
                } else if (s as usize) < num_symbols {
                    offsets[s as usize] += 1;
                }
            }
        } else {
            let mut counts: std::collections::HashMap<u32, u64> = std::collections::HashMap::new();
            for &s in symbols {
                if s != null_id {
                    *counts.entry(s).or_insert(0) += 1;
                }
            }
            let mut in_span: u64 = 0;
            for (&s, &c) in &counts {
                if (s as usize) < num_symbols {
                    offsets[s as usize] = c;
                    in_span += c;
                }
            }
            // Rows with ids at/above the (capped) span join the NULL
            // group (Finding 7 clamp in `build`).
            offsets[num_symbols] = (symbols.len() as u64).saturating_sub(in_span);
        }
        // Prefix sums -> scatter positions in storage order.
        let mut running: u64 = 0;
        for slot in offsets.iter_mut() {
            let c = *slot;
            *slot = running;
            running += c;
        }
        let mut positions = vec![0u32; symbols.len()];
        let mut cursor: Vec<u64> = offsets.clone();
        for (i, &s) in symbols.iter().enumerate() {
            let slot = if s == null_id || (s as usize) >= num_symbols {
                num_symbols
            } else {
                s as usize
            };
            let at = cursor.get(slot).copied().unwrap_or(0);
            if let Some(p) = positions.get_mut(at as usize) {
                *p = checked_position(i)?;
            }
            if let Some(c) = cursor.get_mut(slot) {
                *c += 1;
            }
        }
        Ok(GroupIndex {
            offsets,
            positions: PosStorage::Owned(positions),
            row_count: symbols.len(),
            num_symbols,
            source_crc: Some(symbol_slice_crc(symbols)),
            content_hash: 0,
        })
    }

    /// A new index covering this index's rows plus `appended` (the
    /// symbol column segment starting at row `start`, which must equal
    /// `self.row_count()`). Only the appended segment is grouped; the
    /// existing groups are carried over by position copy (no rescan of
    /// the old symbol column, and this does not count as a rebuild).
    pub fn extended(&self, appended: &[u32], start: usize) -> Result<GroupIndex> {
        let null_id = crate::types::SYMBOL_NULL;
        let mut max_sym: i64 = self.num_symbols as i64 - 1;
        for &s in appended {
            if s != null_id && (s as i64) > max_sym {
                max_sym = s as i64;
            }
        }
        let num_symbols = if max_sym < 0 {
            0
        } else {
            ((max_sym as usize) + 1)
                .min(MAX_DENSE_SYMBOLS)
                .max(self.num_symbols)
        };
        let slots = num_symbols + 1; // last slot = NULL group
        let mut counts = vec![0u64; slots];
        for (s, count) in counts
            .iter_mut()
            .take(self.num_symbols.min(slots))
            .enumerate()
        {
            *count = self.offsets[s + 1] - self.offsets[s];
        }
        counts[num_symbols] += self.offsets[self.num_symbols + 1] - self.offsets[self.num_symbols];
        for &s in appended {
            let slot = if s == null_id || (s as usize) >= num_symbols {
                num_symbols
            } else {
                s as usize
            };
            counts[slot] += 1;
        }
        let mut offsets = vec![0u64; slots + 1];
        let mut running: u64 = 0;
        for i in 0..slots {
            offsets[i] = running;
            running += counts[i];
        }
        offsets[slots] = running;
        let total = (self.row_count + appended.len()) as u64;
        let mut positions = vec![0u32; self.row_count + appended.len()];
        // Copy existing groups.
        for (s, &new_off) in offsets.iter().take(self.num_symbols).enumerate() {
            let old_lo = self.offsets[s] as usize;
            let old_hi = self.offsets[s + 1] as usize;
            let new_lo = new_off as usize;
            if let (Some(dst), Some(src)) = (
                positions.get_mut(new_lo..new_lo + (old_hi - old_lo)),
                self.positions.as_slice().get(old_lo..old_hi),
            ) {
                dst.copy_from_slice(src);
            }
        }
        {
            let old_lo = self.offsets[self.num_symbols] as usize;
            let old_hi = self.offsets[self.num_symbols + 1] as usize;
            let new_lo = offsets[num_symbols] as usize;
            if let (Some(dst), Some(src)) = (
                positions.get_mut(new_lo..new_lo + (old_hi - old_lo)),
                self.positions.as_slice().get(old_lo..old_hi),
            ) {
                dst.copy_from_slice(src);
            }
        }
        // Scatter appended positions after each group's existing rows.
        let mut cursor: Vec<u64> = offsets.clone();
        for (s, cur) in cursor.iter_mut().take(slots).enumerate() {
            let old_count = if s < self.num_symbols {
                self.offsets[s + 1] - self.offsets[s]
            } else if s == num_symbols {
                self.offsets[self.num_symbols + 1] - self.offsets[self.num_symbols]
            } else {
                0
            };
            *cur += old_count;
        }
        for (j, &s) in appended.iter().enumerate() {
            let slot = if s == null_id || (s as usize) >= num_symbols {
                num_symbols
            } else {
                s as usize
            };
            let at = cursor.get(slot).copied().unwrap_or(0) as usize;
            if let Some(p) = positions.get_mut(at) {
                *p = checked_position(start + j)?;
            }
            if let Some(c) = cursor.get_mut(slot) {
                *c += 1;
            }
        }
        debug_assert_eq!(offsets[slots], total);
        Ok(GroupIndex {
            offsets,
            positions: PosStorage::Owned(positions),
            row_count: self.row_count + appended.len(),
            num_symbols,
            source_crc: None,
            content_hash: 0,
        })
    }

    /// Rows indexed by this index.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Symbol-id span covered (`offsets` has one extra NULL group).
    pub fn num_symbols(&self) -> usize {
        self.num_symbols
    }

    /// Sorted storage positions of `symbol` (empty when absent).
    pub fn positions(&self, symbol: u32) -> &[u32] {
        if symbol == crate::types::SYMBOL_NULL || (symbol as usize) >= self.num_symbols {
            return &[];
        }
        let (Some(&lo), Some(&hi)) = (
            self.offsets.get(symbol as usize),
            self.offsets.get(symbol as usize + 1),
        ) else {
            return &[];
        };
        self.positions
            .as_slice()
            .get(lo as usize..hi as usize)
            .unwrap_or(&[])
    }

    /// Sorted storage positions of NULL-symbol rows.
    pub fn null_positions(&self) -> &[u32] {
        let lo = *self.offsets.get(self.num_symbols).unwrap_or(&0) as usize;
        let hi = *self.offsets.get(self.num_symbols + 1).unwrap_or(&0) as usize;
        self.positions.as_slice().get(lo..hi).unwrap_or(&[])
    }

    /// Number of rows carrying `symbol`.
    pub fn count(&self, symbol: u32) -> usize {
        self.positions(symbol).len()
    }

    /// Path of the `.gidx` file for `col` inside partition `dir`.
    /// The stem is the escaped column file name (#565/#566), so it
    /// can never equal a real dotted column's file.
    pub fn file_path(dir: &Path, col: &str) -> PathBuf {
        dir.join(format!("{}.gidx", crate::types::column_file_name(col)))
    }

    /// Encoded source-CRC stamp (issue #560 round 5): nonzero
    /// exactly when this index knows the CRC of the column it was
    /// built from (built in memory, or loaded from a round-5+
    /// file). Pre-round-5 files decode to 0 here.
    pub fn stamp(&self) -> u64 {
        encode_source_crc_stamp(self.source_crc)
    }

    /// CRC32C of the source symbol column (see the `source_crc`
    /// field): the value the serving gate compares against the
    /// certified/expected column CRC.
    pub fn source_crc(&self) -> Option<u32> {
        self.source_crc
    }

    /// Content hash read from the file header (0 likewise).
    pub fn content_hash(&self) -> u64 {
        self.content_hash
    }

    /// Whether this index's source CRC equals `expected` (issue
    /// #560 round 5 fast-path gate, part 1 of 2; the caller must
    /// still run the permutation walk + offsets-hash check via
    /// [`Self::validate_positions_with_hash`]).
    pub fn source_crc_matches(&self, expected: u32) -> bool {
        self.source_crc == Some(expected)
    }

    /// Persist to `<dir>/<col>.gidx` atomically (temp + rename).
    /// Stamps the header (bytes 32..40 = source-column CRC,
    /// issue #560 round 5; 40..48 content hash over header fields
    /// + offsets) so the next cold load can trust the file given
    ///   the existing permutation walk, without slice validation.
    pub fn save(&self, dir: &Path, col: &str) -> Result<()> {
        let mut bytes: Vec<u8> =
            Vec::with_capacity(GIDX_HEADER_LEN + self.offsets.len() * 8 + self.positions.len() * 4);
        let mut header = [0u8; GIDX_HEADER_LEN];
        header[0..8].copy_from_slice(GIDX_MAGIC);
        header[8..12].copy_from_slice(&1u32.to_le_bytes());
        header[12..16].copy_from_slice(&(GIDX_HEADER_LEN as u32).to_le_bytes());
        header[16..24].copy_from_slice(&(self.row_count as u64).to_le_bytes());
        header[24..32].copy_from_slice(&(self.num_symbols as u64).to_le_bytes());
        header[32..40].copy_from_slice(&encode_source_crc_stamp(self.source_crc).to_le_bytes());
        header[40..48].copy_from_slice(
            &group_content_hash(&self.offsets, self.row_count, self.num_symbols).to_le_bytes(),
        );
        bytes.extend_from_slice(&header);
        for &o in &self.offsets {
            bytes.extend_from_slice(&o.to_le_bytes());
        }
        for &p in self.positions.as_slice() {
            bytes.extend_from_slice(&p.to_le_bytes());
        }
        let tmp = dir.join(format!("{}.gidx.tmp", crate::types::column_file_name(col)));
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, Self::file_path(dir, col))?;
        crate::partition::sync_dir(dir)?;
        Ok(())
    }

    /// Load `<dir>/<col>.gidx` with *structural* validation only:
    /// magic/version, file length vs header, row-count mismatch with
    /// `expected_rows`, and offsets that are not a monotone
    /// 0..row_count partition. Returns `None` on any of those —
    /// callers rebuild.
    ///
    /// The stored **positions** are deliberately not walked here:
    /// that is O(rows) page-ins (4 B/row) and must not happen on
    /// healthy-store open. Callers that are about to trust positions
    /// as row indexes must call [`GroupIndex::validate_positions`]
    /// first (the partition grouped-index path does, once per cached
    /// index, and rebuilds on failure) — see its docs for the exact
    /// invariants.
    pub fn load(dir: &Path, col: &str, expected_rows: usize) -> Option<GroupIndex> {
        let path = Self::file_path(dir, col);
        // mmap instead of reading the whole file: opening costs
        // O(header + offsets) page-ins regardless of row count
        // (Phase 7a B1 — per-symbol probes over 20 partitions used to
        // pay a full 4 B/row read + conversion per partition).
        let file = std::fs::File::open(&path).ok()?;
        let map = unsafe { memmap2::Mmap::map(&file).ok()? };
        let bytes: &[u8] = &map;
        if bytes.len() < GIDX_HEADER_LEN {
            return None;
        }
        if bytes.get(0..8)? != GIDX_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?);
        if version != 1 {
            return None;
        }
        let header_len = u32::from_le_bytes(bytes.get(12..16)?.try_into().ok()?) as usize;
        if header_len != GIDX_HEADER_LEN {
            return None;
        }
        let row_count = u64::from_le_bytes(bytes.get(16..24)?.try_into().ok()?) as usize;
        let num_symbols = u64::from_le_bytes(bytes.get(24..32)?.try_into().ok()?) as usize;
        if row_count != expected_rows {
            return None;
        }
        let offsets_len = num_symbols.checked_add(2)?;
        let expected_len = GIDX_HEADER_LEN
            .checked_add(offsets_len.checked_mul(8)?)?
            .checked_add(row_count.checked_mul(4)?)?;
        if bytes.len() != expected_len {
            return None;
        }
        let mut offsets: Vec<u64> = Vec::with_capacity(offsets_len);
        for i in 0..offsets_len {
            let at = GIDX_HEADER_LEN + i * 8;
            offsets.push(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
        }
        if offsets.first().copied() != Some(0) || offsets.last().copied() != Some(row_count as u64)
        {
            return None;
        }
        if offsets.windows(2).any(|w| w[0] > w[1]) {
            return None;
        }
        let pos_at = GIDX_HEADER_LEN + offsets_len * 8;
        let stamp = u64::from_le_bytes(bytes.get(32..40)?.try_into().ok()?);
        let source_crc = decode_source_crc_stamp(stamp);
        let content_hash = u64::from_le_bytes(bytes.get(40..48)?.try_into().ok()?);
        Some(GroupIndex {
            offsets,
            positions: PosStorage::Mapped {
                map: std::sync::Arc::new(map),
                byte_offset: pos_at,
                len: row_count,
            },
            row_count,
            num_symbols,
            source_crc,
            content_hash,
        })
    }

    /// Full validation of the stored **positions**: every position
    /// must be `< row_count`, strictly ascending within its group,
    /// and each row must appear in exactly one group (a permutation
    /// of `0..row_count`). An out-of-range or duplicated position
    /// would otherwise be trusted by queries as a row index (panic
    /// or silently wrong slices).
    ///
    /// This walks every position (O(rows) page-ins over the mmap),
    /// so it is intentionally NOT done by [`GroupIndex::load`] —
    /// healthy-store open stays O(header + offsets). The partition
    /// grouped-index path calls this once when a persisted index is
    /// first about to be used and rebuilds on `false`; an in-memory
    /// built index is valid by construction but the check is cheap
    /// relative to the build that produced it.
    pub fn validate_positions(&self) -> bool {
        self.validate_inner(None)
    }

    /// Fast-path check for a source-CRC-matching file
    /// (issue #560 round 5): main's existing permutation walk
    /// ([`Self::validate_positions`]) plus recomputation of the
    /// header/offsets content hash in O(num_symbols). No slice
    /// reads and no per-position ALU beyond main's walk — measured
    /// per-position hashing cost +5.3%..+6.6% at 20M rows/process,
    /// over the +2% budget (see `group_content_hash`). `expected`
    /// must be the header `content_hash` (nonzero); returns false
    /// on any permutation failure or hash mismatch. Slice values
    /// are covered by the source-CRC comparison (checked by the
    /// caller via [`Self::source_crc_matches`]).
    pub fn validate_positions_with_hash(&self, expected: u64) -> bool {
        if expected == 0 {
            return false;
        }
        self.validate_positions()
            && group_content_hash(&self.offsets, self.row_count, self.num_symbols) == expected
    }

    /// Full validation against the column slice this index claims to
    /// describe (issue #560): everything [`Self::validate_positions`]
    /// checks, plus every position must name a row whose symbol value
    /// belongs to that position's group (symbol `group`, or the NULL
    /// group for null / out-of-span ids, mirroring [`Self::build`]'s
    /// slot rule). A `.gidx` copied from another generation with the
    /// same row count passes the permutation walk but fails here, so
    /// callers rebuild instead of serving foreign rows. `symbols`
    /// must be exactly the indexed column (`len == row_count`).
    pub fn validate_against(&self, symbols: &[u32]) -> bool {
        if symbols.len() != self.row_count {
            return false;
        }
        self.validate_against_blocked(symbols, GROUP_VALIDATE_BLOCK_ROWS)
    }

    /// Blocked-sequential form of [`Self::validate_against`]: the
    /// permutation walk runs once over the positions (recording, per
    /// group, where each block's positions start), then the slice is
    /// scanned block by block in order, so the symbol column is read
    /// sequentially instead of once per group in row-random order
    /// (at 20M rows the random form measured +204% on a cold
    /// per-process point query; the blocked form keeps the slice
    /// access streaming). Falls back to the direct walk when the
    /// block-boundary table would be too large (very wide symbol
    /// spans) — same verdict, different access order. Every position
    /// is checked exactly once either way (the boundary table
    /// partitions each group's index range by construction).
    fn validate_against_blocked(&self, symbols: &[u32], block_rows: usize) -> bool {
        if symbols.len() != self.row_count {
            return false;
        }
        let groups = self.offsets.len().saturating_sub(1);
        let nb = self.row_count.div_ceil(block_rows.max(1));
        let entries = groups.checked_mul(nb);
        let use_blocked = self.row_count > 0
            && self.row_count <= u32::MAX as usize
            && entries.is_some_and(|e| e <= (1 << 24));
        if !use_blocked {
            return self.validate_inner(Some(symbols));
        }
        let positions = self.positions.as_slice();
        if positions.len() != self.row_count {
            return false;
        }
        let null_id = crate::types::SYMBOL_NULL;
        // Pass 1: permutation/ascending walk (as validate_positions)
        // fused with block-boundary recording.
        let mut starts = vec![0u32; groups * nb];
        let mut seen = vec![0u64; self.row_count.div_ceil(64)];
        for group in 0..groups {
            let lo = self.offsets[group] as usize;
            let hi = self.offsets[group + 1] as usize;
            let base = group * nb;
            // Blocks after this group's last position start at its
            // end (empty ranges), never at 0.
            starts[base..base + nb].fill(hi as u32);
            starts[base] = lo as u32;
            let mut prev: Option<u32> = None;
            let mut cur_block = 0usize;
            for idx in lo..hi {
                let Some(&pos) = positions.get(idx) else {
                    return false;
                };
                if (pos as usize) >= self.row_count {
                    return false;
                }
                if prev.is_some_and(|p| pos <= p) {
                    return false;
                }
                prev = Some(pos);
                let word = &mut seen[(pos as usize) / 64];
                let bit = 1u64 << ((pos as usize) % 64);
                if *word & bit != 0 {
                    return false;
                }
                *word |= bit;
                let b = (pos as usize) / block_rows;
                while cur_block < b {
                    cur_block += 1;
                    starts[base + cur_block] = idx as u32;
                }
            }
        }
        // Pass 2: slice in block order; each position checked once.
        let mut max_sym: i64 = -1;
        let mut visited = 0usize;
        for b in 0..nb {
            for group in 0..groups {
                let base = group * nb;
                let lo = starts[base + b] as usize;
                let hi = if b + 1 < nb {
                    starts[base + b + 1] as usize
                } else {
                    self.offsets[group + 1] as usize
                };
                for idx in lo..hi {
                    let Some(&pos) = positions.get(idx) else {
                        return false;
                    };
                    let id = symbols[pos as usize];
                    if id != null_id && (id as i64) > max_sym {
                        max_sym = id as i64;
                    }
                    let belongs = if group < self.num_symbols {
                        id == group as u32
                    } else {
                        id == null_id || (id as usize) >= self.num_symbols
                    };
                    if !belongs {
                        return false;
                    }
                    visited += 1;
                }
            }
        }
        if visited != self.row_count {
            return false;
        }
        let expected_num = if max_sym < 0 {
            0
        } else {
            ((max_sym as usize) + 1).min(MAX_DENSE_SYMBOLS)
        };
        expected_num == self.num_symbols
    }

    fn validate_inner(&self, symbols: Option<&[u32]>) -> bool {
        let positions = self.positions.as_slice();
        if positions.len() != self.row_count {
            return false;
        }
        let null_id = crate::types::SYMBOL_NULL;
        // Span tracking (only when checking against a slice): a
        // correct build sets `num_symbols = min(max_id + 1,
        // MAX_DENSE_SYMBOLS)` over the exact slice. Positions cover
        // every row, so the max tracked here is the slice max; a
        // foreign narrower-span index would otherwise absorb wider
        // ids into its NULL group (the slot clamp) and miss them.
        let mut max_sym: i64 = -1;
        let mut seen = vec![0u64; self.row_count.div_ceil(64)];
        for group in 0..self.offsets.len().saturating_sub(1) {
            let lo = self.offsets[group] as usize;
            let hi = self.offsets[group + 1] as usize;
            let mut prev: Option<u32> = None;
            for idx in lo..hi {
                let Some(&pos) = positions.get(idx) else {
                    return false;
                };
                if (pos as usize) >= self.row_count {
                    return false;
                }
                if prev.is_some_and(|p| pos <= p) {
                    return false;
                }
                prev = Some(pos);
                let word = &mut seen[(pos as usize) / 64];
                let bit = 1u64 << ((pos as usize) % 64);
                if *word & bit != 0 {
                    return false;
                }
                *word |= bit;
                if let Some(symbols) = symbols {
                    let id = symbols[pos as usize];
                    if id != null_id && (id as i64) > max_sym {
                        max_sym = id as i64;
                    }
                    let belongs = if group < self.num_symbols {
                        id == group as u32
                    } else {
                        id == null_id || (id as usize) >= self.num_symbols
                    };
                    if !belongs {
                        return false;
                    }
                }
            }
        }
        if symbols.is_some() {
            let expected_num = if max_sym < 0 {
                0
            } else {
                ((max_sym as usize) + 1).min(MAX_DENSE_SYMBOLS)
            };
            if expected_num != self.num_symbols {
                return false;
            }
        }
        true
    }

    /// Corruption error helper kept for callers that prefer hard errors
    /// (currently unused by the loader, which rebuilds instead).
    pub fn corrupt(msg: &str) -> Error {
        Error::CorruptColumnFile(format!("group index: {msg}"))
    }
}

// ---------------------------------------------------------------------------
// Parted index: symbol -> contiguous row slice (`<col>.parted`)
// ---------------------------------------------------------------------------

/// Magic bytes at the start of a `.parted` file.
pub const PARTED_MAGIC: &[u8; 8] = b"ESUYOPD1";
/// `.parted` header size in bytes (same layout as `.gidx`).
pub const PARTED_HEADER_LEN: usize = 64;

/// Symbol-clustered ("parted") body layout for one partition.
///
/// Unlike the grouped index (which maps a symbol to scattered row
/// positions), a parted partition's body rows are *physically*
/// sorted by `(symbol, ts)`, so each symbol occupies one contiguous
/// slice `offsets[s]..offsets[s+1]`. Rows at `[body_rows, total)`
/// (when the partition later received appends) form the unordered
/// tail segment.
///
/// File format (`<col>.parted`, all little-endian):
/// ```text
/// header (64 B): magic "ESUYOPD1" | version u32 = 1 | header_len u32 = 64
///                | body_rows u64 | num_symbols u64 | (zero padding)
/// offsets: (num_symbols + 2) u64 — last group is NULL symbols,
///          offsets[num_symbols + 1] == body_rows.
/// header[32..40]: source-column CRC stamp (issue #560 round 5,
/// see [`encode_source_crc_stamp`]) over the first
/// `body_rows * 4` bytes of the column; header[40..48]: content
/// hash over the offsets table ([`parted_offsets_hash`]).
/// ```
/// Validated exactly on load; any mismatch/missing-bytes is
/// [`Error::CorruptColumnFile`] (never a panic, never silent wrong
/// results). Size is O(num_symbols), so loads scale to 1M symbols.
#[derive(Debug, Clone, Eq)]
pub struct PartedIndex {
    offsets: Vec<u64>,
    body_rows: usize,
    num_symbols: usize,
    /// CRC32C of the first `body_rows * 4` source column bytes
    /// (`None` for in-memory builds without one and pre-round-5
    /// files). Excluded from equality: provenance metadata, not
    /// payload.
    source_crc: Option<u32>,
    /// Content hash from the file header (0 likewise).
    content_hash: u64,
}

impl PartialEq for PartedIndex {
    fn eq(&self, other: &Self) -> bool {
        self.offsets == other.offsets
            && self.body_rows == other.body_rows
            && self.num_symbols == other.num_symbols
    }
}

impl PartedIndex {
    /// Build from cumulative slice offsets (`len == num_symbols + 2`).
    pub fn new(offsets: Vec<u64>, body_rows: usize, num_symbols: usize) -> Option<PartedIndex> {
        if offsets.len() != num_symbols.checked_add(2)? {
            return None;
        }
        if offsets.first().copied() != Some(0) || offsets.last().copied() != Some(body_rows as u64)
        {
            return None;
        }
        if offsets.windows(2).any(|w| w[0] > w[1]) {
            return None;
        }
        Some(PartedIndex {
            offsets,
            body_rows,
            num_symbols,
            source_crc: None,
            content_hash: 0,
        })
    }

    /// Cumulative offsets (one extra NULL group at the end).
    pub fn offsets(&self) -> &[u64] {
        &self.offsets
    }
    /// Rows in the clustered body (rows after this are the tail).
    pub fn body_rows(&self) -> usize {
        self.body_rows
    }
    /// Symbol-id span covered.
    pub fn num_symbols(&self) -> usize {
        self.num_symbols
    }
    /// Source-column CRC stamp read from the file header
    /// (encoded; 0 for in-memory builds without one and
    /// pre-round-5 files).
    pub fn stamp(&self) -> u64 {
        encode_source_crc_stamp(self.source_crc)
    }
    /// CRC32C of the first `body_rows * 4` source column bytes.
    pub fn source_crc(&self) -> Option<u32> {
        self.source_crc
    }
    /// Record the source-column CRC (seal savers pass the CRC of
    /// the bytes they just wrote; `derive_from_slice` sets it
    /// from the body slice).
    pub fn set_source_crc(&mut self, crc: u32) {
        self.source_crc = Some(crc);
    }
    /// Content hash read from the file header (0 likewise).
    pub fn content_hash(&self) -> u64 {
        self.content_hash
    }
    /// Fast-path gate (issue #560 round 5): the stored
    /// source-column CRC must equal `expected_crc` (certified or
    /// computed over the live body prefix) AND the header content
    /// hash must match the offsets payload in hand. Both are
    /// O(num_symbols) at worst (the hash) with no column reads
    /// when the expected CRC comes from the certified sidecar;
    /// a foreign/pre-round-5/damaged file fails and callers fall
    /// back to slice validation (`matches_slice`).
    pub fn stamp_valid_for_crc(&self, expected_crc: u32) -> bool {
        self.source_crc == Some(expected_crc)
            && self.content_hash != 0
            && self.content_hash == parted_offsets_hash(&self.offsets)
    }
    /// Contiguous body slice for `symbol` (empty when absent).
    pub fn slice(&self, symbol: u32) -> Range<usize> {
        if symbol == crate::types::SYMBOL_NULL || (symbol as usize) >= self.num_symbols {
            return 0..0;
        }
        let s = symbol as usize;
        self.offsets[s] as usize..self.offsets[s + 1] as usize
    }
    /// Contiguous body slice for NULL-symbol rows.
    pub fn null_slice(&self) -> Range<usize> {
        self.offsets[self.num_symbols] as usize..self.offsets[self.num_symbols + 1] as usize
    }
    /// Slices for each queried symbol id, in query order (absent
    /// symbols yield empty ranges kept for positional pairing).
    pub fn slices_for(&self, symbols: &[u32]) -> Vec<Range<usize>> {
        symbols.iter().map(|&s| self.slice(s)).collect()
    }

    /// Whether this index's slices describe `symbols` (issue #560,
    /// the `.parted` analogue of [`GroupIndex::validate_against`]):
    /// every body row must carry the id of the slice it falls in —
    /// symbol `slot` for `slot < num_symbols`, a null / out-of-span
    /// id in the last (NULL) slice, mirroring the cluster builder's
    /// slot rule. A structurally valid `.parted` copied from another
    /// generation (same body rows, shifted boundaries) fails here.
    pub fn matches_slice(&self, symbols: &[u32]) -> bool {
        if self.body_rows > symbols.len() {
            return false;
        }
        let null_id = crate::types::SYMBOL_NULL;
        // Span equality over the body prefix is checked at the end
        // from the max tracked in the same pass (the seal builder
        // sets `num_symbols = min(max_body_id + 1,
        // MAX_DENSE_SYMBOLS)`); a narrower-span foreign index would
        // absorb wider body ids into its NULL slice and miss them.
        let mut max_sym: i64 = -1;
        let mut slot = 0usize;
        for (row, &id) in symbols[..self.body_rows].iter().enumerate() {
            if id != null_id && (id as i64) > max_sym {
                max_sym = id as i64;
            }
            while slot + 1 < self.offsets.len() && self.offsets[slot + 1] <= row as u64 {
                slot += 1;
            }
            let belongs = if slot < self.num_symbols {
                id == slot as u32
            } else {
                id == null_id || (id as usize) >= self.num_symbols
            };
            if !belongs {
                return false;
            }
        }
        let expected_num = if max_sym < 0 {
            0
        } else {
            ((max_sym as usize) + 1).min(MAX_DENSE_SYMBOLS)
        };
        expected_num == self.num_symbols
    }

    /// Rebuild the offsets a clustered body of `body_rows` rows over
    /// `symbols` *would* carry, when the body prefix really is in
    /// clustered order (slots non-decreasing, same slot rule as the
    /// seal builder). `None` when the prefix is not clustered-ordered
    /// (a foreign `body_rows` reaching into an unordered tail, or
    /// data that was never clustered body at all) — callers then
    /// ignore the persisted index and fall back to scans.
    pub fn derive_from_slice(symbols: &[u32], body_rows: usize) -> Option<PartedIndex> {
        let body = symbols.get(..body_rows)?;
        let null_id = crate::types::SYMBOL_NULL;
        let mut max_sym: i64 = -1;
        for &s in body {
            if s != null_id && (s as i64) > max_sym {
                max_sym = s as i64;
            }
        }
        let num_symbols = if max_sym < 0 {
            0
        } else {
            ((max_sym as usize) + 1).min(MAX_DENSE_SYMBOLS)
        };
        let slot_of = |s: u32| {
            if s == null_id || (s as usize) >= num_symbols {
                num_symbols
            } else {
                s as usize
            }
        };
        let mut counts = vec![0u64; num_symbols + 1];
        let mut prev_slot = 0usize;
        for &s in body {
            let slot = slot_of(s);
            if slot < prev_slot {
                return None;
            }
            prev_slot = slot;
            counts[slot] += 1;
        }
        let mut offsets = Vec::with_capacity(num_symbols + 2);
        let mut running: u64 = 0;
        for &c in &counts {
            offsets.push(running);
            running += c;
        }
        offsets.push(running);
        PartedIndex::new(offsets, body_rows, num_symbols).map(|mut pi| {
            pi.source_crc = Some(symbol_slice_crc(body));
            pi
        })
    }

    /// Path of the `.parted` file for `col` inside partition `dir`
    /// (escaped stem, see `GroupIndex::file_path`).
    pub fn file_path(dir: &Path, col: &str) -> PathBuf {
        dir.join(format!("{}.parted", crate::types::column_file_name(col)))
    }

    /// Persist deterministically (temp + fsync + rename).
    pub fn save(&self, dir: &Path, col: &str) -> Result<()> {
        let mut bytes: Vec<u8> = Vec::with_capacity(PARTED_HEADER_LEN + self.offsets.len() * 8);
        let mut header = [0u8; PARTED_HEADER_LEN];
        header[0..8].copy_from_slice(PARTED_MAGIC);
        header[8..12].copy_from_slice(&1u32.to_le_bytes());
        header[12..16].copy_from_slice(&(PARTED_HEADER_LEN as u32).to_le_bytes());
        header[16..24].copy_from_slice(&(self.body_rows as u64).to_le_bytes());
        header[24..32].copy_from_slice(&(self.num_symbols as u64).to_le_bytes());
        header[32..40].copy_from_slice(&encode_source_crc_stamp(self.source_crc).to_le_bytes());
        header[40..48].copy_from_slice(&parted_offsets_hash(&self.offsets).to_le_bytes());
        bytes.extend_from_slice(&header);
        for &o in &self.offsets {
            bytes.extend_from_slice(&o.to_le_bytes());
        }
        let tmp = dir.join(format!(
            "{}.parted.tmp",
            crate::types::column_file_name(col)
        ));
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, Self::file_path(dir, col))?;
        crate::partition::sync_dir(dir)?;
        Ok(())
    }

    /// Load and validate `<dir>/<col>.parted`. `Ok(None)` when the
    /// file is absent; `Err(CorruptColumnFile)` when present but
    /// invalid (bad magic/version, wrong length vs header fields,
    /// non-monotone offsets, or offsets not spanning 0..body_rows).
    pub fn load(dir: &Path, col: &str) -> Result<Option<PartedIndex>> {
        let path = Self::file_path(dir, col);
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let corrupt = |msg: &str| Error::CorruptColumnFile(format!("parted index: {msg}"));
        if bytes.len() < PARTED_HEADER_LEN {
            return Err(corrupt("file shorter than header"));
        }
        if bytes.get(0..8) != Some(PARTED_MAGIC.as_ref()) {
            return Err(corrupt("bad magic"));
        }
        let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if version != 1 {
            return Err(corrupt("unsupported version"));
        }
        let header_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        if header_len != PARTED_HEADER_LEN {
            return Err(corrupt("bad header length"));
        }
        let body_rows = u64::from_le_bytes(bytes[16..24].try_into().unwrap()) as usize;
        let num_symbols = u64::from_le_bytes(bytes[24..32].try_into().unwrap()) as usize;
        let offsets_len = num_symbols
            .checked_add(2)
            .ok_or_else(|| corrupt("num_symbols overflow"))?;
        let expected_len = PARTED_HEADER_LEN
            .checked_add(
                offsets_len
                    .checked_mul(8)
                    .ok_or_else(|| corrupt("offsets overflow"))?,
            )
            .ok_or_else(|| corrupt("length overflow"))?;
        if bytes.len() != expected_len {
            return Err(corrupt("file length does not match header fields"));
        }
        let mut offsets: Vec<u64> = Vec::with_capacity(offsets_len);
        for i in 0..offsets_len {
            let at = PARTED_HEADER_LEN + i * 8;
            offsets.push(u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()));
        }
        let stamp = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
        let content_hash = u64::from_le_bytes(bytes[40..48].try_into().unwrap());
        PartedIndex::new(offsets, body_rows, num_symbols)
            .map(|mut pi| {
                pi.source_crc = decode_source_crc_stamp(stamp);
                pi.content_hash = content_hash;
                pi
            })
            .map(Some)
            .ok_or_else(|| corrupt("offsets are not a monotone 0..body_rows partition"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recover_attrs_tmp_completes_rename_discards_torn() {
        // Crash between temp sync and rename: a complete temp must
        // become `.attrs`; a torn temp (partial line, no trailing
        // newline) must be discarded leaving any old `.attrs`.
        let dir = tempfile::tempdir().expect("tempdir");
        let p = dir.path();
        let flags: BTreeMap<String, bool> = [("ts".to_string(), true)].into_iter().collect();
        std::fs::write(
            p.join(".attrs.tmp"),
            format_attrs_cluster(&flags, Some("sym")),
        )
        .expect("write complete tmp");
        recover_attrs_tmp(p).expect("recover complete tmp");
        assert!(!p.join(".attrs.tmp").exists());
        let text = std::fs::read_to_string(p.join(".attrs")).expect("recovered attrs");
        assert_eq!(read_cluster(p), Some("sym".to_string()));
        assert_eq!(parse_attrs(&text).get("ts"), Some(&true));

        // Torn temp over a healthy `.attrs`: discard, keep old.
        std::fs::write(
            p.join(".attrs.tmp"),
            "# esuyo-tsdb partition attributes v1\nsorted ts",
        )
        .expect("write torn tmp");
        recover_attrs_tmp(p).expect("recover torn tmp");
        assert!(!p.join(".attrs.tmp").exists());
        let text = std::fs::read_to_string(p.join(".attrs")).expect("attrs kept");
        assert_eq!(parse_attrs(&text).get("ts"), Some(&true));

        // Torn exactly at a line boundary: a newline-terminated
        // prefix of a complete rendering (record line present,
        // trailer and cluster line missing). The line-shape check
        // alone would install this over the healthy `.attrs`,
        // losing the cluster line — the `#end` CRC must reject it.
        std::fs::write(
            p.join(".attrs.tmp"),
            "# esuyo-tsdb partition attributes v1\nsorted ts 1\n",
        )
        .expect("write line-boundary torn tmp");
        recover_attrs_tmp(p).expect("recover line-boundary torn tmp");
        assert!(!p.join(".attrs.tmp").exists());
        let text = std::fs::read_to_string(p.join(".attrs")).expect("attrs kept");
        assert_eq!(
            read_cluster(p),
            Some("sym".to_string()),
            "line-boundary torn tmp must not replace the healthy .attrs"
        );
        assert_eq!(parse_attrs(&text).get("ts"), Some(&true));

        // Complete rendering with a corrupted trailer CRC: discard.
        let mut bad = format_attrs_cluster(&flags, Some("sym"));
        let crc_at = bad.rfind("#end ").expect("trailer");
        let flip = if bad.as_bytes()[crc_at + 5] == b'0' {
            "1"
        } else {
            "0"
        };
        bad.replace_range(crc_at + 5..crc_at + 6, flip);
        std::fs::write(p.join(".attrs.tmp"), bad).expect("write bad-crc tmp");
        recover_attrs_tmp(p).expect("recover bad-crc tmp");
        assert!(!p.join(".attrs.tmp").exists());
        let text = std::fs::read_to_string(p.join(".attrs")).expect("attrs kept");
        assert_eq!(parse_attrs(&text).get("ts"), Some(&true));

        // No temp: no-op.
        recover_attrs_tmp(p).expect("recover no-op");
    }

    /// Issue #390/#395: a same-length flip of a flag digit leaves a
    /// stale `#end` trailer; the readers must distrust the whole file
    /// (return `None`) instead of trusting the flipped flag — on the
    /// base tree this returns the flipped value.
    #[test]
    fn flipped_attrs_flag_is_distrusted_by_readers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let p = dir.path();
        let flags: BTreeMap<String, bool> = [("ts".to_string(), false)].into_iter().collect();
        write_attrs_atomic_full(p, &flags, &BTreeMap::new(), Some("sym")).expect("write attrs");
        assert_eq!(
            read_attrs(p).and_then(|f| f.get("ts").copied()),
            Some(false)
        );
        assert_eq!(read_cluster(p), Some("sym".to_string()));
        let mut text = std::fs::read_to_string(p.join(".attrs")).expect("read attrs");
        let at = text.find("sorted ts 0").expect("sorted line");
        text.replace_range(at + 10..at + 11, "1");
        std::fs::write(p.join(".attrs"), &text).expect("rewrite flipped attrs");
        assert_eq!(
            read_attrs(p),
            None,
            "CRC-invalid .attrs must not be trusted at open"
        );
        assert_eq!(read_grouped(p), None);
        assert_eq!(read_cluster(p), None);
    }

    /// Issue #289: a `text_dict <c1,c2>` record (the sealed-TEXT
    /// writer's sidecar record) is a well-formed `.attrs` line
    /// kind end to end — rendered, read back through the CRC-valid
    /// readers, preserved by flag maintenance, and recovered from
    /// a complete `.attrs.tmp` — while damaged shapes (empty
    /// comma entry, space-separated token, bare keyword) are not
    /// well-formed even with a recomputed trailer. N = 7 cases.
    #[test]
    fn text_dict_record_round_trips_and_damaged_shapes_distrusted_289() {
        let dir = tempfile::tempdir().expect("tempdir");
        let p = dir.path();
        let flags: BTreeMap<String, bool> = [("ts".to_string(), true)].into_iter().collect();
        let text_dict: Vec<String> = vec!["txt".to_string(), "vc".to_string()];
        let mut n = 0usize;

        // Render + authoritative write: read back exactly.
        n += 1;
        write_attrs_atomic_cluster_text(p, &flags, Some("sym"), &text_dict)
            .expect("write attrs with text_dict");
        assert_eq!(read_text_dict(p), Some(text_dict.clone()));
        assert_eq!(read_cluster(p), Some("sym".to_string()));
        assert_eq!(read_attrs(p).and_then(|f| f.get("ts").copied()), Some(true));

        // Flag maintenance preserves cluster + text_dict lines.
        n += 1;
        let flags2: BTreeMap<String, bool> = [("ts".to_string(), false)].into_iter().collect();
        write_attrs_atomic(p, &flags2).expect("maintenance rewrite");
        assert_eq!(
            read_text_dict(p),
            Some(text_dict.clone()),
            "sorted-flag maintenance must preserve the text_dict record"
        );
        assert_eq!(read_cluster(p), Some("sym".to_string()));

        // Explicit-cluster maintenance preserves text_dict too.
        n += 1;
        write_attrs_atomic_cluster(p, &flags, Some("sym")).expect("cluster rewrite");
        assert_eq!(read_text_dict(p), Some(text_dict.clone()));

        // A complete `.attrs.tmp` carrying text_dict recovers.
        n += 1;
        std::fs::write(
            p.join(".attrs.tmp"),
            format_attrs_full_text(&flags, &BTreeMap::new(), Some("sym"), &text_dict),
        )
        .expect("write complete tmp");
        recover_attrs_tmp(p).expect("recover tmp");
        assert!(!p.join(".attrs.tmp").exists());
        assert_eq!(read_text_dict(p), Some(text_dict));

        // Damaged shapes with a *correct* CRC are still not
        // well-formed (the shape check, not the trailer, refuses).
        let render_raw = |line: &str| -> String {
            let mut out = String::from("# esuyo-tsdb partition attributes v1\n");
            out.push_str(line);
            out.push('\n');
            let crc = crate::partition::crc32c_fast(out.as_bytes());
            out.push_str(&format!("#end {crc:08x}\n"));
            out
        };
        for bad in ["text_dict txt,,vc", "text_dict txt vc", "text_dict"] {
            n += 1;
            assert!(
                !attrs_text_well_formed(&render_raw(bad)),
                "damaged shape {bad:?} must not be well-formed"
            );
        }
        eprintln!("attrs text_dict well-formed cases examined: N={n}");
        assert_eq!(n, 7);
    }

    #[test]
    fn sorted_check() {
        assert!(is_sorted(&[]));
        assert!(is_sorted(&[7]));
        assert!(is_sorted(&[1, 1, 2, 3, 3]));
        assert!(check_sorted(&[i64::MIN, 0, 5]));
        assert!(!is_sorted(&[1, 3, 2]));
        assert!(!check_sorted(&[5, 4]));
    }

    #[test]
    fn binary_search_bounds() {
        let ts = [10, 20, 20, 30, 40];
        assert_eq!(binary_search_range(&ts, 20, 30), 1..4);
        assert_eq!(binary_search_range(&ts, 20, 20), 1..3);
        assert_eq!(binary_search_range(&ts, 21, 29), 3..3, "empty interior gap");
        assert_eq!(binary_search_range(&ts, 0, 5), 0..0, "before first");
        assert_eq!(binary_search_range(&ts, 50, 60), 5..5, "after last");
        assert_eq!(binary_search_range(&ts, 0, 100), 0..5, "full range");
        assert_eq!(binary_search_range(&ts, 10, 40), 0..5);
        assert_eq!(binary_search_range(&ts, 30, 20), 3..3, "inverted bounds");
        assert_eq!(binary_search_range(&[], 0, 100), 0..0, "empty column");
        assert_eq!(binary_search_range(&ts, i64::MIN, i64::MAX), 0..5);
        // Applying the range yields exactly the matching values.
        let range = binary_search_range(&ts, 20, 30);
        assert_eq!(&ts[range], [20, 20, 30]);
    }

    #[test]
    fn group_index_huge_symbol_id_does_not_abort() {
        // Regression (Finding 7): u32::MAX-1 used to attempt a
        // 34 GiB offsets allocation and abort the process.
        let gi = GroupIndex::build(&[u32::MAX - 1, 5, u32::MAX - 1]).expect("build");
        assert_eq!(gi.row_count(), 3);
        assert_eq!(gi.num_symbols(), MAX_DENSE_SYMBOLS);
        assert_eq!(gi.positions(5), &[1]);
        assert_eq!(gi.positions(u32::MAX - 1), &[] as &[u32]);
        assert_eq!(gi.null_positions(), &[0, 2]);
    }

    #[test]
    fn group_index_build_and_lookup() {
        let syms = [5u32, 2, 5, crate::types::SYMBOL_NULL, 2, 5];
        let gi = GroupIndex::build(&syms).expect("build");
        assert_eq!(gi.row_count(), 6);
        assert_eq!(gi.num_symbols(), 6);
        assert_eq!(gi.positions(5), &[0, 2, 5]);
        assert_eq!(gi.positions(2), &[1, 4]);
        assert_eq!(gi.positions(0), &[] as &[u32]);
        assert_eq!(gi.positions(999), &[] as &[u32]);
        assert_eq!(gi.positions(crate::types::SYMBOL_NULL), &[] as &[u32]);
        assert_eq!(gi.null_positions(), &[3]);
        assert_eq!(gi.count(5), 3);
        // Every row appears exactly once across groups + nulls.
        let total: usize =
            (0..6).map(|s| gi.count(s as u32)).sum::<usize>() + gi.null_positions().len();
        assert_eq!(total, 6);
        // Sparse huge ids still work.
        let sparse = GroupIndex::build(&[1_000_000u32, 7, 1_000_000]).expect("build");
        assert_eq!(sparse.positions(1_000_000), &[0, 2]);
        assert_eq!(sparse.count(7), 1);
    }

    #[test]
    fn group_index_extended_appends() {
        let base = GroupIndex::build(&[5u32, 2, 5, crate::types::SYMBOL_NULL]).expect("build");
        let ext = base
            .extended(&[2, 9, crate::types::SYMBOL_NULL, 5], 4)
            .expect("extended");
        assert_eq!(ext.row_count(), 8);
        assert_eq!(ext.positions(5), &[0, 2, 7]);
        assert_eq!(ext.positions(2), &[1, 4]);
        assert_eq!(ext.positions(9), &[5]);
        assert_eq!(ext.null_positions(), &[3, 6]);
        assert_eq!(ext.positions(0), &[] as &[u32]);
        // Extended index must equal a fresh build over the concatenation.
        let whole = GroupIndex::build(&[
            5u32,
            2,
            5,
            crate::types::SYMBOL_NULL,
            2,
            9,
            crate::types::SYMBOL_NULL,
            5,
        ])
        .expect("build");
        for s in 0..10u32 {
            assert_eq!(ext.positions(s), whole.positions(s), "symbol {s}");
        }
        assert_eq!(ext.null_positions(), whole.null_positions());
    }

    #[test]
    fn group_index_persist_roundtrip_and_corruption() {
        let dir = tempfile::tempdir().expect("tempdir");
        let syms = [3u32, 1, 3, 3, 1];
        let gi = GroupIndex::build(&syms).expect("build");
        gi.save(dir.path(), "sym").expect("save");
        let loaded = GroupIndex::load(dir.path(), "sym", 5).expect("load");
        assert_eq!(loaded.positions(3), &[0, 2, 3]);
        assert_eq!(loaded.positions(1), &[1, 4]);
        drop(loaded); // release the mmap before rewriting the file (Windows)
                      // Wrong row count -> invalid.
        assert!(GroupIndex::load(dir.path(), "sym", 4).is_none());
        // Truncated file -> invalid.
        let path = GroupIndex::file_path(dir.path(), "sym");
        let bytes = std::fs::read(&path).expect("read gidx");
        std::fs::write(&path, &bytes[..bytes.len() - 4]).expect("truncate");
        assert!(GroupIndex::load(dir.path(), "sym", 5).is_none());
        // Bad magic -> invalid.
        std::fs::write(&path, b"NOTMAGIC-rest").expect("rewrite");
        assert!(GroupIndex::load(dir.path(), "sym", 5).is_none());
        // Missing -> invalid.
        assert!(GroupIndex::load(dir.path(), "nope", 5).is_none());
    }

    /// Suspected-item regression: corrupt stored positions must be
    /// detected before queries trust them as row indexes. `load`
    /// itself is structural-only (healthy open must not walk 4 B/row
    /// of positions); `validate_positions` — called by the partition
    /// grouped-index path before first use — must reject both an
    /// out-of-range position and a non-ascending/duplicated one, so
    /// callers rebuild the file.
    #[test]
    fn group_index_load_rejects_corrupt_positions() {
        let dir = tempfile::tempdir().expect("tempdir");
        let syms = [3u32, 1, 3, 3, 1];
        let gi = GroupIndex::build(&syms).expect("build");
        let path = GroupIndex::file_path(dir.path(), "sym");
        let num_symbols = gi.num_symbols();
        let pos_at = GIDX_HEADER_LEN + (num_symbols + 2) * 8;
        let set_pos = |idx: usize, v: u32| {
            let mut bytes = std::fs::read(&path).expect("read gidx");
            bytes[pos_at + idx * 4..pos_at + idx * 4 + 4].copy_from_slice(&v.to_le_bytes());
            std::fs::write(&path, &bytes).expect("write gidx");
        };

        // Valid file loads and validates.
        gi.save(dir.path(), "sym").expect("save");
        let loaded = GroupIndex::load(dir.path(), "sym", 5).expect("load");
        assert!(loaded.validate_positions());
        drop(loaded); // release the mmap before rewriting (Windows)

        // Out-of-range position -> validation fails (load is
        // structural-only, so it still returns Some).
        gi.save(dir.path(), "sym").expect("resave");
        set_pos(0, 9999);
        let loaded = GroupIndex::load(dir.path(), "sym", 5).expect("structural load");
        assert!(
            !loaded.validate_positions(),
            "out-of-range position must invalidate the index"
        );
        drop(loaded);

        // Non-ascending/duplicated position -> validation fails.
        // Group for symbol 3 holds positions [0,2,3] at slots
        // offsets[3]..offsets[4]; make the middle one descend.
        gi.save(dir.path(), "sym").expect("resave");
        let off3 = gi.offsets[3] as usize;
        set_pos(off3 + 1, 0);
        let loaded = GroupIndex::load(dir.path(), "sym", 5).expect("structural load");
        assert!(
            !loaded.validate_positions(),
            "non-ascending/duplicated position must invalidate the index"
        );
    }

    /// Issue #560: a foreign `.gidx` with the same row count and a
    /// valid position permutation — but a different row-to-symbol
    /// mapping — passes `validate_positions` yet must fail
    /// `validate_against` the true column slice. N=4 mappings checked.
    #[test]
    fn group_index_validate_against_rejects_foreign_mapping() {
        let dir = tempfile::tempdir().expect("tempdir");
        // A: pos0=[0,2] pos1=[1,3]; B: pos0=[0,1] pos1=[2,3] (ids 0/1).
        let a = GroupIndex::build(&[0, 1, 0, 1]).expect("build A");
        let b = GroupIndex::build(&[0, 0, 1, 1]).expect("build B");
        a.save(dir.path(), "sym").expect("save A");
        let loaded = GroupIndex::load(dir.path(), "sym", 4).expect("load A");
        assert!(loaded.validate_positions(), "A is a valid permutation");
        assert!(loaded.validate_against(&[0, 1, 0, 1]), "A matches A");
        assert!(
            !loaded.validate_against(&[0, 0, 1, 1]),
            "A's index must not validate against B's column"
        );
        // NULL-group discipline: a null row placed in a symbol group
        // (and a symbol row in the null group) fails against.
        let with_null = GroupIndex::build(&[0, crate::types::SYMBOL_NULL, 1, 0]).expect("build");
        assert!(with_null.validate_against(&[0, crate::types::SYMBOL_NULL, 1, 0]));
        assert!(!with_null.validate_against(&[0, 2, 1, 0]));
        assert!(!loaded.validate_against(&[0, 1, 0]), "length mismatch");
        let _ = b;
        // Blocked-sequential form must agree with the direct walk on
        // every mapping, including multi-block layouts (block_rows=2
        // forces several blocks over 5 rows) and empty groups.
        let cases: &[&[u32]] = &[
            &[0, 1, 0, 1, 0],
            &[0, 0, 1, 1, 1],
            &[1, 1, 1, 1, 1],
            &[0, 0, 0, 0, 0],
            &[
                0,
                crate::types::SYMBOL_NULL,
                1,
                0,
                crate::types::SYMBOL_NULL,
            ],
        ];
        for slice in cases {
            let gi = GroupIndex::build(slice).expect("build case");
            assert!(
                gi.validate_against_blocked(slice, 2),
                "blocked self-check must pass for {slice:?}"
            );
            assert_eq!(
                gi.validate_against_blocked(&[0, 0, 0, 0, 0], 2),
                gi.validate_against(&[0, 0, 0, 0, 0]),
                "blocked/direct verdict mismatch for index over {slice:?}"
            );
            assert_eq!(
                gi.validate_against_blocked(&[1, 0, 1, 0, 1], 3),
                gi.validate_against(&[1, 0, 1, 0, 1]),
                "blocked/direct verdict mismatch (block_rows=3) for {slice:?}"
            );
        }
        // Empty index: span must be 0.
        let empty = GroupIndex::build(&[]).expect("build empty");
        assert!(empty.validate_against_blocked(&[], 2));
        assert!(!empty.validate_against_blocked(&[0], 2));
    }

    /// Issue #560 rounds 3-5: `dictionary_identity` (now used only
    /// by `.sidx` stamps) binds the replicated symbol dictionary
    /// prefix: different assignments resolve differently, identical
    /// content identically (replica/whole-copy carry), appends
    /// beyond the span are stable. A partition-local `sym` column
    /// file must never be mistaken for the dictionary (round-4
    /// timing regression).
    #[test]
    fn db_identity_binds_stamp_across_roots() {
        fn dict_with(root: &Path, syms: &[&str]) -> crate::symbol::SymbolDictionary {
            let mut d = crate::symbol::SymbolDictionary::open(root).expect("dict open");
            for s in syms {
                d.intern(s).expect("intern");
            }
            d.flush().expect("flush");
            d
        }
        let root_a = tempfile::tempdir().expect("rootA");
        let root_b = tempfile::tempdir().expect("rootB");
        let suffix = "2026.01.02/t/gen-000001";
        let _da = dict_with(root_a.path(), &["AAA", "BBB"]);
        let _db = dict_with(root_b.path(), &["BBB", "AAA"]);
        let dir_a = root_a.path().join(suffix);
        let dir_b = root_b.path().join(suffix);
        let id_a = dictionary_identity(&dir_a, 2).expect("identity A");
        assert_eq!(
            id_a,
            dictionary_identity(&dir_a, 2).expect("identity A again"),
            "stable across calls"
        );
        assert_ne!(
            id_a,
            dictionary_identity(&dir_b, 2).expect("identity B"),
            "same relative path, different dictionary assignment must differ"
        );
        // Replica/whole-copy carry: give B A's dictionary file
        // (as snapshot/backup/tree-copy does) and identities converge.
        std::fs::copy(root_a.path().join("sym"), root_b.path().join("sym"))
            .expect("copy dict file");
        assert_eq!(
            id_a,
            dictionary_identity(&dir_b, 2).expect("identity B copied"),
            "copied dictionary must carry the identity"
        );
        // Append stability: interning beyond the span (id 2) must
        // not change the span-2 identity, but changes a full-span one.
        let mut da2 = crate::symbol::SymbolDictionary::open(root_a.path()).expect("reopen dict");
        da2.intern("CCC").expect("intern CCC");
        da2.flush().expect("flush CCC");
        assert_eq!(
            id_a,
            dictionary_identity(&dir_a, 2).expect("identity A appended"),
            "append beyond span must not change the identity"
        );
        assert_ne!(
            dictionary_identity(&dir_a, usize::MAX),
            dictionary_identity(&dir_b, usize::MAX),
            "full-span identity sees the appended entry"
        );
        // Regression (round-4 timing, +356%): a partition directory
        // ALSO contains a `sym` column file (raw IDs). It must never
        // be mistaken for the dictionary (magic check).
        std::fs::create_dir_all(&dir_a).expect("mkdir partition");
        std::fs::write(dir_a.join("sym"), [7u8; 4096]).expect("write column file");
        assert_eq!(
            id_a,
            dictionary_identity(&dir_a, 2).expect("identity A with column file"),
            "partition-local sym column file must not become the dictionary identity"
        );
        // No dictionary anywhere: sentinel differs from derived.
        let root_c = tempfile::tempdir().expect("rootC");
        assert_ne!(
            dictionary_identity(&root_c.path().join(suffix), 2),
            Some(id_a),
            "sentinel (no dictionary) must not collide with a dictionary-derived identity"
        );
    }

    /// Issue #560 round 5: the header stamp is the CRC32C of the
    /// source symbol column. Two permutations with equal symbol
    /// counts (identical offsets tables — the review3 collision)
    /// stamp DIFFERENTLY; identical columns in different
    /// directories produce byte-identical files; the
    /// header/offsets content hash round-trips and stays sensitive
    /// to the offsets table.
    #[test]
    fn source_crc_stamp_and_content_hash() {
        let slice = [0u32, 1, 0, 1];
        let gi = GroupIndex::build(&slice).expect("build");
        let mut le_bytes = Vec::new();
        for v in slice {
            le_bytes.extend_from_slice(&v.to_le_bytes());
        }
        let want_crc = crate::partition::crc32c_fast(&le_bytes);
        assert_eq!(
            gi.source_crc(),
            Some(want_crc),
            "build stamps the slice CRC"
        );
        assert_eq!(gi.stamp(), (1u64 << 32) | u64::from(want_crc));
        assert!(gi.source_crc_matches(want_crc));
        assert!(!gi.source_crc_matches(want_crc ^ 1));

        // Equal counts, different row order: same offsets, different
        // source CRC (the round-4 collision class).
        let permuted = GroupIndex::build(&[1, 0, 1, 0]).expect("build permuted");
        assert_eq!(permuted.offsets, gi.offsets, "same histogram");
        assert_ne!(
            permuted.source_crc(),
            gi.source_crc(),
            "different row order must stamp differently"
        );

        // Identical columns in different directories: byte-identical
        // files (replica identity — no path/generation in the stamp).
        let dir_a = tempfile::tempdir().expect("dirA");
        let dir_b = tempfile::tempdir().expect("dirB");
        gi.save(dir_a.path(), "sym").expect("save A");
        gi.save(dir_b.path(), "sym").expect("save B");
        assert_eq!(
            std::fs::read(GroupIndex::file_path(dir_a.path(), "sym")).expect("read A"),
            std::fs::read(GroupIndex::file_path(dir_b.path(), "sym")).expect("read B"),
            "same column bytes must produce byte-identical .gidx anywhere"
        );

        // Round-trip: loaded index carries the CRC stamp + hash.
        let loaded = GroupIndex::load(dir_a.path(), "sym", 4).expect("load");
        assert_eq!(loaded.source_crc(), Some(want_crc));
        assert!(
            loaded.validate_positions_with_hash(loaded.content_hash()),
            "offsets hash must match a freshly saved index"
        );
        let saved_hash = loaded.content_hash();
        drop(loaded);

        // The header hash covers header+offsets only (per-position
        // hashing measured +5.3%..+6.6% cold at 20M rows — over
        // budget): two indexes differing only in offsets must hash
        // differently, and a zero expected hash never validates.
        let other = GroupIndex::build(&[0, 0, 0, 1]).expect("build other");
        assert_ne!(
            group_content_hash(&other.offsets, other.row_count, other.num_symbols),
            saved_hash,
            "different offsets must hash differently"
        );

        // Swap positions across groups keeping permutation +
        // per-group ascending ([0,2,1,3] -> [0,1,2,3]): passes the
        // permutation walk (and the offsets hash — accepted
        // tradeoff, see `group_content_hash`), but slice
        // validation — kept for audit — still rejects it. Forged
        // positions under a valid stamp stay with #663.
        let path = GroupIndex::file_path(dir_a.path(), "sym");
        let num_symbols = gi.num_symbols();
        let pos_at = GIDX_HEADER_LEN + (num_symbols + 2) * 8;
        let mut bytes = std::fs::read(&path).expect("read gidx");
        let get = |bytes: &[u8], idx: usize| {
            u32::from_le_bytes(
                bytes[pos_at + idx * 4..pos_at + idx * 4 + 4]
                    .try_into()
                    .unwrap(),
            )
        };
        let (p1, p2) = (get(&bytes, 1), get(&bytes, 2));
        bytes[pos_at + 4..pos_at + 8].copy_from_slice(&p2.to_le_bytes());
        bytes[pos_at + 8..pos_at + 12].copy_from_slice(&p1.to_le_bytes());
        std::fs::write(&path, &bytes).expect("write tampered");
        let tampered = GroupIndex::load(dir_a.path(), "sym", 4).expect("structural load");
        assert!(tampered.validate_positions(), "swap keeps a permutation");
        assert!(
            tampered.validate_positions_with_hash(tampered.content_hash()),
            "offsets hash does not cover positions (accepted tradeoff)"
        );
        assert!(
            !tampered.validate_against(&[0, 1, 0, 1]),
            "slice validation (audit) rejects the swap"
        );
    }

    /// Issue #560 (`.parted` analogue): shifted boundaries fail
    /// `matches_slice`; `derive_from_slice` rebuilds the true offsets
    /// for a clustered body and refuses an unclustered prefix.
    #[test]
    fn parted_matches_and_derive_reject_foreign_boundaries() {
        let symbols = [0u32, 0, 1, 1];
        let good = PartedIndex::new(vec![0, 2, 4, 4], 4, 2).expect("good");
        assert!(good.matches_slice(&symbols));
        let shifted = PartedIndex::new(vec![0, 1, 4, 4], 4, 2).expect("shifted");
        assert!(!shifted.matches_slice(&symbols));
        assert!(!good.matches_slice(&[0, 1, 0, 1]));
        assert!(!good.matches_slice(&[0, 0, 1]), "short slice");
        let derived = PartedIndex::derive_from_slice(&symbols, 4).expect("derive");
        assert_eq!(derived, good);
        // Not clustered-ordered -> no derivation (caller ignores).
        assert!(PartedIndex::derive_from_slice(&[0, 1, 0, 1], 4).is_none());
        // A clustered prefix of an otherwise unclustered column derives
        // offsets for that prefix only.
        let prefix = PartedIndex::derive_from_slice(&[0, 0, 1, 0], 3).expect("derive prefix");
        assert_eq!(
            prefix,
            PartedIndex::new(vec![0, 2, 3, 3], 3, 2).expect("prefix expected")
        );
        assert!(PartedIndex::derive_from_slice(&symbols, 5).is_none());
    }

    #[test]
    fn parted_index_roundtrip_and_corruption() {
        use crate::error::Error;
        let dir = tempfile::tempdir().expect("tempdir");
        // sym 0: rows 0..2, sym 1: empty, sym 2: rows 2..2, NULL: 2..3
        let pi = PartedIndex {
            offsets: vec![0, 2, 2, 2, 3],
            body_rows: 3,
            num_symbols: 3,
            source_crc: None,
            content_hash: 0,
        };
        assert_eq!(pi.slice(0), 0..2);
        assert_eq!(pi.slice(1), 2..2); // empty slice at the shared boundary
        assert_eq!(pi.null_slice(), 2..3);
        pi.save(dir.path(), "sym").expect("save");
        let loaded = PartedIndex::load(dir.path(), "sym")
            .expect("load")
            .expect("present");
        assert_eq!(loaded, pi);
        assert_eq!(loaded.slices_for(&[0, 9, 2]), vec![0..2, 0..0, 2..2]);
        // Missing file -> Ok(None).
        assert!(PartedIndex::load(dir.path(), "nope").expect("ok").is_none());
        let path = PartedIndex::file_path(dir.path(), "sym");
        let bytes = std::fs::read(&path).expect("read parted");
        // Truncated -> CorruptColumnFile, never panic.
        std::fs::write(&path, &bytes[..bytes.len() - 4]).expect("write");
        assert!(matches!(
            PartedIndex::load(dir.path(), "sym"),
            Err(Error::CorruptColumnFile(_))
        ));
        // Bad magic -> corrupt.
        let mut bad = bytes.clone();
        bad[0] = b'X';
        std::fs::write(&path, &bad).expect("write");
        assert!(matches!(
            PartedIndex::load(dir.path(), "sym"),
            Err(Error::CorruptColumnFile(_))
        ));
        // Non-monotone offsets -> corrupt.
        let mut bad2 = bytes.clone();
        let at = PARTED_HEADER_LEN + 8;
        bad2[at..at + 8].copy_from_slice(&999u64.to_le_bytes());
        std::fs::write(&path, &bad2).expect("write");
        assert!(matches!(
            PartedIndex::load(dir.path(), "sym"),
            Err(Error::CorruptColumnFile(_))
        ));
    }

    #[test]
    fn group_index_mmap_loaded_extended_matches_build() {
        let dir = tempfile::tempdir().expect("tempdir");
        let head = [3u32, 1, 3, 3, 1];
        let tail = [2u32, 3, 1];
        GroupIndex::build(&head)
            .expect("build")
            .save(dir.path(), "sym")
            .expect("save");
        let loaded = GroupIndex::load(dir.path(), "sym", head.len()).expect("load");
        assert!(matches!(loaded.positions, PosStorage::Mapped { .. }));
        let ext = loaded.extended(&tail, head.len()).expect("extended");
        let mut whole = head.to_vec();
        whole.extend_from_slice(&tail);
        let reference = GroupIndex::build(&whole).expect("build");
        for s in 0..5u32 {
            assert_eq!(ext.positions(s), reference.positions(s), "symbol {s}");
        }
        assert_eq!(ext.null_positions(), reference.null_positions());
    }

    /// F-13: position conversion must error at the 2^32 boundary
    /// instead of truncating.
    #[test]
    fn f13_checked_position_boundary() {
        assert_eq!(checked_position(0).expect("zero"), 0);
        assert_eq!(checked_position(u32::MAX as usize).expect("max"), u32::MAX);
        assert!(
            checked_position(u32::MAX as usize + 1).is_err(),
            "one past the u32 position range must error"
        );
    }

    #[test]
    fn attrs_roundtrip() {
        let mut flags = BTreeMap::new();
        flags.insert("ts".to_string(), true);
        flags.insert("ts2".to_string(), false);
        let text = format_attrs(&flags);
        let parsed = parse_attrs(&text);
        assert_eq!(parsed.get("ts"), Some(&true));
        assert_eq!(parsed.get("ts2"), Some(&false));
        assert!(parse_attrs("# comment\n\n").is_empty());
    }
}
