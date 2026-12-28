use super::*;

// ---------------------------------------------------------------------------
// Standalone COPY journals (design §2.2/§2.4 step 3): `<root>/.tx/copy-<txid>`,
// length+CRC framed append records. A torn tail (short frame or CRC
// mismatch) parses as absent — the whole record is the atomic unit.
// ---------------------------------------------------------------------------

const JOURNAL_FRAME_MAX: usize = 16 * 1024 * 1024;

struct JournalReader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> JournalReader<'a> {
    pub(super) fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len().saturating_sub(self.pos) < n {
            return None;
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Some(s)
    }
    pub(super) fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    pub(super) fn u32(&mut self) -> Option<u32> {
        let b = self.take(4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(super) fn u64(&mut self) -> Option<u64> {
        let b = self.take(8)?;
        Some(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(super) fn i64(&mut self) -> Option<i64> {
        let b = self.take(8)?;
        Some(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).ok()
    }
    fn done(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// One parsed standalone COPY journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CopyJournalRecord {
    Begin {
        txid: u64,
        table: String,
        schema_version: u64,
    },
    Touch {
        txid: u64,
        date: crate::types::Date,
        /// Placement tag (0=InPlace, 1=NewPartition, 2=Segment).
        placement: u8,
        start_row: u64,
    },
    Commit {
        txid: u64,
        table: String,
        schema_version: u64,
        /// (date, placement tag, start_row, row_count)
        partitions: Vec<(crate::types::Date, u8, u64, u64)>,
    },
}

#[allow(dead_code)] // used by `tx::CopyJournal` (A3 frontend)
pub(crate) fn journal_encode_begin(txid: u64, table: &str, schema_version: u64) -> Vec<u8> {
    let mut out = vec![1u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_touch(
    txid: u64,
    date: crate::types::Date,
    placement: u8,
    start_row: u64,
) -> Vec<u8> {
    let mut out = vec![2u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, &date.to_string());
    out.push(placement);
    jw_u64(&mut out, start_row);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    partitions: &[(crate::types::Date, u8, u64, u64)],
) -> Vec<u8> {
    let mut out = vec![3u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_u32(&mut out, partitions.len() as u32);
    for (date, placement, start_row, row_count) in partitions {
        jw_str(&mut out, &date.to_string());
        out.push(*placement);
        jw_u64(&mut out, *start_row);
        jw_u64(&mut out, *row_count);
    }
    out
}

fn journal_decode_record(payload: &[u8]) -> Option<CopyJournalRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    let rec = match r.u8()? {
        1 => CopyJournalRecord::Begin {
            txid: r.u64()?,
            table: r.string()?,
            schema_version: r.u64()?,
        },
        2 => {
            let txid = r.u64()?;
            let date_s = r.string()?;
            let date = crate::types::Date::parse(&date_s).ok()?;
            let placement = r.u8()?;
            if placement > 2 {
                return None;
            }
            let start_row = r.u64()?;
            CopyJournalRecord::Touch {
                txid,
                date,
                placement,
                start_row,
            }
        }
        3 => {
            let txid = r.u64()?;
            let table = r.string()?;
            let schema_version = r.u64()?;
            let count = r.u32()? as usize;
            if count > 100_000
                || count
                    .checked_mul(21)
                    .is_none_or(|need| need > payload.len())
            {
                return None;
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date_s = r.string()?;
                let date = crate::types::Date::parse(&date_s).ok()?;
                let placement = r.u8()?;
                if placement > 2 {
                    return None;
                }
                let start_row = r.u64()?;
                let row_count = r.u64()?;
                partitions.push((date, placement, start_row, row_count));
            }
            CopyJournalRecord::Commit {
                txid,
                table,
                schema_version,
                partitions,
            }
        }
        _ => return None,
    };
    if r.done() {
        Some(rec)
    } else {
        None
    }
}

/// Append one framed journal record (`[len u32][crc32c u32][payload]`)
/// without syncing — callers fsync per the durability cadence
/// (BEGIN before first touch chunk, COMMIT after column fsyncs).
#[allow(dead_code)]
pub(crate) fn journal_append_record(file: &mut File, payload: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut frame = Vec::with_capacity(payload.len() + 8);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32c_fast(payload).to_le_bytes());
    frame.extend_from_slice(payload);
    file.write_all(&frame)?;
    Ok(())
}

/// Read the first complete framed journal record's payload (the
/// standalone `TxDmlCommit` journal uses one self-contained frame).
/// Torn/bad or CRC-mismatched frames return `None`.
pub(crate) fn journal_first_payload(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < 8 {
        return None;
    }
    let len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let crc = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    if len > JOURNAL_FRAME_MAX {
        return None;
    }
    let end = 8usize.checked_add(len)?;
    if end > bytes.len() {
        return None;
    }
    let payload = &bytes[8..end];
    if crc32c_fast(payload) != crc {
        return None;
    }
    Some(payload)
}

/// Parse framed journal bytes, stopping at the first torn/bad frame
/// (a torn COMMIT parses as absent — design §2.2 rule).
pub(crate) fn journal_parse(bytes: &[u8]) -> Vec<CopyJournalRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

/// One partition entry of a standalone DELETE commit journal
/// (design §6.2 step 3): the partition date plus the full
/// [`DeletedPointer`] its roll-forward must publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteJournalPartition {
    pub(crate) date: crate::types::Date,
    pub(crate) pointer: DeletedPointer,
}

/// Parsed standalone DELETE COMMIT journal record (design §6.2):
/// the durable point of no return for one DELETE statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteCommitRecord {
    pub(crate) txid: u64,
    pub(crate) table: String,
    pub(crate) schema_version: u64,
    pub(crate) now_ns: i64,
    pub(crate) partitions: Vec<DeleteJournalPartition>,
}

/// Encode one DELETE COMMIT journal payload (kind `1`): header
/// `(txid, table, schema_version, now_ns, partition_count)` then per
/// partition `(date, gen_name, layout_epoch, body_rows, parted_crc,
/// body_crc, snapshot_end, deleted_count, bitmap_len, crc32c)`.
/// The journal *writer* is driven by the task-5 executor; task 3
/// lands the reader + this encoder for recovery tests.
#[allow(dead_code)] // driven by the task-5 executor / recovery tests
pub(crate) fn journal_encode_delete_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    now_ns: i64,
    partitions: &[DeleteJournalPartition],
) -> Vec<u8> {
    let mut out = vec![1u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_i64(&mut out, now_ns);
    jw_u32(&mut out, partitions.len() as u32);
    for part in partitions {
        jw_str(&mut out, &part.date.to_string());
        jw_str(&mut out, &part.pointer.gen_name);
        jw_u64(&mut out, part.pointer.layout.epoch);
        jw_u64(&mut out, part.pointer.layout.body_rows);
        jw_u32(&mut out, part.pointer.layout.parted_crc);
        jw_u32(&mut out, part.pointer.layout.body_crc);
        jw_u64(&mut out, part.pointer.snapshot_end);
        jw_u64(&mut out, part.pointer.deleted_count);
        jw_u64(&mut out, part.pointer.bitmap_len);
        jw_u32(&mut out, part.pointer.crc32c);
    }
    out
}

fn journal_decode_delete_record(payload: &[u8]) -> Option<DeleteCommitRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    if r.u8()? != 1 {
        return None;
    }
    let txid = r.u64()?;
    let table = r.string()?;
    let schema_version = r.u64()?;
    let now_ns = r.i64()?;
    let count = r.u32()? as usize;
    // Smallest possible entry: two length-prefixed strings (date +
    // gen_name) plus the fixed-width pointer fields.
    if count > 100_000
        || count
            .checked_mul(60)
            .is_none_or(|need| need > payload.len())
    {
        return None;
    }
    let mut partitions = Vec::with_capacity(count);
    for _ in 0..count {
        let date_s = r.string()?;
        let date = crate::types::Date::parse(&date_s).ok()?;
        let gen_name = r.string()?;
        let epoch = r.u64()?;
        let body_rows = r.u64()?;
        let parted_crc = r.u32()?;
        let body_crc = r.u32()?;
        let snapshot_end = r.u64()?;
        let deleted_count = r.u64()?;
        let bitmap_len = r.u64()?;
        let crc32c = r.u32()?;
        partitions.push(DeleteJournalPartition {
            date,
            pointer: DeletedPointer {
                txid,
                gen_name,
                layout: LayoutDesc {
                    epoch,
                    body_rows,
                    parted_crc,
                    body_crc,
                    codec_crc: 0,
                },
                snapshot_end,
                deleted_count,
                bitmap_len,
                crc32c,
            },
        });
    }
    if r.done() {
        Some(DeleteCommitRecord {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        })
    } else {
        None
    }
}

/// Parse framed DELETE-journal bytes, stopping at the first torn or
/// bad frame (a torn COMMIT parses as absent, exactly like COPY
/// journals).
pub(crate) fn journal_parse_delete(bytes: &[u8]) -> Vec<DeleteCommitRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_delete_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

fn journal_partition_schema(
    roots: &[PathBuf],
    table: &str,
    date: crate::types::Date,
    expected_version: u64,
) -> Result<Vec<ColumnDef>> {
    Ok(journal_partition_schema_full(roots, table, date, expected_version)?.0)
}

/// Full journal-recovery schema resolution (issue #317). Segment
/// landing no longer writes the partition `.schema` (issue #303:
/// metadata is written at commit publish, not at land), so a
/// committed journal's brand-new partition may have no `.schema` of
/// its own yet. The schema used to roll a COMMIT forward must be
/// the one whose version EQUALS the journal COMMIT's
/// `schema_version`, never a lexicographically-first neighbour:
///
/// 1. fast path: the target partition itself, when it already holds
///    a readable `.schema` at that version;
/// 2. every real partition of the same table under every tier root
///    (hot/warm/cold), in root order then ascending date;
/// 3. the table-level schema record — the `1970.01.01` schema-stamp
///    sentinel partition `CREATE TABLE` materialises and `ALTER`
///    stamps first — again only at the exact version.
///
/// No match anywhere is a loud refusal: the caller leaves the
/// journal and staged files in place instead of publishing the
/// committed bytes under a different version's schema.
fn journal_partition_schema_full(
    roots: &[PathBuf],
    table: &str,
    date: crate::types::Date,
    expected_version: u64,
) -> Result<(Vec<ColumnDef>, u64, u64)> {
    fn readable_matching(
        path: &Path,
        table: &str,
        expected_version: u64,
    ) -> Option<(Vec<ColumnDef>, u64, u64)> {
        let parsed = crate::types::read_schema_file_full(path).ok()?;
        if parsed.version != expected_version {
            return None;
        }
        let table_id = parsed
            .table_id
            .unwrap_or_else(|| crate::types::stable_table_id(table));
        Some((parsed.columns, table_id, parsed.version))
    }
    // Fast path: the journal root's own target partition.
    if let Some(root) = roots.first() {
        let path = crate::tiering::date_root_on_disk(root, date)?
            .join(table)
            .join(".schema");
        if let Some(found) = readable_matching(&path, table, expected_version) {
            return Ok(found);
        }
    }
    // Every tier root, real partitions in ascending date order. The
    // schema-stamp sentinel is the table-level record (step 3), not
    // a real partition, so it is skipped here.
    for root in roots {
        let mut date_dirs: Vec<PathBuf> = Vec::new();
        if let Ok(entries) = fs::read_dir(root) {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Ok(dir_date) = crate::types::Date::parse(&name) else {
                    continue;
                };
                if crate::tiering::is_schema_stamp_date(dir_date) {
                    continue;
                }
                if entry.path().is_dir() {
                    date_dirs.push(entry.path());
                }
            }
        }
        date_dirs.sort();
        for dir in date_dirs {
            let candidate = dir.join(table).join(".schema");
            if let Some(found) = readable_matching(&candidate, table, expected_version) {
                return Ok(found);
            }
        }
    }
    // Table-level schema record: the schema-stamp sentinel partition.
    for root in roots {
        let candidate = root.join("1970.01.01").join(table).join(".schema");
        if let Some(found) = readable_matching(&candidate, table, expected_version) {
            return Ok(found);
        }
    }
    Err(Error::CorruptColumnFile(format!(
        "no partition schema for table {table:?} at journal schema_version \
         {expected_version} in any tier root (refusing to roll forward with \
         a different version)"
    )))
}

/// Standalone COPY journal recovery (design §2.4 step 3), run by
/// `Database::recover_all` after per-partition min-length recovery
/// and before generation cleanup: journals are processed in txid
/// (creation) order. `COMMIT` journals roll forward per placement
/// (a short fsynced staging is a hard open error); `BEGIN`-only
/// journals truncate in-place tails to their recorded starts and
/// delete staging. Every processed journal file is deleted last.
///
/// The single-root entry point also discovers the other tier roots
/// from the persisted `<root>/.tiers` record, so schema resolution
/// (issue #317) searches every tier even when only the journal's
/// own root is handed in.
#[cfg(test)]
pub(crate) fn recover_copy_journals(root: &Path) -> Result<()> {
    let mut roots = vec![root.to_path_buf()];
    for (_, tier_root) in crate::tiering::load_persisted_tiers(root) {
        if !roots.contains(&tier_root) {
            roots.push(tier_root);
        }
    }
    recover_copy_journals_with_roots(root, &roots)
}

/// [`recover_copy_journals`] with the caller's known tier roots
/// (issue #317): the journal lives under `root`, but the schema at
/// the COMMIT's `schema_version` may hold only in another tier.
/// `root` is searched first (the fast path), then the rest of
/// `all_roots` in order.
pub(crate) fn recover_copy_journals_with_roots(root: &Path, all_roots: &[PathBuf]) -> Result<()> {
    let mut roots = vec![root.to_path_buf()];
    for tier_root in all_roots {
        if !roots.contains(tier_root) {
            roots.push(tier_root.clone());
        }
    }
    let tx_dir = root.join(".tx");
    let Ok(entries) = fs::read_dir(&tx_dir) else {
        return Ok(());
    };
    let entries: Vec<_> = entries.flatten().collect();
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    // Multi-table commit groups (explicit transactions): a journal
    // listed in a group INTENT without its DECIDED marker is
    // discarded even if its journal COMMIT reached disk — only the
    // decided marker publishes the group, all-or-nothing. Ungrouped
    // (COPY) journals decide by their own COMMIT record as before.
    let mut undecided_txids: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut decided_txids: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut group_files: Vec<PathBuf> = Vec::new();
    for entry in &entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name.strip_prefix("copy-") {
            if let Ok(txid) = rest.parse::<u64>() {
                journals.push((txid, entry.path()));
            }
        } else if let Some(rest) = name.strip_prefix("txg-") {
            let (decided, gid_text) = match rest.strip_suffix(".decided") {
                Some(gid) => (true, gid),
                None => (false, rest),
            };
            if gid_text.parse::<u64>().is_err() {
                continue;
            }
            group_files.push(entry.path());
            if let Ok(content) = fs::read_to_string(entry.path()) {
                for line in content.lines() {
                    if let Ok(txid) = line.trim().parse::<u64>() {
                        if decided {
                            decided_txids.insert(txid);
                        } else {
                            undecided_txids.insert(txid);
                        }
                    }
                }
            }
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    // #514 round 3: set when a journal is skipped because a target
    // sits under a locked nested root; group decision files are
    // then preserved too (they still describe the skipped journal).
    let mut any_journal_skipped = false;
    for (txid, path) in journals {
        let bytes = fs::read(&path)?;
        let records = journal_parse(&bytes);
        let mine: Vec<&CopyJournalRecord> = records
            .iter()
            .filter(|r| match r {
                CopyJournalRecord::Begin { txid: t, .. }
                | CopyJournalRecord::Touch { txid: t, .. }
                | CopyJournalRecord::Commit { txid: t, .. } => *t == txid,
            })
            .collect();
        let begin = mine.iter().find_map(|r| match r {
            CopyJournalRecord::Begin {
                table,
                schema_version,
                ..
            } => Some((table.clone(), *schema_version)),
            _ => None,
        });
        // A grouped journal whose group never decided is discarded
        // (BEGIN-only path below) even if its COMMIT landed; a
        // decided group's journals roll forward on their COMMITs.
        let grouped_undecided = undecided_txids.contains(&txid) && !decided_txids.contains(&txid);
        let commit = if grouped_undecided {
            None
        } else {
            mine.iter().find_map(|r| match r {
                CopyJournalRecord::Commit {
                    schema_version,
                    partitions,
                    ..
                } => Some((*schema_version, partitions.clone())),
                _ => None,
            })
        };
        // #514 round 3: never roll forward / truncate / delete
        // staging for a partition under a locked nested root
        // inside this journal's root (locked date dir, locked
        // intermediate, or locked partition). Skip the journal
        // and preserve the file for its rightful owner.
        {
            let mut locked_target = false;
            if let Some((table, _)) = &begin {
                let mut dates: Vec<crate::types::Date> = Vec::new();
                if let Some((_, parts)) = &commit {
                    dates.extend(parts.iter().map(|p| p.0));
                }
                for rec in &mine {
                    if let CopyJournalRecord::Touch { date, .. } = rec {
                        dates.push(*date);
                    }
                }
                for date in dates {
                    if let Ok(base) = crate::tiering::date_root_on_disk(root, date) {
                        if has_locked_intermediate_below(&base.join(table), &base) {
                            locked_target = true;
                            break;
                        }
                    }
                }
            }
            if locked_target {
                any_journal_skipped = true;
                continue;
            }
        }
        if let (Some((table, _ver)), Some((commit_version, parts))) =
            (begin.clone(), commit.clone())
        {
            // Roll forward (design §2.4 step 3, COMMIT).
            for (date, placement, start_row, row_count) in &parts {
                let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                // Issue #317: resolve the schema at the COMMIT's
                // version across every tier root. No match refuses
                // loudly here, before any mutation of this
                // partition, leaving the journal (deleted only at
                // the end of a successful pass) and staged files in
                // place for the operator.
                let (schema, table_id, version) =
                    journal_partition_schema_full(&roots, &table, *date, commit_version).map_err(
                        |e| {
                            Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} \
                                 schema_version {commit_version}): \
                                 cannot roll forward, partition schema unreadable: {e}"
                            ))
                        },
                    )?;
                match placement {
                    0 => {
                        // InPlace: columns were fsynced before the
                        // COMMIT record; verify lengths, then the
                        // map derives from physical at open.
                        let end = start_row.saturating_add(*row_count);
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < end {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} InPlace): \
                                 physical rows {phys} < committed end {end} \
                                 (fsynced columns short — external damage)"
                            )));
                        }
                        if phys > end {
                            truncate_partition_tail(&part_root, &schema, end)?;
                        }
                    }
                    1 => {
                        let rows = publish_new_partition(&part_root, txid, &schema, *row_count)?;
                        if rows as u64 != *row_count {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} \
                                 NewPartition): live rows {rows} != committed {row_count}"
                            )));
                        }
                    }
                    _ => {
                        // Segment: merge-append at the recorded
                        // start (redo truncates + re-copies).
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < *start_row {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} Segment): \
                                 physical rows {phys} < merge start {start_row}"
                            )));
                        }
                        // Idempotent-complete: physical rows already
                        // at the merged end AND no segment files left
                        // mean the merge finished, its sync completed
                        // and staging was deleted before the crash
                        // (journal deletion is last) — re-merging
                        // would demand segment files that no longer
                        // exist. Token/commit-lock discipline means
                        // phys == end is reachable only via this
                        // transaction's own merge. When segments
                        // remain (standalone deferred sync had not
                        // finished), re-merge in place: overwrites
                        // `[start, end)` idempotently, preserves any
                        // INSERT tail beyond `end`, and syncs.
                        let segments_remain = schema
                            .iter()
                            .any(|def| part_root.join(seg_file_name(txid, &def.name)).exists());
                        if phys != start_row.saturating_add(*row_count) || segments_remain {
                            // Segment landing writes no `.schema`
                            // (#303); the commit roll-forward is the
                            // publish point, so write it (when missing)
                            // before the merge creates live files.
                            let schema_path = part_root.join(".schema");
                            if crate::types::schema_file_is_empty(&schema_path)
                                || !schema_path.exists()
                            {
                                crate::types::write_schema_file_with_header(
                                    &schema_path,
                                    &schema,
                                    table_id,
                                    version,
                                )?;
                            }
                            merge_segment_into_live(
                                &part_root,
                                &schema,
                                txid,
                                *start_row,
                                *row_count,
                                true,
                                &mut || Ok(()),
                            )?;
                        }
                    }
                }
                delete_tx_staging_in_partition(&part_root, txid);
            }
        } else if let Some((table, begin_version)) = begin {
            // BEGIN only: truncate in-place tails to recorded
            // starts (token exclusivity bounds the cut, §2.3
            // rule (b)), delete staging.
            for rec in &mine {
                if let CopyJournalRecord::Touch {
                    date,
                    placement: 0,
                    start_row,
                    ..
                } = rec
                {
                    let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                    if part_root.is_dir() {
                        if let Ok(schema) =
                            journal_partition_schema(&roots, &table, *date, begin_version)
                        {
                            truncate_partition_tail(&part_root, &schema, *start_row)?;
                        }
                    }
                }
            }
            for rec in &mine {
                if let CopyJournalRecord::Touch { date, .. } = rec {
                    let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                    delete_tx_staging_in_partition(&part_root, txid);
                }
            }
        }
        // The transaction is resolved by recovery either way.
        // Journal deleted last (after its roll-forward/truncation),
        // so a crash mid-recovery replays the same steps idempotently.
        let _ = fs::remove_file(&path);
    }
    // Group decision files are spent once every grouped journal is
    // resolved above (a crash before this point replays the same
    // roll-forward/discard idempotently).
    // #514 round 3: preserve group files while any grouped journal
    // was skipped for a locked nested target (see above).
    if !any_journal_skipped {
        for path in &group_files {
            let _ = fs::remove_file(path);
        }
        if !group_files.is_empty() {
            sync_dir_best_effort(&tx_dir);
        }
    }
    Ok(())
}

pub(super) fn validate_delete_journal_bitmap(
    partition_root: &Path,
    pointer: &DeletedPointer,
) -> Result<()> {
    let corrupt = |what: String| {
        Err(deleted_corrupt(format!(
            "DELETE journal tx {} in {}: {what}",
            pointer.txid,
            partition_root.display()
        )))
    };
    if pointer.bitmap_len == 0 {
        if pointer.crc32c != 0 {
            return corrupt(format!("whole-mode crc {:#010x} != 0", pointer.crc32c));
        }
        if pointer.deleted_count != pointer.snapshot_end {
            return corrupt(format!(
                "whole-mode deleted_count {} != snapshot_end {}",
                pointer.deleted_count, pointer.snapshot_end
            ));
        }
        return Ok(());
    }
    let path = pointer.bitmap_path(partition_root);
    // #435 round 2: a crash after the journal fsync but before the
    // publisher's rename (rename now runs in the brief writer-guard
    // window before the flip) leaves the staged bitmap in place;
    // complete the rename before validating, idempotently.
    if !path.is_file()
        && partition_root
            .join(deleted_bitmap_staging_name(pointer.txid))
            .is_file()
    {
        rename_staged_deleted_bitmap(partition_root, pointer.txid)?;
    }
    let bytes = fs::read(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            deleted_corrupt(format!(
                "DELETE journal tx {} in {}: bitmap file {} missing for committed pointer",
                pointer.txid,
                partition_root.display(),
                deleted_bitmap_file_name(pointer.txid)
            ))
        } else {
            Error::Io(e)
        }
    })?;
    if bytes.len() as u64 != pointer.bitmap_len {
        return corrupt(format!(
            "bitmap file length {} != journal bitmap_len {}",
            bytes.len(),
            pointer.bitmap_len
        ));
    }
    let computed_crc = crc32c_fast(&bytes);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "bitmap CRC {computed_crc:#010x} != journal bitmap crc {:#010x}",
            pointer.crc32c
        ));
    }
    // Length/CRC agree; also pin popcount + padding against the
    // journal's snapshot_end/deleted_count before flipping anything.
    let checked = DeletedBitmap::from_bytes(bytes, pointer.snapshot_end as usize).map_err(|e| {
        deleted_corrupt(format!(
            "DELETE journal tx {} in {}: {e}",
            pointer.txid,
            partition_root.display()
        ))
    })?;
    if checked.popcount() as u64 != pointer.deleted_count {
        return corrupt(format!(
            "bitmap popcount {} != journal deleted_count {}",
            checked.popcount(),
            pointer.deleted_count
        ));
    }
    Ok(())
}

/// One partition entry of a standalone UPDATE commit journal
/// (UPDATE design §4.2): the partition date plus the full
/// [`UpdatedPointer`] its roll-forward must publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateJournalPartition {
    pub(crate) date: crate::types::Date,
    pub(crate) pointer: UpdatedPointer,
}

/// Parsed standalone UPDATE COMMIT journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateCommitRecord {
    pub(crate) txid: u64,
    pub(crate) table: String,
    pub(crate) schema_version: u64,
    pub(crate) now_ns: i64,
    pub(crate) partitions: Vec<UpdateJournalPartition>,
}

/// Encode one UPDATE COMMIT journal payload (kind `2`): header
/// `(txid, table, schema_version, now_ns, partition_count)` then per
/// partition `(date, gen_name, layout_epoch, body_rows, parted_crc,
/// body_crc, codec_crc, snapshot_end, patch_count, file_len, crc32c)`.
pub(crate) fn journal_encode_update_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    now_ns: i64,
    partitions: &[UpdateJournalPartition],
) -> Vec<u8> {
    let mut out = vec![2u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_i64(&mut out, now_ns);
    jw_u32(&mut out, partitions.len() as u32);
    for part in partitions {
        jw_str(&mut out, &part.date.to_string());
        jw_str(&mut out, &part.pointer.gen_name);
        jw_u64(&mut out, part.pointer.layout.epoch);
        jw_u64(&mut out, part.pointer.layout.body_rows);
        jw_u32(&mut out, part.pointer.layout.parted_crc);
        jw_u32(&mut out, part.pointer.layout.body_crc);
        jw_u32(&mut out, part.pointer.layout.codec_crc);
        jw_u64(&mut out, part.pointer.snapshot_end);
        jw_u64(&mut out, part.pointer.patch_count);
        jw_u64(&mut out, part.pointer.file_len);
        jw_u32(&mut out, part.pointer.crc32c);
    }
    out
}

fn journal_decode_update_record(payload: &[u8]) -> Option<UpdateCommitRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    if r.u8()? != 2 {
        return None;
    }
    let txid = r.u64()?;
    let table = r.string()?;
    let schema_version = r.u64()?;
    let now_ns = r.i64()?;
    let count = r.u32()? as usize;
    if count > 100_000
        || count
            .checked_mul(64)
            .is_none_or(|need| need > payload.len())
    {
        return None;
    }
    let mut partitions = Vec::with_capacity(count);
    for _ in 0..count {
        let date_s = r.string()?;
        let date = crate::types::Date::parse(&date_s).ok()?;
        let gen_name = r.string()?;
        let epoch = r.u64()?;
        let body_rows = r.u64()?;
        let parted_crc = r.u32()?;
        let body_crc = r.u32()?;
        let codec_crc = r.u32()?;
        let snapshot_end = r.u64()?;
        let patch_count = r.u64()?;
        let file_len = r.u64()?;
        let crc32c = r.u32()?;
        partitions.push(UpdateJournalPartition {
            date,
            pointer: UpdatedPointer {
                txid,
                gen_name,
                layout: LayoutDesc {
                    epoch,
                    body_rows,
                    parted_crc,
                    body_crc,
                    codec_crc,
                },
                snapshot_end,
                patch_count,
                file_len,
                crc32c,
            },
        });
    }
    if r.done() {
        Some(UpdateCommitRecord {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        })
    } else {
        None
    }
}

/// Parse framed UPDATE-journal bytes, stopping at the first torn or
/// bad frame (a torn COMMIT parses as absent).
pub(crate) fn journal_parse_update(bytes: &[u8]) -> Vec<UpdateCommitRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_update_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

/// Verify one journal-referenced patch file (present, length + CRC
/// agree with the journal pointer) before roll-forward flips.
pub(super) fn validate_update_journal_patch(
    partition_root: &Path,
    pointer: &UpdatedPointer,
) -> Result<()> {
    let path = pointer.patch_path(partition_root);
    // #435 round 2: complete a crash-interrupted staged rename
    // (journal durable, rename not yet run) before validating.
    if !path.is_file()
        && partition_root
            .join(updated_patch_staging_name(pointer.txid))
            .is_file()
    {
        rename_staged_updated_patch_file(partition_root, pointer.txid)?;
    }
    let bytes = fs::read(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            updated_corrupt(format!(
                "UPDATE journal commit for tx {} references missing patch file {} \
                 (partition {})",
                pointer.txid,
                path.display(),
                partition_root.display()
            ))
        } else {
            Error::Io(e)
        }
    })?;
    if bytes.len() as u64 != pointer.file_len || crc32c_fast(&bytes) != pointer.crc32c {
        return Err(updated_corrupt(format!(
            "UPDATE journal commit for tx {} patch file {} length/CRC mismatch",
            pointer.txid,
            path.display()
        )));
    }
    Ok(())
}
