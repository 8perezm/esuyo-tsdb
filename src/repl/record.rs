//! Logical WAL records and their payload encoding.
//!
//! Payloads are hand-rolled little-endian (see `docs/REPLICATION.md`):
//! strings are `u32` length-prefixed UTF-8, counts are `u32`, and an
//! `Append` carries `u32` row count followed by one typed vector per
//! schema column. Symbol columns travel as strings, never dictionary
//! indexes, so replicas intern in their own order-independent way.

use crate::error::{Error, Result};
use crate::types::{validate_name, validate_schema, ColumnData, ColumnDef, ColumnType, Date};

pub const KIND_NOOP: u8 = 1;
pub const KIND_TERM_START: u8 = 2;
pub const KIND_CREATE_TABLE: u8 = 3;
pub const KIND_DROP_TABLE: u8 = 4;
pub const KIND_APPEND: u8 = 5;
pub const KIND_CLOSE_PARTITION: u8 = 6;
/// Phase 5b: one whole statement as a single WAL record. The payload is
/// a `u32` entry count followed by per-entry `[kind u8][len u32][payload]`
/// sub-records (nested batches are rejected). One frame + one CRC for the
/// whole statement makes it crash-atomic in the log.
pub const KIND_BATCH: u8 = 7;
/// Phase 6 (Raft mode): an Openraft membership log entry, stored in the
/// WAL so the Raft log store can reconstruct it after a restart.
/// Payload is `[u32 len][serde_json(Membership) bytes]`. Applying it to
/// the column store is a no-op (membership is state-machine metadata,
/// tracked by `repl::raft`); it exists only as log content.
pub const KIND_RAFT_MEMBERSHIP: u8 = 8;
/// Phase 7a: seal one partition clustered by the table's `CLUSTER BY`
/// column (`SEAL TABLE t FOR DATE …`, auto-seal on newer partitions,
/// offline-converted tables replicated via snapshots). Payload is
/// `[table][date]` like `ClosePartition`. Deterministic + idempotent.
pub const KIND_SEAL_PARTITION: u8 = 9;

const TAG_BOOL: u8 = 0;
const TAG_LONG: u8 = 1;
const TAG_FLOAT: u8 = 2;
const TAG_SYMBOL_STR: u8 = 3;
const TAG_TIMESTAMP: u8 = 4;

#[derive(Debug, Clone)]
pub enum RecordKind {
    Noop,
    TermStart {
        term: u64,
    },
    CreateTable {
        name: String,
        schema: Vec<ColumnDef>,
        /// Phase 7a: optional `CLUSTER BY` symbol column. Encoded as
        /// a trailing `[flag u8][name]` after the schema; payloads
        /// without it (pre-7a logs) decode as `None`.
        cluster_by: Option<String>,
    },
    DropTable {
        name: String,
    },
    Append {
        table: String,
        date: Date,
        start_row: u64,
        columns: Vec<ColumnData>,
    },
    ClosePartition {
        table: String,
        date: Date,
    },
    /// Phase 7a: seal `date` of `table` clustered (see
    /// `crate::cluster`). Applied synchronously on every node;
    /// byte-identical results by construction.
    SealPartition {
        table: String,
        date: Date,
    },
    /// A whole statement (e.g. a multi-partition INSERT) as one atomic
    /// log record. Entries are applied entry-by-entry, idempotently,
    /// under one write lock on replay.
    Batch {
        entries: Vec<RecordKind>,
    },
    /// Openraft membership entry payload (Raft mode only).
    RaftMembership {
        bytes: Vec<u8>,
    },
}

#[derive(Debug, Clone)]
pub struct LogRecord {
    pub seq: u64,
    pub term: u64,
    pub kind: RecordKind,
}

impl LogRecord {
    pub fn new(seq: u64, term: u64, kind: RecordKind) -> Self {
        LogRecord { seq, term, kind }
    }
    pub fn kind_byte(&self) -> u8 {
        kind_byte_of(&self.kind)
    }
}

pub fn kind_byte_of(kind: &RecordKind) -> u8 {
    match kind {
        RecordKind::Noop => KIND_NOOP,
        RecordKind::TermStart { .. } => KIND_TERM_START,
        RecordKind::CreateTable { .. } => KIND_CREATE_TABLE,
        RecordKind::DropTable { .. } => KIND_DROP_TABLE,
        RecordKind::Append { .. } => KIND_APPEND,
        RecordKind::ClosePartition { .. } => KIND_CLOSE_PARTITION,
        RecordKind::SealPartition { .. } => KIND_SEAL_PARTITION,
        RecordKind::Batch { .. } => KIND_BATCH,
        RecordKind::RaftMembership { .. } => KIND_RAFT_MEMBERSHIP,
    }
}

fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

fn w_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}
fn w_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_str(out: &mut Vec<u8>, s: &str) {
    w_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(corrupt(format!(
                "payload truncated: need {n} bytes, have {}",
                self.remaining()
            )));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }
    fn string(&mut self) -> Result<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|e| corrupt(format!("invalid utf8 string: {e}")))
    }
    fn finish(&self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(corrupt(format!(
                "payload has {} trailing bytes",
                self.buf.len() - self.pos
            )));
        }
        Ok(())
    }
}

fn check_name(name: &str) -> Result<()> {
    validate_name(name).map_err(|_| corrupt(format!("invalid name in log record: {name:?}")))
}

pub fn row_count_of(columns: &[ColumnData]) -> usize {
    columns.first().map_or(0, ColumnData::len)
}

pub fn encode_payload(kind: &RecordKind) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match kind {
        RecordKind::Noop => {}
        RecordKind::TermStart { term } => w_u64(&mut out, *term),
        RecordKind::CreateTable {
            name,
            schema,
            cluster_by,
        } => {
            check_name(name)?;
            validate_schema(schema)
                .map_err(|e| corrupt(format!("invalid schema in CreateTable: {e}")))?;
            if let Some(col) = cluster_by {
                match schema.iter().find(|c| &c.name == col) {
                    Some(def) if def.ty == ColumnType::Symbol => {}
                    _ => {
                        return Err(corrupt(format!(
                            "CLUSTER BY column {col:?} is not a symbol column in schema"
                        )))
                    }
                }
            }
            w_str(&mut out, name);
            w_u32(&mut out, schema.len() as u32);
            for c in schema {
                w_str(&mut out, &c.name);
                w_u8(&mut out, type_tag(c.ty));
            }
            match cluster_by {
                None => w_u8(&mut out, 0),
                Some(col) => {
                    w_u8(&mut out, 1);
                    w_str(&mut out, col);
                }
            }
        }
        RecordKind::DropTable { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::Append {
            table,
            date,
            start_row,
            columns,
        } => {
            check_name(table)?;
            if columns.is_empty() {
                return Err(corrupt("Append with no columns"));
            }
            let rows = row_count_of(columns);
            for c in columns {
                if c.len() != rows {
                    return Err(corrupt("Append columns have unequal lengths"));
                }
            }
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_u64(&mut out, *start_row);
            w_u32(&mut out, rows as u32);
            w_u32(&mut out, columns.len() as u32);
            for col in columns {
                match col {
                    ColumnData::Bool(v) => {
                        w_u8(&mut out, TAG_BOOL);
                        for &b in v {
                            if b > 1 {
                                return Err(corrupt("bool value > 1"));
                            }
                            w_u8(&mut out, b);
                        }
                    }
                    ColumnData::Long(v) => {
                        w_u8(&mut out, TAG_LONG);
                        for &x in v {
                            w_i64(&mut out, x);
                        }
                    }
                    ColumnData::Float(v) => {
                        w_u8(&mut out, TAG_FLOAT);
                        for &x in v {
                            w_u64(&mut out, x.to_bits());
                        }
                    }
                    ColumnData::SymbolStr(v) => {
                        w_u8(&mut out, TAG_SYMBOL_STR);
                        for item in v {
                            match item {
                                None => w_u8(&mut out, 0),
                                Some(s) => {
                                    if s.contains('\n') || s.contains('\r') {
                                        return Err(corrupt("symbol contains newline"));
                                    }
                                    w_u8(&mut out, 1);
                                    w_str(&mut out, s);
                                }
                            }
                        }
                    }
                    ColumnData::Symbol(_) => {
                        return Err(corrupt(
                            "raw Symbol indexes cannot be logged; use SymbolStr",
                        ))
                    }
                    ColumnData::Timestamp(v) => {
                        w_u8(&mut out, TAG_TIMESTAMP);
                        for &x in v {
                            w_i64(&mut out, x);
                        }
                    }
                }
            }
        }
        RecordKind::ClosePartition { table, date } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
        }
        RecordKind::SealPartition { table, date } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
        }
        RecordKind::Batch { entries } => {
            if entries.is_empty() {
                return Err(corrupt("Batch with no entries"));
            }
            if entries.len() > 100_000 {
                return Err(corrupt("Batch with too many entries"));
            }
            w_u32(&mut out, entries.len() as u32);
            for entry in entries {
                if matches!(entry, RecordKind::Batch { .. }) {
                    return Err(corrupt("nested Batch entries are not allowed"));
                }
                if matches!(entry, RecordKind::RaftMembership { .. }) {
                    return Err(corrupt("RaftMembership inside Batch is not allowed"));
                }
                let sub = encode_payload(entry)?;
                w_u8(&mut out, kind_byte_of(entry));
                w_u32(&mut out, sub.len() as u32);
                out.extend_from_slice(&sub);
            }
        }
        RecordKind::RaftMembership { bytes } => {
            if bytes.len() > 16 * 1024 * 1024 {
                return Err(corrupt("RaftMembership payload too large"));
            }
            w_u32(&mut out, bytes.len() as u32);
            out.extend_from_slice(bytes);
        }
    }
    Ok(out)
}

fn type_tag(ty: ColumnType) -> u8 {
    match ty {
        ColumnType::Bool => TAG_BOOL,
        ColumnType::Long => TAG_LONG,
        ColumnType::Float => TAG_FLOAT,
        ColumnType::Symbol => TAG_SYMBOL_STR,
        ColumnType::Timestamp => TAG_TIMESTAMP,
    }
}
fn tag_type(tag: u8) -> Result<ColumnType> {
    Ok(match tag {
        TAG_BOOL => ColumnType::Bool,
        TAG_LONG => ColumnType::Long,
        TAG_FLOAT => ColumnType::Float,
        TAG_SYMBOL_STR => ColumnType::Symbol,
        TAG_TIMESTAMP => ColumnType::Timestamp,
        other => return Err(corrupt(format!("unknown column tag {other}"))),
    })
}

pub fn decode_payload(kind_byte: u8, payload: &[u8]) -> Result<RecordKind> {
    // WAL frame format version 2 sets bit 7 of the kind byte (see
    // `crate::repl::log`); version-1 frames leave it clear. Both decode.
    let kind_byte = kind_byte & 0x7F;
    let mut r = Reader::new(payload);
    let kind = match kind_byte {
        KIND_NOOP => RecordKind::Noop,
        KIND_TERM_START => RecordKind::TermStart { term: r.u64()? },
        KIND_CREATE_TABLE => {
            let name = r.string()?;
            check_name(&name)?;
            let n = r.u32()? as usize;
            if n == 0 || n > 4096 {
                return Err(corrupt(format!(
                    "CreateTable column count {n} out of range"
                )));
            }
            let mut schema = Vec::with_capacity(n);
            for _ in 0..n {
                let cname = r.string()?;
                let ty = tag_type(r.u8()?)?;
                let def = ColumnDef::new(cname, ty)
                    .map_err(|e| corrupt(format!("bad column def: {e}")))?;
                schema.push(def);
            }
            validate_schema(&schema).map_err(|e| corrupt(format!("invalid schema: {e}")))?;
            // Phase 7a trailing [flag][name]; absent on pre-7a logs.
            let cluster_by = if r.remaining() > 0 {
                match r.u8()? {
                    0 => None,
                    1 => {
                        let col = r.string()?;
                        match schema.iter().find(|c| c.name == col) {
                            Some(def) if def.ty == ColumnType::Symbol => Some(col),
                            _ => {
                                return Err(corrupt(format!(
                                    "CLUSTER BY column {col:?} is not a symbol column in schema"
                                )))
                            }
                        }
                    }
                    other => return Err(corrupt(format!("bad cluster flag {other}"))),
                }
            } else {
                None
            };
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
            }
        }
        KIND_DROP_TABLE => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropTable { name }
        }
        KIND_APPEND => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in Append: {date_s:?}")))?;
            let start_row = r.u64()?;
            let rows = r.u32()? as usize;
            let ncols = r.u32()? as usize;
            if ncols == 0 || ncols > 4096 {
                return Err(corrupt(format!("Append column count {ncols} out of range")));
            }
            // Finding 7: every column carries at least one byte per
            // row, so rows*ncols must fit the remaining payload
            // before any rows-sized allocation below.
            if rows
                .checked_mul(ncols)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "Append {rows} rows x {ncols} columns exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let tag = r.u8()?;
                // Per-tag minimum bytes/row must also fit what's left.
                let min_per_row = match tag {
                    TAG_LONG | TAG_FLOAT | TAG_TIMESTAMP => 8,
                    _ => 1,
                };
                if rows
                    .checked_mul(min_per_row)
                    .is_none_or(|need| need > r.remaining())
                {
                    return Err(corrupt(format!(
                        "Append column data for {rows} rows exceeds remaining payload {} bytes",
                        r.remaining()
                    )));
                }
                let col = match tag {
                    TAG_BOOL => {
                        let mut v = Vec::with_capacity(rows);
                        for _ in 0..rows {
                            let b = r.u8()?;
                            if b > 1 {
                                return Err(corrupt("bool value > 1 in log"));
                            }
                            v.push(b);
                        }
                        ColumnData::Bool(v)
                    }
                    TAG_LONG => {
                        let mut v = Vec::with_capacity(rows);
                        for _ in 0..rows {
                            v.push(r.i64()?);
                        }
                        ColumnData::Long(v)
                    }
                    TAG_FLOAT => {
                        let mut v = Vec::with_capacity(rows);
                        for _ in 0..rows {
                            v.push(f64::from_bits(r.u64()?));
                        }
                        ColumnData::Float(v)
                    }
                    TAG_TIMESTAMP => {
                        let mut v = Vec::with_capacity(rows);
                        for _ in 0..rows {
                            v.push(r.i64()?);
                        }
                        ColumnData::Timestamp(v)
                    }
                    TAG_SYMBOL_STR => {
                        // Vec<Option<String>> is 24 B/row against a
                        // 1 B/row wire minimum; reserve fallibly so
                        // an extreme record errors instead of aborting.
                        let mut v = Vec::new();
                        v.try_reserve(rows)
                            .map_err(|_| corrupt("Append symbol column allocation too large"))?;
                        for _ in 0..rows {
                            let present = r.u8()?;
                            if present == 0 {
                                v.push(None);
                            } else if present == 1 {
                                let s = r.string()?;
                                if s.contains('\n') || s.contains('\r') {
                                    return Err(corrupt("symbol contains newline in log"));
                                }
                                v.push(Some(s));
                            } else {
                                return Err(corrupt(format!("bad symbol presence byte {present}")));
                            }
                        }
                        ColumnData::SymbolStr(v)
                    }
                    other => return Err(corrupt(format!("unknown append column tag {other}"))),
                };
                columns.push(col);
            }
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            }
        }
        KIND_CLOSE_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in ClosePartition: {date_s:?}")))?;
            RecordKind::ClosePartition { table, date }
        }
        KIND_SEAL_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in SealPartition: {date_s:?}")))?;
            RecordKind::SealPartition { table, date }
        }
        KIND_BATCH => {
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!("Batch entry count {count} out of range")));
            }
            // Each entry needs at least 5 bytes (kind u8 + len u32).
            if count.checked_mul(5).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "Batch entry count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let sub_kind = r.u8()?;
                if sub_kind == KIND_BATCH {
                    return Err(corrupt("nested Batch entry in log record"));
                }
                let sub_len = r.u32()? as usize;
                let sub_payload = r.take(sub_len)?;
                let entry = decode_payload(sub_kind, sub_payload)?;
                entries.push(entry);
            }
            RecordKind::Batch { entries }
        }
        KIND_RAFT_MEMBERSHIP => {
            let len = r.u32()? as usize;
            if len > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RaftMembership payload length {len} out of range"
                )));
            }
            let bytes = r.take(len)?.to_vec();
            RecordKind::RaftMembership { bytes }
        }
        other => return Err(corrupt(format!("unknown record kind {other}"))),
    };
    r.finish()?;
    Ok(kind)
}

/// Slice the trailing `keep` rows of every column (positional partial overlap).
pub fn slice_columns_tail(columns: &[ColumnData], skip: usize) -> Vec<ColumnData> {
    columns
        .iter()
        .map(|c| match c {
            ColumnData::Bool(v) => ColumnData::Bool(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Long(v) => ColumnData::Long(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Float(v) => ColumnData::Float(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Symbol(v) => ColumnData::Symbol(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::SymbolStr(v) => {
                ColumnData::SymbolStr(v.get(skip..).unwrap_or(&[]).to_vec())
            }
            ColumnData::Timestamp(v) => {
                ColumnData::Timestamp(v.get(skip..).unwrap_or(&[]).to_vec())
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_decode_rejects_rows_beyond_payload() {
        // Regression (Finding 7): rows=u32::MAX in a tiny payload
        // used to attempt a 34 GiB Vec allocation and abort.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_str(&mut p, "2026.12.11");
        w_u64(&mut p, 0);
        w_u32(&mut p, u32::MAX);
        w_u32(&mut p, 1);
        p.push(TAG_LONG);
        assert!(decode_payload(KIND_APPEND, &p).is_err());
    }

    #[test]
    fn append_decode_rejects_rows_beyond_per_tag_payload() {
        // 100 rows fit the 1 B/row global check for one column but
        // not the 8 B/row a LONG column needs.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_str(&mut p, "2026.12.11");
        w_u64(&mut p, 0);
        w_u32(&mut p, 100);
        w_u32(&mut p, 1);
        p.push(TAG_LONG);
        p.extend_from_slice(&[0u8; 50]);
        assert!(decode_payload(KIND_APPEND, &p).is_err());
    }

    #[test]
    fn append_roundtrip_still_decodes() {
        let kind = RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.12.11").expect("date"),
            start_row: 0,
            columns: vec![ColumnData::Long(vec![1, 2, 3])],
        };
        let payload = encode_payload(&kind).expect("encode");
        match decode_payload(KIND_APPEND, &payload).expect("decode") {
            RecordKind::Append { columns, .. } => assert_eq!(columns.len(), 1),
            other => panic!("unexpected {other:?}"),
        }
    }
}
