use super::*;

#[derive(Debug, Clone)]
pub struct LogRecord {
    pub seq: u64,
    pub term: u64,
    /// Proposing leader's node id (frame v3, issue #405). `0` only for
    /// manual mode, which has no u64 node id; Raft records carry the
    /// leader id from their `LogId`.
    pub leader: u64,
    pub kind: RecordKind,
}

impl LogRecord {
    pub fn new(seq: u64, term: u64, kind: RecordKind) -> Self {
        LogRecord {
            seq,
            term,
            leader: 0,
            kind,
        }
    }
    pub fn new_with_leader(seq: u64, term: u64, leader: u64, kind: RecordKind) -> Self {
        LogRecord {
            seq,
            term,
            leader,
            kind,
        }
    }
    pub fn kind_byte(&self) -> u8 {
        kind_byte_of(&self.kind)
    }
}

pub fn row_count_of(columns: &[ColumnData]) -> usize {
    columns.first().map_or(0, ColumnData::len)
}

/// Slice the trailing `keep` rows of every column (positional partial overlap).
pub fn slice_columns_tail(columns: &[ColumnData], skip: usize) -> Vec<ColumnData> {
    columns
        .iter()
        .map(|c| match c {
            ColumnData::Bool(v) => ColumnData::Bool(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Short(v) => ColumnData::Short(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Int(v) => ColumnData::Int(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Long(v) => ColumnData::Long(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Real(v) => ColumnData::Real(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Float(v) => ColumnData::Float(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Symbol(v) => ColumnData::Symbol(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::SymbolStr(v) => {
                ColumnData::SymbolStr(v.get(skip..).unwrap_or(&[]).to_vec())
            }
            ColumnData::Timestamp(v) => {
                ColumnData::Timestamp(v.get(skip..).unwrap_or(&[]).to_vec())
            }
            ColumnData::Numeric8(v) => ColumnData::Numeric8(v.get(skip..).unwrap_or(&[]).to_vec()),
            ColumnData::Numeric16(v) => {
                ColumnData::Numeric16(v.get(skip..).unwrap_or(&[]).to_vec())
            }
            ColumnData::NumericVar(v) => {
                ColumnData::NumericVar(v.get(skip..).unwrap_or(&[]).to_vec())
            }
            ColumnData::Uuid(v) => ColumnData::Uuid(v.get(skip..).unwrap_or(&[]).to_vec()),
        })
        .collect()
}
