use super::*;

/// One per-partition refresh watermark inside a
/// `MatViewPublish` record (kind 34): visible row count +
/// generation fingerprint at the refresh that produced the
/// published contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatViewWatermark {
    pub table: String,
    pub date: String,
    pub rows: u64,
    pub gen: u64,
}

/// Where a transaction's invisible bytes for one partition land
/// (design §2.1). Recorded per partition in `TX_CHUNK`/`TX_COMMIT`
/// so every follower and every restart lands bytes identically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxPlacement {
    /// Existing partition: bytes appended beyond the visible
    /// watermark in the live column files (token held — §2.5).
    InPlace,
    /// Partition had 0 visible rows: bytes land in a
    /// `.copy-tmp-<txid>` staging generation, renamed + flipped
    /// into place at commit.
    NewPartition,
    /// Contended partition: bytes land in `.seg-<txid>--<column>`
    /// segment files and merge-append at commit.
    Segment,
}

impl TxPlacement {
    pub fn tag(self) -> u8 {
        match self {
            TxPlacement::InPlace => 0,
            TxPlacement::NewPartition => 1,
            TxPlacement::Segment => 2,
        }
    }
    pub fn from_tag(tag: u8) -> Result<TxPlacement> {
        Ok(match tag {
            0 => TxPlacement::InPlace,
            1 => TxPlacement::NewPartition,
            2 => TxPlacement::Segment,
            other => return Err(corrupt(format!("unknown tx placement {other}"))),
        })
    }
}

/// Why a transaction exists (design §5.1). Only `Copy` exists until
/// Phase B adds schema-change transactions; unknown purpose bytes
/// are corruption at decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxPurpose {
    Copy,
}

impl TxPurpose {
    pub fn tag(self) -> u8 {
        match self {
            TxPurpose::Copy => 0,
        }
    }
    pub fn from_tag(tag: u8) -> Result<TxPurpose> {
        Ok(match tag {
            0 => TxPurpose::Copy,
            other => return Err(corrupt(format!("unknown tx purpose {other}"))),
        })
    }
}

/// One partition's slice of a `TX_CHUNK` (design §5.1).
#[derive(Debug, Clone)]
pub struct TxPartitionChunk {
    pub date: Date,
    pub placement: TxPlacement,
    /// Leader-allocated position (authoritative for `InPlace`:
    /// bytes land beyond the watermark at `start_row`; advisory
    /// for `Segment`/`NewPartition`, whose range is allocated at
    /// commit apply).
    pub start_row: u64,
    pub columns: Vec<ColumnData>,
}

/// One partition's slice of a `TX_COMMIT` (design §5.1).
#[derive(Debug, Clone)]
pub struct TxPartitionCommit {
    pub date: Date,
    pub placement: TxPlacement,
    /// Authoritative for `InPlace`; allocated at apply for
    /// `Segment`/`NewPartition` (the count is authoritative there).
    pub start_row: u64,
    pub row_count: u64,
}

/// One partition's successor tombstone state in a `DeleteCommit`
/// (DELETE design Appendix A). `bitmap` is the raw LSB-first packed
/// bitmap; empty means whole-partition mode (every row below
/// `snapshot_end` is deleted). `layout` is the descriptor the
/// positions are defined under and is checked by every applier before
/// a single bit lands (§8.4.5 fence); the generation name is deliberately
/// absent — each applier binds the pointer to its OWN live generation
/// (§4.2 local guard, never a cross-node identity).
#[derive(Debug, Clone)]
pub struct DeletePartitionCommit {
    pub date: Date,
    pub layout: LayoutDesc,
    pub snapshot_end: u64,
    pub deleted_count: u64,
    pub bitmap: Vec<u8>,
}

/// One partition's metadata in a chunked DELETE's `DeleteBegin` /
/// `DeleteCommitMarker` (the bitmap bytes themselves travel in
/// `DeleteChunk` records). `bitmap_len == 0` is whole-partition mode,
/// exactly as in [`DeletePartitionCommit`].
#[derive(Debug, Clone)]
pub struct DeletePartitionMeta {
    pub date: Date,
    pub layout: LayoutDesc,
    pub snapshot_end: u64,
    pub deleted_count: u64,
    pub bitmap_len: u64,
}

/// One patched column's successor sparse values in an `UpdateCommit`
/// (UPDATE design §7): strictly-increasing physical row positions
/// (under the partition layout) plus the replacement cells as one
/// [`ColumnData`] aligned with `positions`. Symbol columns ride as
/// `SymbolStr` so every applier interns into its own dictionary.
#[derive(Debug, Clone)]
pub struct UpdateColumnPatch {
    pub column: String,
    pub positions: Vec<u32>,
    pub values: ColumnData,
}

/// One partition's successor overlay in an `UpdateCommit`:
/// `layout` is fenced by every applier before a single cell lands.
#[derive(Debug, Clone)]
pub struct UpdatePartitionCommit {
    pub date: Date,
    pub layout: LayoutDesc,
    pub snapshot_end: u64,
    pub patches: Vec<UpdateColumnPatch>,
}

/// One partition's successor tombstone bitmap in a transactional
/// DML commit. Same shape as [`DeletePartitionCommit`].
#[derive(Debug, Clone)]
pub struct TxDmlDeletePartition {
    pub date: Date,
    pub layout: LayoutDesc,
    pub snapshot_end: u64,
    pub deleted_count: u64,
    pub bitmap: Vec<u8>,
}

/// Staged rows for one partition landed by a transactional DML
/// commit, at the leader-assigned physical `start_row`.
#[derive(Debug, Clone)]
pub struct TxDmlInsertPartition {
    pub date: Date,
    pub start_row: u64,
    pub columns: Vec<ColumnData>,
}

/// All disk effects of one explicit transaction on one table:
/// staged inserts plus sparse tombstone/update successors.
#[derive(Debug, Clone)]
pub struct TxDmlTableCommit {
    pub table: String,
    pub schema_version: u64,
    pub deletes: Vec<TxDmlDeletePartition>,
    pub updates: Vec<UpdatePartitionCommit>,
    pub inserts: Vec<TxDmlInsertPartition>,
}

/// One atomic explicit-transaction DML commit (kind 38): every
/// table's inserts, deletes, and updates commit and become visible
/// as a single unit across WAL replication and crash recovery.
#[derive(Debug, Clone)]
pub struct TxDmlCommit {
    pub txid: u64,
    pub now_ns: i64,
    pub tables: Vec<TxDmlTableCommit>,
}

/// One replayable schema-change operation inside an `ALTER_TABLE`
/// record (design §5.1). Rename-column / reorder / set-default carry
/// no data transform and therefore no op: they are derived from the
/// record's `final_schema` by column id at apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterOp {
    /// New column `id` appears in `final_schema`; fill existing rows
    /// from that column's default (or the type NULL sentinel).
    AddColumn { id: u32 },
    /// New column `id` with an expression default (`now()`, `random()`
    /// ...): fill existing rows by evaluating `expr` per row.
    AddColumnExprDefault { id: u32, expr: String },
    /// New column `id` with a GENERATED ALWAYS AS (...) STORED
    /// expression: compute existing rows by evaluating `expr` per row.
    AddColumnGenerated { id: u32, expr: String },
    /// Column `id` disappears from `final_schema`.
    DropColumn { id: u32 },
    /// Materialise `src_id`'s values into `dst_id` (COPY COLUMN).
    CopyColumn { dst_id: u32, src_id: u32 },
    /// Retype column `id`; `using_sql` is the USING expression text,
    /// `None` meaning the implicit cast rules of design §4.4.
    RetypeColumn { id: u32, using_sql: Option<String> },
    /// `Some(col_id)` sets the CLUSTER BY column, `None` clears it.
    SetClustered { col_id: Option<u32> },
    /// Mark column `id` as the sorted column (`SET SORTED`).
    SetSortedCol { id: u32 },
    /// Clear the sorted marker on column `id` (`DROP SORTED`).
    ClearSortedCol { id: u32 },
    /// Mark column `id` grouped (`SET GROUPED`).
    SetGrouped { id: u32 },
    /// Clear the grouped marker on column `id` (`DROP GROUPED`).
    ClearGrouped { id: u32 },
}
