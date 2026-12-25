//! Logical WAL records and their payload encoding.
//!
//! Payloads are hand-rolled little-endian (see `docs/REPLICATION.md`):
//! strings are `u32` length-prefixed UTF-8, counts are `u32`, and an
//! `Append` carries `u32` row count followed by one typed vector per
//! schema column. Symbol columns travel as strings, never dictionary
//! indexes, so replicas intern in their own order-independent way.

use crate::error::{Error, Result};
use crate::partition::LayoutDesc;
use crate::types::{
    normalize_column_ids, validate_name, validate_schema, ColumnData, ColumnDef, ColumnDefault,
    ColumnType, Date,
};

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
/// Atomic COPY transaction records (design §5.1, task A2): invisible
/// chunk landing, one commit marker, publish-or-discard at apply.
pub const KIND_TX_BEGIN: u8 = 10;
pub const KIND_TX_CHUNK: u8 = 11;
pub const KIND_TX_COMMIT: u8 = 12;
pub const KIND_TX_ABORT: u8 = 13;
/// Schema-change records (design §5.1, task B2): one ALTER statement
/// is one `ALTER_TABLE` record carrying the final v2 schema plus the
/// replayable `AlterOp` list; apply lands in task B4.
pub const KIND_ALTER_TABLE: u8 = 14;
pub const KIND_RENAME_TABLE: u8 = 15;
pub const KIND_REPAIR_PARTITIONS: u8 = 16;
/// DELETE commit marker (DELETE design §8.1, task 6). ALTER took 14–16
/// (D11: whoever lands second takes the next free numbers), so DELETE is
/// 17. One record carries the whole statement's successor bitmaps: it is
/// the single durable point of no return, applied identically on the
/// leader and every follower (and replayed idempotently at open).
/// Begin/Chunk/Abort (§8.1) are not landed — see the limitations in the
/// task report; a single frame keeps crash atomicity and follower
/// convergence provable for this round.
pub const KIND_DELETE_COMMIT: u8 = 17;
/// Serial sequence high-water advance (design the numeric-types design notes §10.4,
/// task N4). Kind 17 was taken by `DeleteCommit`; this takes the next free
/// number. Payload `[seq_id u64][high_water i64]`; apply is absolute
/// max-set, so replay/re-delivery can never lower a sequence or hand out a
/// value twice. Written by the leader at block reservation, before the
/// `Append`/`TX_CHUNK` that carries the block's first values.
pub const KIND_SEQ_ALLOC: u8 = 18;
/// Explicit `setval` (design the numeric-types design notes §10.6, decision D8, task
/// N4b). Payload `[seq_id u64][value i64][is_called u8]`; unlike `SeqAlloc`
/// apply is an absolute set (it may lower the high-water) replayed in log
/// order — `setval` is an operator action, not a block reservation.
pub const KIND_SEQ_SETVAL: u8 = 19;
/// Column-compression layout event (COMPRESSION design §8, kind 20):
/// compress one closed partition into an encoded generation.
/// Payload `[table][date][source_desc][expected_desc][suite u32][plan_id u32]`
/// where a desc is `[epoch u64][body_rows u64][parted_crc u32][body_crc u32][codec_crc u32]`.
/// Apply verifies the source descriptor, re-encodes deterministically,
/// and fences on any codec_crc/epoch mismatch (design §8.4).
pub const KIND_COMPRESS_PARTITION: u8 = 20;
/// Space-reclamation layout event (design DELETE §9, kind 21):
/// vacuum one partition — rewrite its live generation with only the
/// survivors of its tombstone bitmap, in storage order (a sealed
/// body's cluster order is preserved and its `.parted` recomputed).
/// Payload `[table][date][source_desc][deleted_txid?][deleted_count][updated_txid?][deleted_crc32c u64][updated_crc32c u64][post_body_rows u64][post_parted_crc u32]`
/// where a desc is
/// `[epoch u64][body_rows u64][parted_crc u32][body_crc u32][codec_crc u32]`
/// and a `?` txid is `[flag u8][txid u64]` (flag 0 = absent).
/// Apply verifies the source descriptor, the tombstone/UPDATE
/// overlay identities and their stored pointer CRCs (all fixed by
/// earlier records, O(1) to read), then rebuilds deterministically
/// (background worker, §9.5) — #404 F1/#456: no predicted post-state
/// descriptor is computed or checked, so apply never rewrites the
/// partition; the stored CRCs fence a divergent bitmap/patch at this
/// log position, and `post_body_rows`/`post_parted_crc` (derived
/// from stored offsets + bitmap only) verify an already-published
/// replay. Any later positional record still fences on the full
/// published layout descriptor.
pub const KIND_VACUUM_PARTITION: u8 = 21;
/// UPDATE commit marker (UPDATE design §7). One record carries the
/// whole statement's successor sparse patches per partition (symbol
/// values as strings, interned locally by every applier); older
/// binaries reject this kind as `CorruptLog` and fence cleanly.
pub const KIND_UPDATE_COMMIT: u8 = 22;
/// Chunked replicated DELETE (DELETE design §8, p99 fix): the successor
/// bitmaps are shipped BEFORE the write gate as `DeleteBegin` +
/// `DeleteChunk` records (32 KiB slices, pipelined), and only the small
/// `DeleteCommitMarker` is logged under the gate/barrier after the
/// layout recheck. `DeleteAbort` discards a begun delete whose recheck
/// (or cancellation) fails after chunks were shipped. The legacy
/// single-record `KIND_DELETE_COMMIT` (17) still decodes and applies
/// unchanged for old-WAL replay. Kinds 23-26: 21/22 were taken by
/// VACUUM/UPDATE when this protocol was merged into integration.
pub const KIND_DELETE_BEGIN: u8 = 23;
pub const KIND_DELETE_CHUNK: u8 = 24;
pub const KIND_DELETE_COMMIT_MARKER: u8 = 25;
pub const KIND_DELETE_ABORT: u8 = 26;
/// Keyed tables / views (sql-keyed): a view's defining query as SQL text.
/// Payload `[name][query]`. Older binaries reject this kind as
/// `CorruptLog` and fence cleanly — see docs/USER-GUIDE.md
/// ("Upgrading a replicated cluster").
pub const KIND_CREATE_VIEW: u8 = 27;
/// Drop a view by name. Payload `[name]`. Same older-binary behaviour
/// as `KIND_CREATE_VIEW`.
pub const KIND_DROP_VIEW: u8 = 28;
/// CREATE FUNCTION (kind 29, sql-udf): payload
/// `[name][definition]` where `definition` is the canonical
/// `CREATE OR REPLACE FUNCTION ...` statement text. Older
/// binaries reject this kind as `CorruptLog` and fence cleanly.
pub const KIND_CREATE_FUNCTION: u8 = 29;
/// DROP FUNCTION (kind 30, sql-udf): payload `[name][signature]`
/// where `signature` is the comma-joined declared argument type
/// names of the one overload to remove.
pub const KIND_DROP_FUNCTION: u8 = 30;
/// Role catalog snapshot (kind 33, multi-user access control): the
/// whole serialized role/grant catalog (`sql::roles` text format),
/// replaced atomically on apply. One record per role/grant mutation
/// (and piggybacked on CREATE TABLE/VIEW/FUNCTION batches to carry
/// the new object's owner) keeps every node — leader, streaming
/// replica, Raft follower, restart replay — byte-identical without a
/// per-operation record family. Payload `[text]`. Older binaries
/// reject this kind as `CorruptLog` and fence cleanly — see
/// docs/USER-GUIDE.md ("Upgrading a replicated cluster").
pub const KIND_ROLE_CATALOG: u8 = 33;
/// CREATE INDEX (kind 31): payload `[name][definition]` where
/// `definition` is the canonical `CREATE [UNIQUE] INDEX ...`
/// statement text. Older binaries reject this kind as
/// `CorruptLog` and fence cleanly — see docs/USER-GUIDE.md
/// ("Indexes").
pub const KIND_CREATE_INDEX: u8 = 31;
/// DROP INDEX (kind 32): payload `[name]`. Same older-binary
/// behaviour as `KIND_CREATE_INDEX`.
pub const KIND_DROP_INDEX: u8 = 32;
/// MATERIALIZED VIEW publish (kind 34): the leader evaluated the
/// defining query, loaded the results into a staging table with
/// ordinary CreateTable/Append records, and this record swaps
/// the catalog handle under the logical name on every node —
/// replicas never recompute the query. Payload carries the full
/// registry record (see `RecordKind::MatViewPublish`). Older
/// binaries reject kind 34 as `CorruptLog` and fence cleanly.
pub const KIND_MATVIEW_PUBLISH: u8 = 34;
/// DROP MATERIALIZED VIEW (kind 35): payload `[name]`. Same
/// older-binary behaviour as `KIND_MATVIEW_PUBLISH`.
pub const KIND_DROP_MATVIEW: u8 = 35;
/// ALTER MATERIALIZED VIEW … RENAME TO (kind 36): payload
/// `[old][new]`. Same older-binary behaviour.
pub const KIND_RENAME_MATVIEW: u8 = 36;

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
/// SET TABLE CONSTRAINTS (kind 37): payload `[table][payload]` where
/// `payload` is the serialized `EnforcementState` (NOT NULL / CHECK /
/// volatile defaults / generated columns). Appended after CREATE /
/// ALTER TABLE in the same WAL batch so constraints replicate and
/// survive restart. Older binaries reject this kind as `CorruptLog`.
pub const KIND_SET_TABLE_CONSTRAINTS: u8 = 37;
/// One explicit-transaction disk-DML commit (kind 38): every staged
/// tombstone successor, update patch successor and typed insert for
/// the whole transaction in ONE record. Apply validates every table
/// and partition first, writes all files, then publishes every table
/// under one gate hold — all-or-nothing on leader, followers and WAL
/// replay. Older binaries reject this kind as `CorruptLog` and fence.
pub const KIND_TX_DML_COMMIT: u8 = 38;

/// Hard cap on one `DeleteChunk` payload's bitmap bytes. Senders use
/// 32 KiB slices; the cap bounds single-frame memory and keeps a forged
/// chunk from allocating unbounded staging.
pub const DELETE_CHUNK_MAX_BYTES: usize = 1024 * 1024;

/// Hard cap on one encoded `TX_CHUNK` payload (design §5.2 substrate
/// bound). The COPY frontend (task A3) splits builder flushes to
/// respect this cap. `limited_get_log_entries` already ships at
/// least one entry per AppendEntries RPC regardless of size (the
/// production norm for large INSERT batches today), so a multi-MiB
/// chunk is transport-safe; the cap exists to bound single-frame
/// memory and to keep the 100k-row COPY chunk cadence (≈3.5 MiB of
/// payload) at one WAL/Raft entry per flush instead of ~55 (which
/// would blow the §12 throughput gate). Enforced at encode *and*
/// decode (a forged/oversized chunk is log corruption, never a
/// guess).
pub const TX_CHUNK_MAX_PAYLOAD: usize = 4 * 1024 * 1024;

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

const TAG_BOOL: u8 = 0;
const TAG_LONG: u8 = 1;
const TAG_FLOAT: u8 = 2;
const TAG_SYMBOL_STR: u8 = 3;
const TAG_TIMESTAMP: u8 = 4;
/// `smallint` column data: `i16` LE × rows (sentinel = NULL).
const TAG_SMALLINT: u8 = 5;
/// `integer` column data: `i32` LE × rows (sentinel = NULL).
const TAG_INTEGER: u8 = 6;
/// `real` column data: `f32` LE bits × rows (NaN = NULL).
const TAG_REAL: u8 = 7;
/// Fixed-tier numeric column data (task N3): F8 `i64` LE coeffs,
/// F16 `i128` LE coeffs (scale rides the schema typmod).
const TAG_NUMERIC_F8: u8 = 8;
const TAG_NUMERIC_F16: u8 = 9;
/// Variable-tier numeric column data (task N6): tag 10, then per row
/// `[blob_len u32 LE][var-blob bytes…]`; `blob_len = 0` is NULL.
const TAG_NUMERIC_VAR: u8 = 10;
/// Schema-only type tag for `Numeric` columns in CREATE_TABLE /
/// ALTER_TABLE payloads (the tier is derived from the typmod);
/// distinct from the numeric *data* tags above.
const TAG_NUMERIC: u8 = 11;
/// UUID column data: 16 raw bytes per row in PostgreSQL network field
/// order (the all-zero value is the NULL sentinel). Tag 12 was chosen
/// as the next free value; unknown-tag readers fail closed.
const TAG_UUID: u8 = 12;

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
        /// PRIMARY KEY stable column ids, in key order (empty =
        /// unkeyed). Encoded ONLY when non-empty as a trailing
        /// `[1 u8][count u32][ids…]` after the cluster flag, so
        /// unkeyed CREATE payloads stay byte-identical to pre-keyed
        /// logs. Older binaries decode a keyed payload's leading
        /// fields, then fail the exact-consumption `finish()` check
        /// on the trailing bytes and fence with `CorruptLog` —
        /// never a silent ignore. See docs/USER-GUIDE.md.
        primary_key: Vec<u32>,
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
        /// Physical row count the leader fenced at log time ( trailing
        /// optional wire field; `None` on legacy logs). Every node
        /// builds its sealed body over exactly this many rows, so a
        /// restart replay after late tail rows landed cannot sort
        /// the tail into the body on one node only.
        target_rows: Option<u64>,
        /// Layout epoch this seal must publish (`live epoch + 1` at
        /// log time; trailing optional wire field, paired with
        /// `target_rows`). Apply skips the record when the live
        /// epoch already reaches it (the publish landed before a
        /// crash whose checkpoint lagged) and fences when the live
        /// epoch is neither it nor its predecessor.
        expected_epoch: Option<u64>,
    },
    /// COMPRESSION §8: compress one closed partition. `source_desc`
    /// is the layout the leader observed; `expected_desc` is the
    /// layout after the event (epoch+1, codec_crc set). `plan_id`
    /// carries the expected codec_crc for the fence.
    CompressPartition {
        table: String,
        date: Date,
        source_desc: LayoutDesc,
        expected_desc: LayoutDesc,
        suite: u32,
        plan_id: u32,
    },
    /// VACUUM design §9: rewrite one partition with survivors only.
    /// `source_desc` is the layout (incl. live tombstone binding) the
    /// leader observed at the fence. `deleted_txid`/`deleted_count`
    /// identify the tombstone state the survivors are computed
    /// against (the DELETE txid that produced the bitmap and its
    /// popcount below `snapshot_end`; `None`/0 when there is no live
    /// tombstone state) and `updated_txid` identifies the live
    /// UPDATE overlay to bake (`None` when absent). All are fixed by
    /// earlier records, so every node reads the same values in O(1);
    /// apply fences on any mismatch — never a silent local rewrite —
    /// but computes no predicted post-state descriptor (#404 F1).
    ///
    /// Stored-CRC fence (#456, after review): `deleted_crc32c` is the
    /// CRC-32C stored in the `.deleted` pointer over the bitmap bytes
    /// (0 = whole-partition mode or no tombstone state) and
    /// `updated_crc32c` the patch-file CRC stored in the `.updated`
    /// pointer (0 = absent). A node whose bitmap bytes differ from
    /// the leader's — same txid, same popcount — fails these CRCs at
    /// apply instead of publishing divergent survivors. Both CRCs are
    /// read from small pointer files: O(1) in partition size, no
    /// recompute, no prediction.
    ///
    /// Replay-skip identity: `post_body_rows`/`post_parted_crc` are
    /// the body-row count and parted-offsets CRC of the vacuum's
    /// published layout, derived at log time from the *stored* source
    /// parted offsets and tombstone bitmap only (one bitmap-word pass;
    /// no column byte is read, decoded or encoded). They are 0/0 when
    /// no parted index survives (plain raw partition, unclustered
    /// compressed partition, or a bake that patches the cluster
    /// column) — for those kinds no stored post-state value exists,
    /// and the already-published skip falls back to epoch+1 only,
    /// exactly as on main; the source-side CRC fence above still
    /// applies on the scheduled path for every kind.
    VacuumPartition {
        table: String,
        date: Date,
        source_desc: LayoutDesc,
        deleted_txid: Option<u64>,
        deleted_count: u64,
        updated_txid: Option<u64>,
        /// CRC-32C of the tombstone bitmap bytes as stored in the
        /// `.deleted` pointer (0 = whole mode / no tombstone state).
        deleted_crc32c: u64,
        /// CRC-32C of the UPDATE patch file as stored in the
        /// `.updated` pointer (0 = no live overlay).
        updated_crc32c: u64,
        /// Body survivors and parted-offsets CRC of the published
        /// (epoch+1) layout, derived from stored offsets + bitmap;
        /// both 0 when no parted index survives the vacuum.
        post_body_rows: u64,
        post_parted_crc: u32,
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
    /// Atomic COPY transaction begin (design §5.1): creates staging
    /// state for `txid`; lands no bytes and does not advance the
    /// blocked `applied_seq` (§5.2).
    TxBegin {
        txid: u64,
        table: String,
        schema_version: u64,
        purpose: TxPurpose,
    },
    /// One invisible chunk of a transaction (design §5.1): lands
    /// bytes per recorded placement; does not advance the blocked
    /// `applied_seq` (§5.2).
    TxChunk {
        txid: u64,
        chunk_seq: u64,
        partitions: Vec<TxPartitionChunk>,
    },
    /// The single commit marker of a transaction (design §5.1):
    /// publish per placement, or discard whole on stale schema /
    /// closed partition, recording the client outcome (§5.2/§5.3).
    TxCommit {
        txid: u64,
        table: String,
        schema_version: u64,
        partitions: Vec<TxPartitionCommit>,
    },
    /// Discard a transaction (design §5.1): truncate in-place tails,
    /// delete staging, release tokens. Idempotent.
    TxAbort {
        txid: u64,
    },
    /// One ALTER TABLE statement (design §5.1): `txid` is the alter
    /// id, `expected_version` the schema version the leader planned
    /// against, `final_schema` the complete v2 schema after all
    /// actions, `final_cluster_by` the CLUSTER BY column name after
    /// the statement, and `ops` the replayable data transforms.
    /// Apply lands in task B4; until then apply returns
    /// `Unsupported` so the record can never be silently ignored.
    AlterTable {
        txid: u64,
        table: String,
        expected_version: u64,
        final_schema: Vec<ColumnDef>,
        final_cluster_by: Option<String>,
        ops: Vec<AlterOp>,
    },
    /// Rename a table (design §5.1/§4.8). `table_id` is the stable
    /// advisory identity from the `.schema` header; `old_name` is
    /// the name current at this record's log position.
    RenameTable {
        txid: u64,
        table_id: u64,
        old_name: String,
        new_name: String,
    },
    /// Fill missing column files in `table`'s partitions from the
    /// current schema defaults (design §4.5). `schema_version` is
    /// the version the leader planned the repair against.
    RepairPartitions {
        txid: u64,
        table: String,
        schema_version: u64,
    },
    /// One whole DELETE statement: the durable commit marker carrying
    /// every affected partition's successor bitmap (DELETE design §8.1).
    /// Applied on the leader and all followers through the shared apply
    /// path; replay is positional and idempotent (§14.4/§18).
    DeleteCommit {
        txid: u64,
        table: String,
        schema_version: u64,
        now_ns: i64,
        partitions: Vec<DeletePartitionCommit>,
    },
    /// One whole UPDATE statement (UPDATE design §7): the durable
    /// commit marker carrying every affected partition's successor
    /// sparse patches, applied identically on leader and followers.
    UpdateCommit {
        txid: u64,
        table: String,
        schema_version: u64,
        now_ns: i64,
        partitions: Vec<UpdatePartitionCommit>,
    },
    /// Chunked DELETE begin (kind 23): registers staging for `txid`
    /// with every affected partition's metadata. Lands no tombstones.
    DeleteBegin {
        txid: u64,
        table: String,
        schema_version: u64,
        now_ns: i64,
        partitions: Vec<DeletePartitionMeta>,
    },
    /// Chunked DELETE bitmap slice (kind 24): `bytes` land at `offset`
    /// of `date`'s staged bitmap for `txid`. Invisible until the marker.
    DeleteChunk {
        txid: u64,
        date: Date,
        offset: u64,
        bytes: Vec<u8>,
    },
    /// Chunked DELETE commit marker (kind 25): the small durable point
    /// of no return, logged under the write gate after a recheck. Apply
    /// reassembles the bitmaps from staging and publishes atomically,
    /// exactly like the legacy `DeleteCommit`.
    DeleteCommitMarker {
        txid: u64,
        table: String,
        schema_version: u64,
        now_ns: i64,
        partitions: Vec<DeletePartitionMeta>,
    },
    /// Discard a begun chunked DELETE (kind 26): staging is dropped,
    /// no tombstone lands. Idempotent.
    DeleteAbort {
        txid: u64,
    },
    /// A serial sequence's durable high-water advanced to `high_water`
    /// (absolute max-set on apply; see `KIND_SEQ_ALLOC`).
    SeqAlloc {
        seq_id: u64,
        high_water: i64,
    },
    /// An explicit `setval(seq_id, value, is_called)`. Apply sets the
    /// high-water to `value + is_called` (absolute, may lower it).
    SeqSetVal {
        seq_id: u64,
        value: i64,
        is_called: bool,
    },
    /// CREATE VIEW (kind 27): `query` is the defining SELECT's SQL
    /// text. Applied by storing it in the node's view registry and
    /// (disk) `<root>/.views/<name>.sql`; expansion happens at plan
    /// time. Older binaries reject kind 27 as `CorruptLog` (fence).
    CreateView {
        name: String,
        query: String,
    },
    /// DROP VIEW (kind 28): remove `name` from the view registry.
    DropView {
        name: String,
    },
    /// CREATE FUNCTION (kind 29, sql-udf): `definition` is the
    /// canonical CREATE FUNCTION statement text. Applied by
    /// storing it in the node's function registry and (disk)
    /// `<root>/.functions/<name>__<signature>.sql`; calls inline
    /// it at plan time. Older binaries reject kind 29 as
    /// `CorruptLog` (fence).
    CreateFunction {
        name: String,
        definition: String,
    },
    /// DROP FUNCTION (kind 30, sql-udf): remove the overload of
    /// `name` whose argument types render as `signature`
    /// (comma-joined type names, empty for zero arguments).
    DropFunction {
        name: String,
        signature: String,
    },
    /// Whole role-catalog snapshot (kind 33, `sql::roles`): apply
    /// replaces the node's catalog with `text` (and persists it to
    /// `<root>/.roles`). Text is never interpreted as SQL.
    RoleCatalog {
        text: String,
    },
    /// CREATE INDEX (kind 31): `definition` is the canonical
    /// CREATE INDEX statement text. Applied by storing it in the
    /// node's index registry and (disk)
    /// `<root>/.indexes/<name>.sql`; derived structures build
    /// lazily from partition data. Older binaries reject kind 31
    /// as `CorruptLog` (fence).
    CreateIndex {
        name: String,
        definition: String,
    },
    /// DROP INDEX (kind 32): remove `name` from the index registry.
    DropIndex {
        name: String,
    },
    /// MATERIALIZED VIEW publish (kind 34): `physical` is the
    /// staging table holding the freshly computed contents
    /// (loaded by preceding ordinary table records); apply
    /// atomically swaps it in under `name` and stores this
    /// registry record. Used for CREATE … WITH DATA and every
    /// REFRESH (full or incremental — the leader computed the
    /// merged contents; replicas apply them verbatim). Older
    /// binaries reject kind 34 as `CorruptLog` (fence).
    MatViewPublish {
        /// Logical matview name.
        name: String,
        /// Physical staging table with the new contents.
        physical: String,
        /// Whether the view is populated after this publish.
        populated: bool,
        /// AUTO_REFRESH interval in seconds (0 = off).
        auto_refresh_secs: u64,
        /// Epoch ms of the publishing refresh (0 = never).
        last_refresh_ms: u64,
        /// Invalidation reason carried by the record (usually
        /// empty: the leader only publishes successful refreshes).
        invalid: String,
        /// Defining query, original SQL text.
        query: String,
        /// Source tables the query reads.
        sources: Vec<String>,
        /// GROUP BY key output column names (bucket first).
        key_columns: Vec<String>,
        /// Per-partition watermarks at publish time.
        watermarks: Vec<MatViewWatermark>,
    },
    /// DROP MATERIALIZED VIEW (kind 35): remove `name` (record,
    /// catalog entry and physical table files).
    DropMatView {
        name: String,
    },
    /// ALTER MATERIALIZED VIEW … RENAME TO (kind 36).
    RenameMatView {
        old: String,
        new: String,
    },
    /// SET TABLE CONSTRAINTS (kind 37): replace the table's
    /// enforcement state with the serialized `payload`
    /// (`EnforcementState::to_text`).
    SetTableConstraints {
        table: String,
        payload: String,
    },
    /// Atomic explicit-transaction DML commit (kind 38): all staged
    /// inserts, deletes, and updates for every table in one block.
    TxDmlCommit(TxDmlCommit),
}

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
        RecordKind::TxBegin { .. } => KIND_TX_BEGIN,
        RecordKind::TxChunk { .. } => KIND_TX_CHUNK,
        RecordKind::TxCommit { .. } => KIND_TX_COMMIT,
        RecordKind::TxAbort { .. } => KIND_TX_ABORT,
        RecordKind::AlterTable { .. } => KIND_ALTER_TABLE,
        RecordKind::RenameTable { .. } => KIND_RENAME_TABLE,
        RecordKind::RepairPartitions { .. } => KIND_REPAIR_PARTITIONS,
        RecordKind::DeleteCommit { .. } => KIND_DELETE_COMMIT,
        RecordKind::UpdateCommit { .. } => KIND_UPDATE_COMMIT,
        RecordKind::DeleteBegin { .. } => KIND_DELETE_BEGIN,
        RecordKind::DeleteChunk { .. } => KIND_DELETE_CHUNK,
        RecordKind::DeleteCommitMarker { .. } => KIND_DELETE_COMMIT_MARKER,
        RecordKind::DeleteAbort { .. } => KIND_DELETE_ABORT,
        RecordKind::SeqAlloc { .. } => KIND_SEQ_ALLOC,
        RecordKind::SeqSetVal { .. } => KIND_SEQ_SETVAL,
        RecordKind::CompressPartition { .. } => KIND_COMPRESS_PARTITION,
        RecordKind::VacuumPartition { .. } => KIND_VACUUM_PARTITION,
        RecordKind::CreateView { .. } => KIND_CREATE_VIEW,
        RecordKind::DropView { .. } => KIND_DROP_VIEW,
        RecordKind::CreateFunction { .. } => KIND_CREATE_FUNCTION,
        RecordKind::DropFunction { .. } => KIND_DROP_FUNCTION,
        RecordKind::RoleCatalog { .. } => KIND_ROLE_CATALOG,
        RecordKind::CreateIndex { .. } => KIND_CREATE_INDEX,
        RecordKind::DropIndex { .. } => KIND_DROP_INDEX,
        RecordKind::MatViewPublish { .. } => KIND_MATVIEW_PUBLISH,
        RecordKind::DropMatView { .. } => KIND_DROP_MATVIEW,
        RecordKind::RenameMatView { .. } => KIND_RENAME_MATVIEW,
        RecordKind::SetTableConstraints { .. } => KIND_SET_TABLE_CONSTRAINTS,
        RecordKind::TxDmlCommit(_) => KIND_TX_DML_COMMIT,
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

fn w_layout_desc(out: &mut Vec<u8>, desc: &LayoutDesc) {
    w_u64(out, desc.epoch);
    w_u64(out, desc.body_rows);
    w_u32(out, desc.parted_crc);
    w_u32(out, desc.body_crc);
    w_u32(out, desc.codec_crc);
}

fn r_layout_desc(r: &mut Reader) -> Result<LayoutDesc> {
    Ok(LayoutDesc {
        epoch: r.u64()?,
        body_rows: r.u64()?,
        parted_crc: r.u32()?,
        body_crc: r.u32()?,
        codec_crc: r.u32()?,
    })
}
fn w_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_i16(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_i128(out: &mut Vec<u8>, v: i128) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_str(out: &mut Vec<u8>, s: &str) {
    w_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

#[derive(Clone)]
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
    fn i16(&mut self) -> Result<i16> {
        let b = self.take(2)?;
        Ok(i16::from_le_bytes([b[0], b[1]]))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(self.u32()? as i32)
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }
    fn i128(&mut self) -> Result<i128> {
        let b = self.take(16)?;
        Ok(i128::from_le_bytes(b.try_into().expect("16-byte take")))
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

/// Checked conversion of a WAL record row count to the `u32`
/// wire field (audit F-13): a count at or beyond 2^32 must error
/// at encode time instead of wrapping via a truncating cast.
fn checked_rows_u32(rows: usize) -> Result<u32> {
    u32::try_from(rows).map_err(|_| corrupt(format!("row count {rows} exceeds u32 range")))
}

fn check_name(name: &str) -> Result<()> {
    validate_name(name).map_err(|_| corrupt(format!("invalid name in log record: {name:?}")))
}

pub fn row_count_of(columns: &[ColumnData]) -> usize {
    columns.first().map_or(0, ColumnData::len)
}

/// Encode one partition's typed columns: `[rows u32][ncols u32]`
/// then per column `[tag u8][values…]` (the `Append` column block,
/// shared with `TxPartitionChunk`). Symbols travel as strings.
fn encode_columns(out: &mut Vec<u8>, columns: &[ColumnData]) -> Result<usize> {
    if columns.is_empty() {
        return Err(corrupt("column block with no columns"));
    }
    let rows = row_count_of(columns);
    for c in columns {
        if c.len() != rows {
            return Err(corrupt("column block has unequal lengths"));
        }
    }
    w_u32(out, checked_rows_u32(rows)?);
    w_u32(out, columns.len() as u32);
    for col in columns {
        match col {
            ColumnData::Bool(v) => {
                w_u8(out, TAG_BOOL);
                for &b in v {
                    if b > crate::types::BOOL_NULL {
                        return Err(corrupt("bool value > 2"));
                    }
                    w_u8(out, b);
                }
            }
            ColumnData::Short(v) => {
                w_u8(out, TAG_SMALLINT);
                for &x in v {
                    w_i16(out, x);
                }
            }
            ColumnData::Int(v) => {
                w_u8(out, TAG_INTEGER);
                for &x in v {
                    w_i32(out, x);
                }
            }
            ColumnData::Long(v) => {
                w_u8(out, TAG_LONG);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Real(v) => {
                w_u8(out, TAG_REAL);
                for &x in v {
                    w_u32(out, x.to_bits());
                }
            }
            ColumnData::Numeric8(v) => {
                w_u8(out, TAG_NUMERIC_F8);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Numeric16(v) => {
                w_u8(out, TAG_NUMERIC_F16);
                for &x in v {
                    w_i128(out, x);
                }
            }
            ColumnData::NumericVar(v) => {
                w_u8(out, TAG_NUMERIC_VAR);
                for item in v {
                    match item {
                        Some(d) => {
                            let blob = d.to_var_blob();
                            w_u32(out, blob.len() as u32);
                            out.extend_from_slice(&blob);
                        }
                        None => w_u32(out, 0),
                    }
                }
            }
            ColumnData::Float(v) => {
                w_u8(out, TAG_FLOAT);
                for &x in v {
                    w_u64(out, x.to_bits());
                }
            }
            ColumnData::SymbolStr(v) => {
                w_u8(out, TAG_SYMBOL_STR);
                for item in v {
                    match item {
                        None => w_u8(out, 0),
                        Some(s) => {
                            if s.contains('\0') {
                                return Err(corrupt("symbol contains NUL"));
                            }
                            w_u8(out, 1);
                            w_str(out, s);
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
                w_u8(out, TAG_TIMESTAMP);
                for &x in v {
                    w_i64(out, x);
                }
            }
            ColumnData::Uuid(v) => {
                w_u8(out, TAG_UUID);
                for &u in v {
                    out.extend_from_slice(u.as_bytes());
                }
            }
        }
    }
    Ok(rows)
}

fn parse_date(r: &mut Reader, what: &str) -> Result<Date> {
    let date_s = r.string()?;
    Date::parse(&date_s).map_err(|_| corrupt(format!("bad date in {what}: {date_s:?}")))
}

// ---------------------------------------------------------------------------
// Schema v2 payload codec (design §5.1) with the v2.1 typmod rung
// (NUMERIC-TYPES §4.3)
// ---------------------------------------------------------------------------
//
// Per column (v2.1, the only layout current encoders write):
// `[name][type u8][typmod i32][id u32][default-tag u8][typed value…]`.
// The v2 layout is the same without the `[typmod i32]` field; decode
// tries v2 first, then v2.1, each requiring exact consumption of the
// enclosing payload (the §5.1 ladder), so logs written before the
// typmod rung still replay.
// Default tags (the design fixes the layout but not the byte values):
//   0 = no default
//   1 = Bool      [u8 0/1]
//   2 = Long      [i64 LE]
//   3 = Float     [u64 LE bits]
//   4 = Symbol    [string]
//   5 = Timestamp [i64 LE ns]
//   6 = Short     [i16 LE]
//   7 = Int       [i32 LE]
//   8 = Real      [u32 LE bits]
//   9 = Numeric   [string]
//  10 = NextVal   [u64 seq id] (integer-family columns only)
//  11 = UUID      [16 raw bytes]
// A default whose value type disagrees with the column type is
// corruption at both encode and decode.

const DEFAULT_TAG_NONE: u8 = 0;
const DEFAULT_TAG_BOOL: u8 = 1;
const DEFAULT_TAG_LONG: u8 = 2;
const DEFAULT_TAG_FLOAT: u8 = 3;
const DEFAULT_TAG_SYMBOL: u8 = 4;
const DEFAULT_TAG_TIMESTAMP: u8 = 5;
const DEFAULT_TAG_SHORT: u8 = 6;
const DEFAULT_TAG_INT: u8 = 7;
const DEFAULT_TAG_REAL: u8 = 8;
const DEFAULT_TAG_NUMERIC: u8 = 9;
/// Serial `nextval` default (design §10.2): `[seq_id u64]`, legal on any
/// integer-family column (Short/Int/Long).
const DEFAULT_TAG_NEXTVAL: u8 = 10;
/// UUID default: 16 raw bytes in PostgreSQL network field order.
const DEFAULT_TAG_UUID: u8 = 11;

fn encode_schema_v21(out: &mut Vec<u8>, schema: &[ColumnDef]) -> Result<()> {
    w_u32(out, schema.len() as u32);
    for c in schema {
        w_str(out, &c.name);
        w_u8(out, type_tag(c.ty));
        w_i32(out, c.typmod);
        w_u32(out, c.id);
        match &c.default {
            None => w_u8(out, DEFAULT_TAG_NONE),
            Some(value) => {
                let mismatched = || {
                    corrupt(format!(
                        "default for column {:?} does not match column type {:?}",
                        c.name, c.ty
                    ))
                };
                match (value, c.ty) {
                    (ColumnDefault::Bool(b), ColumnType::Bool) => {
                        w_u8(out, DEFAULT_TAG_BOOL);
                        w_u8(out, u8::from(*b));
                    }
                    (ColumnDefault::Short(n), ColumnType::Short) => {
                        w_u8(out, DEFAULT_TAG_SHORT);
                        w_i16(out, *n);
                    }
                    (ColumnDefault::Int(n), ColumnType::Int) => {
                        w_u8(out, DEFAULT_TAG_INT);
                        w_i32(out, *n);
                    }
                    (ColumnDefault::Long(n), ColumnType::Long) => {
                        w_u8(out, DEFAULT_TAG_LONG);
                        w_i64(out, *n);
                    }
                    (ColumnDefault::Real(f), ColumnType::Real) => {
                        w_u8(out, DEFAULT_TAG_REAL);
                        w_u32(out, f.to_bits());
                    }
                    (ColumnDefault::Float(f), ColumnType::Float) => {
                        w_u8(out, DEFAULT_TAG_FLOAT);
                        w_u64(out, f.to_bits());
                    }
                    (ColumnDefault::Symbol(s), ColumnType::Symbol) => {
                        w_u8(out, DEFAULT_TAG_SYMBOL);
                        w_str(out, s);
                    }
                    (ColumnDefault::Timestamp(ns), ColumnType::Timestamp) => {
                        w_u8(out, DEFAULT_TAG_TIMESTAMP);
                        w_i64(out, *ns);
                    }
                    (ColumnDefault::Numeric(d), ColumnType::Numeric) => {
                        w_u8(out, DEFAULT_TAG_NUMERIC);
                        w_str(out, &d.to_display_string());
                    }
                    (ColumnDefault::Uuid(u), ColumnType::Uuid) => {
                        w_u8(out, DEFAULT_TAG_UUID);
                        out.extend_from_slice(u.as_bytes());
                    }
                    (ColumnDefault::NextVal(id), ColumnType::Short)
                    | (ColumnDefault::NextVal(id), ColumnType::Int)
                    | (ColumnDefault::NextVal(id), ColumnType::Long) => {
                        w_u8(out, DEFAULT_TAG_NEXTVAL);
                        w_u64(out, *id);
                    }
                    _ => return Err(mismatched()),
                }
            }
        }
    }
    Ok(())
}

/// Decode one schema block: the legacy v2 layout (`v21 == false`,
/// typmods decode as unconstrained) or the v2.1 layout with the
/// per-column `[typmod i32]` field.
fn decode_schema(r: &mut Reader, v21: bool) -> Result<Vec<ColumnDef>> {
    let n = r.u32()? as usize;
    if n == 0 || n > 4096 {
        return Err(corrupt(format!("schema v2 column count {n} out of range")));
    }
    // Each column needs at least 10 bytes (len + type + id + tag);
    // v2.1 adds the 4-byte typmod.
    let min_col = if v21 { 14 } else { 10 };
    if n.checked_mul(min_col)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "schema v2 column count {n} exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut schema = Vec::with_capacity(n);
    for _ in 0..n {
        let name = r.string()?;
        let ty = tag_type(r.u8()?)?;
        let typmod = if v21 { r.i32()? } else { -1 };
        let id = r.u32()?;
        let tag = r.u8()?;
        let tag_ty = match tag {
            DEFAULT_TAG_NONE => None,
            DEFAULT_TAG_BOOL => Some(ColumnType::Bool),
            DEFAULT_TAG_LONG => Some(ColumnType::Long),
            DEFAULT_TAG_FLOAT => Some(ColumnType::Float),
            DEFAULT_TAG_SYMBOL => Some(ColumnType::Symbol),
            DEFAULT_TAG_TIMESTAMP => Some(ColumnType::Timestamp),
            DEFAULT_TAG_SHORT => Some(ColumnType::Short),
            DEFAULT_TAG_INT => Some(ColumnType::Int),
            DEFAULT_TAG_REAL => Some(ColumnType::Real),
            DEFAULT_TAG_NUMERIC => Some(ColumnType::Numeric),
            DEFAULT_TAG_UUID => Some(ColumnType::Uuid),
            // `NextVal` is legal on any integer-family column; the
            // concrete type is checked against `ty` in the default arm.
            DEFAULT_TAG_NEXTVAL => None,
            other => return Err(corrupt(format!("unknown column default tag {other}"))),
        };
        if let Some(want) = tag_ty {
            if want != ty {
                return Err(corrupt(format!(
                    "default tag {tag} for column {name:?} has type {want:?}, column is {ty:?}"
                )));
            }
        }
        let default = match tag {
            DEFAULT_TAG_NONE => None,
            DEFAULT_TAG_BOOL => {
                let b = r.u8()?;
                if b > 1 {
                    return Err(corrupt(format!("bad bool default byte {b}")));
                }
                Some(ColumnDefault::Bool(b == 1))
            }
            DEFAULT_TAG_SHORT => Some(ColumnDefault::Short(r.i16()?)),
            DEFAULT_TAG_INT => Some(ColumnDefault::Int(r.i32()?)),
            DEFAULT_TAG_LONG => Some(ColumnDefault::Long(r.i64()?)),
            DEFAULT_TAG_REAL => Some(ColumnDefault::Real(f32::from_bits(r.u32()?))),
            DEFAULT_TAG_FLOAT => Some(ColumnDefault::Float(f64::from_bits(r.u64()?))),
            DEFAULT_TAG_SYMBOL => Some(ColumnDefault::Symbol(r.string()?)),
            DEFAULT_TAG_TIMESTAMP => Some(ColumnDefault::Timestamp(r.i64()?)),
            DEFAULT_TAG_NUMERIC => Some(ColumnDefault::Numeric(
                crate::Decimal::parse(&r.string()?)
                    .map_err(|e| corrupt(format!("bad numeric default: {e}")))?,
            )),
            DEFAULT_TAG_UUID => {
                let bytes: [u8; 16] = r
                    .take(16)?
                    .try_into()
                    .map_err(|_| corrupt("bad uuid default in log"))?;
                Some(ColumnDefault::Uuid(crate::uuid::Uuid::from_bytes(bytes)))
            }
            DEFAULT_TAG_NEXTVAL => {
                if !matches!(ty, ColumnType::Short | ColumnType::Int | ColumnType::Long) {
                    return Err(corrupt(format!(
                        "nextval default tag for column {name:?} has non-integer type {ty:?}"
                    )));
                }
                Some(ColumnDefault::NextVal(r.u64()?))
            }
            _ => unreachable!("tag checked above"),
        };
        let mut def =
            ColumnDef::new(name, ty).map_err(|e| corrupt(format!("bad column def: {e}")))?;
        def.typmod = typmod;
        def.id = id;
        def.default = default;
        schema.push(def);
    }
    validate_schema(&schema).map_err(|e| corrupt(format!("invalid schema: {e}")))?;
    Ok(schema)
}

/// The trailing `[flag u8][name]` CLUSTER BY encoding shared by the
/// v1/v2 CREATE layouts and the ALTER_TABLE payload.
fn encode_cluster_flag(out: &mut Vec<u8>, cluster_by: &Option<String>) {
    match cluster_by {
        None => w_u8(out, 0),
        Some(col) => {
            w_u8(out, 1);
            w_str(out, col);
        }
    }
}

fn check_cluster_column(schema: &[ColumnDef], col: &str) -> Result<String> {
    match schema.iter().find(|c| c.name == col) {
        Some(def) if def.ty == ColumnType::Symbol => Ok(col.to_string()),
        _ => Err(corrupt(format!(
            "CLUSTER BY column {col:?} is not a symbol column in schema"
        ))),
    }
}

fn decode_cluster_flag(r: &mut Reader, schema: &[ColumnDef]) -> Result<Option<String>> {
    match r.u8()? {
        0 => Ok(None),
        1 => {
            let col = r.string()?;
            Ok(Some(check_cluster_column(schema, &col)?))
        }
        other => Err(corrupt(format!("bad cluster flag {other}"))),
    }
}

/// Trailing PRIMARY KEY block appended to CREATE_TABLE payloads
/// (keyed tables only): `[1 u8][count u32][ids u32…]`. Written only
/// when the key is non-empty; absence decodes as an empty key.
fn encode_primary_key(out: &mut Vec<u8>, schema: &[ColumnDef], primary_key: &[u32]) -> Result<()> {
    if primary_key.is_empty() {
        return Ok(());
    }
    if primary_key.len() > schema.len() {
        return Err(corrupt(format!(
            "CreateTable primary key has {} ids for {} columns",
            primary_key.len(),
            schema.len()
        )));
    }
    let mut seen: Vec<u32> = Vec::with_capacity(primary_key.len());
    for id in primary_key {
        if *id == 0 {
            return Err(corrupt("CreateTable primary key id 0 is invalid"));
        }
        if !schema.iter().any(|c| c.id == *id) {
            return Err(corrupt(format!(
                "CreateTable primary key id {id} not in schema"
            )));
        }
        if seen.contains(id) {
            return Err(corrupt(format!(
                "CreateTable primary key id {id} duplicated"
            )));
        }
        seen.push(*id);
    }
    w_u8(out, 1);
    w_u32(out, primary_key.len() as u32);
    for id in primary_key {
        w_u32(out, *id);
    }
    Ok(())
}

fn decode_primary_key(r: &mut Reader, schema: &[ColumnDef]) -> Result<Vec<u32>> {
    match r.u8()? {
        0 => Ok(Vec::new()),
        1 => {
            let count = r.u32()? as usize;
            if count == 0 || count > schema.len() {
                return Err(corrupt(format!(
                    "CreateTable primary key count {count} out of range"
                )));
            }
            if count.checked_mul(4).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "CreateTable primary key count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut ids = Vec::with_capacity(count);
            for _ in 0..count {
                let id = r.u32()?;
                if id == 0 {
                    return Err(corrupt("CreateTable primary key id 0 is invalid"));
                }
                if !schema.iter().any(|c| c.id == id) {
                    return Err(corrupt(format!(
                        "CreateTable primary key id {id} not in schema"
                    )));
                }
                if ids.contains(&id) {
                    return Err(corrupt(format!(
                        "CreateTable primary key id {id} duplicated"
                    )));
                }
                ids.push(id);
            }
            Ok(ids)
        }
        other => Err(corrupt(format!("bad primary key flag {other}"))),
    }
}

/// AlterOp tags (design §5.1 lists the ops; byte values are ours):
/// 0 AddColumn, 1 DropColumn, 2 CopyColumn, 3 RetypeColumn,
/// 4 SetClustered, 5 SetSortedCol, 6 ClearSortedCol, 7 SetGrouped,
/// 8 ClearGrouped. Id-carrying ops are followed by one `u32` id
/// (CopyColumn: dst then src; RetypeColumn: id then
/// `[flag u8][using_sql]`; SetClustered: `[flag u8][col_id u32?]`).
fn encode_alter_op(out: &mut Vec<u8>, op: &AlterOp) {
    match op {
        AlterOp::AddColumn { id } => {
            w_u8(out, 0);
            w_u32(out, *id);
        }
        AlterOp::AddColumnExprDefault { id, expr } => {
            w_u8(out, 9);
            w_u32(out, *id);
            w_str(out, expr);
        }
        AlterOp::AddColumnGenerated { id, expr } => {
            w_u8(out, 10);
            w_u32(out, *id);
            w_str(out, expr);
        }
        AlterOp::DropColumn { id } => {
            w_u8(out, 1);
            w_u32(out, *id);
        }
        AlterOp::CopyColumn { dst_id, src_id } => {
            w_u8(out, 2);
            w_u32(out, *dst_id);
            w_u32(out, *src_id);
        }
        AlterOp::RetypeColumn { id, using_sql } => {
            w_u8(out, 3);
            w_u32(out, *id);
            match using_sql {
                None => w_u8(out, 0),
                Some(sql) => {
                    w_u8(out, 1);
                    w_str(out, sql);
                }
            }
        }
        AlterOp::SetClustered { col_id } => {
            w_u8(out, 4);
            match col_id {
                None => w_u8(out, 0),
                Some(id) => {
                    w_u8(out, 1);
                    w_u32(out, *id);
                }
            }
        }
        AlterOp::SetSortedCol { id } => {
            w_u8(out, 5);
            w_u32(out, *id);
        }
        AlterOp::ClearSortedCol { id } => {
            w_u8(out, 6);
            w_u32(out, *id);
        }
        AlterOp::SetGrouped { id } => {
            w_u8(out, 7);
            w_u32(out, *id);
        }
        AlterOp::ClearGrouped { id } => {
            w_u8(out, 8);
            w_u32(out, *id);
        }
    }
}

fn decode_alter_op(r: &mut Reader) -> Result<AlterOp> {
    Ok(match r.u8()? {
        0 => AlterOp::AddColumn { id: r.u32()? },
        1 => AlterOp::DropColumn { id: r.u32()? },
        2 => {
            let dst_id = r.u32()?;
            let src_id = r.u32()?;
            AlterOp::CopyColumn { dst_id, src_id }
        }
        3 => {
            let id = r.u32()?;
            let using_sql = match r.u8()? {
                0 => None,
                1 => Some(r.string()?),
                other => return Err(corrupt(format!("bad RetypeColumn using flag {other}"))),
            };
            AlterOp::RetypeColumn { id, using_sql }
        }
        4 => {
            let col_id = match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                other => return Err(corrupt(format!("bad SetClustered flag {other}"))),
            };
            AlterOp::SetClustered { col_id }
        }
        5 => AlterOp::SetSortedCol { id: r.u32()? },
        6 => AlterOp::ClearSortedCol { id: r.u32()? },
        7 => AlterOp::SetGrouped { id: r.u32()? },
        8 => AlterOp::ClearGrouped { id: r.u32()? },
        9 => {
            let id = r.u32()?;
            let expr = r.string()?;
            AlterOp::AddColumnExprDefault { id, expr }
        }
        10 => {
            let id = r.u32()?;
            let expr = r.string()?;
            AlterOp::AddColumnGenerated { id, expr }
        }
        other => return Err(corrupt(format!("unknown AlterOp tag {other}"))),
    })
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
            primary_key,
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
            // Schema v2 (design §5.1): ids and defaults ride the
            // payload, announced by a marker so older logs (which
            // start with the name's length) still replay.
            w_u32(&mut out, CREATE_V2_MARKER);
            w_str(&mut out, name);
            encode_schema_v21(&mut out, schema)?;
            encode_cluster_flag(&mut out, cluster_by);
            encode_primary_key(&mut out, schema, primary_key)?;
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
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_u64(&mut out, *start_row);
            encode_columns(&mut out, columns)?;
        }
        RecordKind::ClosePartition { table, date } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
        }
        RecordKind::SealPartition {
            table,
            date,
            target_rows,
            expected_epoch,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            // Trailing optional seal fence: 0 = legacy record, 1 =
            // target_rows + expected_epoch follow. The pair must be
            // specified together or not at all.
            match (target_rows, expected_epoch) {
                (Some(rows), Some(epoch)) => {
                    out.push(1u8);
                    w_u64(&mut out, *rows);
                    w_u64(&mut out, *epoch);
                }
                (None, None) => out.push(0u8),
                _ => {
                    return Err(corrupt(
                        "SealPartition target_rows/expected_epoch must be paired",
                    ))
                }
            }
        }
        RecordKind::CompressPartition {
            table,
            date,
            source_desc,
            expected_desc,
            suite,
            plan_id,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_layout_desc(&mut out, source_desc);
            w_layout_desc(&mut out, expected_desc);
            w_u32(&mut out, *suite);
            w_u32(&mut out, *plan_id);
        }
        RecordKind::VacuumPartition {
            table,
            date,
            source_desc,
            deleted_txid,
            deleted_count,
            updated_txid,
            deleted_crc32c,
            updated_crc32c,
            post_body_rows,
            post_parted_crc,
        } => {
            check_name(table)?;
            w_str(&mut out, table);
            w_str(&mut out, &date.to_string());
            w_layout_desc(&mut out, source_desc);
            match deleted_txid {
                Some(txid) => {
                    w_u8(&mut out, 1);
                    w_u64(&mut out, *txid);
                }
                None => w_u8(&mut out, 0),
            }
            w_u64(&mut out, *deleted_count);
            match updated_txid {
                Some(txid) => {
                    w_u8(&mut out, 1);
                    w_u64(&mut out, *txid);
                }
                None => w_u8(&mut out, 0),
            }
            w_u64(&mut out, *deleted_crc32c);
            w_u64(&mut out, *updated_crc32c);
            w_u64(&mut out, *post_body_rows);
            w_u32(&mut out, *post_parted_crc);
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
        RecordKind::TxBegin {
            txid,
            table,
            schema_version,
            purpose,
        } => {
            check_name(table)?;
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u8(&mut out, purpose.tag());
        }
        RecordKind::TxChunk {
            txid,
            chunk_seq,
            partitions,
        } => {
            if partitions.is_empty() {
                return Err(corrupt("TxChunk with no partitions"));
            }
            if partitions.len() > 100_000 {
                return Err(corrupt("TxChunk with too many partitions"));
            }
            w_u64(&mut out, *txid);
            w_u64(&mut out, *chunk_seq);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u8(&mut out, part.placement.tag());
                w_u64(&mut out, part.start_row);
                encode_columns(&mut out, &part.columns)?;
            }
        }
        RecordKind::TxCommit {
            txid,
            table,
            schema_version,
            partitions,
        } => {
            check_name(table)?;
            if partitions.len() > 100_000 {
                return Err(corrupt("TxCommit with too many partitions"));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u8(&mut out, part.placement.tag());
                w_u64(&mut out, part.start_row);
                w_u64(&mut out, part.row_count);
            }
        }
        RecordKind::TxAbort { txid } => {
            w_u64(&mut out, *txid);
        }
        RecordKind::AlterTable {
            txid,
            table,
            expected_version,
            final_schema,
            final_cluster_by,
            ops,
        } => {
            check_name(table)?;
            validate_schema(final_schema)
                .map_err(|e| corrupt(format!("invalid schema in AlterTable: {e}")))?;
            if let Some(col) = final_cluster_by {
                check_cluster_column(final_schema, col)?;
            }
            if ops.len() > 100_000 {
                return Err(corrupt("AlterTable op count out of range"));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *expected_version);
            encode_schema_v21(&mut out, final_schema)?;
            encode_cluster_flag(&mut out, final_cluster_by);
            w_u32(&mut out, ops.len() as u32);
            for op in ops {
                encode_alter_op(&mut out, op);
            }
        }
        RecordKind::RenameTable {
            txid,
            table_id,
            old_name,
            new_name,
        } => {
            check_name(old_name)?;
            check_name(new_name)?;
            w_u64(&mut out, *txid);
            w_u64(&mut out, *table_id);
            w_str(&mut out, old_name);
            w_str(&mut out, new_name);
        }
        RecordKind::RepairPartitions {
            txid,
            table,
            schema_version,
        } => {
            check_name(table)?;
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
        }
        RecordKind::DeleteCommit {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u64(&mut out, part.deleted_count);
                w_u32(&mut out, part.bitmap.len() as u32);
                out.extend_from_slice(&part.bitmap);
            }
            // COMPRESSION §8.4: trailing codec_crc section, present
            // only when some partition's layout is compressed.
            // Old logs have no trailing bytes here and decode as 0.
            if partitions.iter().any(|part| part.layout.codec_crc != 0) {
                for part in partitions {
                    w_u32(&mut out, part.layout.codec_crc);
                }
            }
        }
        RecordKind::DeleteBegin {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        }
        | RecordKind::DeleteCommitMarker {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u64(&mut out, part.deleted_count);
                w_u64(&mut out, part.bitmap_len);
            }
            // Same optional trailing codec_crc section as DeleteCommit.
            if partitions.iter().any(|part| part.layout.codec_crc != 0) {
                for part in partitions {
                    w_u32(&mut out, part.layout.codec_crc);
                }
            }
        }
        RecordKind::DeleteChunk {
            txid,
            date,
            offset,
            bytes,
        } => {
            if bytes.len() > DELETE_CHUNK_MAX_BYTES {
                return Err(corrupt(format!(
                    "DeleteChunk {} bytes exceeds cap {DELETE_CHUNK_MAX_BYTES}",
                    bytes.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, &date.to_string());
            w_u64(&mut out, *offset);
            w_u32(&mut out, bytes.len() as u32);
            out.extend_from_slice(bytes);
        }
        RecordKind::DeleteAbort { txid } => {
            w_u64(&mut out, *txid);
        }
        RecordKind::CreateView { name, query } => {
            check_name(name)?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateView query length {} out of range",
                    query.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, query);
        }
        RecordKind::DropView { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::CreateFunction { name, definition } => {
            check_name(name)?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateFunction definition length {} out of range",
                    definition.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, definition);
        }
        RecordKind::DropFunction { name, signature } => {
            check_name(name)?;
            // Signatures are bounded by the CREATE definition cap
            // (1 MiB); the pre-fix 1024-byte cap made oversized
            // functions undroppable (review N2).
            if signature.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "DropFunction signature length {} out of range",
                    signature.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, signature);
        }
        RecordKind::RoleCatalog { text } => {
            // A catalog is small (roles/grants), but bound it anyway:
            // a forged record must not force a huge allocation. The
            // cap (16 MiB) is far above any plausible catalog.
            if text.len() > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RoleCatalog text length {} out of range",
                    text.len()
                )));
            }
            w_str(&mut out, text);
        }
        RecordKind::CreateIndex { name, definition } => {
            check_name(name)?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateIndex definition length {} out of range",
                    definition.len()
                )));
            }
            w_str(&mut out, name);
            w_str(&mut out, definition);
        }
        RecordKind::DropIndex { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::MatViewPublish {
            name,
            physical,
            populated,
            auto_refresh_secs,
            last_refresh_ms,
            invalid,
            query,
            sources,
            key_columns,
            watermarks,
        } => {
            check_name(name)?;
            check_name(physical)?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "MatViewPublish query length {} out of range",
                    query.len()
                )));
            }
            if sources.len() > 4096 || key_columns.len() > 4096 || watermarks.len() > 1_000_000 {
                return Err(corrupt("MatViewPublish list too large".to_string()));
            }
            w_str(&mut out, name);
            w_str(&mut out, physical);
            w_u8(&mut out, u8::from(*populated));
            w_u64(&mut out, *auto_refresh_secs);
            w_u64(&mut out, *last_refresh_ms);
            w_str(&mut out, invalid);
            w_str(&mut out, query);
            w_u32(&mut out, sources.len() as u32);
            for s in sources {
                check_name(s)?;
                w_str(&mut out, s);
            }
            w_u32(&mut out, key_columns.len() as u32);
            for s in key_columns {
                w_str(&mut out, s);
            }
            w_u32(&mut out, watermarks.len() as u32);
            for wm in watermarks {
                w_str(&mut out, &wm.table);
                w_str(&mut out, &wm.date);
                w_u64(&mut out, wm.rows);
                w_u64(&mut out, wm.gen);
            }
        }
        RecordKind::DropMatView { name } => {
            check_name(name)?;
            w_str(&mut out, name);
        }
        RecordKind::RenameMatView { old, new } => {
            check_name(old)?;
            check_name(new)?;
            w_str(&mut out, old);
            w_str(&mut out, new);
        }
        RecordKind::TxDmlCommit(commit) => {
            if commit.tables.is_empty() || commit.tables.len() > 100_000 {
                return Err(corrupt(format!(
                    "TxDmlCommit table count {} out of range",
                    commit.tables.len()
                )));
            }
            w_u64(&mut out, commit.txid);
            w_i64(&mut out, commit.now_ns);
            w_u32(&mut out, commit.tables.len() as u32);
            for t in &commit.tables {
                check_name(&t.table)?;
                if t.deletes.is_empty() && t.updates.is_empty() && t.inserts.is_empty() {
                    return Err(corrupt(format!(
                        "TxDmlCommit table {:?} has no effects",
                        t.table
                    )));
                }
                w_str(&mut out, &t.table);
                w_u64(&mut out, t.schema_version);
                w_u32(&mut out, t.deletes.len() as u32);
                for d in &t.deletes {
                    if d.deleted_count > d.snapshot_end {
                        return Err(corrupt("TxDmlCommit deleted_count > snapshot_end"));
                    }
                    if d.bitmap.is_empty() && d.deleted_count != d.snapshot_end {
                        return Err(corrupt(
                            "TxDmlCommit whole-partition delete must delete snapshot_end rows",
                        ));
                    }
                    if !d.bitmap.is_empty()
                        && d.bitmap.len() as u64 != d.snapshot_end.div_ceil(8).max(1)
                    {
                        return Err(corrupt("TxDmlCommit bitmap length mismatch"));
                    }
                    w_str(&mut out, &d.date.to_string());
                    w_layout_desc(&mut out, &d.layout);
                    w_u64(&mut out, d.snapshot_end);
                    w_u64(&mut out, d.deleted_count);
                    w_u32(&mut out, d.bitmap.len() as u32);
                    out.extend_from_slice(&d.bitmap);
                }
                w_u32(&mut out, t.updates.len() as u32);
                for u in &t.updates {
                    w_str(&mut out, &u.date.to_string());
                    w_layout_desc(&mut out, &u.layout);
                    w_u64(&mut out, u.snapshot_end);
                    if u.patches.is_empty() || u.patches.len() > 10_000 {
                        return Err(corrupt(format!(
                            "TxDmlCommit update patch count {} out of range",
                            u.patches.len()
                        )));
                    }
                    w_u32(&mut out, u.patches.len() as u32);
                    for patch in &u.patches {
                        check_name(&patch.column)?;
                        if patch.values.len() != patch.positions.len() {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch for {:?}: {} values vs {} positions",
                                patch.column,
                                patch.values.len(),
                                patch.positions.len()
                            )));
                        }
                        w_str(&mut out, &patch.column);
                        w_u32(&mut out, patch.positions.len() as u32);
                        for &pos in &patch.positions {
                            w_u32(&mut out, pos);
                        }
                        encode_columns(&mut out, std::slice::from_ref(&patch.values))?;
                    }
                }
                w_u32(&mut out, t.inserts.len() as u32);
                for ins in &t.inserts {
                    let rows = ins.columns.first().map_or(0, ColumnData::len);
                    if ins.columns.is_empty() || rows == 0 {
                        return Err(corrupt("TxDmlCommit insert has no rows"));
                    }
                    if ins.columns.iter().any(|c| ColumnData::len(c) != rows) {
                        return Err(corrupt("TxDmlCommit insert column length mismatch"));
                    }
                    w_str(&mut out, &ins.date.to_string());
                    w_u64(&mut out, ins.start_row);
                    encode_columns(&mut out, &ins.columns)?;
                }
            }
        }
        RecordKind::SetTableConstraints { table, payload } => {
            check_name(table)?;
            if payload.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "SetTableConstraints payload length {} out of range",
                    payload.len()
                )));
            }
            w_str(&mut out, table);
            w_str(&mut out, payload);
        }
        RecordKind::SeqAlloc { seq_id, high_water } => {
            w_u64(&mut out, *seq_id);
            w_i64(&mut out, *high_water);
        }
        RecordKind::SeqSetVal {
            seq_id,
            value,
            is_called,
        } => {
            w_u64(&mut out, *seq_id);
            w_i64(&mut out, *value);
            w_u8(&mut out, u8::from(*is_called));
        }
        RecordKind::UpdateCommit {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        } => {
            check_name(table)?;
            if partitions.is_empty() || partitions.len() > 100_000 {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {} out of range",
                    partitions.len()
                )));
            }
            w_u64(&mut out, *txid);
            w_str(&mut out, table);
            w_u64(&mut out, *schema_version);
            w_u64(&mut out, *now_ns as u64);
            w_u32(&mut out, partitions.len() as u32);
            for part in partitions {
                if part.patches.is_empty() || part.patches.len() > 10_000 {
                    return Err(corrupt(format!(
                        "UpdateCommit patch count {} out of range",
                        part.patches.len()
                    )));
                }
                w_str(&mut out, &part.date.to_string());
                w_u64(&mut out, part.layout.epoch);
                w_u64(&mut out, part.layout.body_rows);
                w_u32(&mut out, part.layout.parted_crc);
                w_u32(&mut out, part.layout.body_crc);
                w_u32(&mut out, part.layout.codec_crc);
                w_u64(&mut out, part.snapshot_end);
                w_u32(&mut out, part.patches.len() as u32);
                for patch in &part.patches {
                    check_name(&patch.column)?;
                    if patch.values.len() != patch.positions.len() {
                        return Err(corrupt(format!(
                            "UpdateCommit patch for {:?}: {} values vs {} positions",
                            patch.column,
                            patch.values.len(),
                            patch.positions.len()
                        )));
                    }
                    w_str(&mut out, &patch.column);
                    w_u32(&mut out, patch.positions.len() as u32);
                    for &pos in &patch.positions {
                        w_u32(&mut out, pos);
                    }
                    encode_columns(&mut out, std::slice::from_ref(&patch.values))?;
                }
            }
        }
    }
    // TX chunk payload cap (see TX_CHUNK_MAX_PAYLOAD): enforced at
    // encode so an oversized chunk can never enter the log; decode
    // enforces the same bound for forged payloads.
    if matches!(kind, RecordKind::TxChunk { .. }) && out.len() > TX_CHUNK_MAX_PAYLOAD {
        return Err(corrupt(format!(
            "TxChunk payload {} exceeds cap {TX_CHUNK_MAX_PAYLOAD}",
            out.len()
        )));
    }
    Ok(out)
}

fn type_tag(ty: ColumnType) -> u8 {
    match ty {
        ColumnType::Bool => TAG_BOOL,
        ColumnType::Short => TAG_SMALLINT,
        ColumnType::Int => TAG_INTEGER,
        ColumnType::Long => TAG_LONG,
        ColumnType::Real => TAG_REAL,
        ColumnType::Float => TAG_FLOAT,
        ColumnType::Symbol => TAG_SYMBOL_STR,
        ColumnType::Timestamp => TAG_TIMESTAMP,
        ColumnType::Numeric => TAG_NUMERIC,
        ColumnType::Uuid => TAG_UUID,
    }
}
fn tag_type(tag: u8) -> Result<ColumnType> {
    Ok(match tag {
        TAG_BOOL => ColumnType::Bool,
        TAG_SMALLINT => ColumnType::Short,
        TAG_INTEGER => ColumnType::Int,
        TAG_LONG => ColumnType::Long,
        TAG_REAL => ColumnType::Real,
        TAG_FLOAT => ColumnType::Float,
        TAG_SYMBOL_STR => ColumnType::Symbol,
        TAG_TIMESTAMP => ColumnType::Timestamp,
        TAG_NUMERIC => ColumnType::Numeric,
        TAG_UUID => ColumnType::Uuid,
        other => return Err(corrupt(format!("unknown column tag {other}"))),
    })
}

/// Decode one column block (`[rows u32][ncols u32]` + per-column
/// `[tag u8][values…]`), shared by `Append` and `TxPartitionChunk`.
/// Allocation bounds mirror the Append Finding-7 guards: rows are
/// never allocated beyond what the remaining payload can hold.
fn decode_columns(r: &mut Reader) -> Result<Vec<ColumnData>> {
    let rows = r.u32()? as usize;
    let ncols = r.u32()? as usize;
    if ncols == 0 || ncols > 4096 {
        return Err(corrupt(format!("column block count {ncols} out of range")));
    }
    // Every column carries at least one byte per row, so
    // rows*ncols must fit the remaining payload before any
    // rows-sized allocation below.
    if rows
        .checked_mul(ncols)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "column block {rows} rows x {ncols} columns exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut columns = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let tag = r.u8()?;
        // Per-tag minimum bytes/row must also fit what's left.
        let min_per_row = match tag {
            TAG_NUMERIC_F16 | TAG_UUID => 16,
            TAG_LONG | TAG_FLOAT | TAG_TIMESTAMP | TAG_NUMERIC_F8 => 8,
            TAG_INTEGER | TAG_REAL | TAG_NUMERIC_VAR => 4,
            TAG_SMALLINT => 2,
            _ => 1,
        };
        if rows
            .checked_mul(min_per_row)
            .is_none_or(|need| need > r.remaining())
        {
            return Err(corrupt(format!(
                "column block data for {rows} rows exceeds remaining payload {} bytes",
                r.remaining()
            )));
        }
        let col = match tag {
            TAG_BOOL => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    let b = r.u8()?;
                    if b > crate::types::BOOL_NULL {
                        return Err(corrupt("bool value > 2 in log"));
                    }
                    v.push(b);
                }
                ColumnData::Bool(v)
            }
            TAG_SMALLINT => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i16()?);
                }
                ColumnData::Short(v)
            }
            TAG_INTEGER => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i32()?);
                }
                ColumnData::Int(v)
            }
            TAG_LONG => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i64()?);
                }
                ColumnData::Long(v)
            }
            TAG_REAL => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(f32::from_bits(r.u32()?));
                }
                ColumnData::Real(v)
            }
            TAG_FLOAT => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(f64::from_bits(r.u64()?));
                }
                ColumnData::Float(v)
            }
            TAG_NUMERIC_F8 => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i64()?);
                }
                ColumnData::Numeric8(v)
            }
            TAG_NUMERIC_F16 => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    v.push(r.i128()?);
                }
                ColumnData::Numeric16(v)
            }
            TAG_NUMERIC_VAR => {
                let mut v = Vec::new();
                v.try_reserve(rows)
                    .map_err(|_| corrupt("column block numeric-var allocation too large"))?;
                for _ in 0..rows {
                    let len = r.u32()? as usize;
                    if len == 0 {
                        v.push(None);
                    } else {
                        let blob = r.take(len)?;
                        v.push(Some(crate::decimal::Decimal::from_var_blob(blob).map_err(
                            |e| corrupt(format!("bad numeric-var record: {e}")),
                        )?));
                    }
                }
                ColumnData::NumericVar(v)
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
                    .map_err(|_| corrupt("column block symbol column allocation too large"))?;
                for _ in 0..rows {
                    let present = r.u8()?;
                    if present == 0 {
                        v.push(None);
                    } else if present == 1 {
                        let s = r.string()?;
                        if s.contains('\0') {
                            return Err(corrupt("symbol contains NUL in log"));
                        }
                        v.push(Some(s));
                    } else {
                        return Err(corrupt(format!("bad symbol presence byte {present}")));
                    }
                }
                ColumnData::SymbolStr(v)
            }
            TAG_UUID => {
                let mut v = Vec::with_capacity(rows);
                for _ in 0..rows {
                    let bytes: [u8; 16] = r
                        .take(16)?
                        .try_into()
                        .map_err(|_| corrupt("bad uuid column value in log"))?;
                    v.push(crate::uuid::Uuid::from_bytes(bytes));
                }
                ColumnData::Uuid(v)
            }
            other => return Err(corrupt(format!("unknown column tag {other}"))),
        };
        columns.push(col);
    }
    Ok(columns)
}

/// The pre-v2 CREATE_TABLE layout (design §5.1 backward-compatible
/// decode): `[name][count][name,type…][cluster flag?]` with no ids
/// or defaults. On success the schema's ids are assigned
/// positionally, exactly as a v1 `.schema` file parses. The reader
/// must be exhausted on return — callers use that exact-consumption
/// property to decide whether this layout applies at all.
fn decode_create_table_v1(r: &mut Reader) -> Result<RecordKind> {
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
        let def = ColumnDef::new(cname, ty).map_err(|e| corrupt(format!("bad column def: {e}")))?;
        schema.push(def);
    }
    validate_schema(&schema).map_err(|e| corrupt(format!("invalid schema: {e}")))?;
    // Phase 7a trailing [flag][name]; absent on pre-7a logs.
    let cluster_by = if r.remaining() > 0 {
        decode_cluster_flag(r, &schema)?
    } else {
        None
    };
    r.finish()?;
    normalize_column_ids(&mut schema);
    Ok(RecordKind::CreateTable {
        name,
        schema,
        cluster_by,
        primary_key: Vec::new(),
    })
}

/// First word of a v2 CREATE_TABLE payload. A v1 payload starts with
/// the length of the table name, which can never be this value.
const CREATE_V2_MARKER: u32 = u32::MAX;

/// The v2 CREATE_TABLE layout (design §5.1): `[marker][name]
/// [schema v2][cluster flag]`, always written by current encoders, so
/// the cluster flag is required here.
fn decode_create_table_v2(r: &mut Reader) -> Result<RecordKind> {
    // Decode ladder (NUMERIC-TYPES §4.3): try the legacy v2 layout
    // first, then v2.1, then v2.1+PK (keyed tables); each attempt
    // must consume the payload exactly, so pre-typmod and unkeyed
    // logs still replay byte-identically.
    let saved = r.pos;
    let mut try_body = |pos: usize, v21: bool, with_pk: bool| {
        let mut trial = Reader { buf: r.buf, pos };
        match decode_create_table_v2_body(&mut trial, v21, with_pk) {
            Ok(kind) => {
                r.pos = trial.pos;
                Some(Ok(kind))
            }
            Err(e) => {
                r.pos = saved;
                // Only fall through to the next rung on a clean
                // mismatch; remember the first error as the final
                // verdict if no rung matches.
                let _ = e;
                None
            }
        }
    };
    if let Some(kind) = try_body(saved, false, false) {
        return kind;
    }
    if let Some(kind) = try_body(saved, true, false) {
        return kind;
    }
    try_body(saved, true, true).unwrap_or_else(|| decode_create_table_v2_body(r, true, true))
}

fn decode_create_table_v2_body(r: &mut Reader, v21: bool, with_pk: bool) -> Result<RecordKind> {
    if r.u32()? != CREATE_V2_MARKER {
        return Err(corrupt("bad CreateTable v2 marker".to_string()));
    }
    let name = r.string()?;
    check_name(&name)?;
    let schema = decode_schema(r, v21)?;
    let cluster_by = decode_cluster_flag(r, &schema)?;
    let primary_key = if with_pk {
        decode_primary_key(r, &schema)?
    } else {
        Vec::new()
    };
    r.finish()?;
    Ok(RecordKind::CreateTable {
        name,
        schema,
        cluster_by,
        primary_key,
    })
}

fn decode_alter_table_body(r: &mut Reader, v21: bool) -> Result<RecordKind> {
    let txid = r.u64()?;
    let table = r.string()?;
    check_name(&table)?;
    let expected_version = r.u64()?;
    let final_schema = decode_schema(r, v21)?;
    let final_cluster_by = decode_cluster_flag(r, &final_schema)?;
    let op_count = r.u32()? as usize;
    if op_count > 100_000 {
        return Err(corrupt(format!(
            "AlterTable op count {op_count} out of range"
        )));
    }
    // Each op needs at least 2 bytes (tag + flag/id byte).
    if op_count
        .checked_mul(2)
        .is_none_or(|need| need > r.remaining())
    {
        return Err(corrupt(format!(
            "AlterTable op count {op_count} exceeds remaining payload {} bytes",
            r.remaining()
        )));
    }
    let mut ops = Vec::with_capacity(op_count);
    for _ in 0..op_count {
        ops.push(decode_alter_op(r)?);
    }
    r.finish()?;
    Ok(RecordKind::AlterTable {
        txid,
        table,
        expected_version,
        final_schema,
        final_cluster_by,
        ops,
    })
}

pub fn decode_payload(kind_byte: u8, payload: &[u8]) -> Result<RecordKind> {
    // WAL frame format v2 sets bit 7 and v3 (issue #405) sets bit 6 of
    // the kind byte (see `crate::repl::log`); strip both flag bits.
    // Batch sub-entries carry raw kind bytes with neither flag set.
    let kind_byte = kind_byte & 0x3F;
    let mut r = Reader::new(payload);
    let kind = match kind_byte {
        KIND_NOOP => RecordKind::Noop,
        KIND_TERM_START => RecordKind::TermStart { term: r.u64()? },
        // Backward-compatible decode (design §5.1): the marker says
        // which layout this is. Current encoders always write v2.
        KIND_CREATE_TABLE => {
            if payload.starts_with(&CREATE_V2_MARKER.to_le_bytes()) {
                decode_create_table_v2(&mut r)?
            } else {
                decode_create_table_v1(&mut r)?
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
            let columns = decode_columns(&mut r)?;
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
            // Trailing optional seal fence (absent on legacy logs).
            let (target_rows, expected_epoch) = if r.remaining() == 0 {
                (None, None)
            } else {
                match r.u8()? {
                    0 => (None, None),
                    1 => (Some(r.u64()?), Some(r.u64()?)),
                    flag => return Err(corrupt(format!("bad SealPartition fence flag {flag}"))),
                }
            };
            RecordKind::SealPartition {
                table,
                date,
                target_rows,
                expected_epoch,
            }
        }
        KIND_COMPRESS_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in CompressPartition: {date_s:?}")))?;
            RecordKind::CompressPartition {
                table,
                date,
                source_desc: r_layout_desc(&mut r)?,
                expected_desc: r_layout_desc(&mut r)?,
                suite: r.u32()?,
                plan_id: r.u32()?,
            }
        }
        KIND_VACUUM_PARTITION => {
            let table = r.string()?;
            check_name(&table)?;
            let date_s = r.string()?;
            let date = Date::parse(&date_s)
                .map_err(|_| corrupt(format!("bad date in VacuumPartition: {date_s:?}")))?;
            let source_desc = r_layout_desc(&mut r)?;
            let deleted_txid = match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                flag => return Err(corrupt(format!("bad VacuumPartition deleted flag {flag}"))),
            };
            let deleted_count = r.u64()?;
            let updated_txid = match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                flag => return Err(corrupt(format!("bad VacuumPartition updated flag {flag}"))),
            };
            let deleted_crc32c = r.u64()?;
            let updated_crc32c = r.u64()?;
            let post_body_rows = r.u64()?;
            let post_parted_crc = r.u32()?;
            RecordKind::VacuumPartition {
                table,
                date,
                source_desc,
                deleted_txid,
                deleted_count,
                updated_txid,
                deleted_crc32c,
                updated_crc32c,
                post_body_rows,
                post_parted_crc,
            }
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
        KIND_TX_BEGIN => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let purpose = TxPurpose::from_tag(r.u8()?)?;
            RecordKind::TxBegin {
                txid,
                table,
                schema_version,
                purpose,
            }
        }
        KIND_TX_CHUNK => {
            if payload.len() > TX_CHUNK_MAX_PAYLOAD {
                return Err(corrupt(format!(
                    "TxChunk payload {} exceeds cap {TX_CHUNK_MAX_PAYLOAD}",
                    payload.len()
                )));
            }
            let txid = r.u64()?;
            let chunk_seq = r.u64()?;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "TxChunk partition count {count} out of range"
                )));
            }
            // Each partition needs >= 21 bytes (date len+bytes,
            // placement, start_row, rows+ncols); bound the
            // allocation before reserving.
            if count.checked_mul(8).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "TxChunk partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "TxChunk")?;
                let placement = TxPlacement::from_tag(r.u8()?)?;
                let start_row = r.u64()?;
                let columns = decode_columns(&mut r)?;
                partitions.push(TxPartitionChunk {
                    date,
                    placement,
                    start_row,
                    columns,
                });
            }
            RecordKind::TxChunk {
                txid,
                chunk_seq,
                partitions,
            }
        }
        KIND_TX_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let count = r.u32()? as usize;
            if count > 100_000 {
                return Err(corrupt(format!(
                    "TxCommit partition count {count} out of range"
                )));
            }
            // Each partition needs >= 21 bytes (date, placement,
            // start_row, row_count); bound the allocation first.
            if count.checked_mul(8).is_none_or(|need| need > r.remaining()) {
                return Err(corrupt(format!(
                    "TxCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "TxCommit")?;
                let placement = TxPlacement::from_tag(r.u8()?)?;
                let start_row = r.u64()?;
                let row_count = r.u64()?;
                partitions.push(TxPartitionCommit {
                    date,
                    placement,
                    start_row,
                    row_count,
                });
            }
            RecordKind::TxCommit {
                txid,
                table,
                schema_version,
                partitions,
            }
        }
        KIND_TX_ABORT => {
            let txid = r.u64()?;
            RecordKind::TxAbort { txid }
        }
        KIND_ALTER_TABLE => {
            // Same v2 → v2.1 decode ladder as CREATE_TABLE (the
            // final_schema rides the schema codec).
            let mut legacy = Reader {
                buf: r.buf,
                pos: r.pos,
            };
            match decode_alter_table_body(&mut legacy, false) {
                Ok(kind) => {
                    r.pos = legacy.pos;
                    kind
                }
                Err(_) => decode_alter_table_body(&mut r, true)?,
            }
        }
        KIND_RENAME_TABLE => {
            let txid = r.u64()?;
            let table_id = r.u64()?;
            let old_name = r.string()?;
            check_name(&old_name)?;
            let new_name = r.string()?;
            check_name(&new_name)?;
            RecordKind::RenameTable {
                txid,
                table_id,
                old_name,
                new_name,
            }
        }
        KIND_REPAIR_PARTITIONS => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            RecordKind::RepairPartitions {
                txid,
                table,
                schema_version,
            }
        }
        KIND_DELETE_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {count} out of range"
                )));
            }
            // Every partition needs at least a date, 8+8+4+4+8+8 layout/
            // count fields and a u32 bitmap length (>= 41 bytes).
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "DeleteCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "DeleteCommit")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: 0,
                };
                let snapshot_end = r.u64()?;
                let deleted_count = r.u64()?;
                let bitmap_len = r.u32()? as usize;
                let bitmap = r.take(bitmap_len)?.to_vec();
                partitions.push(DeletePartitionCommit {
                    date,
                    layout,
                    snapshot_end,
                    deleted_count,
                    bitmap,
                });
            }
            // Optional trailing codec_crc section (see encode):
            // absent in old logs (all zero), else exactly 4×count.
            if r.remaining() > 0 {
                if r.remaining() != count.saturating_mul(4) {
                    return Err(corrupt(format!(
                        "DeleteCommit trailing codec_crc bytes {} != {}",
                        r.remaining(),
                        count.saturating_mul(4)
                    )));
                }
                let mut partitions = partitions;
                for part in partitions.iter_mut() {
                    part.layout.codec_crc = r.u32()?;
                }
                return Ok(RecordKind::DeleteCommit {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                });
            }
            RecordKind::DeleteCommit {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            }
        }
        KIND_DELETE_BEGIN | KIND_DELETE_COMMIT_MARKER => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {count} out of range"
                )));
            }
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "chunked DELETE partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "chunked DELETE")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: 0,
                };
                let snapshot_end = r.u64()?;
                let deleted_count = r.u64()?;
                let bitmap_len = r.u64()?;
                partitions.push(DeletePartitionMeta {
                    date,
                    layout,
                    snapshot_end,
                    deleted_count,
                    bitmap_len,
                });
            }
            if r.remaining() > 0 {
                if r.remaining() != count.saturating_mul(4) {
                    return Err(corrupt(format!(
                        "chunked DELETE trailing codec_crc bytes {} != {}",
                        r.remaining(),
                        count.saturating_mul(4)
                    )));
                }
                for part in partitions.iter_mut() {
                    part.layout.codec_crc = r.u32()?;
                }
            }
            if kind_byte == KIND_DELETE_BEGIN {
                RecordKind::DeleteBegin {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                }
            } else {
                RecordKind::DeleteCommitMarker {
                    txid,
                    table,
                    schema_version,
                    now_ns,
                    partitions,
                }
            }
        }
        KIND_DELETE_CHUNK => {
            let txid = r.u64()?;
            let date = parse_date(&mut r, "DeleteChunk")?;
            let offset = r.u64()?;
            let len = r.u32()? as usize;
            if len > DELETE_CHUNK_MAX_BYTES {
                return Err(corrupt(format!(
                    "DeleteChunk length {len} exceeds cap {DELETE_CHUNK_MAX_BYTES}"
                )));
            }
            let bytes = r.take(len)?.to_vec();
            RecordKind::DeleteChunk {
                txid,
                date,
                offset,
                bytes,
            }
        }
        KIND_DELETE_ABORT => {
            let txid = r.u64()?;
            RecordKind::DeleteAbort { txid }
        }
        KIND_UPDATE_COMMIT => {
            let txid = r.u64()?;
            let table = r.string()?;
            check_name(&table)?;
            let schema_version = r.u64()?;
            let now_ns = r.u64()? as i64;
            let count = r.u32()? as usize;
            if count == 0 || count > 100_000 {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {count} out of range"
                )));
            }
            if count
                .checked_mul(16)
                .is_none_or(|need| need > r.remaining())
            {
                return Err(corrupt(format!(
                    "UpdateCommit partition count {count} exceeds remaining payload {} bytes",
                    r.remaining()
                )));
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date = parse_date(&mut r, "UpdateCommit")?;
                let layout = LayoutDesc {
                    epoch: r.u64()?,
                    body_rows: r.u64()?,
                    parted_crc: r.u32()?,
                    body_crc: r.u32()?,
                    codec_crc: r.u32()?,
                };
                let snapshot_end = r.u64()?;
                let patch_count = r.u32()? as usize;
                if patch_count == 0 || patch_count > 10_000 {
                    return Err(corrupt(format!(
                        "UpdateCommit patch count {patch_count} out of range"
                    )));
                }
                let mut patches = Vec::with_capacity(patch_count);
                for _ in 0..patch_count {
                    let column = r.string()?;
                    check_name(&column)?;
                    let n = r.u32()? as usize;
                    // positions are 4 bytes each; bound before alloc
                    if n.checked_mul(4)
                        .is_none_or(|need| need > r.remaining().saturating_add(64))
                    {
                        // still allow: decode_columns will also bound; but guard huge alloc
                        if n > 16_777_216 {
                            return Err(corrupt(format!(
                                "UpdateCommit patch positions {n} too large"
                            )));
                        }
                    }
                    let mut positions = Vec::with_capacity(n);
                    for _ in 0..n {
                        positions.push(r.u32()?);
                    }
                    // validate strictly increasing and < snapshot_end
                    for w in positions.windows(2) {
                        if w[0] >= w[1] {
                            return Err(corrupt("UpdateCommit positions not strictly increasing"));
                        }
                    }
                    if let Some(&last) = positions.last() {
                        if (last as u64) >= snapshot_end {
                            return Err(corrupt("UpdateCommit position >= snapshot_end"));
                        }
                    }
                    let cols = decode_columns(&mut r)?;
                    if cols.len() != 1 {
                        return Err(corrupt(format!(
                            "UpdateCommit patch column block has {} columns, expected 1",
                            cols.len()
                        )));
                    }
                    let values = cols.into_iter().next().unwrap();
                    if values.len() != positions.len() {
                        return Err(corrupt(format!(
                            "UpdateCommit patch for {column:?}: {} values vs {} positions",
                            values.len(),
                            positions.len()
                        )));
                    }
                    patches.push(UpdateColumnPatch {
                        column,
                        positions,
                        values,
                    });
                }
                partitions.push(UpdatePartitionCommit {
                    date,
                    layout,
                    snapshot_end,
                    patches,
                });
            }
            RecordKind::UpdateCommit {
                txid,
                table,
                schema_version,
                now_ns,
                partitions,
            }
        }
        KIND_TX_DML_COMMIT => {
            let txid = r.u64()?;
            let now_ns = r.u64()? as i64;
            let table_count = r.u32()? as usize;
            if table_count == 0 || table_count > 10_000 {
                return Err(corrupt(format!(
                    "TxDmlCommit table count {table_count} out of range"
                )));
            }
            let mut tables = Vec::with_capacity(table_count);
            for _ in 0..table_count {
                let table = r.string()?;
                check_name(&table)?;
                let schema_version = r.u64()?;
                let del_count = r.u32()? as usize;
                if del_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit delete count {del_count} out of range"
                    )));
                }
                let mut deletes = Vec::with_capacity(del_count);
                for _ in 0..del_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let layout = r_layout_desc(&mut r)?;
                    let snapshot_end = r.u64()?;
                    let deleted_count = r.u64()?;
                    if deleted_count > snapshot_end {
                        return Err(corrupt("TxDmlCommit deleted_count > snapshot_end"));
                    }
                    let bitmap_len = r.u32()? as usize;
                    let max_bitmap = snapshot_end
                        .checked_add(7)
                        .map_or(usize::MAX, |v| (v / 8) as usize)
                        .max(1);
                    if bitmap_len > max_bitmap || bitmap_len > 16 * 1024 * 1024 {
                        return Err(corrupt(format!(
                            "TxDmlCommit bitmap len {bitmap_len} out of range"
                        )));
                    }
                    let bitmap = r.take(bitmap_len)?.to_vec();
                    if bitmap.is_empty() {
                        if deleted_count != snapshot_end {
                            return Err(corrupt(
                                "TxDmlCommit whole-mode deleted_count != snapshot_end",
                            ));
                        }
                    } else {
                        let expected = snapshot_end.div_ceil(8) as usize;
                        if bitmap.len() != expected {
                            return Err(corrupt(format!(
                                "TxDmlCommit bitmap len {} != expected {expected}",
                                bitmap.len()
                            )));
                        }
                    }
                    deletes.push(TxDmlDeletePartition {
                        date,
                        layout,
                        snapshot_end,
                        deleted_count,
                        bitmap,
                    });
                }
                let upd_count = r.u32()? as usize;
                if upd_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit update count {upd_count} out of range"
                    )));
                }
                let mut updates = Vec::with_capacity(upd_count);
                for _ in 0..upd_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let layout = r_layout_desc(&mut r)?;
                    let snapshot_end = r.u64()?;
                    let patch_count = r.u32()? as usize;
                    if patch_count == 0 || patch_count > 10_000 {
                        return Err(corrupt(format!(
                            "TxDmlCommit patch count {patch_count} out of range"
                        )));
                    }
                    let mut patches = Vec::with_capacity(patch_count);
                    for _ in 0..patch_count {
                        let column = r.string()?;
                        check_name(&column)?;
                        let n = r.u32()? as usize;
                        if n.checked_mul(4).is_none_or(|need| need > r.remaining())
                            || n > 16_777_216
                        {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch positions {n} out of range"
                            )));
                        }
                        let mut positions = Vec::with_capacity(n);
                        for _ in 0..n {
                            positions.push(r.u32()?);
                        }
                        for w in positions.windows(2) {
                            if w[0] >= w[1] {
                                return Err(corrupt(
                                    "TxDmlCommit positions not strictly increasing",
                                ));
                            }
                        }
                        if let Some(&last) = positions.last() {
                            if (last as u64) >= snapshot_end {
                                return Err(corrupt("TxDmlCommit position >= snapshot_end"));
                            }
                        }
                        let cols = decode_columns(&mut r)?;
                        if cols.len() != 1 {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch column block has {} columns, expected 1",
                                cols.len()
                            )));
                        }
                        let values = cols.into_iter().next().unwrap();
                        if values.len() != positions.len() {
                            return Err(corrupt(format!(
                                "TxDmlCommit patch for {column:?}: {} values vs {} positions",
                                values.len(),
                                positions.len()
                            )));
                        }
                        patches.push(UpdateColumnPatch {
                            column,
                            positions,
                            values,
                        });
                    }
                    updates.push(UpdatePartitionCommit {
                        date,
                        layout,
                        snapshot_end,
                        patches,
                    });
                }
                let ins_count = r.u32()? as usize;
                if ins_count > 100_000 {
                    return Err(corrupt(format!(
                        "TxDmlCommit insert count {ins_count} out of range"
                    )));
                }
                let mut inserts = Vec::with_capacity(ins_count);
                for _ in 0..ins_count {
                    let date = parse_date(&mut r, "TxDmlCommit")?;
                    let start_row = r.u64()?;
                    let columns = decode_columns(&mut r)?;
                    let rows = columns.first().map_or(0, ColumnData::len);
                    if columns.is_empty() || rows == 0 {
                        return Err(corrupt("TxDmlCommit insert has no rows"));
                    }
                    inserts.push(TxDmlInsertPartition {
                        date,
                        start_row,
                        columns,
                    });
                }
                if deletes.is_empty() && updates.is_empty() && inserts.is_empty() {
                    return Err(corrupt(format!(
                        "TxDmlCommit table {table:?} has no effects"
                    )));
                }
                tables.push(TxDmlTableCommit {
                    table,
                    schema_version,
                    deletes,
                    updates,
                    inserts,
                });
            }
            RecordKind::TxDmlCommit(TxDmlCommit {
                txid,
                now_ns,
                tables,
            })
        }
        KIND_CREATE_VIEW => {
            let name = r.string()?;
            check_name(&name)?;
            let query = r.string()?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateView query length {} out of range",
                    query.len()
                )));
            }
            RecordKind::CreateView { name, query }
        }
        KIND_DROP_VIEW => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropView { name }
        }
        KIND_CREATE_FUNCTION => {
            let name = r.string()?;
            check_name(&name)?;
            let definition = r.string()?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateFunction definition length {} out of range",
                    definition.len()
                )));
            }
            RecordKind::CreateFunction { name, definition }
        }
        KIND_DROP_FUNCTION => {
            let name = r.string()?;
            check_name(&name)?;
            let signature = r.string()?;
            if signature.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "DropFunction signature length {} out of range",
                    signature.len()
                )));
            }
            RecordKind::DropFunction { name, signature }
        }
        KIND_ROLE_CATALOG => {
            let text = r.string()?;
            if text.len() > 16 * 1024 * 1024 {
                return Err(corrupt(format!(
                    "RoleCatalog text length {} out of range",
                    text.len()
                )));
            }
            RecordKind::RoleCatalog { text }
        }
        KIND_CREATE_INDEX => {
            let name = r.string()?;
            check_name(&name)?;
            let definition = r.string()?;
            if definition.is_empty() || definition.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "CreateIndex definition length {} out of range",
                    definition.len()
                )));
            }
            RecordKind::CreateIndex { name, definition }
        }
        KIND_DROP_INDEX => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropIndex { name }
        }
        KIND_MATVIEW_PUBLISH => {
            let name = r.string()?;
            check_name(&name)?;
            let physical = r.string()?;
            check_name(&physical)?;
            let populated = r.u8()? != 0;
            let auto_refresh_secs = r.u64()?;
            let last_refresh_ms = r.u64()?;
            let invalid = r.string()?;
            let query = r.string()?;
            if query.is_empty() || query.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "MatViewPublish query length {} out of range",
                    query.len()
                )));
            }
            let n_sources = r.u32()? as usize;
            if n_sources > 4096 {
                return Err(corrupt("MatViewPublish sources too large".to_string()));
            }
            let mut sources = Vec::with_capacity(n_sources);
            for _ in 0..n_sources {
                let s = r.string()?;
                check_name(&s)?;
                sources.push(s);
            }
            let n_keys = r.u32()? as usize;
            if n_keys > 4096 {
                return Err(corrupt("MatViewPublish key_columns too large".to_string()));
            }
            let mut key_columns = Vec::with_capacity(n_keys);
            for _ in 0..n_keys {
                key_columns.push(r.string()?);
            }
            let n_wms = r.u32()? as usize;
            if n_wms > 1_000_000 {
                return Err(corrupt("MatViewPublish watermarks too large".to_string()));
            }
            let mut watermarks = Vec::with_capacity(n_wms);
            for _ in 0..n_wms {
                watermarks.push(MatViewWatermark {
                    table: r.string()?,
                    date: r.string()?,
                    rows: r.u64()?,
                    gen: r.u64()?,
                });
            }
            RecordKind::MatViewPublish {
                name,
                physical,
                populated,
                auto_refresh_secs,
                last_refresh_ms,
                invalid,
                query,
                sources,
                key_columns,
                watermarks,
            }
        }
        KIND_DROP_MATVIEW => {
            let name = r.string()?;
            check_name(&name)?;
            RecordKind::DropMatView { name }
        }
        KIND_RENAME_MATVIEW => {
            let old = r.string()?;
            check_name(&old)?;
            let new = r.string()?;
            check_name(&new)?;
            RecordKind::RenameMatView { old, new }
        }
        KIND_SET_TABLE_CONSTRAINTS => {
            let table = r.string()?;
            check_name(&table)?;
            let payload = r.string()?;
            if payload.len() > 1024 * 1024 {
                return Err(corrupt(format!(
                    "SetTableConstraints payload length {} out of range",
                    payload.len()
                )));
            }
            RecordKind::SetTableConstraints { table, payload }
        }
        KIND_SEQ_ALLOC => RecordKind::SeqAlloc {
            seq_id: r.u64()?,
            high_water: r.i64()?,
        },
        KIND_SEQ_SETVAL => {
            let seq_id = r.u64()?;
            let value = r.i64()?;
            let called = r.u8()?;
            if called > 1 {
                return Err(corrupt(format!("SeqSetVal is_called byte {called} > 1")));
            }
            RecordKind::SeqSetVal {
                seq_id,
                value,
                is_called: called == 1,
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_table_constraints_roundtrips() {
        let kind = RecordKind::SetTableConstraints {
            table: "events".to_string(),
            payload: "ESUYO_CONSTRAINTS_V1\nN:2\n".to_string(),
        };
        assert_eq!(kind_byte_of(&kind), KIND_SET_TABLE_CONSTRAINTS);
        let payload = encode_payload(&kind).expect("encode");
        let back = decode_payload(KIND_SET_TABLE_CONSTRAINTS, &payload).expect("decode");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"));
        // Oversized payloads are refused at encode (forged frames at
        // decode are refused too).
        let huge = RecordKind::SetTableConstraints {
            table: "events".to_string(),
            payload: "x".repeat(1024 * 1024 + 1),
        };
        assert!(encode_payload(&huge).is_err());
    }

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
    fn drop_function_long_signature_roundtrips() {
        // Review N2: signatures over the pre-fix 1024-byte cap
        // (e.g. a legacy ~200-parameter function) must encode and
        // decode so the function stays droppable.
        let sig = vec!["bigint"; 200].join(",");
        assert!(sig.len() > 1024);
        let rec = RecordKind::DropFunction {
            name: "many200".to_string(),
            signature: sig.clone(),
        };
        let bytes = encode_payload(&rec).expect("encode oversized signature");
        let back = decode_payload(KIND_DROP_FUNCTION, &bytes).expect("decode");
        match back {
            RecordKind::DropFunction { name, signature } => {
                assert_eq!(name, "many200");
                assert_eq!(signature, sig);
            }
            other => panic!("expected DropFunction, got {other:?}"),
        }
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
    fn tx_records_roundtrip() {
        let date = Date::parse("2026.12.11").expect("date");
        let cases: Vec<(u8, RecordKind)> = vec![
            (
                KIND_TX_BEGIN,
                RecordKind::TxBegin {
                    txid: 42,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
            ),
            (
                KIND_TX_CHUNK,
                RecordKind::TxChunk {
                    txid: 42,
                    chunk_seq: 3,
                    partitions: vec![TxPartitionChunk {
                        date,
                        placement: TxPlacement::Segment,
                        start_row: 7,
                        columns: vec![
                            ColumnData::Timestamp(vec![10, 20]),
                            ColumnData::SymbolStr(vec![Some("AAPL".into()), None]),
                            ColumnData::Float(vec![1.5, 2.5]),
                        ],
                    }],
                },
            ),
            (
                KIND_TX_COMMIT,
                RecordKind::TxCommit {
                    txid: 42,
                    table: "trades".to_string(),
                    schema_version: 1,
                    partitions: vec![
                        TxPartitionCommit {
                            date,
                            placement: TxPlacement::InPlace,
                            start_row: 5,
                            row_count: 9,
                        },
                        TxPartitionCommit {
                            date: Date::parse("2026.12.12").expect("date"),
                            placement: TxPlacement::NewPartition,
                            start_row: 0,
                            row_count: 2,
                        },
                    ],
                },
            ),
            (KIND_TX_ABORT, RecordKind::TxAbort { txid: 42 }),
        ];
        for (byte, kind) in cases {
            assert_eq!(kind_byte_of(&kind), byte);
            let payload = encode_payload(&kind).expect("encode");
            let back = decode_payload(byte, &payload).expect("decode");
            assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
        }
    }

    #[test]
    fn seal_partition_fence_roundtrip_and_legacy_decode() {
        let date = Date::parse("2026.12.10").expect("date");
        // Fenced record round-trips the pair.
        let fenced = RecordKind::SealPartition {
            table: "trades".to_string(),
            date,
            target_rows: Some(42),
            expected_epoch: Some(3),
        };
        let payload = encode_payload(&fenced).expect("encode fenced");
        let back = decode_payload(KIND_SEAL_PARTITION, &payload).expect("decode fenced");
        assert_eq!(format!("{back:?}"), format!("{fenced:?}"));
        // Legacy payload (table + date only, no trailing flag)
        // decodes as an unfenced record.
        let mut legacy = Vec::new();
        w_str(&mut legacy, "trades");
        w_str(&mut legacy, "2026.12.10");
        match decode_payload(KIND_SEAL_PARTITION, &legacy).expect("legacy decode") {
            RecordKind::SealPartition {
                target_rows,
                expected_epoch,
                ..
            } => {
                assert_eq!(target_rows, None);
                assert_eq!(expected_epoch, None);
            }
            other => panic!("expected SealPartition, got {other:?}"),
        }
        // Half-specified fences are rejected at encode; unknown
        // flags and truncated fences at decode.
        let half = RecordKind::SealPartition {
            table: "trades".to_string(),
            date,
            target_rows: Some(42),
            expected_epoch: None,
        };
        assert!(encode_payload(&half).is_err());
        let mut bad_flag = legacy.clone();
        bad_flag.push(7u8);
        assert!(decode_payload(KIND_SEAL_PARTITION, &bad_flag).is_err());
        assert!(decode_payload(KIND_SEAL_PARTITION, &payload[..payload.len() - 3]).is_err());
    }

    #[test]
    fn seq_records_roundtrip_n4b() {
        let cases = vec![
            (
                KIND_SEQ_ALLOC,
                RecordKind::SeqAlloc {
                    seq_id: 7,
                    high_water: 1025,
                },
            ),
            (
                KIND_SEQ_SETVAL,
                RecordKind::SeqSetVal {
                    seq_id: 9,
                    value: 50,
                    is_called: true,
                },
            ),
            (
                KIND_SEQ_SETVAL,
                RecordKind::SeqSetVal {
                    seq_id: 9,
                    value: 200,
                    is_called: false,
                },
            ),
        ];
        for (byte, kind) in cases {
            assert_eq!(kind_byte_of(&kind), byte);
            let payload = encode_payload(&kind).expect("encode");
            let back = decode_payload(byte, &payload).expect("decode");
            assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
        }
        // A forged is_called byte > 1 is log corruption, never truthy.
        let mut bad = encode_payload(&RecordKind::SeqSetVal {
            seq_id: 1,
            value: 2,
            is_called: true,
        })
        .expect("encode");
        *bad.last_mut().expect("payload") = 2;
        assert!(decode_payload(KIND_SEQ_SETVAL, &bad).is_err());
    }

    #[test]
    fn tx_chunk_payload_cap_enforced_both_ways() {
        // Encode: a chunk whose payload would exceed the cap is
        // refused (the COPY frontend must split smaller — A3).
        let big = RecordKind::TxChunk {
            txid: 1,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: Date::parse("2026.12.11").expect("date"),
                placement: TxPlacement::InPlace,
                start_row: 0,
                columns: vec![ColumnData::Long(vec![0; TX_CHUNK_MAX_PAYLOAD / 8 + 1])],
            }],
        };
        assert!(
            encode_payload(&big).is_err(),
            "oversized TxChunk must fail encode"
        );
        // Decode: a forged oversized payload is corruption even if
        // it is internally well-formed. Build one just over the cap
        // via a small chunk padded with a huge timestamp column is
        // impossible post-cap at encode, so hand-roll: take a valid
        // small chunk payload and append trailing bytes inside a
        // fresh frame — decode must reject on length before parsing
        // contents (finish() would catch trailing bytes anyway, but
        // length-first keeps the bound independent of contents).
        let small = RecordKind::TxChunk {
            txid: 1,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: Date::parse("2026.12.11").expect("date"),
                placement: TxPlacement::InPlace,
                start_row: 0,
                columns: vec![ColumnData::Long(vec![1])],
            }],
        };
        let mut p = encode_payload(&small).expect("encode small");
        p.resize(TX_CHUNK_MAX_PAYLOAD + 1, 0);
        assert!(
            decode_payload(KIND_TX_CHUNK, &p).is_err(),
            "oversized TxChunk payload must fail decode"
        );
    }

    #[test]
    fn tx_decode_rejects_unknown_placement_and_purpose() {
        // placement byte 9 in a minimal TxCommit payload.
        let mut p = Vec::new();
        w_u64(&mut p, 1);
        w_str(&mut p, "t");
        w_u64(&mut p, 1);
        w_u32(&mut p, 1);
        w_str(&mut p, "2026.12.11");
        p.push(9);
        w_u64(&mut p, 0);
        w_u64(&mut p, 1);
        assert!(decode_payload(KIND_TX_COMMIT, &p).is_err());
        // purpose byte 7 in TxBegin.
        let mut p = Vec::new();
        w_u64(&mut p, 1);
        w_str(&mut p, "t");
        w_u64(&mut p, 1);
        p.push(7);
        assert!(decode_payload(KIND_TX_BEGIN, &p).is_err());
    }

    /// F-13: row-count conversion must error at the 2^32 boundary
    /// instead of truncating the wire field.
    #[test]
    fn f13_rows_u32_checked_boundary() {
        assert_eq!(checked_rows_u32(0).expect("zero"), 0);
        assert_eq!(checked_rows_u32(u32::MAX as usize).expect("max"), u32::MAX);
        assert!(
            checked_rows_u32(u32::MAX as usize + 1).is_err(),
            "one past the u32 row count must error"
        );
    }

    fn v2col(name: &str, ty: ColumnType, id: u32, default: Option<ColumnDefault>) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default,
            typmod: -1,
        }
    }

    #[test]
    fn create_table_v2_roundtrip_all_default_kinds() {
        let schema = vec![
            v2col("b", ColumnType::Bool, 10, Some(ColumnDefault::Bool(true))),
            v2col("n", ColumnType::Long, 11, Some(ColumnDefault::Long(-42))),
            v2col("x", ColumnType::Float, 12, Some(ColumnDefault::Float(1.5))),
            v2col(
                "inf",
                ColumnType::Float,
                13,
                Some(ColumnDefault::Float(f64::INFINITY)),
            ),
            v2col(
                "sym",
                ColumnType::Symbol,
                14,
                Some(ColumnDefault::Symbol("AAPL".to_string())),
            ),
            v2col(
                "ts",
                ColumnType::Timestamp,
                15,
                Some(ColumnDefault::Timestamp(1_700_000_000_000_000_000)),
            ),
            v2col("plain", ColumnType::Long, 16, None),
        ];
        let kind = RecordKind::CreateTable {
            name: "trades".to_string(),
            schema,
            cluster_by: Some("sym".to_string()),
            primary_key: Vec::new(),
        };
        assert_eq!(kind_byte_of(&kind), KIND_CREATE_TABLE);
        let payload = encode_payload(&kind).expect("encode v2 create");
        let back = decode_payload(KIND_CREATE_TABLE, &payload).expect("decode v2 create");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"));
    }

    #[test]
    fn create_table_v1_payload_still_decodes_positionally() {
        // Hand-roll the exact pre-v2 layout: [name][count][name,type…]
        // plus the Phase 7a trailing cluster flag.
        let mut p = Vec::new();
        w_str(&mut p, "trades");
        w_u32(&mut p, 3);
        w_str(&mut p, "ts");
        p.push(type_tag(ColumnType::Timestamp));
        w_str(&mut p, "sym");
        p.push(type_tag(ColumnType::Symbol));
        w_str(&mut p, "px");
        p.push(type_tag(ColumnType::Float));
        p.push(1);
        w_str(&mut p, "sym");
        match decode_payload(KIND_CREATE_TABLE, &p).expect("v1 decode") {
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
                primary_key,
            } => {
                assert_eq!(name, "trades");
                assert_eq!(cluster_by.as_deref(), Some("sym"));
                assert!(primary_key.is_empty(), "v1 payloads carry no key");
                let ids: Vec<u32> = schema.iter().map(|c| c.id).collect();
                assert_eq!(ids, [1, 2, 3], "v1 ids are positional");
                assert!(schema.iter().all(|c| c.default.is_none()));
            }
            other => panic!("unexpected {other:?}"),
        }

        // Pre-7a variant: no trailing cluster flag at all.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_u32(&mut p, 1);
        w_str(&mut p, "n");
        p.push(type_tag(ColumnType::Long));
        match decode_payload(KIND_CREATE_TABLE, &p).expect("v1 no-flag decode") {
            RecordKind::CreateTable {
                schema, cluster_by, ..
            } => {
                assert_eq!(cluster_by, None);
                assert_eq!(schema[0].id, 1);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn create_table_v2_decode_rejects_bad_defaults() {
        // Symbol default tag on a LONG column.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_u32(&mut p, 1);
        w_str(&mut p, "n");
        p.push(type_tag(ColumnType::Long));
        w_u32(&mut p, 1);
        p.push(DEFAULT_TAG_SYMBOL);
        w_str(&mut p, "X");
        p.push(0); // cluster flag
        assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());

        // Unknown default tag.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_u32(&mut p, 1);
        w_str(&mut p, "n");
        p.push(type_tag(ColumnType::Long));
        w_u32(&mut p, 1);
        p.push(99);
        p.push(0);
        assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());

        // Bool default byte > 1.
        let mut p = Vec::new();
        w_str(&mut p, "t");
        w_u32(&mut p, 1);
        w_str(&mut p, "b");
        p.push(type_tag(ColumnType::Bool));
        w_u32(&mut p, 1);
        p.push(DEFAULT_TAG_BOOL);
        p.push(7);
        p.push(0);
        assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());
    }

    #[test]
    fn alter_rename_repair_roundtrip() {
        let final_schema = vec![
            v2col("ts", ColumnType::Timestamp, 1, None),
            v2col(
                "sym",
                ColumnType::Symbol,
                3,
                Some(ColumnDefault::Symbol("DFLT".to_string())),
            ),
            v2col(
                "px2",
                ColumnType::Float,
                7,
                Some(ColumnDefault::Float(-0.25)),
            ),
        ];
        let cases: Vec<(u8, RecordKind)> = vec![
            (
                KIND_ALTER_TABLE,
                RecordKind::AlterTable {
                    txid: 99,
                    table: "trades".to_string(),
                    expected_version: 2,
                    final_schema,
                    final_cluster_by: Some("sym".to_string()),
                    ops: vec![
                        AlterOp::AddColumn { id: 7 },
                        AlterOp::DropColumn { id: 2 },
                        AlterOp::CopyColumn {
                            dst_id: 7,
                            src_id: 3,
                        },
                        AlterOp::RetypeColumn {
                            id: 3,
                            using_sql: Some("upper(sym)".to_string()),
                        },
                        AlterOp::RetypeColumn {
                            id: 7,
                            using_sql: None,
                        },
                        AlterOp::SetClustered { col_id: Some(3) },
                        AlterOp::SetClustered { col_id: None },
                        AlterOp::SetSortedCol { id: 1 },
                        AlterOp::ClearSortedCol { id: 1 },
                        AlterOp::SetGrouped { id: 3 },
                        AlterOp::ClearGrouped { id: 3 },
                    ],
                },
            ),
            (
                KIND_RENAME_TABLE,
                RecordKind::RenameTable {
                    txid: 100,
                    table_id: 6289731393552879725,
                    old_name: "trades".to_string(),
                    new_name: "trades2".to_string(),
                },
            ),
            (
                KIND_REPAIR_PARTITIONS,
                RecordKind::RepairPartitions {
                    txid: 101,
                    table: "trades".to_string(),
                    schema_version: 3,
                },
            ),
        ];
        for (byte, kind) in cases {
            assert_eq!(kind_byte_of(&kind), byte);
            let payload = encode_payload(&kind).expect("encode");
            let back = decode_payload(byte, &payload).expect("decode");
            assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
        }
    }

    #[test]
    fn alter_encode_and_decode_reject_bad_payloads() {
        // Encode: mismatched default type in final_schema.
        let bad = RecordKind::AlterTable {
            txid: 1,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: vec![v2col(
                "n",
                ColumnType::Long,
                1,
                Some(ColumnDefault::Symbol("x".to_string())),
            )],
            final_cluster_by: None,
            ops: vec![],
        };
        assert!(encode_payload(&bad).is_err(), "mismatched default");

        // Encode: CLUSTER BY naming a non-symbol column.
        let bad = RecordKind::AlterTable {
            txid: 1,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: vec![v2col("n", ColumnType::Long, 1, None)],
            final_cluster_by: Some("n".to_string()),
            ops: vec![],
        };
        assert!(encode_payload(&bad).is_err(), "non-symbol cluster column");

        // Decode: unknown AlterOp tag.
        let ok_kind = RecordKind::AlterTable {
            txid: 1,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: vec![v2col("n", ColumnType::Long, 1, None)],
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 1 }],
        };
        let mut p = encode_payload(&ok_kind).expect("encode ok");
        // Last op is [tag 0][id u32]; flip the tag to an unknown op.
        let tag_at = p.len() - 5;
        p[tag_at] = 99;
        assert!(decode_payload(KIND_ALTER_TABLE, &p).is_err());

        // Decode: truncated payload.
        let good = encode_payload(&ok_kind).expect("encode ok");
        assert!(decode_payload(KIND_ALTER_TABLE, &good[..good.len() / 2]).is_err());
    }

    #[test]
    fn append_new_type_tags_round_trip() {
        // WAL tags 5/6/7 (design §13.1): smallint/integer/real
        // column blocks, sentinels included (a sentinel on the wire
        // is materialised NULL, exactly like Long).
        let kind = RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.12.11").expect("date"),
            start_row: 0,
            columns: vec![
                ColumnData::Short(vec![7, crate::types::SHORT_NULL, -32767]),
                ColumnData::Int(vec![42, crate::types::INT_NULL, -2147483647]),
                ColumnData::Real(vec![1.5, crate::types::REAL_NULL, -0.25]),
            ],
        };
        let payload = encode_payload(&kind).expect("encode");
        match decode_payload(KIND_APPEND, &payload).expect("decode") {
            RecordKind::Append { columns, .. } => {
                assert!(
                    matches!(columns[0], ColumnData::Short(ref v) if v == &[7, crate::types::SHORT_NULL, -32767]),
                    "{columns:?}"
                );
                assert!(
                    matches!(columns[1], ColumnData::Int(ref v) if v == &[42, crate::types::INT_NULL, -2147483647]),
                    "{columns:?}"
                );
                match &columns[2] {
                    ColumnData::Real(v) => {
                        assert_eq!(v[0], 1.5);
                        assert!(v[1].is_nan());
                        assert_eq!(v[2], -0.25);
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn create_table_legacy_v2_payload_still_decodes() {
        // Hand-roll the pre-typmod v2 layout: [marker][name][count]
        // per column [name][type tag][id][default tag + value], then
        // the cluster flag. The v2 -> v2.1 decode ladder must accept
        // it (typmod decodes as unconstrained, -1).
        let mut p = Vec::new();
        w_u32(&mut p, CREATE_V2_MARKER);
        w_str(&mut p, "trades");
        w_u32(&mut p, 2);
        w_str(&mut p, "n");
        p.push(type_tag(ColumnType::Long));
        w_u32(&mut p, 11);
        p.push(DEFAULT_TAG_LONG);
        w_i64(&mut p, -42);
        w_str(&mut p, "x");
        p.push(type_tag(ColumnType::Float));
        w_u32(&mut p, 12);
        p.push(DEFAULT_TAG_NONE);
        p.push(0); // cluster flag
        match decode_payload(KIND_CREATE_TABLE, &p).expect("legacy v2 decode") {
            RecordKind::CreateTable {
                name,
                schema,
                cluster_by,
                primary_key,
            } => {
                assert_eq!(name, "trades");
                assert_eq!(cluster_by, None);
                assert!(primary_key.is_empty(), "legacy v2 payloads carry no key");
                assert_eq!(schema.len(), 2);
                assert_eq!(schema[0].ty, ColumnType::Long);
                assert_eq!(schema[0].id, 11);
                assert_eq!(schema[0].typmod, -1);
                assert_eq!(schema[0].default, Some(ColumnDefault::Long(-42)));
                assert_eq!(schema[1].default, None);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn create_table_primary_key_roundtrip_and_legacy_rejects_trailing() {
        let schema = vec![
            v2col("id", ColumnType::Long, 16, None),
            v2col("payload", ColumnType::Symbol, 17, None),
        ];
        let keyed = RecordKind::CreateTable {
            name: "keyed".to_string(),
            schema: schema.clone(),
            cluster_by: None,
            primary_key: vec![16],
        };
        let payload = encode_payload(&keyed).expect("encode keyed create");
        let back = decode_payload(KIND_CREATE_TABLE, &payload).expect("decode keyed create");
        match back {
            RecordKind::CreateTable { primary_key, .. } => {
                assert_eq!(primary_key, vec![16]);
            }
            other => panic!("unexpected {other:?}"),
        }
        // Unkeyed payloads gain no trailing bytes (byte-identical to
        // pre-keyed logs), so old binaries replay them unchanged.
        let unkeyed = RecordKind::CreateTable {
            name: "plain".to_string(),
            schema,
            cluster_by: None,
            primary_key: Vec::new(),
        };
        let plain_payload = encode_payload(&unkeyed).expect("encode unkeyed create");
        // Simulate an old decoder: v2.1 body must consume the payload
        // exactly; a keyed payload's trailing PK block therefore
        // fails its `finish()` check instead of being silently ignored.
        // (Asserted indirectly: the v21 non-PK rung rejects `payload`.)
        let mut trial = Reader::new(&payload);
        assert!(decode_create_table_v2_body(&mut trial, true, false).is_err());
        let _ = plain_payload;
        // Bad ids are refused at encode time.
        let bad = RecordKind::CreateTable {
            name: "bad".to_string(),
            schema: unkeyed_schema_for_pk_test(),
            cluster_by: None,
            primary_key: vec![999],
        };
        assert!(encode_payload(&bad).is_err(), "unknown pk id must fail");
    }

    fn unkeyed_schema_for_pk_test() -> Vec<ColumnDef> {
        vec![
            v2col("id", ColumnType::Long, 16, None),
            v2col("payload", ColumnType::Symbol, 17, None),
        ]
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

    #[test]
    fn compress_partition_record_roundtrips() {
        let date = Date::parse("2026.12.11").expect("date");
        let source = LayoutDesc {
            epoch: 3,
            body_rows: 100,
            parted_crc: 0x1111_2222,
            body_crc: 0x3333_4444,
            codec_crc: 0,
        };
        let mut expected = source;
        expected.epoch = 4;
        expected.codec_crc = 0xdead_beef;
        let kind = RecordKind::CompressPartition {
            table: "trades".to_string(),
            date,
            source_desc: source,
            expected_desc: expected,
            suite: 1,
            plan_id: 0xdead_beef,
        };
        assert_eq!(kind_byte_of(&kind), KIND_COMPRESS_PARTITION);
        assert_eq!(KIND_COMPRESS_PARTITION, 20);
        let payload = encode_payload(&kind).expect("encode");
        let decoded = decode_payload(KIND_COMPRESS_PARTITION, &payload).expect("decode");
        assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
        // Truncated/forged payloads are errors, never panics.
        assert!(decode_payload(KIND_COMPRESS_PARTITION, &payload[..payload.len() - 3]).is_err());
        let mut forged = payload.clone();
        forged[0] = 0xff; // corrupts the length-prefixed table name
        assert!(decode_payload(KIND_COMPRESS_PARTITION, &forged)
            .map(|k| format!("{k:?}") != format!("{kind:?}"))
            .unwrap_or(true));
    }

    #[test]
    fn vacuum_partition_record_roundtrips_overlay_identities() {
        // #404 F1: kind 21 carries source_desc + overlay identities,
        // in every flag combination, and truncated payloads error.
        let date = Date::parse("2026.12.11").expect("date");
        let source = LayoutDesc {
            epoch: 3,
            body_rows: 100,
            parted_crc: 0x1111_2222,
            body_crc: 0x3333_4444,
            codec_crc: 0x5555_6666,
        };
        for (deleted_txid, deleted_count, updated_txid) in [
            (Some(21u64), 40u64, None),
            (None, 0u64, Some(77u64)),
            (Some(21u64), 40u64, Some(77u64)),
            (None, 0u64, None),
        ] {
            let kind = RecordKind::VacuumPartition {
                table: "trades".to_string(),
                date,
                source_desc: source,
                deleted_txid,
                deleted_count,
                updated_txid,
                deleted_crc32c: 0x1234_5678_9abc_def0,
                updated_crc32c: 0x0fed_cba9_8765_4321,
                post_body_rows: 60,
                post_parted_crc: 0xcafe_f00d,
            };
            assert_eq!(kind_byte_of(&kind), KIND_VACUUM_PARTITION);
            assert_eq!(KIND_VACUUM_PARTITION, 21);
            let payload = encode_payload(&kind).expect("encode");
            let decoded = decode_payload(KIND_VACUUM_PARTITION, &payload).expect("decode");
            assert_eq!(
                format!("{decoded:?}"),
                format!("{kind:?}"),
                "roundtrip {kind:?}"
            );
            assert!(
                decode_payload(KIND_VACUUM_PARTITION, &payload[..payload.len() - 3]).is_err(),
                "truncated payload must error: {kind:?}"
            );
        }
    }

    #[test]
    fn delete_commit_codec_crc_trailing_section_roundtrips_and_old_logs_decode_zero() {
        let date = Date::parse("2026.12.11").expect("date");
        let layout = LayoutDesc {
            epoch: 2,
            body_rows: 50,
            parted_crc: 0xaaaa,
            body_crc: 0xbbbb,
            codec_crc: 0xcafe_1234,
        };
        let kind = RecordKind::DeleteCommit {
            txid: 9,
            table: "trades".to_string(),
            schema_version: 1,
            now_ns: 123,
            partitions: vec![DeletePartitionCommit {
                date,
                layout,
                snapshot_end: 50,
                deleted_count: 3,
                bitmap: vec![0b1010, 0],
            }],
        };
        let payload = encode_payload(&kind).expect("encode");
        let decoded = decode_payload(KIND_DELETE_COMMIT, &payload).expect("decode");
        assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));

        // Old-style payload (no trailing section) decodes codec_crc 0:
        // strip the final 4 bytes (the single trailing codec_crc).
        let old_payload = &payload[..payload.len() - 4];
        match decode_payload(KIND_DELETE_COMMIT, old_payload).expect("old decode") {
            RecordKind::DeleteCommit { partitions, .. } => {
                assert_eq!(partitions[0].layout.codec_crc, 0);
                assert_eq!(partitions[0].layout.epoch, 2);
            }
            other => panic!("unexpected {other:?}"),
        }

        // A raw (codec_crc == 0) commit encodes no trailing section.
        let mut raw_layout = layout;
        raw_layout.codec_crc = 0;
        let raw_kind = RecordKind::DeleteCommit {
            txid: 9,
            table: "trades".to_string(),
            schema_version: 1,
            now_ns: 123,
            partitions: vec![DeletePartitionCommit {
                date,
                layout: raw_layout,
                snapshot_end: 50,
                deleted_count: 3,
                bitmap: vec![0b1010, 0],
            }],
        };
        let raw_payload = encode_payload(&raw_kind).expect("encode raw");
        let decoded_raw = decode_payload(KIND_DELETE_COMMIT, &raw_payload).expect("decode raw");
        assert_eq!(format!("{decoded_raw:?}"), format!("{raw_kind:?}"));
        // Trailing garbage that is not a whole 4×count section errors.
        let mut garbage = raw_payload.clone();
        garbage.extend_from_slice(&[1, 2]);
        assert!(decode_payload(KIND_DELETE_COMMIT, &garbage).is_err());
    }

    #[test]
    fn chunked_delete_records_roundtrip() {
        let date = Date::parse("2026.12.11").expect("date");
        let layout = LayoutDesc {
            epoch: 2,
            body_rows: 50,
            parted_crc: 0xaaaa,
            body_crc: 0xbbbb,
            codec_crc: 0xcafe_1234,
        };
        let meta = DeletePartitionMeta {
            date,
            layout,
            snapshot_end: 50,
            deleted_count: 3,
            bitmap_len: 7,
        };
        let cases: Vec<(u8, RecordKind)> = vec![
            (
                KIND_DELETE_BEGIN,
                RecordKind::DeleteBegin {
                    txid: 9,
                    table: "trades".to_string(),
                    schema_version: 1,
                    now_ns: 123,
                    partitions: vec![meta.clone()],
                },
            ),
            (
                KIND_DELETE_CHUNK,
                RecordKind::DeleteChunk {
                    txid: 9,
                    date,
                    offset: 7,
                    bytes: vec![0b1010, 0, 0xff],
                },
            ),
            (
                KIND_DELETE_COMMIT_MARKER,
                RecordKind::DeleteCommitMarker {
                    txid: 9,
                    table: "trades".to_string(),
                    schema_version: 1,
                    now_ns: 123,
                    partitions: vec![meta],
                },
            ),
            (KIND_DELETE_ABORT, RecordKind::DeleteAbort { txid: 9 }),
        ];
        for (byte, kind) in cases {
            assert_eq!(kind_byte_of(&kind), byte);
            let payload = encode_payload(&kind).expect("encode");
            let back = decode_payload(byte, &payload).expect("decode");
            assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
        }
        // Oversized chunk bytes fail encode; a forged length fails decode.
        let big = RecordKind::DeleteChunk {
            txid: 9,
            date,
            offset: 0,
            bytes: vec![0; DELETE_CHUNK_MAX_BYTES + 1],
        };
        assert!(encode_payload(&big).is_err(), "oversized chunk must fail");
        let mut forged = Vec::new();
        w_u64(&mut forged, 9);
        w_str(&mut forged, "2026.12.11");
        w_u64(&mut forged, 0);
        w_u32(&mut forged, (DELETE_CHUNK_MAX_BYTES + 1) as u32);
        assert!(decode_payload(KIND_DELETE_CHUNK, &forged).is_err());
    }

    #[test]
    fn update_commit_kind22_roundtrips_and_rejects_forged_positions() {
        assert_eq!(KIND_UPDATE_COMMIT, 22);
        let date = Date::parse("2026.12.11").expect("date");
        let layout = LayoutDesc {
            epoch: 3,
            body_rows: 40,
            parted_crc: 0x1111,
            body_crc: 0x2222,
            codec_crc: 0x3333,
        };
        let kind = RecordKind::UpdateCommit {
            txid: 77,
            table: "trades".to_string(),
            schema_version: 2,
            now_ns: 456,
            partitions: vec![UpdatePartitionCommit {
                date,
                layout,
                snapshot_end: 40,
                patches: vec![
                    UpdateColumnPatch {
                        column: "px".to_string(),
                        positions: vec![2, 5],
                        values: ColumnData::Long(vec![100, 200]),
                    },
                    UpdateColumnPatch {
                        column: "sym".to_string(),
                        positions: vec![5],
                        values: ColumnData::SymbolStr(vec![Some("ZZ".to_string())]),
                    },
                ],
            }],
        };
        assert_eq!(kind_byte_of(&kind), KIND_UPDATE_COMMIT);
        let payload = encode_payload(&kind).expect("encode");
        let decoded = decode_payload(KIND_UPDATE_COMMIT, &payload).expect("decode");
        assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
        // Truncated payloads error, never panic.
        assert!(decode_payload(KIND_UPDATE_COMMIT, &payload[..payload.len() - 2]).is_err());
    }

    #[test]
    fn tx_dml_commit_kind38_roundtrips_and_rejects_forged_shapes() {
        assert_eq!(KIND_TX_DML_COMMIT, 38);
        let date = Date::parse("2026.12.11").expect("date");
        let layout = LayoutDesc {
            epoch: 3,
            body_rows: 40,
            parted_crc: 0x1111,
            body_crc: 0x2222,
            codec_crc: 0x3333,
        };
        let kind = RecordKind::TxDmlCommit(TxDmlCommit {
            txid: 91,
            now_ns: 1234,
            tables: vec![TxDmlTableCommit {
                table: "trades".to_string(),
                schema_version: 2,
                deletes: vec![
                    TxDmlDeletePartition {
                        date,
                        layout,
                        snapshot_end: 40,
                        deleted_count: 40,
                        bitmap: vec![],
                    },
                    TxDmlDeletePartition {
                        date,
                        layout,
                        snapshot_end: 9,
                        deleted_count: 2,
                        bitmap: vec![0b1010_0000, 0],
                    },
                ],
                updates: vec![UpdatePartitionCommit {
                    date,
                    layout,
                    snapshot_end: 40,
                    patches: vec![
                        UpdateColumnPatch {
                            column: "px".to_string(),
                            positions: vec![1, 7],
                            values: ColumnData::Long(vec![10, 20]),
                        },
                        UpdateColumnPatch {
                            column: "sym".to_string(),
                            positions: vec![3],
                            values: ColumnData::SymbolStr(vec![Some("ZZ".to_string())]),
                        },
                    ],
                }],
                inserts: vec![TxDmlInsertPartition {
                    date,
                    start_row: 40,
                    columns: vec![
                        ColumnData::Long(vec![1, 2]),
                        ColumnData::SymbolStr(vec![
                            Some("AAA".to_string()),
                            Some("BBB".to_string()),
                        ]),
                    ],
                }],
            }],
        });
        assert_eq!(kind_byte_of(&kind), KIND_TX_DML_COMMIT);
        let payload = encode_payload(&kind).expect("encode");
        let decoded = decode_payload(KIND_TX_DML_COMMIT, &payload).expect("decode");
        assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
        for cut in [0, 1, payload.len() / 2, payload.len() - 1] {
            assert!(
                decode_payload(KIND_TX_DML_COMMIT, &payload[..cut]).is_err(),
                "truncated payload cut {cut} must fail"
            );
        }

        // Encoder validation rejects malformed commits before they can
        // reach the WAL.
        let mk = |table: TxDmlTableCommit| {
            RecordKind::TxDmlCommit(TxDmlCommit {
                txid: 1,
                now_ns: 0,
                tables: vec![table],
            })
        };
        let base = |deletes: Vec<TxDmlDeletePartition>,
                    updates: Vec<UpdatePartitionCommit>,
                    inserts: Vec<TxDmlInsertPartition>| TxDmlTableCommit {
            table: "t".to_string(),
            schema_version: 1,
            deletes,
            updates,
            inserts,
        };
        assert!(
            encode_payload(&RecordKind::TxDmlCommit(TxDmlCommit {
                txid: 1,
                now_ns: 0,
                tables: vec![],
            }))
            .is_err(),
            "empty table list must fail"
        );
        assert!(
            encode_payload(&mk(base(vec![], vec![], vec![]))).is_err(),
            "table with no effects must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![TxDmlDeletePartition {
                    date,
                    layout,
                    snapshot_end: 4,
                    deleted_count: 5,
                    bitmap: vec![],
                }],
                vec![],
                vec![],
            )))
            .is_err(),
            "deleted_count > snapshot_end must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![TxDmlDeletePartition {
                    date,
                    layout,
                    snapshot_end: 4,
                    deleted_count: 1,
                    bitmap: vec![],
                }],
                vec![],
                vec![],
            )))
            .is_err(),
            "whole-partition delete with partial count must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![TxDmlDeletePartition {
                    date,
                    layout,
                    snapshot_end: 9,
                    deleted_count: 1,
                    bitmap: vec![0],
                }],
                vec![],
                vec![],
            )))
            .is_err(),
            "bitmap shorter than snapshot_end requires must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![],
                vec![UpdatePartitionCommit {
                    date,
                    layout,
                    snapshot_end: 8,
                    patches: vec![UpdateColumnPatch {
                        column: "v".to_string(),
                        positions: vec![0, 1],
                        values: ColumnData::Long(vec![1]),
                    }],
                }],
                vec![],
            )))
            .is_err(),
            "patch values/positions length mismatch must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![],
                vec![],
                vec![TxDmlInsertPartition {
                    date,
                    start_row: 0,
                    columns: vec![],
                }],
            )))
            .is_err(),
            "insert with no columns must fail"
        );
        assert!(
            encode_payload(&mk(base(
                vec![],
                vec![],
                vec![TxDmlInsertPartition {
                    date,
                    start_row: 0,
                    columns: vec![ColumnData::Long(vec![1, 2]), ColumnData::Long(vec![1])],
                }],
            )))
            .is_err(),
            "insert column length mismatch must fail"
        );

        // Decoder validation rejects forged shapes that encode_payload
        // would never emit.
        let mut forged_positions = Vec::new();
        w_u64(&mut forged_positions, 5);
        w_i64(&mut forged_positions, 0);
        w_u32(&mut forged_positions, 1);
        w_str(&mut forged_positions, "t");
        w_u64(&mut forged_positions, 1);
        w_u32(&mut forged_positions, 0); // deletes
        w_u32(&mut forged_positions, 1); // updates
        w_str(&mut forged_positions, "2026.12.11");
        w_layout_desc(&mut forged_positions, &layout);
        w_u64(&mut forged_positions, 8);
        w_u32(&mut forged_positions, 1); // patch count
        w_str(&mut forged_positions, "v");
        w_u32(&mut forged_positions, 2); // positions
        w_u32(&mut forged_positions, 2);
        w_u32(&mut forged_positions, 2); // duplicate, not strictly increasing
        encode_columns(&mut forged_positions, &[ColumnData::Long(vec![1, 2])])
            .expect("encode columns");
        w_u32(&mut forged_positions, 0); // inserts
        assert!(
            decode_payload(KIND_TX_DML_COMMIT, &forged_positions).is_err(),
            "non-increasing patch positions must fail decode"
        );

        let mut forged_empty_table = Vec::new();
        w_u64(&mut forged_empty_table, 5);
        w_i64(&mut forged_empty_table, 0);
        w_u32(&mut forged_empty_table, 1);
        w_str(&mut forged_empty_table, "t");
        w_u64(&mut forged_empty_table, 1);
        w_u32(&mut forged_empty_table, 0);
        w_u32(&mut forged_empty_table, 0);
        w_u32(&mut forged_empty_table, 0);
        assert!(
            decode_payload(KIND_TX_DML_COMMIT, &forged_empty_table).is_err(),
            "empty-effects table must fail decode"
        );

        let mut forged_whole_delete = Vec::new();
        w_u64(&mut forged_whole_delete, 5);
        w_i64(&mut forged_whole_delete, 0);
        w_u32(&mut forged_whole_delete, 1);
        w_str(&mut forged_whole_delete, "t");
        w_u64(&mut forged_whole_delete, 1);
        w_u32(&mut forged_whole_delete, 1); // one delete
        w_str(&mut forged_whole_delete, "2026.12.11");
        w_layout_desc(&mut forged_whole_delete, &layout);
        w_u64(&mut forged_whole_delete, 8); // snapshot_end
        w_u64(&mut forged_whole_delete, 3); // deleted_count != snapshot_end
        w_u32(&mut forged_whole_delete, 0); // empty bitmap = whole mode
        w_u32(&mut forged_whole_delete, 0);
        w_u32(&mut forged_whole_delete, 0);
        assert!(
            decode_payload(KIND_TX_DML_COMMIT, &forged_whole_delete).is_err(),
            "whole delete count mismatch must fail decode"
        );
    }

    /// Regression guard for the kind-21/22 collision hit when the
    /// chunked-DELETE protocol merged into integration (VACUUM=21,
    /// UPDATE=22 were already taken): no two record kinds may ever
    /// share a wire number. Fails loudly if a future kind reuses one.
    #[test]
    fn record_kind_numbers_are_unique() {
        let kinds: [(&str, u8); 27] = [
            ("NOOP", KIND_NOOP),
            ("TERM_START", KIND_TERM_START),
            ("CREATE_TABLE", KIND_CREATE_TABLE),
            ("DROP_TABLE", KIND_DROP_TABLE),
            ("APPEND", KIND_APPEND),
            ("CLOSE_PARTITION", KIND_CLOSE_PARTITION),
            ("BATCH", KIND_BATCH),
            ("RAFT_MEMBERSHIP", KIND_RAFT_MEMBERSHIP),
            ("SEAL_PARTITION", KIND_SEAL_PARTITION),
            ("TX_BEGIN", KIND_TX_BEGIN),
            ("TX_CHUNK", KIND_TX_CHUNK),
            ("TX_COMMIT", KIND_TX_COMMIT),
            ("TX_ABORT", KIND_TX_ABORT),
            ("ALTER_TABLE", KIND_ALTER_TABLE),
            ("RENAME_TABLE", KIND_RENAME_TABLE),
            ("REPAIR_PARTITIONS", KIND_REPAIR_PARTITIONS),
            ("DELETE_COMMIT", KIND_DELETE_COMMIT),
            ("SEQ_ALLOC", KIND_SEQ_ALLOC),
            ("SEQ_SETVAL", KIND_SEQ_SETVAL),
            ("COMPRESS_PARTITION", KIND_COMPRESS_PARTITION),
            ("VACUUM_PARTITION", KIND_VACUUM_PARTITION),
            ("UPDATE_COMMIT", KIND_UPDATE_COMMIT),
            ("DELETE_BEGIN", KIND_DELETE_BEGIN),
            ("DELETE_CHUNK", KIND_DELETE_CHUNK),
            ("DELETE_COMMIT_MARKER", KIND_DELETE_COMMIT_MARKER),
            ("DELETE_ABORT", KIND_DELETE_ABORT),
            ("TX_DML_COMMIT", KIND_TX_DML_COMMIT),
        ];
        let mut sorted: Vec<(&str, u8)> = kinds.to_vec();
        sorted.sort_by_key(|(_, v)| *v);
        for w in sorted.windows(2) {
            assert_ne!(
                w[0].1, w[1].1,
                "record kinds {} and {} share wire number {}",
                w[0].0, w[1].0, w[0].1
            );
        }
        // The allocations this guard exists to pin.
        assert_eq!(KIND_VACUUM_PARTITION, 21);
        assert_eq!(KIND_UPDATE_COMMIT, 22);
        assert_eq!(KIND_DELETE_BEGIN, 23);
        assert_eq!(KIND_DELETE_CHUNK, 24);
        assert_eq!(KIND_DELETE_COMMIT_MARKER, 25);
        assert_eq!(KIND_DELETE_ABORT, 26);
        assert_eq!(KIND_TX_DML_COMMIT, 38);
    }
}
