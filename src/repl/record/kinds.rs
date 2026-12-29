use super::*;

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
/// `CorruptLog` and fence cleanly — see <https://tsdb.esuyo.com/docs/run/upgrading/>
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
/// <https://tsdb.esuyo.com/docs/run/upgrading/> ("Upgrading a replicated cluster").
pub const KIND_ROLE_CATALOG: u8 = 33;
/// CREATE INDEX (kind 31): payload `[name][definition]` where
/// `definition` is the canonical `CREATE [UNIQUE] INDEX ...`
/// statement text. Older binaries reject this kind as
/// `CorruptLog` and fence cleanly — see <https://tsdb.esuyo.com/docs/run/upgrading/>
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
        /// never a silent ignore. See <https://tsdb.esuyo.com/docs/run/upgrading/>.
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
        /// Lowest tombstoned physical position in the fenced bitmap
        /// (`None` when `deleted_count == 0`, and on legacy frames
        /// predating this trailing field). Computed at log time
        /// from the same loaded tombstone state the CRC fence pins,
        /// so every node derives it identically. The #485 replay
        /// proof compares it against an UpdateCommit's patched
        /// positions: a vacuum whose lowest removed position lies
        /// above every patched position cannot have shifted them.
        deleted_min_pos: Option<u64>,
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
