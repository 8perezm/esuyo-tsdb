# Atomic COPY and schema changes (`ALTER TABLE`)

Status: DESIGN ONLY. This document specifies two features to implement
later, on top of the parallel `fix/storage-correctness` branch. It changes
no behaviour by itself.

- **Design A — PostgreSQL-style atomic `COPY ... FROM STDIN`.** A failed
  COPY (bad row, client error/disconnect/cancel, full disk, crash at any
  point) inserts **zero** rows. A successful COPY makes **all** its rows
  visible together, durably. No reader — local query, follower, gateway
  client, or Raft node — ever sees a prefix of a COPY.
- **Design B — schema changes** mapped from PostgreSQL `ALTER TABLE` (and
  a small number of documented extensions where PostgreSQL has no
  equivalent), with kdb+/dbmaint parity for exactly the listed operations:
  add column with default; drop column; rename column; copy column;
  reorder columns; change column type / apply a function to a column;
  rename table; repair partitions missing a column; list/find columns;
  set/remove column attributes. Nothing beyond that list is designed here.

Both designs share one mechanism — **bytes land invisibly beyond an
in-memory visible watermark, one durable commit marker decides, then
the watermark publishes all partitions together** — because both are
multi-partition changes that must appear atomically. Section 2 defines
that shared mechanism (including, in §2.7, the fsync/byte budget that
constrains it: INSERT pays nothing extra, COPY stays within 10% of
today's rows/s); Sections 3 and 4 specialise it. Design A (COPY) lands
first and independently; Design B (ALTER) builds on it afterwards
(§10).

Revision note: draft 1 staged every write through segment files behind
a persistent per-partition `.rows` checkpoint. Review established that
this is both too slow (a segment write + merge copy per row) and
fragile (a checkpoint file some writer path forgets can delete
committed rows). This revision drops `.rows` entirely (§2.3) and makes
segment staging only the contended fallback (§2.1).

Revision note 2 (owner decision, A3 frontend redesign — supersedes the
placement/token machinery below wherever they conflict): **INSERT has
priority over COPY.** A streaming COPY must never block INSERTs, not
even INSERTs into the same table+date. The COPY frontend therefore
emits **`Segment` placement for disk tables always** (in-memory tables
keep the substrate's in-memory `InPlace` staging, likewise invisible
until commit): chunk bytes land only in `.seg-<txid>--*` files, live
column files are untouched while streaming, and **no append token is
ever held**. Segment start rows are allocated at commit apply (in log
order, under the mode's commit serialisation), not reserved while
streaming. The only time an INSERT waits for a COPY is the short
commit window (merge/publish), serialised per mode: standalone
`commit_lock` held across allocation+journal+merge+publish, manual
`repl_write_lock` across log+apply of the commit, Raft write gate +
pipeline barrier across the commit proposal. Publishing into an empty
partition is **zero-copy**: segment files rename into the live
generation instead of being copied, with crash-safe redo of partial
renames (§3.2). The `InPlace`/`NewPartition` substrate placements and
their apply/recovery machinery are retained (A2 tests, future ALTER
builds) but the COPY frontend no longer emits them for disk tables,
and the cross-process `.txbound` visibility bounds and per-partition
append-token registry built for the in-place design are removed.

---

## 1. Grounding: what the code does today

All references are to this branch (`design/copy-and-alter`) unless marked
"storage-correctness", meaning the parallel worktree
`../storage-correctness` (commit `c6625a1`, "storage/repl: recover on
every open, crash-safe seal attrs, dictionary before columns, verify
overlapping replay, surface fsync errors"). **Prerequisite: Design A/B
assume `fix/storage-correctness` lands first.** It already provides:
recovery-on-open in all modes behind the data-directory writer lock
(read-only degradation when another process holds the lock),
dictionary-fsync-before-column-bytes ordering in `Table::append` /
`flush_partition_buffers_and_symbols`, safety invariants in
`recover_partition_dir`, and overlapping-replay verification in
`repl/apply.rs` (`verify_overlapping_prefix`). This design extends those
hooks; it does not duplicate them.

### 1.1 COPY today is chunk-commit, not atomic

- `src/pg/copy.rs:1-9` documents the semantics: rows are appended in
  chunks of `--copy-chunk-rows` (default 100_000, `PgConfig` in
  `src/pg/mod.rs`, flag in `src/bin/esuyo-server.rs:40`); "If a later
  chunk fails, earlier chunks stay committed".
- `CopyInState::feed` (`src/pg/copy.rs:749`) flushes the builder via
  `flush_builder_inner` → `append_partitioned` whenever
  `chunk_rows` accumulate. `CopyInState::finish` (`src/pg/copy.rs:785`)
  flushes accumulated rows **even when `self.error` is set**
  (`if self.error.is_none() || true`, line 806).
- `on_copy_fail` (`src/pg/mod.rs:2197`) just drops the session state.
  Rows already flushed stay.
- `tests/ingest_copy.rs:170` (`copy_mid_error_keeps_committed_chunks`)
  asserts the current prefix behaviour: 4 of 5 rows survive a bad row.

### 1.2 INSERT atomicity today: durable-log atomic, visibility not atomic

- `execute_insert` (`src/sql/exec.rs`) builds **all** rows into a
  `PartitionedColumns` builder first, then makes **one**
  `append_partitioned` call (`src/sql/exec.rs`). `try_fast_insert`
  does the same. So a single-statement INSERT is
  validated completely before anything is written.
- Manual-WAL mode: one `Batch` frame (one CRC, crash-atomic in the log,
  `src/repl/record.rs:18-22`), then apply under `repl_write_lock`.
- Raft mode: `raft_append_partitioned` reserves
  positional `start_row`s under the pipeline submit lock, proposes one
  `Batch` entry, waits for commit+apply without holding locks.
- **But** `apply_log_record_inner` documented (pre-A1): readers do not
  take the repl write lock, so during apply a concurrent reader could
  observe a *prefix*
  of a multi-partition statement (per-partition watermarks bound what it
  sees). After apply returns, the statement is whole.
- Standalone mode (no WAL): `append_partitioned` loops
  `handle.append_columns_data` per partition — a
  crash or error mid-loop leaves a durable prefix. Not atomic at all.
- `try_execute_insert_many` (deferred executemany)
  deliberately keeps **per-execute autocommit prefix semantics**: if
  execute `s` fails, executes `< s` are appended first
  (`PartitionedColumns::checkpoint/rollback`).
  That is a documented API contract (each execute is its own
  statement) and this design **keeps** it; the atomicity guarantee in
  §3 is per SQL statement, which for executemany means per execute.
- `INSERT ... SELECT` builds the full SELECT result first, then one
  `append_partitioned`: same shape as VALUES.

Conclusion: multi-row INSERT is *log*-atomic in replicated modes and
*prefix-visible* during apply; standalone it is neither. Design A fixes
INSERT *visibility* as a side effect without changing its write path:
the statement's bytes are written exactly as today, and visibility is
published by advancing the in-memory per-partition watermark only
after the whole statement has been applied (§2.3, §3.6). A single
statement that is already atomic in the log needs no staging — only a
watermark. Standalone INSERT crash-atomicity is *not* claimed (no
journal per statement; §2.7 budgets zero added fsyncs for INSERT): a
standalone crash mid-INSERT keeps today's min-length recovery
semantics, prefix included. Replicated INSERT crash-atomicity comes
from WAL redo, as today. Executemany prefix semantics per execute are
preserved (§3.6).

### 1.3 `BEGIN`/`COMMIT`/`ROLLBACK` today (unchanged by this design)

`src/pg/mod.rs:1871-1902` and module doc lines 8-14: autocommit only.
`BEGIN` sets `TransactionStatus::Transaction`; `wrote_in_tx` tracks
writes; `ROLLBACK` sends a NOTICE (`25P02`) — "writes were already
applied (transactions are not enforced)" — and undoes nothing. An error
inside a transaction puts the session in `TransactionStatus::Error`;
further statements get `25P02` until rollback. `CancelRequest` is
accepted but does not interrupt the blocking engine thread; statement
timeout (`57014`) errors the client while the detached thread finishes.

What stays out of scope: real multi-statement transactions. A COPY
inside `BEGIN` commits independently on success (and, after this
design, inserts nothing on failure) — the same deviation as every other
write today, now with PostgreSQL COPY *statement* atomicity. `ROLLBACK`
still cannot undo a committed COPY, exactly as it cannot undo a
committed INSERT today.

### 1.4 Storage facts the design builds on

- Layout (`src/database.rs:4-11`): `<root>/sym` (append-only dictionary,
  one symbol/line, index = line number, `src/symbol.rs`);
  `<root>/<YYYY.MM.DD>/<table>/.schema` (one `name:type` per line,
  `src/types.rs::format_schema/parse_schema_file`, written atomically
  temp+fsync+rename by `write_schema_file`);
  `<root>/<table>.cluster` (plain file with the `CLUSTER BY` column,
  `database.rs:125-162`); `.closed` marker; `.attrs`
  (`sorted <col> <0|1>`, `cluster <col>` lines, `src/attributes.rs`).
- Column files are named by column, fixed width (Bool 1, Long/Float/
  Timestamp 8, Symbol 4 — `ColumnType::width`). `ColumnDef` has **only**
  `name` + `ty` today (`src/types.rs:229`) — no default, no attributes,
  no stable column id.
- Generations: a partition resolves its live column directory from a
  `CURRENT` file naming `gen-%06d`, else the partition root (legacy gen 0)
  (`src/partition.rs:26-89`, `resolve_storage_dir`). Seal
  (`src/cluster.rs:453`, `seal_partition_dir`) writes a complete new
  generation in `.seal-tmp-<gen>`, fsyncs, renames it into place, flips
  `CURRENT` via `atomic_write_current` (temp+fsync+rename) as the **single
  commit point**, then writes `.attrs`, then best-effort deletes the old
  generation. Fault-injection checkpoints 1-5 exist (`set_seal_fault`,
  `src/cluster.rs:67-70`). `cleanup_partition_generations` runs only in
  recovery (contract: no live mmaps).
- Reads: `Partition` resolves `storage_dir` once at open, lazily mmaps
  per column (`OnceLock<Option<Arc<Mmap>>>` cells in `src/partition.rs`),
  `snapshot_clone` shares the cells and pins a row-count watermark.
  Missing column file = empty column today (`mmap_for_index`,
  `partition.rs:718-776`) — important for §4.5/§4.11.
- Catalog: `TableHandle { name, schema: Vec<ColumnDef>, kind, cluster_by }`
  (`src/sql/catalog.rs:719`) — schema is **immutable per handle**;
  queries hold `Arc<TableHandle>` (`lookup_table`, `catalog.rs:1579`).
  `DiskTable` has per-date generation counters (`note_append`,
  `invalidate_date`, `clear_cache`, `catalog.rs:537-555`), an LRU
  partition cache, and `snapshot()` validates storage dir + row count +
  closed flag. `MemTable` is `RwLock<BTreeMap<Date, Vec<MemColumn>>>`
  plus index caches keyed by column index (`catalog.rs:222`).
  `remove_disk_partitions` clears the cache first because Windows cannot
  delete mapped files (`catalog.rs:1185`).
- In-place appends today go through `Table::append` (`src/table.rs:454`)
  with buffered writers per column (`PartitionWriter`), dictionary
  interning in `materialize`, and (after storage-correctness)
  dict-fsync-before-columns. There is no staging area and no notion of
  "visible rows" separate from file lengths, except the query snapshot
  watermark.
- WAL (`src/repl/record.rs`, `src/repl/log.rs`): kinds 1-9
  (NOOP, TERM_START, CREATE_TABLE, DROP_TABLE, APPEND,
  CLOSE_PARTITION, BATCH=7, RAFT_MEMBERSHIP=8, SEAL_PARTITION=9);
  frame `[len u32][crc32c u32][term u64][seq u64][kind u8][payload]`;
  group commit (`WalSync::Batch` default). `Append` carries symbol
  **strings**, never indexes (`record.rs:5-7`), so replicas intern
  independently. Apply is positional + idempotent
  (`src/repl/apply.rs:190`, `apply_append`), with
  `verify_overlapping_prefix` on storage-correctness.
- Replication modes: standalone; manual leader/follower (leader logs
  `Batch` then applies under `repl_write_lock`, followers stream);
  Raft (Openraft over the same WAL, `src/repl/raft.rs`: log index+1 ==
  WAL seq, `client_write_ff` pipeline with positional `start_row`
  reservation in `pipeline_reserve`, `RaftSM::apply` calls
  `engine.apply_log_record`, snapshots via `create_snapshot`).
- Snapshot (`src/repl/snapshot.rs`): whole-root file copy under
  `repl_write_lock` + `snapshot_gate_write`, manifest `(path,len,crc32c)`
  at `applied_seq`; skip list in `is_skipped_rel` (line 46: `wal/`,
  `.repl_state*`, `.snapshots`, `snapshot.manifest`, anything containing
  `.incoming-`/`.old-`/`.diverged-`). Install closes WAL/handles,
  renames root aside, renames incoming in, resets WAL to manifest seq,
  rediscovers tables. This is the Windows-safe precedent for root swaps.
- Backup/restore (`src/ops.rs:1790`, `backup_data_dir` /
  `restore_backup` / `verify_backup`): offline only (server stopped),
  plain tree copy + manifest with size+CRC32C per file, verified before
  use; refuses non-empty target. `collect_tree` copies **everything**
  under the root.
- Gateway (`src/gateway/classify.rs:237-240`): `ALTER` and `COPY` are
  already `Class::Write` (leader-bound). COPY pass-through streams
  frames to the leader session (`docs/GATEWAY.md` §COPY pass-through).
- SQL surface: `LogicalPlan` (`src/sql/plan.rs:31-63`) is
  Create/Seal/Drop/Insert/Select — **no ALTER**. `plan_statement`
  (`plan.rs:1443`) has no ALTER arm. sqlparser 0.64 (`GenericDialect`)
  parses PostgreSQL `ALTER TABLE`. Extension precedent:
  `src/sql/ts_syntax.rs` pre-parser extracts `CLUSTER BY (…)` and whole
  `SEAL TABLE` statements (replaced by dummy `SELECT 1`, carried in
  `TsExtras`, consumed via `TsCursor`); `Engine::execute_parsed` /
  `plan_parsed` (`src/sql/mod.rs:552-640`) dispatch them.
  CREATE planning rejects column options (`plan.rs:1509`-ish).
- Catalog listing today: `src/sql/pg_compat.rs` builds virtual
  `pg_class` / `pg_attribute` and `information_schema.{tables,columns,
  schemata}` from live `TableHandle::schema()` (`gather_users`, line
  3000; `maybe_refresh` substring trigger, line 3036). `column_default`
  and `attmissingval` are currently always NULL placeholders.
- Errors (`src/error.rs`): `Io, Mmap, InvalidName, InvalidDate,
  InvalidColumnType, DuplicateColumn, EmptySchema, TableNotFound,
  UnknownColumn, ColumnTypeMismatch, BatchColumnCountMismatch,
  BatchLengthMismatch, PartitionClosed, InvalidSymbol,
  SymbolIndexOutOfRange, InvalidBoolValue, SchemaMismatch,
  InvalidSchemaFile, CorruptColumnFile, Parse, Unsupported, TypeError,
  DivisionByZero, Overflow, TableExists, LogGap, CorruptLog,
  ReadOnlyReplica, Repl, NotLeader, OutcomeUnknown`. SQLSTATE mapping
  in `map_engine_error` (`src/pg/mod.rs:1047-1074`): Parse 42601,
  TableNotFound 42P01, UnknownColumn 42703, TableExists 42P07,
  DivisionByZero 22012, Overflow 22003, Unsupported 0A000, TypeError
  42804 (22003/22012 by message), InvalidDate 22007, InvalidName/
  InvalidColumnType 22023, ReadOnlyReplica/NotLeader 25006,
  OutcomeUnknown 40001, LogGap 55000, else XX000. COPY data errors
  22P02 (`data_err`), protocol 22P04 (`proto_err`), spec errors
  42601/0A000 (`src/pg/copy.rs`); no-COPY-in-progress 08P01; statement
  timeout 57014.
- Existing fault hooks: WAL `set_fault_fsync`, seal `set_seal_fault`
  (both `#[cfg(any(test, feature = "fault-inject"))]`), Raft
  `FaultControl` (edge cut/delay, `set_apply_paused`, `fail_next_apply`
  in `src/repl/raft.rs:88-173`).

---

## 2. Shared mechanism: invisible bytes, one commit marker, watermark publish

Both features are: *land new bytes invisibly (beyond the visible
watermark, in staging files, or in a staging generation), record one
durable commit decision, then publish by advancing the in-memory
watermark / flipping pointers, with idempotent roll-forward on
recovery.* The pieces. The governing constraint is write cost (§2.7):
the common path adds **no** extra byte passes and **no** extra fsyncs
over today; staging overhead is paid only where a partition is new or
contended.

### 2.1 Placement modes: where invisible bytes land

New row bytes land in exactly one of three placements per partition,
chosen when the partition is first touched by a COPY (recorded in the
commit payload, §5.1, so followers/recovery make the identical choice):

1. **`InPlace` (existing partition, writer held) — substrate only.**
   (The COPY frontend no longer emits this for disk tables — see
   revision note 2; it remains for mem-table staging vectors and
   A2-record replay.) Chunk bytes append directly to the live column
   files **beyond the visible
   watermark**, via the existing `PartitionWriter`/`flush_buffers`
   path. Bytes are written exactly once — the same single pass as
   today. Readers cannot see them: every snapshot carries the old
   watermark and readers slice `[0, watermark)` (§2.3). Abort =
   `set_len(watermark × width)` per column (§2.6). No segment files,
   no merge copy, no extra fsyncs.
2. **`NewPartition` (partition has 0 visible rows) — rename-into-place,
   v1.** Chunk bytes are appended to column files inside a staging
   generation dir `.copy-tmp-<txid>` in the partition root (created
   on first touch; the partition root itself may be created for this
   purpose — an unindexed stray dir is invisible to discovery until
   it holds a live generation). At commit the staging dir is renamed
   to the next `gen-%06d` and `CURRENT` flipped, exactly like seal
   (`atomic_write_current`, `src/cluster.rs:441-583`). Commit cost is
   metadata-only: fsync staging files once (O(cols)), rename, flip.
   No merge copy. This also covers the epoch partition created empty
   by CREATE (`ensure_epoch_partition`, `catalog.rs:1107`): visible
   rows are 0, so gen-1 replaces the empty gen-0 files.
3. **`Segment` (the COPY frontend's disk placement — owner decision).**
   Chunk bytes go to segment files `.seg-<txid>--<column>` in the
   partition root (suffix-appended per chunk flush, handles
   opened/closed per flush — O(schema) handles, not O(partitions ×
   schema)), for every disk partition the COPY touches, contended or
   not. At commit the segment's start row allocates at apply against
   the then-current visible end (§3.2) and the segments publish there:
   stream-copied in the general case, or **renamed into place
   (zero-copy)** when the allocated start is 0 and every live column
   file is empty or already holds exactly the segment width. Segment
   chunk applies do **not** fsync per chunk: in WAL/Raft modes the
   durable chunk records re-create the segment files on replay; in
   standalone mode the segment files are fsynced once at commit,
   before the journal `COMMIT` record (§2.7). The `InPlace` and
   `NewPartition` placements above remain substrate capabilities
   (exercised by A2 tests; `NewPartition` is the shape future ALTER
   generation flips take) but the COPY frontend no longer emits them
   for disk tables; for in-memory tables it emits `InPlace`, whose
   staging vectors are separate from live vectors and invisible until
   commit.

Single-statement INSERT uses **none** of these placements as staging:
it appends in place as today and publishes at statement end (§3.6).
Under the owner decision it never waits for a streaming COPY — only
for that COPY's short commit publish (§2.5).

**Schema staging (Design B)** is unchanged in kind: a full new
generation directory `.alter-tmp-<txid>` per touched partition,
hardlinks where unchanged, fresh files where transformed, flipped at
commit (§4.3). ALTER is rare and infrequent; its build cost is
accounted in §8, not §2.7.

Dictionary ordering for all placements matches storage-correctness:
intern symbols → flush dictionary if dirty → write column/segment/
staging bytes. In WAL/Raft modes replay can re-intern and heal a torn
dictionary tail; standalone, the ordering is what makes the commit
marker meaningful.

### 2.2 The single commit marker

Exactly one durable record decides "this change happened". Crucially,
for INSERT the marker already exists today — no new marker is added:

| Mode | INSERT marker (unchanged) | COPY marker | ALTER marker |
|---|---|---|---|
| Standalone | *none* (bytes + watermark publish; §2.7) | journal `<root>/.tx/copy-<txid>` (length+CRC framed append records; torn tail parses as absent): `BEGIN` record fsynced before the first chunk to each newly touched partition, `COMMIT` record appended+fsynced at CopyDone after the once-at-commit segment fsyncs | journal `<root>/.tx/alter-<txid>` (§4.3) |
| Manual replication | WAL `Batch` frame (group-commit fsync, as today) | WAL `TX_COMMIT` record (§5), one group-commit fsync at CopyDone | WAL `ALTER_TABLE` (§5) |
| Raft | one `Batch` Raft entry (as today) | one `TX_COMMIT` Raft entry at CopyDone | one `ALTER_TABLE` Raft entry |

The COPY/ALTER marker payload carries everything roll-forward needs:
txid, table, schema version, and per-partition
`(date, placement, start_row, row_count, staging_name)` for appends
(`start_row` = allocation for `InPlace`; for `Segment`/`NewPartition`
the range is allocated at commit apply from the visible map in log
order and the payload's counts are authoritative), or the full final
schema + op list for ALTER (§4.3, §5).

Rules:

1. **Nothing is published before the marker is durable** (standalone
   INSERT excepted — it has no marker and claims no crash atomicity,
   §1.2). Invisible bytes may be partially or fully written; without
   a marker the change does not exist and recovery truncates/GCs it.
2. **Publishing is roll-forward only.** After the marker, recovery (or
   the live committer) *completes* the change: rename staging
   generations into place, merge segments (contended only), flip
   `CURRENT`s / rewrite `.schema`s, advance the visible map, swap the
   in-memory catalog handle. Every step is idempotent and keyed off
   lengths/versions/marker presence already on disk, so a crash at
   any point resumes where it left off.
3. **Staging files are retained until publishing completes** and only
   then deleted (best-effort; staging files are never mapped, so
   deletion normally succeeds on Windows; superseded generations
   follow the existing deferred-cleanup rule).

### 2.3 Visibility: in-memory visible map — no persistent `.rows` (dropped)

**There is no persistent visible-rows checkpoint.** Draft 1's `.rows`
file is dropped: it was rewritten best-effort at publish time, so any
writer path that forgot it (library `Table::append`, the offline
converter, a restore, an older binary) would leave a stale checkpoint
that recovery would trust to truncate committed rows away. A
checkpoint that can delete committed data when forgotten is worse
than no checkpoint. Visibility is instead:

- **In memory:** `DiskTable` gains
  `visible: Mutex<HashMap<Date, usize>>` (per-table), seeded at open
  (§2.4), advanced only at publish under `publish_lock` (§2.5).
  `DiskTable::snapshot_inner` (via `TableHandle::disk_snapshot`)
  takes the snapshot row count from the map instead of live file
  lengths, and validates *physical length ≥ map count* (an in-place
  tail beyond the watermark is expected and invisible; physical <
  map is `CorruptColumnFile`). **Readers read the map; writers do
  not.** Positional apply, overlap verification and leader
  `start_row` reservations read *physical* counts
  (`physical_row_count_for_date`, `disk_snapshot_physical`) — the
  Phase 7f contract that live stray bytes surface as errors rather
  than being masked by the watermark; visibility is enforced only
  at snapshot acquisition. Cached-template fast path is unaffected
  in shape: publish bumps the per-date generation (`note_append`)
  *after* advancing the map, so a cached template at the old
  generation keeps serving the old watermark until refreshed, and
  refresh reads the map rather than `live_row_count()`. The
  capacity-0 path likewise reads the map.
- **Seeding and edge semantics (as implemented):** the map is seeded
  at open from per-partition physical minimum lengths
  (`Partition::physical_min_row_count`); a partition whose metadata
  cannot be read is skipped with a warning and lazy-loaded on first
  use (errors propagate — a count is never guessed). Publish is
  monotonic-max per partition (idempotent replay cannot lower the
  watermark); rollback/truncate sets the count absolutely to the
  post-truncate physical count. Read-only handles refresh the map
  from physical lengths on every snapshot (preserving today's
  serving semantics; a second process's in-flight INSERT tail is
  therefore visible to a read-only open — pre-existing, as is
  same-process second-engine visibility of INSERTs). COPY rows are
  never exposed this way under the owner decision: the frontend's
  bytes live in segment files, not live files, until publish.
- **On disk, the authorities are the ones that already exist:**
  WAL/Raft commit records and snapshot manifests in replicated modes;
  COPY/ALTER journals plus physical files in standalone mode (§2.4
  derives the map from them at open). No new per-partition file is
  rewritten on any write path, so no write path can forget it.

**Why commit markers + WAL + the in-memory map are enough** (the
question review asked to be shown, not asserted):

- *Replicated:* every published range is justified by a commit record
  in the log (`TX_COMMIT`, legacy `Append` in a `Batch`, `ALTER_TABLE`,
  snapshot manifest seq). Recovery replays the log from the blocked
  `applied_seq` (§2.4) and rebuilds the map by publishing exactly the
  committed ranges, truncating in-place tails of txs that never
  committed. Physical tails of committed txs already in place verify
  against the commit payload's `start_row + row_count`; tails of
  segment/new-partition txs are (re)materialised from retained staging
  or WAL chunk payloads. A snapshot-installed node starts from the
  manifest's visible map (§5.4) — a point-in-time record written
  under the snapshot lock, not a best-effort per-write checkpoint, so
  it cannot be stale in the `.rows` sense.
- *Standalone:* committed INSERTs are exactly the physical files after
  min-length torn-tail truncation (today's semantics — nothing new to
  forget). Committed COPYs are justified by their journal `COMMIT`
  record; uncommitted COPY tails are truncated to the journal `BEGIN`
  record's per-partition `start_row`s (§2.4). ALTERs by their journal
  marker, rolled forward from staging generations that were fsynced
  before the marker.
- *A stale file can never delete committed rows* because no file
  stores the watermark. The only truncations recovery performs are:
  (a) min-common-length (today's rule; can only drop a torn final
  batch whose columns disagree — by construction below every
  committed statement's length, since a committed statement's column
  writes are flushed before its publish/marker), (b) uncommitted
  in-place COPY tails, bounded by a journal/WAL `BEGIN`+chunk record
  that predates any later committed writer to that partition (commit
  serialisation, §2.5 — no committed row can exist beyond an
  uncommitted tx's start in the same partition), and (c) snapshot
  install truncation to the manifest map, immediately followed by WAL
  replay that re-appends anything committed after the manifest seq.

**Every write path** (so reviewers can check none needs to maintain a
checkpoint — there is none to maintain):

| Write path | Publishes how |
|---|---|
| `Table::append` / `append_columns_data` / `append_rows` (`table.rs:454`, `catalog.rs:1073/1018`) | caller (apply layer / standalone committer) advances map after the call returns; map lives on `DiskTable`, these paths never touch files beyond physical end |
| Legacy `apply_append` (`apply.rs`) | positional vs physical length as today (physical counts, pre-publish); publish after the whole record applies (§3.6) |
| Seal / cluster generation build (`cluster.rs:453`) | row counts invariant; `CURRENT` flip is the commit; map unchanged |
| Offline converter (`admin cluster`, `esuyo-server.rs:532`) | runs on a stopped directory; writes generations + `CURRENT` via the same seal code; next open derives map from physical files (no WAL/journal → legacy rule) |
| Snapshot install (`snapshot.rs`) | map = manifest visible map (§5.4), then WAL replay publishes |
| Backup restore (`ops.rs:2041`) | tree copy incl. WAL/journals if present; first open = normal recovery (§2.4) |
| Older binary | unsupported on new directories (stop-all upgrade, §12/§7) — it cannot be a writer path at all |
| Recovery truncation (`recover_partition_dir`) | truncates physical files only per rules (a)–(c) above; never consults a watermark file |

### 2.4 Recovery order on open (extends storage-correctness `recover_all`)

Under the data-directory writer lock (storage-correctness), in order.
The visible map is built by this procedure — it is *derived*, never
read from a checkpoint file:

1. Dictionary torn-tail recovery (`recover_dictionary_file`).
2. **Per-partition physical truncation to min common length**
   (today's `recover_partition_dir`, generalised to the live
   generation). This bounds every file at its physical end and drops
   torn final elements. The resulting lengths are the *provisional*
   map (`phys[date]`); tx-aware steps below only lower them (abort
   truncation) or set them absolutely from commit payloads.
3. **Standalone journals** in `<root>/.tx/`, processed in journal
   creation order (a monotonic counter in the filename):
   - `ALTER`/`RENAME` markers (§4): roll forward (flip generations /
     rewrite `.schema`s / rename dirs), map row counts unchanged.
   - `COPY` with `COMMIT`: roll forward per placement — `InPlace`:
     verify physical length == commit end (columns were fsynced
     before the `COMMIT` record), set map = end; `NewPartition`:
     rename staging gen + flip `CURRENT` if not yet done, map = count;
     `Segment`: merge-append segments at the recorded start
     (idempotent length check; zero-copy rename when the recorded
     start is 0, §3.2), map = end. Then delete journal + staging. A `COMMIT`
     whose fsynced staging is missing/short is corruption (hard error
     at open) — it was fsynced before the marker, so this is external
     damage, not a crash window.
   - `COPY` with only `BEGIN` (no `COMMIT`): truncate each listed
     partition's in-place column files to its journal `start_row`
     (§2.3 rule (b): nothing committed can
     live beyond it), delete staging + journal, map = `start_row`.
     `NewPartition`/`Segment` placements need no truncation — delete
     staging. Processing order matters and is safe: journals are
     created sequentially under the writer lock, a committed COPY's
     journal is deleted only after its publish, and a later COPY's
     `BEGIN` start_rows are ≥ every earlier committed end.
4. **WAL replay** (replicated modes): replay from the *blocked*
   `applied_seq` — a watermark that never advances past the first
   chunk seq of a still-open tx (§5.2), so the replay range always
   contains every open tx's `TX_BEGIN`/`TX_CHUNK`s and rebuilds the
   tx registry deterministically. Committed ranges publish from
   payloads (absolute `start_row + row_count`); legacy `Append`
   batches publish positionally as today. At the end of replay, txs
   still open are abandoned (their client/leader is gone — recovery
   runs before serving): truncate any substrate `InPlace` tails to
   their first chunk's `start_row`, delete segment/new-partition
   staging. `applied_seq` (blocked) then advances over the
   resolved txs. Snapshot-installed nodes start step 4 from the
   manifest map instead of `phys` (§5.4).
5. Orphan GC: delete `.seg-<txid>--*`, `.copy-tmp-<txid>` and
   `.alter-tmp-<txid>` staging with no live marker/journal entry;
   delete superseded generations via `cleanup_partition_generations`
   (extended to know copy staging dirs — it must not delete staging
   referenced by a journal/manifest open-tx list). On Windows, files
   still mapped by the *previous* process are gone by the time a new
   process recovers (writer lock), so GC succeeds here even when
   live cleanup failed.
6. Legacy/no-WAL/no-journal directories (converter output, pre-upgrade
   dirs, standalone tables never COPYed): map = `phys` from step 2.
   Storage-correctness' refusals (truncating more than a torn batch =
   hard error) apply on top of steps 2–4 unchanged.

### 2.5 Locks (new, per `TableHandle`)

Lock order is fixed: catalog lock (brief) → `commit_lock` → apply-layer
locks. No lock is held across a Raft propose wait (deadlock rule:
the state-machine apply thread takes `repl_write_lock`, then the apply
layer takes `commit_lock`; a leader client thread holding `commit_lock`
while awaiting its own apply reply would deadlock against itself).
Following the existing `apply_log_record_locked` precedent
(`repl/apply.rs:23`), apply helpers accept an optional already-held
commit guard.

- **`commit_lock: ReentrantMutex<()>`** — serialises *publishes* per table
  (watermark advance + segment merge + `CURRENT` flips + catalog
  swap). Byte-writing (chunk appends to segment/staging files,
  parsing) never takes it, so concurrent COPYs stream in parallel and
  only their short publishes serialise. Taken **only** inside the
  apply/publish layer and by standalone committers — never across
  `pipeline_submit` awaits. It is reentrant because the standalone
  COPY committer holds it across segment allocation + journal +
  merge + publish while the apply layer re-takes it (§3.1): INSERTs
  then cannot slip between allocation and publish, and wait out only
  that window. ALTER (leader, Raft) additionally uses the
  existing DDL gate + pipeline barrier (`lock_write_gate`,
  `pipeline_barrier_begin`, `wait_applied_through_log` — the
  `repl_create` pattern, `exec.rs:324+`) so its build snapshot is
  taken after all previously proposed appends have applied. The Raft
  COPY commit uses the same gate+barrier discipline (§3.1).
- **`publish_lock: RwLock<()>`** — snapshot acquisition
  (`DiskTable::snapshot`) takes the read side *for the acquisition
  only*; publish (advance visible map for all touched partitions,
  flip `CURRENT`s, swap catalog handle) takes the write side **only
  for the in-memory map advance + handle swap**, never across byte
  IO. This makes multi-partition visibility atomic for new queries
  without blocking scans or byte writes: a query that acquired
  snapshots before publish keeps its watermarks (fixed `storage_dir`
  + row count) and is unaffected — in-place COPY bytes land beyond
  its watermark; a query acquiring after publish sees the whole
  change; one acquiring *during* the brief map advance waits, then
  sees the new state through the new handle or fails with
  `SchemaChanged` (§6) if it holds a superseded handle. Per-owner
  decision (§12): queries racing DDL may fail retryably (40001)
  rather than block.
  Two rules make the atomicity above real (both learned the hard
  way; per-partition operations re-open the straddle window —
  demonstrated by instrumented grouped acquisitions observing mixed
  watermark sets): **grouped acquisition** — a multi-partition
  query acquires *all* its partition snapshots under ONE
  publish-read hold (`disk_snapshots_grouped`); per-partition read
  holds let a query start between partitions of one publish.
  **Batch publish** — one statement's watermark advance for *all*
  touched partitions happens under ONE publish-write hold
  (`publish_visible_batch`); separate per-partition write holds let
  a grouped reader acquiring between holds observe a mixed
  pre/post-statement set. Both rules are required; neither alone
  suffices (stale-handle detection below is Phase B; A1 does not
  implement it).
- **Stale-handle detection:** `TableHandle` gains `schema_version: u64`
  and `retired: AtomicBool`. ALTER/RENAME/DROP set `retired` on the old
  handle at swap. `disk_snapshot` checks `retired` and validates the
  handle's version against the catalog's current handle for that name;
  mismatch → `Error::SchemaChanged` (SQLSTATE 40001). Mem tables need
  no equivalent: a swapped-out `Arc<MemTable>` is never mutated again
  (ALTER builds a new one, §4.6), so in-flight mem queries stay
  consistent by construction.
- **Per-partition append tokens: removed (owner decision).** The
  original design registered a `date → txid` token for in-place COPY
  tails, and INSERTs waited for token release. That made a streaming
  COPY block same-partition INSERTs for its whole duration, which the
  owner rejected: INSERT priority (§12 decision 7). There is no token
  registry anymore. The frontend's Segment-only landing (§2.1) is
  what makes tokens unnecessary — no writer ever appends into live
  files on behalf of an uncommitted COPY, so no INSERT needs
  excluding. The TX registry instead tracks *live frontends*
  (`txid`s with a COPY client on this node) solely so the Raft
  orphan abort can skip transactions this node's own clients are
  still streaming (§5.2).
- **Seal** (`SEAL TABLE` SQL path, `execute_seal`) takes `commit_lock`
  around `seal_partition_date`, so a seal cannot flip `CURRENT` while
  an ALTER build or a COPY publish is in flight for the same table.
  Library-level `seal_partition_dir` (offline admin cluster) is
  unchanged and runs only on stopped directories. Auto-seal inside
  `Table::append` (`maybe_auto_seal_older`) already runs under the
  commit path's locks; it must not re-take `commit_lock` (documented
  non-reentrancy).

### 2.6 What remains after an abort (explicit)

- **Symbol dictionary growth.** Symbols interned while appending
  invisibly (COPY rows, ALTER defaults/USING results) stay in
  `<root>/sym` forever (append-only; only a torn final line is ever
  truncated). Unused indexes are harmless. Followers may intern
  aborted-tx symbols in different orders — dictionary *contents*
  already diverge harmlessly across nodes today; logical values never
  depend on cross-node index equality. Bound: distinct symbols in the
  aborted input.
- **WAL bytes** for already-proposed `TX_BEGIN`/`TX_CHUNK` records
  (until normal segment compaction). No segment/staging files after
  abort: in-place tails are truncated, segment/staging files deleted
  best-effort immediately and by recovery GC otherwise. Standalone:
  after abort-truncate the journal file is deleted (crash between
  truncate and delete replays the same truncation, idempotently).
- **No rows, no `.schema` change** after an abort. (There is no
  `.rows` to change — dropped, §2.3.)

### 2.7 Write-cost accounting: fsyncs and bytes, today vs designed

Verified against the code on this branch. Reference schema for all
byte counts: `ts TIMESTAMP, sym SYMBOL, px FLOAT, qty LONG` —
column bytes/row = 8+4+8+8 = **28 B**; WAL bytes/row ≈ **35 B**
(ts 8 + px 8 + qty 8 + symbol-string 1 tag + 2 len + ~8 chars avg =
11; per-record overhead ~60 B: frame 21 B + `Append` header ~37 B,
amortised away at chunk sizes). Warm-partition assumption (writers
open, files exist); a cold partition additionally pays today's
one-off `write_schema_file` (temp+fsync+rename) in both designs.
"Dict fsync" = `SymbolDictionary::flush` (`symbol.rs:373`): 1 fsync
iff the statement/chunk interned a new symbol, else 0 (dirty-tracked).
Column appends today `flush_buffers` only — **0 column fsyncs**
(`table.rs:50-55,619-627`). WAL group commit (`WalSync::Batch`
default, `log.rs:546-566`): 1 fsync per solo statement/chunk (waits
for `synced_seq`; concurrent writers coalesce). `WalSync::None`: 0.
`applied_seq` persist: 0 per record (in-memory, `state.rs:548`).

**INSERT, 1 row and 1,000 rows (single partition; multi-partition
adds per-partition column bytes, dict/WAL fsyncs unchanged):**

| Mode | Today fsyncs | Designed fsyncs | Today bytes | Designed bytes |
|---|---|---|---|---|
| Standalone | dict 0–1; columns 0 | **identical** (publish is in-memory) | cols 28 B (1 row) / 28,000 B (1k) | identical |
| Manual WAL | WAL 1 (+dict 0–1); columns 0 | **identical** — same `Batch[Append…]`, publish after apply | WAL ~95 B / ~35,100 B + cols as above | identical |
| Raft | 1 WAL fsync/node (log-store `wal.sync()`, `raft.rs:815`) (+dict 0–1) | **identical** — same single `Batch` entry | same as manual, per node | identical |

INSERT gets **no journal, no segment fsync, no dir fsync, no extra
byte pass** in any mode. The only added work is an O(partitions)
in-memory watermark advance under `publish_lock` at statement end.

**COPY, 100M rows** (chunk_rows=100,000 ⇒ 1,000 chunks; `P` =
partitions touched; examples: existing partitions `P`=365 daily
dates, new partitions up to `P`=3,650):

| Mode / placement | Today | Designed | Δ |
|---|---|---|---|
| Standalone, existing partitions (frontend `Segment`) | fsyncs: dict ≤1,000 (only chunks interning new symbols; typically ≪), columns 0. Bytes: cols 2.8 GB | fsyncs: dict ≤1,000 (same) + journal `BEGIN` + first-touch fsyncs ≤`P` (365) + segment fsyncs once at commit `P×cols` (1,460) + `COMMIT` 1. Bytes: cols 2.8 GB to segments + merge read/write 2.8 GB each **unless the partition is empty at commit, where zero-copy rename makes the merge free** | +~1,830 fsyncs (negligible); merge-copy bandwidth is the measured cost — see the A4 measurements in §10 (gate: ≤10% rows/s) |
| Standalone, new (empty) partitions | fsyncs: dict ≤1,000. Bytes: cols 2.8 GB | fsyncs: dict + segment fsyncs `P×cols` + dirs at commit; journal 2. Bytes: cols 2.8 GB (staged once, renamed into place — zero-copy) | **0 extra bytes**; commit burst only |
| Manual WAL / Raft, existing partitions (frontend `Segment`) | fsyncs: 1,000 chunk entries (1 fsync each, solo stream) + dict ≤1,000/node. Bytes: WAL 3.5 GB + cols 2.8 GB | fsyncs: +`TX_BEGIN` 1 + `TX_COMMIT` 1 entries; chunks identical (no per-chunk segment fsync — WAL replay recreates segments); dict identical. Bytes: WAL 3.5 GB + TX overhead ~24 B/chunk/partition (<0.01%) + cols 2.8 GB to segments + merge read/write unless zero-copy rename | **+2 log entries**; merge bandwidth measured in §10 |
| Manual/Raft, empty partitions | as above | as above but publish is rename-only (no merge bytes) | commit burst only |
| Any mode, `Segment` (owner decision: always, for disk COPY) | — (today interleaves chunk-commits) | segment write 28 B/row always; merge read+write 28 B/row each **only when the partition is non-empty at commit** (start > 0); empty partitions rename free. No per-chunk segment fsyncs | accepted trade for INSERT priority: INSERTs never wait for streaming COPY (§12.7); COPY throughput measured against the 10% budget in §10 |
| *Draft 1 (rejected)* | — | *every* partition: segment write + merge read/write (2× column bytes = +5.6 GB IO on a 2.8 GB copy, standalone write bytes doubled), segment fsyncs, journal+dir fsync per statement for INSERT | **rejected: blows the 10% COPY budget and the zero-added-fsync INSERT budget** |

Budgets (perf gates, §8): COPY median rows/s within **10%** of
today's ~1.4M rows/s on the same machine (text and binary); INSERT
(1-row latency and executemany throughput) **not slower** — the
designed INSERT path is byte- and fsync-identical, so any regression
is a bug, gated by the fsync-count test in §9 (P2). Abort-path costs
(truncate + fsync truncated files, standalone) are off the hot path
and unbounded by these budgets.

### 3.1 Flow

`CopyInState` (`src/pg/copy.rs:585`) keeps its parsers and
`PartitionedColumns` builder, but a builder flush **lands invisibly**
per the placement chosen for each partition (§2.1) instead of
committing:

```
COPY start (pg/mod.rs start_copy_in)
  lookup handle; capture schema_version; resolve target columns (as today)
  leader/role check NOW (fail before CopyInResponse, §3.4)
  txid = new_tx_id(); purpose = Copy
standalone:  create journal .tx/copy-<txid> with BEGIN record (fsync;
             per-partition placements appended+fsynced before the first
             chunk to each newly touched partition, §2.2)
manual WAL:  log+apply Batch[TX_BEGIN]      (under repl_write_lock, as today)
Raft:        pipeline_submit([TX_BEGIN])    (failure surfaces at first
             chunk/commit; leadership checked synchronously at start, §3.4)

feed(data)  (unchanged parsers)
  on chunk_rows accumulated (builder.total_rows() >= chunk_rows):
     land_chunk(txid, builder.take_partitions())      // was flush_builder
  per (date, columns), placement fixed by table kind (owner decision):
  Segment:      append to .seg-<txid>--<col> files (disk tables; chunk
                start_row 0 — the range allocates at commit apply)
  InPlace:      append to the in-memory staging vectors (mem tables only)
manual WAL:  log+apply Batch[TX_CHUNK{txid, seq, [(date, placement,
             start_row, columns)]}]  (apply lands bytes identically)
Raft:        pipeline_submit([TX_CHUNK{...}]) enqueued under the pipeline
             submit lock (log order chunk-before-commit; no positional
             reservation taken for COPY chunks)
standalone:  land bytes directly (+dict flush first, storage-correctness order)

finish() at CopyDone, error == None:
  land remaining builder (final chunk)
  commit:
    standalone: fsync segment files once (before any lock) ->
                take commit_lock and hold across: allocate Segment
                starts (persist meta) -> append COMMIT record to
                journal (+fsync) -> merge/rename + publish ->
                advance visible map; delete journal+staging
    manual:     fsync segment files (before repl_write_lock) ->
                log+apply Batch[TX_COMMIT{txid, partitions:
                [(date, placement, start_row, n)]}]
                (apply allocates starts + publishes per placement, §3.2)
    Raft:       lock_write_gate + pipeline_barrier_begin -> 
                pipeline_submit([TX_COMMIT{...}]); await reply while
                holding gate+barrier (INSERTs wait out only this
                window); check outcome map (§5.3) ->
                success | SchemaChanged | OutcomeUnknown
  reply CommandComplete COPY <total> only after commit+publish applied

finish() with error / on_copy_fail / disconnect / Drop:
  abort: standalone delete staging/journal (+ truncate any substrate
         InPlace tails); manual/Raft propose TX_ABORT{txid} (Raft:
         under gate+barrier like the commit; apply deletes staging);
         reply with the ORIGINAL data/protocol error (§6);
         metrics rows = 0.
```

- `--copy-chunk-rows` is **repurposed**: it becomes the invisible-land
  flush batch (builder memory bound), no longer a commit unit. Help
  text and `PgConfig` docs change accordingly (`esuyo-server.rs:40`,
  `pg/mod.rs:136`, `copy.rs:1-9` module doc). Semantics sentence
  "earlier chunks stay committed" is deleted everywhere.
- `CopyInState::finish` loses the `|| true` flush-on-error
  (`copy.rs:806`): on error, land nothing further, abort.
- `committed_rows` becomes `landed_rows` until commit returns; only
  then does it feed `CommandComplete`, metrics
  (`record_statement(Copy, …, rows)`, `pg/mod.rs:2166`), and
  `esuyo_last_write_seq`.
- Memory: unchanged bound — one builder chunk
  (O(chunk_rows × row width + distinct dates × schema)) in RAM at a
  time; bytes stream to files/WAL. 100M+ rows cost disk, not RAM.
  Distinct-date fan-out per chunk opens/closes one file per (date,
  column) per flush — bounded by chunk_rows, not by total input.
- COPY OUT is untouched (read-only; snapshot semantics already give it
  a consistent view per partition, and publish_lock makes the
  cross-partition view atomic for new snapshots).

### 3.2 Landing and publish (per partition, by placement)

`land_chunk` for one `(date, columns)`:

1. Validate sealed/closed + newline symbols exactly as
   `append_partitioned` does today (`exec.rs:1156-1177`) — *early*
   validation only; the authoritative checks re-run at commit (§3.5).
2. Intern symbol strings (`Table::materialize` rules), flush dictionary
   if dirty (storage-correctness order), then append typed bytes per
   placement (§2.1); flush buffers to OS. Frontend `Segment` bytes go
   to segment files only — live files are untouched while streaming,
   so concurrent INSERTs append freely and readers cannot observe
   the COPY. No per-chunk segment fsync (§2.7). Substrate `InPlace`
   bytes (mem staging; disk only in A2-record replays) land beyond
   the watermark / in staging vectors, likewise invisible.

Commit apply for one `(date, placement, start_row, n)`, under
`commit_lock` + the partition's `DiskTable` writer lock, then publish
under `publish_lock` write (map advance only, §2.5). (`InPlace` and
`NewPartition` bullets below describe retained substrate behaviour;
the COPY frontend emits only `Segment` on disk and `InPlace` on mem.)

- **`InPlace`:** verify visible map == `start_row` and each live
  column length == `(start_row+n) × width` — else `LogGap` (a
  predecessor commit did not apply; same contract as `apply_append`
  today). No bytes move. Publish: `visible[date] = start_row+n`,
  bump generation (`note_append` precedent). Redo after crash: the
  `TX_COMMIT`/journal `COMMIT` is durable before publish, so redo
  re-verifies lengths and publishes; a *short* file here means the
  chunk applies themselves were lost — impossible in replicated modes
  (WAL redo re-lands chunk payloads positionally before the commit
  is reached in replay order), and in standalone mode columns are
  fsynced before the journal `COMMIT` record (§3.1).
- **`NewPartition`:** fsync staging files + staging dir (done by the
  committer before the marker in standalone; in replicated modes the
  marker is the WAL record and staging fsync happens at apply before
  the flip — followers' staging writes are theirs to fsync here),
  rename `.copy-tmp-<txid>` → next `gen-%06d` (retry loop), fsync
  partition dir, flip `CURRENT` (`atomic_write_current`), fsync root
  dir best-effort. Publish: `visible[date] = n`. Redo: existence
  checks (`CURRENT` already names the target gen ⇒ flip done;
  staging dir already renamed ⇒ redo from there) make every step
  idempotent. Write `.schema` (final v2 text) into the staging gen
  *before* the marker so the flipped generation is self-describing.
- **`Segment`:** start rows are allocated **at commit apply**, in log
  order, under the mode's commit serialisation (`commit_lock` /
  `repl_write_lock` / write gate + pipeline barrier, §3.1) — never
  reserved while streaming (owner decision: reserving would pin the
  partition to the COPY). Allocation persists the start into the
  segment meta (fsynced) *before* any byte moves, so a redo reads the
  same start back; the standalone journal `COMMIT` record and the
  replicated `TX_COMMIT` carry the allocated starts/counts to every
  node. At apply: verify/derive `start_row`, then publish —
  **zero-copy rename when `start == 0`** and every live column file
  is empty or already holds exactly the segment width (`n × width`):
  the cached `PartitionWriter` for that date is dropped first, each
  segment file renames over its live counterpart, and a fault-inject
  checkpoint after each rename makes a torn rename recoverable —
  redo detects the rename-consistent state (each column: segment
  intact with live empty, or segment gone with live full-width) and
  finishes the remaining renames. Otherwise stream-copy segment
  bytes into live files (64 KiB buffer), fsync live files + dir.
  Publish: `visible[date] = start_row+n`. Merge redo after crash
  mid-merge/copy: live length may be anywhere in
  `[start, start+n] × width` per column; redo truncates to
  `start × width` and re-copies from the retained segment (or
  completes a torn zero-copy rename as above) — safe because segments
  are retained until publish completes and no newer commit for this
  partition can have merged yet (commit order = log order;
  `commit_lock`/gate enforce it). Length already == end with the
  marker's seq ≤ blocked `applied_seq` (§5.2) ⇒ already published,
  skip.

All placements: staging deletion after publish is best-effort;
marker/journal deletion last.

### 3.3 Crash-point table (Design A)

Recovery column assumes §2.4. "Visible" = row counts a new query can
observe. WAL seq references are to the marker record.

| # | Crash point | On disk | Recovery | Visible |
|---|---|---|---|---|
| A1 | Mid-parse / mid-land (no chunk proposed or some chunks landed invisibly) | `InPlace` tails beyond watermark / partial `.seg-*`/`.copy-tmp-*`; WAL has `TX_BEGIN`+some `TX_CHUNK` (replicated); standalone journal `BEGIN` only | §2.4: replicated replay rebuilds tx registry, still-open tx truncated/GC'd; standalone journal `BEGIN` → truncate to start_rows, delete staging+journal | old state (0 new rows) |
| A2 | After chunks landed+fsynced to WAL/segments, before `CopyDone` | invisible bytes more complete | as A1 (no commit record exists) | old state |
| A3 | Client disconnect / `CopyFail` / data error, process alive | invisible bytes complete-ish | Abort: `TX_ABORT` apply (or standalone truncate+delete) — `InPlace` tails `set_len` to start, staging deleted; original error reported | old state (0 new rows) |
| A4 | `CopyDone` received; final land failed (I/O, ENOSPC) | invisible bytes valid, no marker | Abort as A3; error `53100`/XX000 (§6) | old state |
| A5 | Staging/columns fsynced; marker/journal write torn | journal `COMMIT` record absent/torn (standalone: last line partial → ignored by journal parser); WAL: `TX_COMMIT` frame absent (CRC/torn tail) | As A1: no complete marker ⇒ truncate/GC. A torn standalone `COMMIT` line must parse-fail whole-record (length+CRC per journal record, below) | old state |
| A6 | Marker durable; crash before publish starts | marker + full invisible bytes (in-place tails at end / staging gens / segments) | Roll-forward per §3.2: `NewPartition` renames+flips, `Segment` merges, `InPlace` verifies lengths; publish map; cleanup. Marker seq > blocked `applied_seq` ⇒ not yet published | **full COPY** after recovery |
| A7 | Mid-publish: some partitions flipped/merged, others not (`NewPartition`/`Segment` only; `InPlace` moves no bytes) | mixed physical state, map still old (in-memory only — crash loses it) | Roll-forward redo per §3.2 existence/length checks: flipped gens stay, unflipped flip, segment merges truncate-to-start+recopy; then publish all | **full COPY** after recovery |
| A8 | Physical publish complete+fsynced; crash before map publish (in-memory) / journal delete | live files at end; marker still present | Roll-forward sees lengths/flips already at end → publish map only, cleanup marker+staging | **full COPY** after recovery |
| A9 | Publish done in memory; crash before staging/journal deletion | stray `.seg-*`/`.copy-tmp-*` + journal/marker | Recovery: marker present ⇒ roll-forward finds end state, publishes, GCs staging+marker (idempotent-complete check, §5.2) | **full COPY** |
| A10 | Crash after response sent | clean | — | full COPY (acknowledged = durable: marker fsync precedes publish precedes response) |
| A11 | Raft: leader dies after proposing chunks, before `TX_COMMIT` | followers staged; no commit in log | New leader never rolls forward; staging GC'd on recovery/next `TX_BEGIN` for the table (§5.2) | old state on all nodes |
| A12 | Raft: leader dies after `TX_COMMIT` committed, before client reply | commit in quorum log | New leader applies commit → full COPY visible; client sees disconnect/`OutcomeUnknown` and must re-read before retrying (duplicate risk is the client's, exactly as PostgreSQL commit-ack loss) | **full COPY** after failover apply |

The invariant reviewers should check in every row: visible is always
either the pre-COPY state or the post-COPY state, never a prefix —
because visibility changes only at publish (in-memory watermark),
publish happens only after the marker, and the marker is written only
after the bytes it references are durable (WAL-fsynced in replicated
modes; column/staging fsyncs precede the journal `COMMIT` standalone).
Standalone journal records are length+CRC framed appends so a torn
`COMMIT` (A5) parses as absent, never as a partial decision.

A11/A12 rows are unchanged in outcome; mechanics: A11 followers hold
invisible tails/staging for an uncommitted tx — the new leader's
recovery (§2.4 step 4) truncates/GCs them before serving, and the
abandoned tx's staging is discarded there. A12 followers apply the
committed `TX_COMMIT` exactly as the leader did (§3.2 per placement).

### 3.4 Session/leader behaviour

- `start_copy_in` gains a synchronous leadership/role check
  (manual: `is_write_allowed`; Raft: `ensure_leader_for_write`) *before*
  `CopyInResponse`, so a follower fails fast with 25006 instead of
  accepting a stream it cannot commit. (Today the check happens at
  first chunk via `raft_append_partitioned`.)
- Mid-COPY leader loss (Raft): chunk proposals start failing
  (`NotLeader`/`OutcomeUnknown` via existing pipeline errors,
  `exec.rs:1282-1298` pattern). `feed` records the error; remaining
  data is swallowed until `CopyDone` (existing pgwire pattern); at
  finish, abort locally and report the stored error. Followers discard
  staging per A11.
- `on_copy_fail` (`pg/mod.rs:2197`): take state, run abort (propose
  `TX_ABORT` best-effort in replicated modes; truncate tails + delete
  staging/journal standalone), then return the existing
  user-terminated error. The error code for client-aborted COPY is
  unchanged.
- Disconnect without `CopyFail`: pgwire drops the handler future; the
  `spawn_blocking` feed task owns `CopyInState` until it returns, and
  `CopyInState::drop` performs the same abort cleanup best-effort.
  Process death is A1.
- Statement timeout / `CancelRequest` still don't interrupt the engine
  thread (existing limitation, §1.3): a timed-out COPY may still
  commit if `finish` already passed the marker point when the client
  gave up. The client got `57014`; the rows are either all there or
  none there (A6/A12 semantics). Documented, not changed.

### 3.5 Concurrency

- **Concurrent COPYs / INSERTs, same table (owner decision: INSERT
  priority):** every disk COPY lands `Segment` and touches no live
  file while streaming, so *any number* of COPYs and INSERTs to the
  same table+date stream concurrently — INSERTs append in place
  (§3.6) and never wait for an open COPY. Commit order decides row
  order: segment starts allocate at commit apply under `commit_lock`
  (standalone), `repl_write_lock` (manual), or write gate + pipeline
  barrier (Raft), so concurrent COPYs both succeed with disjoint
  ranges in commit order (absent schema change). The only INSERT
  wait is the commit publish window itself (merge/rename under those
  locks; §2.5, §3.6). This replaces today's Raft `pipeline_reserve`
  positional counters for the COPY path: ranges derive from the
  visible map at commit apply — but the pipeline *submit* lock still
  orders proposals (a Raft COPY chunk enqueues under it so it cannot
  slip into the log after its commit). (Legacy `Append` replay keeps
  using `apply_append`.)
- **COPY vs sealed partition:** early validation catches `.closed` at
  land time, but a partition can be sealed/closed *during* streaming
  (`SEAL TABLE` takes `commit_lock`; streaming doesn't). Commit apply
  re-validates: any touched date `.closed` ⇒ whole tx discarded
  (truncate `InPlace` tails, delete staging), `PartitionClosed`
  (§6), zero rows anywhere. Sealing *after* commit includes the COPY
  rows (normal seal semantics).
- **COPY into clustered (sealed-body, open tail) partitions:**
  `InPlace`/`Segment` appends land in the live generation's column
  files beyond the watermark; `.parted` body_rows unchanged, new rows
  form the tail — today's append semantics (`catalog.rs:871-883`,
  seal comments). No special casing.
- **COPY vs ALTER:** COPY captures `(handle, schema_version)` at start.
  ALTER commits bump the version. COPY commit checks version equality
  under `commit_lock`; mismatch ⇒ discard (truncate/delete),
  `SchemaChanged` (40001), zero rows — lead default (§12):
  the COPY fails retryably, no auto-restart under the new schema.
  ALTER does not wait for streaming COPYs (only for their commits,
  via `commit_lock`); COPYs that commit before the ALTER land in the
  old generation and are then picked up by the ALTER build (built
  under `commit_lock` after the Raft pipeline barrier, §2.5).
  Deviation from PostgreSQL (which would block the ALTER) is
  documented in §4.7.
- **Queries during landing/publish:** invisible until publish (§2.5);
  already-acquired snapshots keep the old watermark (map value at
  acquisition) and in-place bytes land strictly beyond it.

### 3.6 INSERT: watermark publish only — no staging, no new fsyncs

`append_partitioned` (`exec.rs:1148`) keeps its write paths and its
callers' signatures (`execute_insert`, `try_fast_insert` unchanged).
The only change is *when rows become visible*:

- **Standalone:** take `commit_lock` for the `append_partitioned`
  call (statement-scale; this is what excludes a concurrent ALTER
  build, which holds `commit_lock` throughout §4.3), append per
  partition exactly as today (`append_columns_data` loop
  in `append_partitioned`), then advance the visible map for **all**
  touched partitions under one `publish_lock` write hold
  (`publish_visible_batch`, §2.5). On a mid-loop *error* (not
  crash), touched partitions are truncated back to their
  pre-statement visible counts before the error returns — the
  failed statement is neither visible nor left as a durable prefix. A concurrent reader either acquired its
  snapshots before the advance (old watermarks everywhere — the
  statement is invisible even though its bytes are already in the
  files) or after (whole statement). Zero added fsyncs/bytes (§2.7).
  Crash mid-loop: today's semantics (§1.2) — documented, accepted:
  standalone INSERT crash-atomicity is explicitly *not* claimed;
  only COPY is. (A process crash after the loop but before the map
  advance leaves complete bytes that recovery's min-length rule
  keeps — the statement becomes visible after restart despite no
  ack: same outcome-unknown class as a lost ack, never a torn
  prefix *within* a partition beyond min-length's guarantee.)
- **Manual WAL / Raft:** unchanged log path (one `Batch` frame / one
  Raft entry — already crash-atomic in the log). Apply writes bytes
  as today; the visible map advances only when the `Batch` apply
  completes (all entries), under `publish_lock` write held for the
  map advance only — byte-writing during apply does not hold it, so
  apply latency is unchanged. This closes the prefix-visibility
  window noted at `apply.rs:41-47`: a reader acquiring snapshots
  mid-apply gets pre-statement watermarks for *every* partition,
  because the map has not moved. Legacy `Append` records outside a
  `Batch` publish at their own apply end. As implemented (on top of
  the merged leader rollback/poison layers, whose `start_row`-based
  contracts are unchanged): apply collects publish targets per
  entry and publishes them once, after the whole record applies,
  grouped by table handle under one publish-write hold each; on
  apply error the targets are dropped — physical partials stay
  invisible and replay/rollback reconciles them positionally.
  Intra-`Batch` same-partition entries and overlap verification
  read physical counts/snapshots before publish
  (`disk_snapshot_physical`); leader `start_row` reservations
  likewise read physical counts (`physical_row_count_for_date`). An INSERT whose `Batch`
  applies *after* an ALTER entry in log order finds a changed schema:
  `apply_append`'s existing validation (`apply.rs:203-231`) rejects
  it before any byte is written — that rejection becomes a discard
  (`SchemaChanged` outcome to the leader client, apply returns Ok,
  poison-skip pattern §5.2), never `CorruptLog` fail-stop and never
  a partial write. Zero rows, retryable 40001 (§12 decision 3).
- `try_execute_insert_many`: unchanged contract and code path per
  execute (each execute = one statement = one publish at its end).
  Failure of execute *s* still commits executes `< s`
  (`InsertManyFailure.committed_executes`, `exec.rs:2269+`); each
  committed execute is now atomically visible. The accumulator
  checkpoint/rollback logic stays; only the publish call is added.
- Cost: **identical fsyncs and bytes to today in every mode** (§2.7
  table). Perf gate: INSERT not slower (§8 P2 fsync-count test).

### 3.7 What a failed COPY leaves behind (summary)

Zero rows everywhere; possible dictionary growth (§2.6); possible WAL
bytes for proposed chunks; no segment/staging files after abort/GC;
no `.schema` change, no visible-map change; metrics record an error
statement with `rows_ingested_delta = 0`.

---

## 4. Design B: schema changes

### 4.1 Schema v2: stable column ids and defaults

`ColumnDef` gains two fields (`src/types.rs:229`):

```rust
pub struct ColumnDef {
    pub name: String,
    pub ty: ColumnType,
    /// Stable per-table column id, assigned at CREATE (1..=n in order),
    /// never reused within a table's lifetime. 0 = unset (v1 files).
    pub id: u32,
    /// Column default for future INSERT/COPY omissions and ADD COLUMN fill.
    /// None = no default (omissions fill the type's NULL sentinel, as today).
    pub default: Option<ColumnDefault>,
}

pub enum ColumnDefault {
    Bool(bool), Long(i64), Float(f64), Symbol(String), Timestamp(i64 /*ns*/),
}
```

(`DEFAULT NULL` is encoded as `None`: in this engine every column is
nullable with a type NULL sentinel, so the distinction has no observable
effect. Bool columns have no NULL encoding — values are 0/1 only
(`Table::validate_batch`); a NULL bool omission fills 0 today and keeps
doing so.)

`.schema` v2 line format (backward-compatible read):

```text
name:type                  # v1, still accepted
name:type#<id>             # v2
name:type#<id>:default=<enc>
<enc> ::= b0 | b1 | l<i64> | f<f64 decimal> | t<ns i64> | s<percent-encoded UTF-8>
```

Percent-encoding: every byte outside `[A-Za-z0-9._-]` becomes `%XX`
(column names already forbid `:`/`#`/`%` via `validate_name`, symbols
may contain them, newline/CR already forbidden in symbols). Header
lines starting with `#` are comments (parser change) carrying table
identity — **lead default (§12): the table id stays in the
schema header**, together with the schema version:

```text
#table <u64>      stable table id, assigned at CREATE, never changes
#version <u64>    schema_version: 1 at CREATE, +1 per ALTER
name:type#<id>[:default=<enc>]     (v2 column lines as above)
```

`parse_schema_text` accepts v1 (no headers: table id unset, version
1, ids by position 1..=n — sound because a valid directory's
partitions all share one schema order today) and v2 mixed. The next
`write_schema_file` for a partition rewrites it as v2 including
headers. Recovery-on-open (storage-correctness) optionally rewrites
all `.schema` files to v2 under the writer lock (assigning a table id
to legacy dirs — derived deterministically from the table name by
stable hash so leader/follower legacy dirs agree; ALTER/RENAME
payloads match primarily by the name current at their log position,
with the id as advisory identity, §5), read-only opens leave v1
untouched and work positionally with id unset.

`validate_schema` additionally requires: unique names (existing),
unique non-zero ids when present. `TableHandle` gains
`schema_version: u64`, loaded from the `.schema` header at discovery
(default 1 for v1). Versions across partitions may legitimately
differ *before* recovery roll-forward — recovery (§2.4) runs before
discovery completes and completes any ALTER marker first, so the
catalog only ever exposes the rolled-forward version. The header is
rewritten atomically with the schema text (`write_schema_file`
temp+fsync+rename, as today) as part of ALTER publish/roll-forward —
content-derived from the marker, idempotent — never best-effort.

INSERT/COPY omission fill: `PartitionedColumns::push_row`
(`exec.rs:1052-1055`) currently substitutes `RawScalar::Null` for
unprovided target columns. Change to substitute the column's
`ColumnDefault` (converted to `RawScalar`) when present. This single
point covers VALUES with column lists, fast INSERT, executemany, and
COPY with a column subset (all share the builder). INSERT without a
column list is unaffected.

### 4.2 SQL surface

PostgreSQL syntax where it exists (via sqlparser `Statement::AlterTable`
in `plan_statement`); documented extensions only where PostgreSQL has no
equivalent. One `ALTER TABLE` statement may carry multiple
comma-separated actions (PostgreSQL allows this); actions apply
sequentially against the evolving schema for validation, but produce
**one** schema version bump, **one** WAL record, **one** marker.

| # | Operation | SQL (this design) | PostgreSQL? | kdb+/dbmaint analogue |
|---|---|---|---|---|
| 1 | Add column w/ default | `ALTER TABLE t ADD COLUMN c <type> [DEFAULT <const-expr>]` / `ADD COLUMN IF NOT EXISTS …` | ✅ `ADD COLUMN` | q: append column to table dict (`t,:c!(…)`); dbmaint backfills old partitions |
| 2 | Delete column | `ALTER TABLE t DROP COLUMN [IF EXISTS] c` | ✅ | q: `delete c from t` |
| 3 | Rename column | `ALTER TABLE t RENAME COLUMN a TO b` | ✅ | q: no single verb; rebuild dict with renamed key |
| 4 | Copy column | `ALTER TABLE t COPY COLUMN src TO dst` | ❌ extension (nearest PG: manual `ADD COLUMN` + `UPDATE`, unavailable here) | q: `update dst:src from t` |
| 5 | Reorder columns | `ALTER TABLE t REORDER COLUMNS (a, b, …)` (must be a full permutation) | ❌ extension (PG column order is immutable) | q: dict key order rebuild (`xcols[t;…]` where available) |
| 6 | Change type / apply function | `ALTER TABLE t ALTER COLUMN c TYPE <type> [USING <expr>]`; `… SET DATA TYPE …` alias | ✅ `ALTER COLUMN … TYPE … USING` | q: functional update `@[t;`c;f]` / `update c:f c` |
| 7 | Rename table | `ALTER TABLE t RENAME TO t2` | ✅ | q: variable rebinding (`t2:t`); dbmaint rename |
| 8 | Repair partitions | `ALTER TABLE t REPAIR PARTITIONS` | ❌ extension | dbmaint: backfill old partitions after schema change so partitioned loads conform |
| 9 | List/find columns | *(no new SQL)* existing `pg_attribute`, `information_schema.columns`, `\d`-style meta queries | ✅ already | q: `cols t`, `meta t` |
| 10 | Set/remove attributes | `ALTER TABLE t ALTER COLUMN c SET DEFAULT <expr>` / `DROP DEFAULT`; extensions `SET SORTED`/`DROP SORTED`, `SET GROUPED`/`DROP GROUPED`, `SET CLUSTERED`/`DROP CLUSTERED` | ✅ for DEFAULT; ❌ extensions for the rest (nearest PG: `SET STATISTICS`, not equivalent) | q attributes in `meta`: `s` (sorted), `g` (grouped), `p` (parted) |

Custom forms (COPY COLUMN, REORDER COLUMNS, REPAIR PARTITIONS,
SET/DROP SORTED|GROUPED|CLUSTERED) are whole-statement-extracted by
`ts_syntax::preparse` exactly like `SEAL TABLE` today (rewrite to
`SELECT 1`, carry an `AlterSpec` in `TsExtras`, dispatch in
`plan_parsed`/`execute_parsed`). Standard forms go through sqlparser's
`AlterTable` AST in `plan.rs`. Detection order matters: the pre-parser
must only claim statements it fully understands; anything else starting
`ALTER TABLE` falls through to sqlparser + `plan_statement`.

`LogicalPlan` gains:

```rust
Alter { table: String, actions: Vec<AlterAction>, if_table_exists: bool }
AlterAction =
  AddColumn { def: ColumnDef /*id assigned at plan time*/, if_not_exists: bool }
| DropColumn { id: u32, if_exists: bool }
| RenameColumn { id: u32, new_name: String }
| CopyColumn { src_id: u32, dst_id: u32 }
| RetypeColumn { id: u32, new_ty: ColumnType, using_sql: Option<String> }
| ReorderColumns { order: Vec<u32> /*ids*/ }
| RenameTable { new_name: String }          // sugar: separate plan? keep as action
| RepairPartitions
| SetDefault { id: u32, default: Option<ColumnDefault> }
| SetSorted { id: u32, on: bool } | SetGrouped { id: u32, on: bool }
| SetClustered { id: u32, on: bool }
```

Planning (`plan.rs::plan_alter`, new) resolves names → ids against the
current handle, applies actions to a working schema copy (validating
each step), and emits `AlterPlan { expected_version, final_schema,
final_cluster_by, ops: Vec<AlterOp> }` where `AlterOp` is the
replayable descriptor set of §5.2. `RenameTable` as a *mixed* action
with other actions is rejected (rename is its own statement shape in
PG; simpler: standalone plan variant `RenameTable { old, new }`).

### 4.3 Disk build: new generation per partition, marker, flips

ALTER execution (leader; follower/SM apply identical code path):

```
1. plan: expected_version, final_schema, ops, final_cluster_by
   validate: designated-ts id unchanged (§4.7), cluster column still
   symbol if set, USING/default exprs constant/deterministic (§4.4),
   new ids fresh (max_id+1...)
2. standalone/replicated-leader only: acquire `commit_lock` (via
   apply layer / standalone committer, §2.5) — this waits only for
   an in-flight COPY *commit publish*, never for a streaming COPY
   (its bytes sit in segment files; the build reads committed rows
   only, §3.5). Hold no other locks while waiting: a streaming
   COPY's commit apply needs `commit_lock` to publish, so waiting
   under any lock it needs would deadlock. COPYs first touching a
   partition after this ALTER still fail at their version check
   (§12 decision 3). At apply time on followers the commit lock is
   already serialised by log order, so no wait occurs.
   Raft leader: also write_gate + pipeline barrier + wait_applied (§2.5)
3. BUILD (invisible): for every partition dir of the table:
     live = resolve_storage_dir(part); live_schema = read .schema(part)
     gen = next_generation(part); tmp = part/.alter-tmp-<txid>
     for each column in final_schema:
        by id: unchanged      -> hardlink live/<file>            tmp/<file>
               renamed/reord. -> hardlink (new name if renamed)  tmp/<file>
               dropped        -> (absent from tmp)
               added          -> stream-write default fill       tmp/<file>
               copied         -> stream-copy src column file     tmp/<file>
                                 (missing src file -> NULL fill; §4.5)
               retyped/using  -> stream-convert (chunked 64k rows,
                                 eval USING per row)             tmp/<file>
     index files: <col>.gidx hardlink under final name (dropped/
       retyped columns: omit -> rebuilt lazily; §4.3.1)
                  <cluster>.parted hardlink iff cluster column's
       values untouched by ops (§4.3.1)
     write tmp/.schema (final schema text incl. #table/#version headers)
     fsync every new file, fsync tmp dir
   REORDER-only and attribute-only ALTERs skip generation builds:
   only .schema / .attrs rewrites are needed (files untouched) —
   special-cased as "metadata-only" builds (empty tmp; marker still
   carries the change; commit = .schema flips).
4. COMMIT MARKER (§2.2): WAL AlterTable / Raft entry / .tx/alter-<txid>
   fsync (dir too, standalone).
5. PUBLISH (publish_lock write):
     per partition: rename tmp -> gen-<n> (retry loop), fsync part dir,
       flip CURRENT (atomic_write_current), write .schema (final text
       incl. headers, atomic), rewrite .attrs keys (rename/drop/add;
       §4.3.1). Visible row counts are unchanged by ALTER — the
       in-memory map carries over to the new DiskTable as-is.
     rewrite <root>/<table>.cluster if cluster_by changed (tmp+rename+fsync)
     swap catalog handle: build new TableHandle (new schema, version+1,
       fresh DiskTable/MemTable), retire old, insert under catalog lock
   release locks; best-effort delete old generations + tmp leftovers
   (Windows: mapped old-gen files resist -> recovery GC, §2.4 step 5)
```

Crash windows: before 4 → discard `.alter-tmp-*` (old state).
At/after 4 → roll-forward repeats 5 idempotently: rename-if-tmp-exists,
flip-if-CURRENT-not-yet, `.schema` rewrite is content-derived from the
marker, `.cluster` rewrite from marker payload, catalog swap is
in-memory (recovery discovers final schema from rolled-forward
`.schema` files). A new query during 5 on the *live* node is blocked
briefly by `publish_lock` at snapshot acquisition or gets
`SchemaChanged` via the retired-handle check (§2.5) — never a torn
schema. Old-handle queries already holding snapshots keep reading the
old generation directory (its path was resolved at open; files are
either hardlinks — same inodes, appends watermarked — or untouched
originals for rewritten columns).

#### 4.3.1 Attributes/index files under ALTER

Invariant: **row count and row order never change** under any ALTER op
(no row UPDATE/DELETE exists), so `.parted` offsets stay valid unless
the cluster column's *values* change.

- `.attrs` (name-keyed today): rewritten per partition from the final
  schema: `sorted` line follows the designated ts column (renamed as
  needed; dropped if that column's sorted attr is cleared — only
  reachable for non-designated columns, §4.7); `cluster <col>` line
  follows `final_cluster_by`; new `grouped <col> <0|1>` lines (§4.4)
  carried over by column id. `attributes::parse_attrs` extended to
  accept `grouped`; unknown lines still ignored (forward compat).
- `<col>.gidx`: hardlinked under the final name when the column is
  unchanged/renamed/reordered/copied-from (values identical);
  omitted (lazily rebuilt, as today) for retyped/USING columns. Its
  internal header records row_count/num_symbols, both still valid
  under rename/reorder because it is keyed by new filename in the new
  gen dir (`GroupIndex::load(dir, col, rows)`).
- `<col>.parted`: hardlinked iff cluster column id unchanged **and**
  no op rewrote its values (retype/USING/copy-onto). Otherwise omitted
  and the `.attrs` cluster line dropped for that partition: the body
  stays physically clustered but unindexed until resealed
  (`SEAL TABLE` rebuilds). Table-level `cluster_by` config is *not*
  cleared by this (config ≠ per-partition state; matches today's
  offline-converted partitions, `catalog.rs:754-779`).

### 4.4 Operation semantics (validation + data transform)

- **ADD COLUMN:** new id = max+1 (never reused, even after drops).
  `DEFAULT <expr>` must be a *constant* expression: no column refs, no
  aggregates/subqueries, no volatile functions (`now()` and friends are
  rejected 0A000 — determinism across replicas, §5.2). Evaluated once
  at plan time via the existing const-eval (`const_value`,
  `exec.rs:2353`), type-checked against the column type (42804 on
  mismatch), stored in `ColumnDef.default`. Existing partitions get a
  real default-filled column file in the build (streaming fill,
  64k-row chunks; symbol default interned before marker, dict fsync
  first). Missing-file-as-default (PG `attmissingval` style) is
  explicitly **not** used: `Partition::column` returns borrowed slices
  (`ColumnSlice`), and a synthetic fill would force an owned
  O(rows) buffer per query per missing column; materialising keeps the
  reader unchanged and makes repair/seal/append uniform. Cost in §7.
- **DROP COLUMN:** by id. Designated-ts and cluster-by columns are
  dependent (§4.7). `IF EXISTS` + missing ⇒ whole-statement no-op
  success (no WAL record, no version bump).
- **RENAME COLUMN:** new name validated (`validate_name`), must not
  collide case-insensitively with another column (42701; schema name
  resolution is case-insensitive, `exec.rs:1129`). Id, type, default,
  attrs follow the column.
- **COPY COLUMN src TO dst:** dst is a new column (new id, appended),
  type and default copied from src (default dropped? No — dst gets
  src's *values*; dst default = None, so future omissions fill NULL.
  Documented.) Symbol columns copy raw u32 indexes (same dictionary).
  Missing src file in a partition ⇒ NULL fill for that partition
  (implicit repair, §4.5).
- **REORDER COLUMNS:** argument must list every column id exactly once
  (22023 otherwise). Pure metadata (`.schema` order); designated-ts
  invariant checked (§4.7).
- **ALTER COLUMN TYPE / USING:** implicit conversions without USING are:
  identity (same type ⇒ no-op rewrite skipped at build); between any of
  smallint, integer, long, real and float (float→integer rounds half to
  even, as `CAST`, PostgreSQL and kdb+ do; NaN→NULL; out of range or a
  target's minimum value → 22003, never wrapped or saturated);
  long↔timestamp (identity bits); bool→number (0/1); number→bool (0=false,
  else true; NULL→false — bool has no NULL). Everything else (anything
  to/from symbol or numeric, timestamp→other than long) requires USING
  (42804).
  USING expr: scalar expression over the row (any columns may be
  referenced, PG-style), evaluated per row with the existing chunked
  evaluator over the *old* generation; result cast via the normal
  `push_typed` rules. Volatile functions, aggregates, subqueries
  rejected at plan (0A000/42804). Errors mid-build (overflow,
  div-by-zero from existing eval) abort the build *before* the marker:
  nothing published, tmp gens discarded. On followers the same expr
  replays deterministically (§5.2). Retyping the designated ts column
  is rejected (§4.7); retyping the cluster column to non-symbol
  rejected while clustered (2BP01).
- **SET/DROP DEFAULT:** constant-expr rules as ADD COLUMN. Metadata
  only (`.schema` rewrite); affects future omissions (§4.1). `DROP
  DEFAULT` sets `default=None`.
- **SET/DROP SORTED:** only meaningful for the designated ts column
  (the only column whose sorted flag is maintained/used,
  `partition.rs::sorted_attr`, `table.rs::init_sorted_state`); other
  columns ⇒ 0A000. `SET SORTED` validates by scanning the ts column
  (streaming, O(rows)) and fails 22023 if actually unsorted;
  `DROP SORTED` writes `sorted <col> 0` (safe: disables the
  optimisation; today once-false-stays-false is preserved by append
  maintenance overwriting from computed state — appends recompute
  incrementally from the persisted flag, so a cleared flag stays
  cleared until an ALTER sets it again after validation).
- **SET/DROP GROUPED:** `.attrs` `grouped <col> 1|0` + file effect:
  SET builds and persists `<col>.gidx` for closed partitions during
  build (O(rows)), and marks open partitions so close/seal persists it
  (today: `Partition::group_index` saves only when closed,
  `partition.rs:561+`; grouped flag also gates *loading* a persisted
  `.gidx` — cleared ⇒ `.gidx` ignored/deleted at build). Symbol
  columns only (22023 otherwise — grouped index is a symbol-column
  structure). CLEAR deletes `.gidx` files in the build (unlink in tmp
  gen = simply not linking them).
- **SET/DROP CLUSTERED:** sets/clears the table's single `cluster_by`
  (symbol columns only). SET does **not** reseal existing partitions
  (that is `SEAL TABLE`'s job); it updates `.cluster` file +
  handle config; per-partition `.attrs cluster` lines are written by
  the next seal (today's behaviour for CREATE-time config,
  `catalog.rs:781-789` uses config first, `.attrs` fallback).
  DROP CLUSTERED clears config + `<root>/<table>.cluster` (delete
  file); existing `.parted` files remain but are unused while no
  cluster column resolves (`parted_index_for` falls back to `.attrs`
  — so DROP CLUSTERED also strips `.attrs cluster` lines in the build
  to make it stick, and SET on a different column rewrites them).

### 4.5 REPAIR PARTITIONS

`ALTER TABLE t REPAIR PARTITIONS` (extension; also runs implicitly,
per touched column, inside every ALTER build per §4.3):

For every partition dir of `t` (discovered by directory scan, not only
catalog dates — this is the point: dirs the catalog may not even have
opened):

- Read its `.schema`. Missing columns (in catalog schema, absent in
  partition `.schema` or file missing while other columns have rows>0):
  create the file filled with the column default (or NULL sentinel),
  via temp+rename (atomic per file), then rewrite `.schema` to the
  catalog schema (v2 text).
- Extra columns, or same-name type mismatch, or id mismatch (v2):
  hard error `SchemaMismatch` (55000) naming the partition — repair
  never silently discards data; dropping is DROP COLUMN's job.
- Healthy partitions: stat-only.

Idempotent; replicated deterministically (fill values come from schema
defaults — no timestamps/randomness). Under `commit_lock`; marker =
`REPAIR_PARTITIONS` record (§5). This is also the recovery tool after
restoring a backup taken at an older schema version (§7 compat).

### 4.6 In-memory tables

Same plan/validation/dump of ops. Apply builds a **new** `MemTable`:
per date, transform `Vec<MemColumn>` (add ⇒ default-filled vec;
drop ⇒ remove; rename ⇒ nothing; reorder ⇒ permute; copy ⇒ clone src
vec; retype/USING ⇒ chunk-convert via `ColumnData` bridges;
attributes ⇒ recompute/drop caches). The new handle (new schema,
version+1, same table name/cluster_by unless changed) swaps into the
catalog; the old `Arc<MemTable>` is left untouched for in-flight
queries. Deep-copy cost O(table bytes) is accepted for mem tables
(test-scale data; documented). Stale-handle snapshot hazard does not
arise (§2.5). Mem INSERT appends under the `MemTable` write lock and
publishes (cache invalidation) at statement end, exactly like disk
(§3.6); mem COPY lands into the in-memory staging map keyed by txid
per placement and publishes by appending staged vecs under the same
lock + invalidation at commit. Mem engines have no
generations/markers on disk; WAL-mode mem nodes (in-memory engine +
WAL dir, cf. `meta_path` fallback in `raft.rs:343`) restage from the
log exactly like disk nodes' staging files.

### 4.7 Designated timestamp + CLUSTER BY invariants

The designated ts column (first TIMESTAMP, `designated_ts_index`,
`catalog.rs:891`) keys daily partitioning (`PartitionedColumns::
partition_date`). ALTER must not change **which column id** is
designated:

- DROP designated ⇒ 2BP01 dependent_objects_still_exist.
- Retype/USING on designated (even timestamp→timestamp, since values
  could move rows across date dirs) ⇒ 0A000 with a message naming the
  limitation. Identity-type no-op is allowed.
- REORDER that changes the designated id (another TIMESTAMP jumping
  ahead) ⇒ 22023.
- ADD COLUMN … TIMESTAMP when the table has **no** designated ts today
  ⇒ 2BP01 (existing rows sit in the epoch partition; making the new
  column designated would misplace them). ADD TIMESTAMP when a
  designated ts already exists is fine (appends at end, never
  designated).
- DROP/retype-away-from-symbol of the `cluster_by` column ⇒ 2BP01
  (clear with `DROP CLUSTERED` first, in the same statement earlier
  action order works: actions apply sequentially).

Repartitioning rows across dates is out of scope (§9).

### 4.8 Rename table

`ALTER TABLE t RENAME TO t2`:

- Validate `t2` (name rules, not existing ⇒ 42P07).
- Under `commit_lock` (build = rename preparation) + `publish_lock`
  write for the flip sequence:
  1. Marker first (WAL `RENAME_TABLE` / `.tx/rename-<txid>`):
     `{table_id, old_name, new_name}`. `table_id` is the stable
     per-table id from the `.schema` header (`#table <id>`, §4.1 —
     lead default §12; assigned at CREATE, preserved by
     every `.schema` rewrite including this rename's). Recovery
     roll-forward needs old→new names + per-dir existence, which the
     marker carries; the id is advisory identity for the catalog swap.
  2. Per date dir: `rename_with_retry(<date>/<old>, <date>/<new>)`
     (snapshot.rs precedent: 100×20 ms). Missing old + present new ⇒
     already done (roll-forward). Both missing ⇒ skip (that date had
     no partition). Both present ⇒ corruption/error (a previous failed
     rename target exists) — fail before marker instead: preflight
     checks all date dirs.
  3. `<root>/<old>.cluster` → `<root>/<new>.cluster` (rename, contents
     unchanged), fsync root dir.
  4. Catalog: remove old key, insert same handle content under new
     name — implemented as *new* `TableHandle` (name changed; schema
     version unchanged) sharing… `DiskTable` paths are derived from
     `Table` name+root (`partition_path`), so the underlying
     `crate::Table` must be rebuilt with the new name over the renamed
     dirs (its writers map is empty because commit_lock excluded
     writers; flush+drop old writers first — Windows: open buffered
     writers hold files by path; drop them before renames or rename
     will fail/retry). Old handle retired (§2.5).
- Windows/mmap hazard (explicit): in-flight queries holding
  `Partition` snapshots have `storage_dir` *path strings* into
  `<date>/<old>/…`. After the dir rename, a lazy column open by path
  misses (→ empty column today — silent wrong results!). Mitigations,
  all required together: (a) writers flushed+dropped under
  `commit_lock` before renames; (b) `publish_lock` write across the
  rename sequence blocks *new snapshot acquisitions*; (c) queries that
  already acquired snapshots but lazily open a column afterwards hit
  the retired-handle check at their *next* partition snapshot
  (`SchemaChanged` abort) — but a single-partition query that acquired
  its only snapshot pre-rename and lazily opens columns post-rename is
  still exposed. Close that hole by making `Partition::mmap_for_index`
  failure-to-open due to a *renamed-away* path loud instead of empty:
  it cannot distinguish "column never written" from "dir moved" today
  (both NotFound). The distinction **is** available from the snapshot
  itself: every `Partition` snapshot carries its row-count watermark
  (the visible-map value at acquisition, §2.3 — in memory, no file
  needed). Rule change (with storage-correctness recovery already
  truncating to min-length at open): missing file + snapshot rows ==
  0 ⇒ empty (today's case); missing file + snapshot rows > 0 ⇒
  `CorruptColumnFile` error, never silent empty. This also hardens
  §4.5's legacy-missing-column detection (repair fills before queries
  run, under lock).
  Residual risk accepted and documented: a query in the exact window
  (snapshot acquired, column unopened, rename lands) now *errors*
  (retryable) instead of returning wrong data. Test G9 in §8 covers it
  on Windows.
- Roll-forward after crash mid-renames: replay marker; per-date
  existence checks resume; `.cluster` rename checked likewise; catalog
  swap redone at recovery discovery. Mixed old/new dirs are never
  discoverable as two tables because recovery completes renames before
  `Database::tables()` discovery (writer lock, §2.4).

### 4.9 List/find columns

No new surface. `gather_users` (pg_compat.rs:3000) already renders the
live handle schema into `pg_attribute` (attnum = position+1, attname,
atttypid…) and `information_schema.columns`. Changes with ALTER:

- `attmissingval` (currently always NULL): render the SQL literal of
  `ColumnDefault` or NULL.
- `information_schema.columns.column_default`: same literal or NULL
  (currently always NULL).
- Dropped columns simply disappear (attnums renumber contiguously —
  existing behaviour; no `attisdropped` tombstones, since storage is
  physically rebuilt).
- Because rendering reads the current catalog handle, post-ALTER
  meta-queries see the new schema immediately after publish;
  `maybe_refresh` substring behaviour unchanged.

---

## 5. WAL record kinds, replay, replication modes

### 5.1 New kinds (append-only numbering; 1-9 unchanged)

| Kind | Name | Payload |
|---|---|---|
| 10 | `TX_BEGIN` | txid, table, schema_version, purpose (Copy) |
| 11 | `TX_CHUNK` | txid, chunk_seq u64 (per tx, monotonic), partitions: `[(date, placement u8, start_row u64, columns)]` — placement/start chosen by the leader at first touch (§2.1) and recorded here so every follower/restart lands bytes identically |
| 12 | `TX_COMMIT` | txid, table, schema_version, partitions: `[(date, placement u8, start_row u64, row_count u64)]` (start_row authoritative for `InPlace`; for `Segment`/`NewPartition` allocated at apply under commit serialisation and recorded in the record/meta, count authoritative) |
| 13 | `TX_ABORT` | txid |
| 14 | `ALTER_TABLE` | txid(=alter id), table, expected_version, final_schema (v2), final_cluster_by, ops `[AlterOp]` |
| 15 | `RENAME_TABLE` | txid, table_id, old_name, new_name |
| 16 | `REPAIR_PARTITIONS` | txid, table, schema_version |

`AlterOp` (replayable descriptors, §4.2 actions compiled down):

```text
AddColumn{id}                       -- fill from final_schema[id].default
DropColumn{id}
CopyColumn{dst_id, src_id}
RetypeColumn{id, using_sql: Option<String>}   -- implicit cast if None
SetClustered{col_id: Option<u32>}   -- Some=set, None=clear (derive from final_cluster_by too)
SetSortedCol{id} / ClearSortedCol{id} / SetGrouped{id} / ClearGrouped{id}
-- RenameColumn/Reorder/SetDefault carry no data transform:
-- derived from final_schema by id (name/order/default live there).
```

Schema encoding v2 inside `CREATE_TABLE`/`ALTER_TABLE` payloads:
per column `[name][type u8][id u32][default-tag u8][typed value…]`.
Implementation note: a v2 `CREATE_TABLE` payload starts with the marker
`u32::MAX` (never a valid v1 name length), which selects the layout; this
replaces the try-v1-then-v2 decode described below.

Backward-compatible decode: `record.rs` `Reader::finish` already
rejects trailing bytes; decode attempts the v1 layout first (name+type
only, cluster flag trailing as today) and only if that does not consume
the payload exactly, retries v2. Old binaries meeting new kinds fail
decode (`CorruptLog`) — mixed-version clusters must stop, upgrade all
nodes, then start (same constraint class as kinds 8/9 in earlier
phases; no version handshake exists today — stop-all upgrades are
the lead default, §12).

### 5.2 Replay idempotence (apply semantics)

All new kinds apply through `apply_log_record_inner` under
`repl_write_lock` + snapshot gate (existing), plus `commit_lock` taken
in the apply layer (§2.5).

**Blocked `applied_seq`:** `TX_BEGIN`/`TX_CHUNK` apply lands invisible
bytes but does **not** advance `applied_seq` (their effects are
unpublished). `TX_COMMIT`/`TX_ABORT` publish/discard and advance
`applied_seq` to their seq — but never past the first chunk seq of a
still-open tx: the persisted/applied watermark is
`min(last resolved seq, earliest open-tx chunk seq − 1)`. This
guarantees restart replay always starts at or before every open tx's
first chunk, so the tx registry (§2.4 step 4) rebuilds from the log
alone. Non-TX records likewise cannot jump the watermark over an
earlier open chunk. Snapshot manifest seq is the *unblocked* last
resolved seq with its own visible map (§5.4) — a separate field, not
`applied_seq`.

- `TX_BEGIN`: create staging state `{txid → StagingTx}` (disk:
  nothing to create yet — frontend chunks land in segment files;
  mem: empty map entry). No append tokens are claimed (owner
  decision, §2.5). Duplicate `TX_BEGIN` for same (txid) with
  same version ⇒ no-op (replay after partial apply: chunk payloads
  that follow re-land positionally/idempotently per below); version
  mismatch ⇒ discard + `LogGap`-class error. A `TX_BEGIN` for table T
  does **not** delete other txs' staging (concurrent COPYs are legal,
  §3.5) — abandoned-tx GC happens only at recovery (§2.4) where the
  whole log is known.
- `TX_CHUNK`: create staging state if absent (replay range may start
  mid-tx only via the blocked-watermark exception for txs whose
  chunks precede a snapshot seq — §5.4 supplies their state from the
  manifest). `chunk_seq` must equal `next_expected` (duplicate `<` ⇒
  skip the *bytes* — covers Raft tiered-commit replays,
  §1.4/RaftMetaFile::update_committed; gap `>` ⇒ `LogGap`, fail-stop:
  indicates log corruption or a bug, never guess). Land bytes per
  recorded placement (`InPlace`: append beyond `start_row`, skipping
  any prefix already physically present — the `apply_append`
  overlap rule, `apply.rs:239-247`; `NewPartition`: append to staging
  gen; `Segment`: append to `.seg-<txid>--<col>`, no per-chunk fsync
  — §3.2). Intern symbols first (dict ordering §2.1). Substrate
  `InPlace` placement for a date already carrying another open tx's
  tail ⇒ `CorruptLog` (leader discipline broken; fail-stop is
  correct — the frontend never emits disk `InPlace`). Mem: append
  to staging map.
- `TX_COMMIT`: schema_version must equal the handle's current version
  and every `InPlace` `(date,start_row)` must equal the visible end
  for that date — else: if this record's seq ≤ blocked `applied_seq`
  ⇒ already applied, no-op (idempotent-complete; physical lengths /
  flips already at end — §3.2 redo checks); else if version mismatch
  ⇒ **discard the tx (truncate `InPlace` tails to their starts,
  delete staging), record outcome `SchemaChanged`, return Ok**
  (record is a no-op discard; this is the poison-record pattern of
  invalid `SealPartition`, `apply.rs:157-178` — expected races must
  not fail-stop the SM). Otherwise publish per §3.2 by placement,
  delete staging, record outcome Ok.
- `TX_ABORT`: truncate `InPlace` tails to the tx's recorded starts,
  delete staging (idempotent; unknown txid ⇒ no-op discard of any
  same-txid staging files found).
- Legacy `Append`/`Batch` (INSERT, §3.6): schema mismatch against the
  current handle (an ALTER entry earlier in the log changed it) ⇒
  discard the whole statement before writing any byte, record outcome
  `SchemaChanged`, return Ok (poison-skip). Any other `apply_append`
  outcome publishes per §3.6.
- `ALTER_TABLE`: if handle schema_version == new_version and schema ==
  final_schema ⇒ no-op (already applied). Else if current != expected
  ⇒ `CorruptLog` (log order broken). Else build+publish per §4.3
  (build happens at apply time on followers — deterministic: hardlinks
  + fills + USING eval over identical old-generation bytes; symbol
  interning for symbol-producing USING may order dicts differently per
  node, logical values identical). Validation errors that were
  impossible at leader-plan time (e.g. file corruption) surface as
  apply errors (fail-stop) — they indicate damage, not races.
- `RENAME_TABLE`: per §4.8 existence-checked resume; missing both
  names everywhere ⇒ `LogGap`.
- `REPAIR_PARTITIONS`: §4.5 scan/fill; naturally idempotent
  (size-checked fills via temp+rename).

Packing: INSERT keeps today's single `Batch[Append…]` (one frame/one
Raft entry — §3.6). COPY: `TX_BEGIN` is its own record at stream
start, each chunk an individual `Batch[TX_CHUNK]` record as streamed
(same entry/fsync cadence as today's chunk `Batch`es, §2.7),
`TX_COMMIT` final. Nested `Batch` still rejected (`apply.rs:179`).

### 5.3 Leader client outcome protocol (Raft/manual)

Raft SM apply returns per-entry results to the bridge; TX/ALTER apply
additionally writes `Engine.tx_outcomes: Mutex<HashMap<txid, Result>>`
(pruned when the waiting client collects, plus a size cap with
oldest-evict for dead clients). Leader threads:

- Manual: `log_and_apply_batch_locked` returns the apply result
  directly (same thread) — outcome = apply result.
- Raft: `pipeline_submit` → await reply (existing `await_pipeline_reply`,
  no locks held) → read outcome map. `TX_COMMIT` discarded-as-stale
  (above) surfaces as `Err(SchemaChanged)` to the COPY client even
  though the SM advanced; a discarded legacy INSERT `Batch` likewise
  surfaces `SchemaChanged` to the INSERT client (§5.2). Timeout before outcome ⇒
  `OutcomeUnknown` (40001) — rows may commit on failover (A12);
  client must re-read (§6).

### 5.4 Mode-by-mode behaviour

| Aspect | Standalone | Manual leader/follower | Raft |
|---|---|---|---|
| Invisible landing | client thread → **segment files** (disk frontend) / mem staging vectors; substrate placements only from A2-record replays | leader lands per recorded placement (under `repl_write_lock`); followers on replay | SM apply lands per recorded placement |
| Marker | `.tx/` journal `COMMIT` record (COPY/ALTER only; INSERT none) | WAL frame fsync (group commit) | quorum commit |
| Publish | committer thread under `commit_lock` | apply thread | SM apply thread |
| Abort cleanup | truncate tails + delete staging/journal | `TX_ABORT` record (best-effort) + GC | `TX_ABORT` proposal (best-effort) + GC at recovery |
| Leader loss mid-COPY | n/a (process death = A1) | old leader fenced; new leader's log lacks `TX_COMMIT` ⇒ staging GC'd | A11/A12 |
| ALTER build location | committer | leader pre-log build for validation errors? **No** — leader validates by planning only; build runs in apply on every node (leader included) so all nodes execute identical code. Leader *does* run the §4.4 validations that need data scans (SET SORTED) at plan/validate time on the leader before proposing, to fail fast without logging a poison record; followers trust the record (same precedent as seal validation: leader validates, apply trusts/skips-invalid). | same + pipeline barrier before proposing |
| Reads on follower mid-COPY | — | visible counts unchanged until `TX_COMMIT` applies | same |

Snapshot interplay (§2.2 markers): `create_snapshot` holds
`repl_write_lock` + gate, so no apply/publish/land can be in flight
during the copy; any placement bytes present belong to open txs.
Manifest v2 gains two header sections (snapshot-time, under the lock,
O(tables×partitions + open txs) — snapshots are infrequent):

- `visible: (table, date, rows)` for every partition — the in-memory
  visible map at snapshot time. This is a point-in-time manifest
  record, not a per-write checkpoint (§2.3): it cannot go stale
  because the lock excludes every writer while it is read and the
  files are copied.
- `open_tx: (txid, table, [(date, placement, start_row, rows_so_far,
  staging_name)])` for every tx open at snapshot time.

Skip-list (`is_skipped_rel`): `.tx/` dir and `.alter-tmp-` dirs are
always skipped; `.seg-<txid>--*` files and `.copy-tmp-<txid>` dirs are
skipped **unless** their txid is in the manifest's open-tx list, in
which case they are copied (a segment/new-partition tx open at
snapshot time must survive install so its later commit can publish
without its chunk records). Under the owner decision every frontend
disk tx open at snapshot time is a segment tx, hence covered by the
copy exception above; `InPlace` tails (substrate records only) need
no copy exception — they are the live column files themselves,
already copied; the manifest `visible` counts exclude them and the
open-tx list records their starts for post-install truncation if
the tx never commits.
Raft snapshot packaging inherits this (it packages
`create_snapshot` output). Install: visible map := manifest
`visible`; tx registry := manifest `open_tx`; WAL resets to manifest
seq (blocked-durable applied seq as implemented — see the
implementation note below; the unblocked-last-resolved field is a
separate record, §5.2); records after that seq replay
normally — an open tx's later `TX_COMMIT` publishes by payload
verification against the preserved tails/staging (§3.2/§5.2), and if
no commit ever arrives, recovery truncates its `InPlace` tails to the
manifest starts and GCs its staging. Backup/restore: offline tree
copy includes everything (generations, journals, staging if a crashed
dir is backed up untouched) — a restored crashed dir recovers
identically on first open (§2.4); a cleanly stopped dir has no
staging. Documented ops change: none required; optionally note
"backup after crash is safe; first open of the restore rolls forward
or discards per markers".

*Implementation note (A4, as built):* the manifest `seq` is the
**blocked-durable** applied seq (`durable_applied_seq()`, never past an
open tx's first record) rather than the unblocked last-resolved seq
above. WAL replay after install is the single recovery authority
across restarts and rebuilds even in-memory staging, so keeping the
log replay from the blocked watermark makes snapshot install and
process restart share one recovery path; the cost is replaying chunk
records the snapshot already describes. Staging inclusion for listed
open txs is made safe by redo-truncate on chunk replay (segment files
truncate to their acknowledged prefix before re-landing). Live column
files are copied truncated to the manifest `visible` counts and
install seeds each handle's visible map from the `visible` section.
`.alter-tmp-*` is always skipped: a snapshot taken during a concurrent
ALTER build carries the pre-ALTER schema, and the ALTER record
replays after install, building and publishing on the follower
(verified never-torn under a real concurrent ALTER).

Gateway: no classify change (already leader-bound Writes). COPY
pass-through streams to the pinned leader session; on leader
disconnect mid-COPY the gateway must **not** retry the stream against
a new leader (partial streams are not resumable; retry would duplicate
if the old leader committed — A12). Audit `gateway/mod.rs` session
error paths for any retry-on-disconnect around COPY batches and pin
the behaviour with a test (§8, G7). ALTER via gateway is a normal
leader-bound simple query; a mid-statement disconnect is the client's
`OutcomeUnknown` problem (existing semantics).

---

## 6. Errors and SQLSTATEs

Existing mappings unchanged (COPY parse/data/protocol errors:
22P02/22P04/42601/0A000; errors from the builder keep their current
codes). Additions in `map_engine_error` (`pg/mod.rs:1047`) + new
`Error` variants in `src/error.rs`:

| Error variant | SQLSTATE | Used for |
|---|---|---|
| `SchemaChanged(String)` (new) | `40001` serialization_failure | COPY/INSERT commit after concurrent ALTER; stale-handle snapshot acquisition; client should retry the statement |
| `DuplicateColumn(String)` (exists) | `42701` duplicate_column | RENAME/ADD/COPY to existing name (case-insensitive) — **mapping added**, currently falls through to XX000 |
| `DependentColumn(String)` (new) | `2BP01` dependent_objects_still_exist | Drop/retype designated ts; drop/retype cluster col while clustered; ADD TIMESTAMP to ts-less table |
| `PartitionClosed(Date)` (exists) | `55000` object_in_use (was XX000 fallthrough) | COPY/INSERT commit touching a `.closed` partition — whole tx discarded |
| `SchemaMismatch(String)` (exists) | `55000` (was XX000) | REPAIR encountering extra/mismatched column; open-time `.schema` vs handle |
| Io with `ENOSPC`/StorageFull kind | `53100` disk_full | Full disk during staging/merge/build (check `io::ErrorKind::StorageFull` in `map_engine_error`) |
| `OutcomeUnknown` (exists) | `40001` (existing) | Raft commit proposed, outcome unknown — COPY may be fully present after failover; re-read count before retry |
| `Unsupported` | `0A000` (existing) | Volatile/non-constant DEFAULT & USING expressions; SET SORTED on non-ts column; multi-action RENAME mixed with others |

ALTER validation specifics: unknown table 42P01, unknown column 42703,
bad names 22023 (InvalidName), implicit-conversion-missing-USING 42804,
REORDER non-permutation 22023, SET SORTED on unsorted data 22023,
USING runtime errors propagate (22012 div-by-zero, 22003 overflow,
42804 type mismatch from `push_typed`). COPY commit-time
`PartitionClosed` and `SchemaChanged` report the *date/version* in the
message; no rows are inserted in either case (§3).

`Error::LogGap` stays 55000. New variants are additive (enum is
non-exhaustive-matched in `map_engine_error` only).

---

## 7. Compatibility with existing data directories

- **`.schema` v1** (`name:type`): parsed as today; ids assigned by
  position in memory; upgraded to v2 on next write (ALTER build,
  `open_writer` epoch-partition creation path, or recovery rewrite).
  No bulk migration required; mixed v1/v2 partitions of one table are
  handled because discovery reads the first complete `.schema` and
  ALTER builds read per-partition `.schema` by id/name (§4.3) — v1
  partitions participate via positional ids, which match the catalog
  ids **iff** partition schema order equals catalog order (true for all
  dirs written by today's code; REPAIR diagnoses violations as
  `SchemaMismatch` rather than guessing).
- **Legacy gen-0 partitions** (column files in partition root, no
  `CURRENT`): ALTER builds gen-1 and flips `CURRENT` exactly like seal
  does today; visible map at open = physical min-length (§2.4 step 6).
  `InPlace` COPY/INSERT appends target the `resolve_storage_dir`
  result, unchanged. (No `.rows` exists in any generation.)
- **`.attrs` v1**: parser ignores unknown lines; new `grouped` lines
  only written by new code. Old binary reading new `.attrs`: ignores
  `grouped` (its parser already ignores non-`sorted` lines) but **not**
  the rest of a downgrade:
- **Downgrade to the old binary is unsupported** (v2 `.schema` lines
  parse as unknown types in old `parse_schema_text`; new WAL kinds
  fail decode). Upgrade is stop-all → upgrade all → start (§5.1;
  lead default §12 — rolling upgrades are not supported
  pre-1.0). Backups taken by new code restore only into new code;
  document in `docs/OPERATIONS.md` (implementation task B6).
- **WAL**: kinds 1–9 replay unchanged; legacy `Append` apply path
  (`apply_append` + overlap verification) retained indefinitely.
- **Snapshots**: manifests are path lists; manifest v2 header sections
  (`visible`, `open_tx`, §5.4) are additive lines — a v1 manifest
  (no sections) installs with visible = physical min-length and no
  open txs, then WAL replay from its seq republishes anything after
  it. Skip-list additions (§5.4) keep non-open staging out. New
  snapshot → old binary: unsupported (same downgrade rule).
- **`.gidx`/`.parted` formats**: unchanged (hardlinked/omitted per
  §4.3.1; readers already validate-or-rebuild).
- **`CREATE TABLE`**: assigns ids 1..=n, version 1, defaults None
  (column options in CREATE remain rejected as today — `DEFAULT` in
  CREATE is out of scope, §9). `CREATE TABLE … OR REPLACE` (drop +
  create records, `repl_create`) unchanged.

---

## 8. Costs at 1B rows (metadata-only vs rewrite)

Reference widths: bool 1 B/row (1 GB/col @1B), symbol 4 B (4 GB),
long/float/timestamp 8 B (8 GB). `P` = partitions touched (daily
partitioning: ~3650 for 10 years; rows/partition ~274k @1B). File ops
scale with `P × columns_touched`, bytes scale with rows. All rewrites
stream in 64k-row chunks (bounded memory, like seal's streaming perm).

| Operation | Data bytes read+written | Metadata ops | Class |
|---|---|---|---|
| COPY (delta = D rows) | `InPlace`/`NewPartition`: D once (+ WAL D in repl modes, same as today). `Segment` (contended share only): D×3 (segment write + merge read/write) | §2.7 table (journal/WAL entries + O(P_touched×cols) commit fsyncs standalone) | O(delta), **never O(base)**; gate: within 10% of today's rows/s |
| INSERT 1 stmt (delta D) | D once (+ WAL D in repl modes) — **identical to today, no merge pass** | identical to today (§2.7) | O(delta); gate: not slower |
| ADD COLUMN (default fill) | write rows×width(new col) @1B: 1–8 GB | hardlinks O(P×cols) + flips O(P) | one-column rewrite |
| DROP COLUMN | 0 | hardlinks+flips O(P×cols) | metadata-only |
| RENAME COLUMN | 0 | hardlinks+flips O(P×cols), `.attrs`/`.schema` rewrites | metadata-only |
| REORDER COLUMNS | 0 | `.schema` rewrites O(P) | metadata-only (no gen build) |
| COPY COLUMN | read+write rows×width(src) | hardlinks O(P×cols) | one-column copy |
| RETYPE / USING | read rows×width(old[,inputs]) + write rows×width(new) | hardlinks O(P×cols) | one-column rewrite (+expr inputs) |
| RENAME TABLE | 0 | renames O(P) + dir fsyncs | metadata-only |
| REPAIR PARTITIONS | sum over *affected* partitions only (fills); healthy = stat only | `.schema` rewrites on repaired | proportional to damage |
| SET/DROP DEFAULT | 0 | `.schema` rewrites O(P) | metadata-only |
| SET SORTED (validate) | read ts col rows×8 @1B = 8 GB scan once | `.attrs` rewrites O(P) | validation scan |
| DROP SORTED | 0 | `.attrs` O(P) | metadata-only |
| SET GROUPED | per closed partition: read 4B/row + write `.gidx` 4B/row | `.attrs` O(P) | index build |
| DROP GROUPED | 0 (unlink in build) | metadata | metadata-only |
| SET/DROP CLUSTERED | 0 (no reseal) | `.cluster` + `.attrs` rewrites O(P) | metadata-only |

Transient disk during ALTER: hardlinks ~0 extra; rewritten columns
exist twice (old gen + new gen) until old-gen cleanup — worst case
(RETYPE of the only column type at 8 GB) ≈ +8 GB @1B rows until GC.
Windows may defer old-gen deletion while readers hold mmaps (§2.4 GC
at next open) — documented capacity note. lead default
(§12): temporary extra disk during ALTER is acceptable.

Perf gates (validate, don't assume; harness `ingest_bench` /
`copy-profile` timers in `copy.rs`): COPY text/binary median rows/s
within **10%** of the ~1.4M rows/s baseline on the same machine;
INSERT (1-row latency + executemany throughput) **not slower** —
byte/fsync-identical by design (§2.7), enforced by test P2 (§9);
metadata-only ALTERs on a 1B-row fixture complete in seconds
(dominated by O(P) fsyncs — measure the fsync count; if dir-fsync
per partition dominates, batching `.schema` dir fsyncs per date-dir
is a follow-up optimisation, not a correctness blocker).

---

## 9. Fault-injection test plan

Existing hooks reused: `set_seal_fault` points 1–5, WAL
`set_fault_fsync`, Raft `FaultControl` (edge cut/delay,
`set_apply_paused`, `fail_next_apply`). New hooks (same
`fault-inject` feature + `#[cfg(test)]` gating): `set_tx_fault(point)`
in the tx/segment module and `set_alter_fault(point)` in the ALTER
build module, points named after §3.3/§4.3 steps (after-land,
after-marker, mid-publish-after-k, after-publish, mid-build,
after-flip-k, mid-schema-rewrites, mid-table-rename). Each test:
arm point → run op → simulate crash (drop engine without flush for
in-process points; subprocess `kill` for true-crash points,
`tests/repl_process.rs` / `tests/cluster_crash.rs` patterns) →
reopen → assert §3.3 row outcome (count ∈ {0, full}, checksum
equality, no orphan `.seg-`/`.copy-tmp-`/`.alter-tmp-` after
recovery, reopen idempotent).

| ID | Test | Asserts |
|---|---|---|
| F1 | Crash at every A-point (table above), standalone, multi-partition COPY incl. new partitions | 0-or-full; recovery clean; second open no-op |
| F2 | Same, manual-WAL leader + follower lagging at each point | follower converges to leader state; never prefix |
| F3 | Raft 3-node: kill leader after chunks / after commit (A11/A12), `FaultControl` cuts during apply | survivors converge 0-or-full; client gets disconnect/`OutcomeUnknown`, never success-with-prefix |
| F4 | Concurrent reader loop during COPY + INSERT + ALTER (extend `consistent_reads_during_apply` precedent) | every observed count ∈ {0, N} per statement; ALTER readers get old schema or `SchemaChanged`, never mixed |
| F5 | Concurrent COPY+INSERT same table; two COPYs; COPY vs SEAL racing commit | all committed work present exactly once; sealed-date COPY ⇒ error + 0 rows everywhere |
| F6 | COPY errors: bad row after >chunk_rows rows; CopyFail; disconnect mid-stream; ENOSPC injection (fault hook / small tmpfs) | 0 rows; original error codes; dict may grow (§2.6 assert: symbols resolvable, rows 0) |
| F7 | Crash at every ALTER point (build/marker/flips/schema rewrites) × {rename col, retype, add column} | old-or-new schema+data, never mixed; `.schema` headers/`.cluster` consistent after recovery |
| F8 | RENAME TABLE crash mid-renames; Windows rename-under-mmap variant (`#[cfg(windows)]`) | roll-forward completes; in-flight query errors or sees old table, never empty columns (§4.8 rule) |
| F9 | Snapshot taken during an open COPY (in-place tails + segment/new-partition staging) and during ALTER build; install on follower | manifest `visible`/`open_tx` (§5.4) match snapshot-time state; installed node recovers per manifest (open tx truncated if uncommitted); later log commit publishes cleanly |
| F10 | Backup of crashed dir (marker present, segments present) → restore → open | recovers full COPY / new schema (crash-consistent backup property, §5.4) |
| F11 | Gateway COPY pass-through with leader kill mid-stream | client error, no retry duplication, followers 0-or-full |
| U1 | Unit: `.schema` v2 round-trip incl. percent-encoded symbol defaults, float round-trip; v1 parse | exact |
| U2 | Unit: WAL v1/v2 schema decode compat; TX chunk dup/gap; commit redo length states | exact |
| U3 | Unit: ALTER validation matrix (every rejection in §4.4/§4.7 with SQLSTATE) | exact codes |
| P1 | Perf: COPY/INSERT benches vs baseline (§8 gates); metadata ALTERs on 1B fixture (`tests/bench_1b_gen.rs` pattern, reduced scale in CI) | gates in §8 |
| P2 | Fsync-count regression: test-only counter incremented at every `sync_all` site class (WAL flusher/`Wal::sync`, `SymbolDictionary::flush`, column `sync_all`, journal appends) under `fault-inject`; run 1-row and 1,000-row INSERT per mode + 100M-shape COPY (scaled) | counts **equal §2.7 today column** for INSERT; COPY within §2.7 designed column; any new INSERT fsync fails the test |

Existing tests that change expectation: `tests/ingest_copy.rs`
`copy_mid_error_keeps_committed_chunks` → inserts nothing;
`src/pg/copy.rs` unit tests asserting chunk-commit
(`copy.rs:2046,2128` "rows before the marker still land") → 0 rows.

---

## 10. Ordered implementation tasks

Re-split per review: **all-or-nothing COPY (Phase A) lands first and
independently of ALTER (Phase B)** — no schema-v2, ALTER, or
rename/repair code exists until A4 is green. Tasks are strictly
sequential (A1→A2→A3→A4→B1→…→B6; the fewest sequential steps that
keep every step shippable), each sized for one worker, and each
leaves the tree green *and* durable: no task regresses the durability
or visibility guarantees of the previous one, and the feature claimed
by each phase boundary (INSERT atomic visibility after A1, replicated
COPY substrate after A2, atomic COPY after A3, snapshot-safe atomic
COPY after A4) is complete at that boundary. Storage-correctness must
be merged before A1 (recovery-on-open, dict ordering — §1).

### Phase A — atomic COPY (independent of ALTER)

1. **A1 — Visible map + INSERT watermark publish.** `src/sql/catalog.rs`:
   `DiskTable.visible` map (loaded from physical lengths at open),
   `append_tokens` registry (removed by the A3 owner-decision
   redesign — no tokens exist, §2.5),
   `TableHandle.commit_lock/publish_lock`; `snapshot()` row counts
   from the map, validation `physical ≥ map` (§2.3).
   `src/sql/exec.rs::append_partitioned`: standalone publish after
   the per-partition loop; `src/repl/apply.rs`: publish after a
   `Batch`/`Append` apply completes. No WAL/record changes, no new
   fsyncs. Tests: concurrent-reader atomic visibility for INSERT in
   all three modes (`tests/sql_engine.rs`, F4 INSERT part); P2
   fsync-count INSERT rows (§9). *Durable: replicated INSERT as
   today + atomic visibility; standalone INSERT visibility fixed,
   crash semantics unchanged (§3.6).*
   **Status: implemented** (branch `feat/atomic-a1`). Concurrent-
   reader tests (each observed failing pre-change with partial
   counts in all three modes): `tests/atomic_insert_visibility.rs`
   (standalone + reopen/torn-tail/seal/read-only guards + P2
   fsync counts), `tests/repl_replication.rs::
   insert_statement_never_partially_visible_on_replica`,
   `tests/raft_cluster.rs::
   insert_statement_never_partially_visible_on_raft_follower`.
   P2 measured: standalone INSERT adds 0 fsyncs (existing symbol)
   / the 1 pre-existing dictionary flush (new symbol, once per
   statement however many partitions); manual leader adds exactly
   1 WAL group-commit sync (2 with a new symbol). Limitations:
   in-memory tables are not watermark-published (deferred to B5,
   §4.6 — visibility tests use disk engines); read-only opens
   refresh the map from physical lengths (cross-process in-flight
   INSERT tail exposure pre-existing; COPY rows are never in live
   files — §2.3); snapshot install reloads the map from physical
   files via handle rediscovery (manifest-carried visible map is
   A4); the `append_tokens` registry was removed in the A3 redesign
   (owner decision, §2.5).
2. **A2 — TX substrate (records, apply, recovery).** New
   `src/sql/tx.rs`: `StagingTx` registry, placement landing
   (`InPlace` beyond watermark / `NewPartition` staging gens /
   `Segment` files + mem staging map), publish/truncate per §3.2,
   `set_tx_fault` hooks. `src/repl/record.rs`: kinds 10–13 (§5.1).
   `src/repl/apply.rs`: TX dispatch with commit_lock-in-apply,
   blocked `applied_seq` (§5.2), outcome map on `Engine`
   (`src/sql/mod.rs`); `src/repl/raft.rs`: SM outcome plumbing only.
   `src/partition.rs`: `truncate_partition_tail`, staging GC;
   `src/database.rs::recover_all`: §2.4 steps 3–5 (standalone COPY
   journals — writer API in `tx.rs`, frontend wiring in A3; WAL
   replay/truncate-open-txs). COPY frontend still chunk-commits in
   this task (unchanged behaviour, substrate exercised directly).
   Tests: `tests/repl_apply.rs` TX dup/gap/truncate/redo/stale-discard;
   recovery unit tests (crash-simulated dirs, §2.4); F1/F2 library
   parts via direct record construction. *Durable: substrate is
   redo-safe; no existing path changes semantics.*
   **Status: implemented** (branch `feat/atomic-a2`, substrate
   retained unchanged by the A3 owner-decision redesign; the
   frontend no longer emits disk `InPlace`/`NewPartition`, but their
   apply/recovery machinery remains exercised by direct-record
   tests).
3. **A3 — COPY frontend switches to TX.** `src/pg/copy.rs`:
   `CopyInState` lands invisibly per placement, finish/abort/drop
   semantics (§3.1), `landed_rows`; `src/pg/mod.rs`: `start_copy_in`
   synchronous leader check, `on_copy_fail` abort, metrics
   post-commit only; `src/sql/exec.rs`: standalone landing + journal
   fsync cadence (§2.2/§3.1); `src/bin/esuyo-server.rs` help text.
   Interim snapshot safety: `snapshot.rs::is_skipped_rel` skips
   `.tx/`, `.seg-*`, `.copy-tmp-*` unconditionally (refined in A4).
   Tests: rewritten `tests/ingest_copy.rs` (0 rows on mid-error —
   replaces `copy_mid_error_keeps_committed_chunks`), `copy.rs` unit
   tests → 0 rows, F6, F1 standalone, P2 COPY rows. *Durable:
   all-or-nothing COPY in all modes (snapshot-during-open-COPY is
   safe-but-lossy until A4: staging excluded, invisible tails
   truncated at install recovery).*
   **Status: implemented with the owner-decision redesign**
   (branch `feat/atomic-a3`; revision note 2): the frontend emits
   `Segment` for disk tables (in-memory `InPlace` staging retained),
   no append tokens exist, segment starts allocate at commit apply,
   publish into an empty partition is zero-copy rename with
   torn-rename redo, and the Raft commit runs under write gate +
   pipeline barrier. New/updated tests:
   `copy_open_does_not_block_inserts`, `tx_open_segment_does_not_block_insert`,
   `copy_crossing_segment_commits_both_succeed`,
   `tx_fault5_mid_segment_rename_redo`,
   `raft_copy_commit_under_continuous_load_no_failstop`,
   `raft_segment_commit_rechecked_under_barrier`,
   `raft_live_copy_survives_leader_reelection`,
   `raft_copy_orphan_aborted_by_new_leader`.
4. **A4 — Snapshot/backup/process integration + perf gate.**
   `src/repl/snapshot.rs`: manifest v2 `visible`/`open_tx` sections,
   conditional staging inclusion (§5.4), install recovery.
   `tests/atomic_copy.rs` (new): F1–F3, F5, F9–F11 process/Raft/
   gateway variants (`FaultControl`, subprocess-kill patterns from
   `tests/repl_process.rs`/`tests/raft_cluster.rs`);
   `tests/gateway.rs` no-retry-mid-COPY assertion. Perf: `ingest_bench`
   COPY/INSERT vs §8 gates (COPY ≤10%, INSERT not slower, P2 counts);
   fix or file specifics before Phase B. Docs: `docs/INGEST.md`,
   `docs/PROTOCOL.md`, `docs/GATEWAY.md` COPY sections. *Durable:
   Design A complete and independently shippable.*
   **Status: complete** (perf gate measured below; the
   snapshot-manifest/F-test/docs remainder is implemented in the
   same pass — see the completion note at the end of this item):**
   release builds on the bench
   server, old = `main` (`d1d2ab5c`, substrate without the TX
   frontend) vs new = this branch (owner-decision redesign).
   COPY throughput, 1M rows, median of 3 alternating runs
   (rows/s old → new): standalone empty date 862,876 → 839,212
   (−2.7%); standalone existing-rows date 1,150,868 → 1,156,295
   (+0.5%); Raft empty date 303,827 → 277,845 (−8.6%); Raft
   existing-rows date within noise of parity (confirmation pass
   321,969 → 315,266, −2.1%; first pass included one 112k rows/s
   outlier run). **Every median is inside the ≤10% budget; the
   worst cell is Raft empty-date at −8.6%.**
   INSERT latency under COPY (new binary; single-row INSERTs on a
   second connection while a COPY streams; p50 unchanged from the
   no-COPY baseline in every cell, thousands of INSERTs completing
   during 20M-row streams — INSERTs never wait for a streaming
   COPY, same date included): standalone baseline p50 ≈0.9 ms;
   1M same-date stream p50 0.85 ms, commit window 0.27 s (worst
   in-window INSERT 51 ms); 20M same-date stream p50 0.98 ms over
   a 25.2 s stream (10,637 INSERTs), commit window 5.86 s (worst
   2,806 ms — parse drain + 20M-row merge copy under
   `commit_lock`); 20M new-date stream p50 0.88 ms, commit 2.54 s
   (worst in-window 474 ms). Raft baseline p50 ≈1.9 ms (harness
   election timeout 3–5 s after a spurious election abort at
   300–600 ms): 1M same-date stream p50 1.86 ms, commit 0.72 s
   (worst 181 ms); 20M same-date stream p50 2.28 ms over 148 s
   (2,707 INSERTs; p99 tail 1.6 s under chunk+INSERT pipeline
   contention), commit 6.04 s (worst 6,098 ms); 20M new-date
   stream p50 2.30 ms over 176 s (3,428 INSERTs; one 6.6 s tail
   spike), commit 0.80 s via zero-copy rename (worst in-window
   229 ms). Conclusion: the owner-decision trade holds as
   designed — streaming never blocks INSERTs; the only waits are
   the commit publish, sub-second at 1M rows and at 20M rows for
   zero-copy (empty-partition) publishes, and seconds-scale only
   for the 20M-row merge-copy into a non-empty partition, which
   is the accepted cost of INSERT priority (§12 decision 7).
   Latency tails are single-run observations from a Python
   threaded client (client scheduling noise included); p50
   conclusions rest on hundreds-to-thousands of samples per cell.
   **Review-fix pass (rejected-item remediation, same harness,
   raw-socket client, server timings via `ESUYO_COMMIT_TIMING`):**
   (i) *Commit failure no longer corrupts live files:* a failed
   standalone commit rolls every touched partition back to its
   allocated start and durably deletes the journal COMMIT while
   still holding the commit lock (failed journal discard/abort now
   bans writes instead of silently leaving a replayable COMMIT);
   WAL modes roll back under the same discipline with segments
   retained for redo (`tests/atomic_copy_rollback.rs`,
   `tx_fault6_*` in `tests/repl_apply.rs`). (ii) *Sorted flag
   maintained by the
   merge:* `merge_segment_into_live` computes and persists the
   merged `.attrs` ts flag (cached writers are dropped across the
   merge so no stale `ts_sorted`/`last_ts` survives); `.gidx`/
   `.parted` need no update — the merge appends beyond the sealed
   body (`start ≥ body_rows`), so existing indexes stay valid
   (`tx_segment_backfill_clears_sorted_flag`). (iii) *Replay
   idempotence bug found by the full suite:* the commit record now
   carries the allocated segment start — previously a replay after
   restart re-allocated at the current visible count and merged
   the rows twice (duplicate rows, then divergent-overlap
   fail-stop on sealed partitions in the failover tests).
   Commit pause attribution (server-side, lock-held): manual
   single-node (the disk server always runs a WAL; true journal
   standalone is library-only) — 1M existing: 53 ms; 20M existing:
   1.43 s (byte-moves 1.41 s = 560 MB segment read+write+fsync);
   20M new-date zero-copy: 24 ms (the 2.6 s client-side window is
   pre-lock segment fsync, during which INSERTs flow; WAL modes no
   longer pay it — durable chunk records recreate segments on
   replay). Raft (3 nodes co-located on one disk): 1M existing
   proposal+apply 34 ms; 20M existing ~9.5 s (all three nodes merge
   concurrently); 20M new-date zero-copy 118 ms. INSERT p50 during
   streaming unchanged from baseline in every cell (manual
   0.62–0.66 ms vs 0.79–0.82 ms baseline; Raft 1.5–1.6 ms vs
   1.8–2.0 ms). COPY throughput re-measured old vs new (median of
   3 alternating, 1M rows): manual empty +5.8%, manual existing
   −7.7%, Raft empty −2.2%, Raft existing −5.8% — inside the ≤10%
   budget after dropping the redundant manual commit-time segment
   fsync (it cost −14.8% on manual existing before removal).
   **Decision on the commit pause:** the <0.5 s-at-20M target is
   **missed for merges into non-empty partitions** (1.4 s manual,
   ~9.5 s co-located Raft) and met for zero-copy publishes into
   empty partitions. Shrinking it further needs the generation
   flip (build prefix+segment in a new generation outside the
   lock, append only meanwhile-INSERTed rows under the lock, flip
   `CURRENT`); that trades prefix-copy IO (unbounded for very
   large existing partitions) and a follower-replay rebuild path
   for pause, and was judged too risky for this pass — the
   in-place merge under lock is retained, with everything else
   (segment fsync, journal/WAL write, verification) already
   outside the lock.
   **Completion note (snapshot/backup/F-tests/docs):** manifest v2
   (`visible`/`open_tx` sections, text + binary + Raft packaging),
   conditional staging inclusion for listed open txs, install
   seeding of the visible map from the manifest, and unconditional
   `.alter-tmp-*` skipping are implemented (§5.4 implementation
   note: manifest `seq` is the blocked-durable applied seq, keeping
   WAL replay the single recovery authority). Tests: F9 ×3 +
   concurrent-ALTER snapshot + F10 backup-of-crashed-dir + F5 ×2 in
   `tests/atomic_copy.rs` (7 tests); F1/F2 process-kill in
   `tests/repl_process.rs`; F3 partitioned-leader/durable-commit in
   `tests/raft_cluster.rs`; F11 gateway no-retry-mid-COPY in
   `tests/gateway.rs` (audit conclusion: no gateway code change —
   mid-stream failures set `sent=true`, so `TransportFailed` cannot
   retry a COPY once data flowed; pinned by test). Bug found by F5
   and fixed: standalone COPY discard outcomes
   (`PartitionClosed`/`SchemaChanged`) were swallowed, reporting
   client success with zero rows landed; `commit_standalone` now
   maps the outcome and deletes the journal COMMIT under the commit
   lock (manual/Raft modes already mapped it). ≥400k-row Raft COPY
   gate (ignored test, debug co-located 3-node cluster, follower
   killed beforehand): COPY finished in 3.34 s, killed follower
   caught up via snapshot by 10.30 s total, exact `SUM(n)` asserted
   (the test raises the harness write timeout to 60 s — a 400k-row
   commit confirmation legitimately exceeds the suite's 10 s in
   debug builds under load). Docs updated: `docs/GATEWAY.md`
   (COPY failover), `docs/REPLICATION.md` (manifest format),
   `docs/INGEST.md` (snapshot mid-COPY). Full suite on the bench
   server: 42 test binaries pass; remaining failures are not A4
   regressions — `numeric_alter_add_column_and_retype_planning`
   deterministically expects pre-B5 `Unsupported` (stale since the
   `feat/alter` base merge; untouched by A4), and two Raft timing
   tests (`failover_unavailability_breakdown`,
   `isolated_follower_heal_converges_no_data_loss`) exceed budgets
   only under full-suite parallel load and pass in isolation.

### Phase B — ALTER TABLE (builds on A4; schema_version is 1 until B4)

5. **B1 — Schema v2 types + headers + default fill.** `src/types.rs`:
   `ColumnDef.id/default`, `ColumnDefault`, `.schema` v2 + `#table`/
   `#version` headers (§4.1), `validate_schema` id checks; fix all
   `ColumnDef` constructors (compiler-guided: `catalog.rs`,
   `table.rs`, `record.rs` — WAL CREATE stays v1-encoded here, ids
   positional). `exec.rs::push_row` omission fill from
   `ColumnDefault`. Tests: U1 (`types.rs` units), omission-fill SQL
   tests. *Green: v1 dirs read unchanged; no ALTER surface yet.*
6. **B2 — WAL kinds 14–16 + errors/SQLSTATEs.** `src/repl/record.rs`:
   schema v2 encode (v1-fallback decode, §5.1), kinds 14–16 +
   `AlterOp`; `src/error.rs`: `SchemaChanged`, `DependentColumn`;
   `src/pg/mod.rs::map_engine_error`: 40001/42701/2BP01/55000/53100
   (§6). Tests: U2 round-trips, pg mapping units. *No behaviour
   change until B4 apply lands.*
7. **B3 — ALTER planning + SQL surface.** `src/sql/plan.rs`:
   `LogicalPlan::Alter`/`RenameTable`, `plan_alter` (§4.2 actions
   sequenced, §4.4/§4.7 validation, const-expr checks);
   `src/sql/ts_syntax.rs`: custom-form extraction → `TsExtras::alter`;
   `src/sql/mod.rs` dispatch (seal precedent); `pg_compat.rs`:
   `attmissingval`/`column_default` rendering (§4.9). Tests: U3
   validation matrix; execution returns Unsupported until B5 wires
   the executor (planner-only landing). *Green: parse/plan tested,
   no execution yet.*
8. **B4 — Disk ALTER build/apply, RENAME, REPAIR.** New
   `src/schema_alter.rs`: generation build (hardlink/copy/fill/
   convert streaming, §4.3/§4.3.1), `.schema`/`.attrs`/`.cluster`
   rewrites, flips, `rename_table_dirs`, repair scan/fill (§4.5);
   `src/cluster.rs`: export `atomic_write_current`/`next_generation`;
   `src/repl/apply.rs`: ALTER_TABLE/RENAME_TABLE/REPAIR_PARTITIONS
   dispatch (§5.2); `src/partition.rs`: missing-file + snapshot-rows>0
   ⇒ error (§4.8, watermark from snapshot — available since A1);
   `set_alter_fault` hooks. Tests: F7/F8/F10 library parts,
   `tests/schema_alter.rs` disk ops (happy + error per §4.2 row).
9. **B5 — ALTER executor (all modes) + mem tables.** `src/sql/exec.rs`:
   `execute_alter` leader flows (manual log+apply; Raft
   write_gate+barrier+wait_applied then propose; standalone journal),
   `execute_seal` takes `commit_lock`; `catalog.rs::MemTable::transform`
   (§4.6; mem COPY already atomic via A2/A3 staging map). Tests:
   mem variants of every §4.2 op; F4 ALTER part (readers old-schema
   or 40001, never mixed); gateway ALTER smoke.
10. **B6 — Integration tests, docs, 1B perf.** `tests/schema_alter.rs`
    process/Raft variants (F7/F8 full), `tests/gateway.rs` ALTER
    failover; 1B-fixture metadata-ALTER timing vs §8; docs
    `docs/REPLICATION.md` + `docs/RAFT.md` (kinds 10–16, blocked
    `applied_seq`, upgrade rule), `docs/OPERATIONS.md` (stop-all
    upgrade, crash-backup property, ALTER lock stalls, transient
    disk §12). Mark design doc implemented per phase. *Durable:
    Design B complete; A4 guarantees untouched.*
10. **ALTER planning.** `src/sql/plan.rs`: `LogicalPlan::Alter`/
    `RenameTable`, `plan_alter` validation (actions sequenced, §4.4/
    §4.7 rules, const-expr checks via existing const-eval),
    `plan_tables` helper if needed for guards; `src/sql/ts_syntax.rs`:
    custom-form extraction (`COPY COLUMN`, `REORDER COLUMNS`, `REPAIR
    PARTITIONS`, `SET/DROP SORTED|GROUPED|CLUSTERED`) → `TsExtras::alter`;
    `src/sql/mod.rs` dispatch (seal precedent). Tests: U3 matrix in
    `plan.rs`/sql tests.
11. **ALTER build + apply (disk).** New `src/schema_alter.rs`:
    generation build (hardlink/copy/fill/convert streaming),
    `.schema`/`.attrs`/`.cluster` rewrites, gen-meta, flips;
    `src/cluster.rs`: export `atomic_write_current`/`next_generation`
    as `pub(crate)` for reuse; `src/table.rs`/`catalog.rs` thin
    wrappers (`build_alter_generation`, `swap_table_handle`).
    `src/repl/apply.rs`: ALTER_TABLE/RENAME_TABLE/REPAIR_PARTITIONS
    apply (§5.2). `set_alter_fault` hooks. Tests: F7/F8/F10 library
    parts, `tests/schema_alter.rs` (all §4.2 ops, disk, happy+error).
12. **ALTER executor + mem.** `src/sql/exec.rs`: `execute_alter`
    (leader flows per mode: manual log+apply; Raft write_gate+barrier+
    wait_applied then propose; standalone journal), `execute_seal`
    takes `commit_lock`; `catalog.rs::MemTable::transform` + mem TX
    commit. Tests: mem variants of every §4.2 op in
    `tests/schema_alter.rs`; mem COPY atomicity.
13. **RENAME TABLE + REPAIR.** `src/schema_alter.rs`:
    `rename_table_dirs` (retry renames, `.cluster` move, writer
    drop/flush), repair scan/fill; `partition.rs` missing-file rule
    (§4.8: missing + visible>0 ⇒ error). Tests: F8, repair fixtures
    (subset-schema partition, missing-file partition, extra-column
    refusal).
14. **REPL integration tests.** `tests/atomic_copy.rs` (new): F1–F6,
    F11 process/Raft/gateway variants using `FaultControl` + subprocess
    kill patterns from `tests/repl_process.rs`/`tests/raft_cluster.rs`.
    `tests/ingest_copy.rs` updated expectations. `tests/gateway.rs`:
    no-retry-mid-COPY assertion.
15. **Docs + ops.** `docs/INGEST.md` (COPY atomicity, chunk-rows
    repurposed), `docs/PROTOCOL.md` (semantics/limitations),
    `docs/REPLICATION.md` + `docs/RAFT.md` (new kinds, upgrade rule),
    `docs/OPERATIONS.md` (upgrade stop-all rule, backup-of-crashed-dir
    property, ALTER lock stalls), `docs/GATEWAY.md` (COPY failover).
    This design doc moves to implemented status notes per task.
16. **Perf validation.** Run `ingest_bench` COPY/INSERT suites vs
    §8 gates; 1B-fixture metadata-ALTER timing; fold regressions into
    follow-up tuning tasks (segment fsync batching) if gates fail.
    No code in this task unless a gate fails — then file specifics.

---

## 11. Out of scope (explicit)

- Real `BEGIN`/`COMMIT`/`ROLLBACK` transaction semantics (§1.3).
- Standalone INSERT crash-atomicity/journaling (§3.6): standalone
  INSERT gets atomic *visibility* only, at zero added fsyncs (§2.7);
  its power/process-crash behaviour is unchanged from today.
  Replicated INSERT crash-atomicity is WAL redo, as today.
- Row `UPDATE`/`DELETE`, constraints (NOT NULL, CHECK, UNIQUE, FK),
  indexes beyond existing `.gidx`/`.parted`.
- `DEFAULT` in `CREATE TABLE` column definitions (only ALTER-added
  columns carry defaults in v1 of this design).
- Generated-column *expressions* (COPY COLUMN materialises values;
  no ongoing derivation).
- Repartitioning rows across dates (designated-ts changes rejected,
  §4.7); moving tables between filesystems.
- Rolling mixed-version replication/snapshots (§5.1 upgrade rule);
  COPY *resumption* after disconnect (clients restart the COPY;
  A12 duplicate risk is documented, matching commit-ack-loss).
- Executemany cross-execute atomicity (per-execute contract kept, §3.6).
- Missing-file-as-default storage optimisation (§4.4) — possible
  future reader change, not needed for correctness here.
- Extent-chain segment storage (segments permanently visible as
  extents instead of merged): rejected for v1 because `ColumnSlice`
  zero-copy reads, `.gidx` positions and `.parted` slices all assume
  one contiguous file per column; merge-append keeps the reader
  untouched at O(delta) commit cost.

---

## 12. Decisions (defaults chosen by the lead; the owner has not reviewed them)

Draft 1 ended with open questions; review settled all of them. These
are now **decisions**, recorded here so implementers do not re-litigate
them. No open questions remain blocking implementation.

1. **Upgrades are stop-all** (pre-1.0 acceptable): stop every node →
   upgrade all → start. New WAL kinds (§5.1), schema v2 (§4.1) and
   snapshot manifest v2 (§5.4) are not rolling-upgrade compatible;
   downgrade is unsupported (§7). No version handshake/emission gate
   is designed.
2. **Queries racing DDL may fail retryably.** A query holding a
   superseded handle, or acquiring snapshots during ALTER publish,
   gets `SchemaChanged` SQLSTATE `40001` (§2.5, §6) — clients retry
   the statement. Blocking-until-DDL-done is not required.
3. **A COPY that loses the race with ALTER fails entirely:** zero
   rows, `40001`, client restarts the COPY under the new schema
   (§3.5). No auto-restart of staging under a new schema.
4. **Bool stays without NULL** (kdb+ booleans have none either):
   bool columns keep 0/1 encoding; conversions to bool map
   NULL→false (§4.4); omission fills 0. No storage-format change.
5. **Temporary extra disk during ALTER is fine:** rewritten columns
   exist twice until old-generation GC (§8). No build-in-place or
   extent tricks required.
6. **Table id stays in the schema header:** `#table <id>` (with
   `#version <schema_version>`) in every partition's `.schema` v2
   header (§4.1), assigned at CREATE (deterministic hash for legacy
   dirs at upgrade). No root-level registry file.
7. **INSERT has priority over COPY (owner decision, A3 redesign).**
   A streaming COPY must never block INSERTs, not even into the same
   table+date. The COPY frontend therefore emits `Segment` placement
   for disk tables always (mem tables keep invisible in-memory
   staging): bytes land only in segment files, no append token is
   held, and segment starts allocate at commit apply. The only
   INSERT wait is the short commit publish window, serialised per
   mode (standalone `commit_lock` held across allocation+journal+
   merge+publish; manual `repl_write_lock`; Raft write gate +
   pipeline barrier). Publishing into an empty partition is
   zero-copy (segment files rename into place, torn-rename redo
   crash-safe). The in-place machinery built for the original design
   (append tokens, `.txbound` visibility bounds, INSERT token waits)
   is removed; the `InPlace`/`NewPartition` substrate placements
   remain for A2-record replay and future ALTER builds. Supersedes
   the token-based concurrency in §3.5/§3.6 of draft 1.

Write-cost budget (set in lead review, §2.7): INSERT gains
no fsyncs and no byte passes in any mode; COPY stays within 10% of
today's rows/s. Draft 1's segment-everything design and persistent
`.rows` checkpoint were rejected on exactly these grounds (§2.1/§2.3).

**Resolved (owner decision 7):** the read-only-exposure concern that
motivated the note below no longer arises for COPY: the frontend's
bytes live in segment files, never in live files, until publish, so a
read-only open (second process, tools) made mid-COPY sees only
committed rows by construction — no journal bounding or refusal is
needed for COPY. (A read-only open can still see a second process's
in-flight INSERT tail: pre-existing behaviour, §2.3.) Pinned by
`tx_readonly_open_hides_unresolved_tail`.
