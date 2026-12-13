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

Both designs share one on-disk mechanism — **staging + generations + a
single commit marker + roll-forward recovery** — because both are
multi-partition changes that must appear atomically. Section 2 defines
that shared mechanism; Sections 3 and 4 specialise it.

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

- `execute_insert` (`src/sql/exec.rs:1303`) builds **all** rows into a
  `PartitionedColumns` builder first, then makes **one**
  `append_partitioned` call (`src/sql/exec.rs:1148`). `try_fast_insert`
  (`exec.rs:2231`) does the same. So a single-statement INSERT is
  validated completely before anything is written.
- Manual-WAL mode: one `Batch` frame (one CRC, crash-atomic in the log,
  `src/repl/record.rs:18-22`), then apply under `repl_write_lock`.
- Raft mode: `raft_append_partitioned` (`exec.rs:1239`) reserves
  positional `start_row`s under the pipeline submit lock, proposes one
  `Batch` entry, waits for commit+apply without holding locks.
- **But** `src/repl/apply.rs:41-47` warns: readers do not take the repl
  write lock, so during apply a concurrent reader can observe a *prefix*
  of a multi-partition statement (per-partition watermarks bound what it
  sees). After apply returns, the statement is whole.
- Standalone mode (no WAL): `append_partitioned` loops
  `handle.append_columns_data` per partition (`exec.rs:1219-1222`) — a
  crash or error mid-loop leaves a durable prefix. Not atomic at all.
- `try_execute_insert_many` (`exec.rs:2269`, deferred executemany)
  deliberately keeps **per-execute autocommit prefix semantics**: if
  execute `s` fails, executes `< s` are appended first
  (`PartitionedColumns::checkpoint/rollback`, `exec.rs:1075-1103`).
  That is a documented API contract (each execute is its own
  statement) and this design **keeps** it; the atomicity guarantee in
  §3 is per SQL statement, which for executemany means per execute.
- `INSERT ... SELECT` builds the full SELECT result first, then one
  `append_partitioned` (`exec.rs:1335-1349`): same shape as VALUES.

Conclusion: multi-row INSERT is *log*-atomic in replicated modes and
*prefix-visible* during apply; standalone it is neither. Design A fixes
visibility for INSERT as a side effect by routing it through the same
staged-commit mechanism (it is the "shared mechanism" the task asks
for), while preserving executemany prefix semantics per execute.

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

## 2. Shared mechanism: staged segments, generations, one commit marker

Both features are: *prepare new bytes/files without publishing them,
fsync, record one durable commit decision, then publish by flipping
pointers, with idempotent roll-forward on recovery.* The pieces:

### 2.1 Staging (never visible)

- **Append staging (Design A, and INSERT):** new row bytes are written
  to per-partition **segment files** named
  `.seg-<txid>--<column>` in the partition root
  (`<root>/<date>/<table>/`). `txid` is a filesystem-safe unique id
  (`<pid>-<counter>-<noncehex>`, nonce from the existing
  `net::random_nonce` helper). Segment files are suffix-appended chunk
  by chunk (`OpenOptions::append` per flush, closed between flushes, so
  the number of open handles is O(schema) not O(partitions × schema)).
  They are **never** read by queries: `Partition` only ever opens files
  named exactly `<column>` in the live generation dir.
- **Schema staging (Design B):** a full new **generation directory**
  `.alter-tmp-<txid>` inside each touched partition root, containing
  the post-ALTER column files (hardlinks where unchanged, freshly
  written files where transformed — §4.3). Never visible until flipped.
- Staging writes are fsynced **dictionary-first** (intern symbols →
  flush dictionary if dirty → write segment/generation files → fsync
  them), matching the storage-correctness ordering. In WAL/Raft modes
  the log replay can re-intern and heal a torn dictionary tail even if
  this ordering slipped; in standalone mode the ordering is what makes
  the commit marker meaningful.

### 2.2 The single commit marker

Exactly one durable record decides "this change happened":

| Mode | Marker |
|---|---|
| Manual replication | WAL `Batch` frame containing `TX_COMMIT` / `ALTER_TABLE` (§5), fsynced per `WalSync` before apply |
| Raft | one Raft log entry (`RaftData` = `[kind][payload]`), committed by quorum, seq = WAL seq |
| Standalone | journal file `<root>/.tx/commit-<txid>` (or `alter-<txid>`), written temp+fsync+rename into `.tx/`, then `.tx/` dir fsynced |

The marker payload carries everything roll-forward needs: txid, table,
schema version(s), and per-partition `(date, start_row, row_count)`
for appends, or the full final schema + op list for ALTER (§4.3, §5).
Rules:

1. **Nothing is published before the marker is durable.** Staging may
   be partially or fully written; without a marker the change does not
   exist and recovery deletes staging.
2. **Publishing is roll-forward only.** After the marker, recovery (or
   the live committer) *completes* the change: merge segments into live
   column files, flip `CURRENT`s / rewrite `.schema`s, update visible
   checkpoints, swap the in-memory catalog handle. Every step is
   idempotent and keyed off lengths/versions already on disk, so a
   crash at any point resumes where it left off.
3. **Segment/generation files are retained until publishing completes**
   and only then deleted (best-effort; Windows may refuse while mapped
   — segments are never mapped, so deletion normally succeeds;
   superseded generations follow the existing deferred-cleanup rule).

### 2.3 Visible-rows checkpoint: `.rows`

File lengths can no longer be the authority for "how many rows are
visible" (a merge in progress has grown files whose new rows must not
count yet). Add a per-partition checkpoint file `.rows` at the
partition root, rewritten atomically (temp+fsync+rename+dir fsync,
same pattern as `CURRENT`):

```text
rows=<visible row count>
gen=<live generation dir name, or "-" for legacy root>
schema_version=<n>
seq=<last applied commit/WAL seq reflected here>
```

- `DiskTable::snapshot` (the single choke point via
  `TableHandle::disk_snapshot`, `catalog.rs:921`) validates against
  `.rows` (`gen` must equal `resolve_storage_dir(...)`, row count must
  equal the checkpoint) instead of raw live file lengths.
- `.rows` is a *checkpoint cache*, updated at publish time (in-memory
  visible map first, under the publish lock — §2.5; file rewrite after
  the lock is released, best-effort). The commit marker is retained
  until the `.rows` rewrite for every touched partition is durable.
  Recovery derives truth as: start from `.rows`, then roll forward any
  marker with seq > `.rows.seq`. Legacy directories without `.rows`:
  visible = min common column length (today's `recover_partition_dir`
  semantics), checkpoint written during recovery-on-open.
- In-memory: `DiskTable` gains a `visible: HashMap<Date, VisibleState>`
  mirroring `.rows`, loaded at open, updated at publish under the
  publish lock. Writers (`row_count_for_date`, positional apply)
  read the visible map, never raw lengths — this is what makes
  concurrent staging invisible to `start_row` allocation (§2.5).

### 2.4 Recovery order on open (extends storage-correctness `recover_all`)

Under the data-directory writer lock (storage-correctness), in order:

1. Dictionary torn-tail recovery (`recover_dictionary_file`).
2. **Standalone journals** in `<root>/.tx/`: for each marker in seq
   order, roll forward (merge staged segments / flip ALTER generations
   / rewrite `.schema`s / rename table dirs), updating `.rows`, then
   delete marker + staging. A marker whose staging files are missing/
   short is corruption (`CorruptLog`-style hard error at open) — it was
   fsynced only after staging fsyncs completed, so this means external
   damage, not a crash window.
3. **WAL replay decision** (replicated modes): `applied_seq` only
   advances after a commit record's merge/publish completes (§5), so
   replay naturally re-executes any interrupted roll-forward.
   `TX_COMMIT`/`ALTER_TABLE` apply is redo-from-marker, not
   redo-from-log-position guesses.
4. Orphan GC: delete `.seg-<txid>--*` files and `.alter-tmp-<txid>`
   dirs whose txid has no marker (standalone) or whose `TX_BEGIN` has
   no `TX_COMMIT` at or below the replayed `applied_seq` (replicated);
   delete superseded generations via the existing
   `cleanup_partition_generations`. On Windows, files still mapped by
   the *previous* process are gone by the time a new process recovers
   (writer lock), so GC succeeds here even when live cleanup failed.
5. Existing per-partition torn-append recovery, generalised: truncate
   column files to the **visible checkpoint** (not merely min-length)
   when `.rows` exists; min-length rule only for legacy partitions
   without `.rows`. Storage-correctness' refusals (truncate more than
   a torn batch = hard error) still apply on top.

### 2.5 Locks (new, per `TableHandle`)

Lock order is fixed: catalog lock (brief) → `commit_lock` → apply-layer
locks. No lock is held across a Raft propose wait (deadlock rule:
the state-machine apply thread takes `repl_write_lock`, then the apply
layer takes `commit_lock`; a leader client thread holding `commit_lock`
while awaiting its own apply reply would deadlock against itself).
Following the existing `apply_log_record_locked` precedent
(`repl/apply.rs:23`), apply helpers accept an optional already-held
commit guard.

- **`commit_lock: Mutex<()>`** — serialises *commits* per table
  (merge+publish of appends; whole build→publish of ALTER/RENAME).
  Staging/parsing/COPY streaming never takes it, so concurrent COPYs
  and INSERTs stage in parallel and only their (short, sequential-IO)
  commits serialise. Taken **only** inside the apply/publish layer and
  by standalone committers — never across `pipeline_submit` awaits.
  ALTER (leader, Raft) additionally uses the existing DDL gate +
  pipeline barrier (`lock_write_gate`, `pipeline_barrier_begin`,
  `wait_applied_through_log` — the `repl_create` pattern,
  `exec.rs:324+`) so its build snapshot is taken after all previously
  proposed appends have applied.
- **`publish_lock: RwLock<()>`** — snapshot acquisition
  (`DiskTable::snapshot`) takes the read side *for the acquisition
  only*; commit publish (bumps visible map, flips `CURRENT`s, swaps
  catalog handle) takes the write side. This makes multi-partition
  visibility atomic for new queries without blocking scans: a query
  that already acquired snapshots keeps its `Partition` snapshots
  (fixed `storage_dir` + watermark) and is unaffected; a query
  acquiring snapshots after publish sees the whole change; one that
  tries to acquire *during* publish waits briefly, then either sees
  the new state through the new handle or fails with `SchemaChanged`
  (§6) if it holds a superseded handle.
- **Stale-handle detection:** `TableHandle` gains `schema_version: u64`
  and `retired: AtomicBool`. ALTER/RENAME/DROP set `retired` on the old
  handle at swap. `disk_snapshot` checks `retired` and validates the
  resolved generation's schema version (from `.rows`) against the
  handle's; mismatch → `Error::SchemaChanged` (SQLSTATE 40001).
  Mem tables need no equivalent: a swapped-out `Arc<MemTable>` is never
  mutated again (ALTER builds a new one, §4.6), so in-flight mem
  queries stay consistent by construction.
- **Seal** (`SEAL TABLE` SQL path, `execute_seal`) takes `commit_lock`
  around `seal_partition_date`, so a seal cannot flip `CURRENT` while
  an ALTER build or a COPY merge is in flight for the same table.
  Library-level `seal_partition_dir` (offline admin cluster) is
  unchanged and runs only on stopped directories. Auto-seal inside
  `Table::append` (`maybe_auto_seal_older`) already runs under the
  commit path's locks; it must not re-take `commit_lock` (documented
  non-reentrancy).

### 2.6 What remains after an abort (explicit)

- **Symbol dictionary growth.** Symbols interned while staging (COPY
  rows, ALTER defaults/USING results) stay in `<root>/sym` forever
  (append-only; only a torn final line is ever truncated). Unused
  indexes are harmless. Followers may intern aborted-tx symbols in
  different orders — dictionary *contents* already diverge harmlessly
  across nodes today; logical values never depend on cross-node index
  equality. Bound: distinct symbols in the aborted input.
- **WAL bytes** for already-proposed `TX_BEGIN`/`TX_CHUNK` records
  (until normal segment compaction). No segment files: aborted staging
  is deleted best-effort immediately and by recovery GC otherwise.
- **No rows, no `.schema` change, no `.rows` change** after an abort.

---

## 3. Design A: atomic COPY (and INSERT through the same path)

### 3.1 Flow

`CopyInState` (`src/pg/copy.rs:585`) keeps its parsers and
`PartitionedColumns` builder, but a builder flush **stages** instead of
appending:

```
COPY start (pg/mod.rs start_copy_in)
  lookup handle; capture schema_version; resolve target columns (as today)
  leader/role check NOW (fail before CopyInResponse, §3.4)
  txid = new_tx_id(); purpose = Copy
standalone:  staging is purely local (no records emitted yet)
manual WAL:  log+apply Batch[TX_BEGIN]      (under repl_write_lock, as today)
Raft:        pipeline_submit([TX_BEGIN])    (await apply before CopyInResponse? No:
             proposal is async; failure surfaces at first chunk/commit.
             See §3.4 — leadership is checked synchronously at start instead.)

feed(data)  (unchanged parsers)
  on chunk_rows accumulated (builder.total_rows() >= chunk_rows):
     stage_chunk(txid, builder.take_partitions())     // was flush_builder
manual WAL:  log+apply Batch[TX_CHUNK{txid, chunks}]  (apply writes segments)
Raft:        pipeline_submit([TX_CHUNK{...}])         (SM apply writes segments)
standalone:  write .seg-<txid>--<col> files directly (+dict flush first)

finish() at CopyDone, error == None:
  stage remaining builder (final chunk)
  commit:
    standalone: fsync segments -> write .tx/commit-<txid> (+dir fsync)
                -> merge+publish -> update .rows -> delete marker+segments
    manual:     log+apply Batch[TX_COMMIT{txid, partitions:[(date,start,n)]}]
                (apply: fsync segments, merge, publish, .rows)
    Raft:       pipeline_submit([TX_COMMIT{...}]); await reply (no locks held);
                check outcome map (§5.3) -> success | SchemaChanged | OutcomeUnknown
  reply CommandComplete COPY <total> only after commit+publish applied

finish() with error / on_copy_fail / disconnect / Drop:
  abort: standalone delete segments; manual/Raft propose TX_ABORT{txid}
  (best-effort); reply with the ORIGINAL data/protocol error (§6).
  committed_rows for metrics = 0 on any abort.
```

- `--copy-chunk-rows` is **repurposed**: it becomes the staging flush
  batch (builder memory bound), no longer a commit unit. Help text and
  `PgConfig` docs change accordingly (`esuyo-server.rs:40`,
  `pg/mod.rs:136`, `copy.rs:1-9` module doc). Semantics sentence
  "earlier chunks stay committed" is deleted everywhere.
- `CopyInState::finish` loses the `|| true` flush-on-error
  (`copy.rs:806`): on error, stage nothing further, abort.
- `committed_rows` becomes `staged_rows` until commit returns; only
  then does it feed `CommandComplete`, metrics
  (`record_statement(Copy, …, rows)`, `pg/mod.rs:2166`), and
  `esuyo_last_write_seq`.
- Memory: unchanged bound — one builder chunk
  (O(chunk_rows × row width + distinct dates × schema)) in RAM at a
  time; segment files are streamed. 100M+ rows cost disk, not RAM.
  Distinct-date fan-out per chunk opens/closes one file per (date,
  column) per flush — bounded by chunk_rows, not by total input.
- COPY OUT is untouched (read-only; snapshot semantics already give it
  a consistent view per partition, and publish_lock makes the
  cross-partition view atomic for new snapshots).

### 3.2 Staging and merge (per partition)

`stage_chunk` for one `(date, columns)`:

1. Validate sealed/closed + newline symbols exactly as
   `append_partitioned` does today (`exec.rs:1156-1177`) — *early*
   validation only; the authoritative checks re-run at commit (§3.5).
2. Intern symbol strings (`Table::materialize` rules), flush dictionary
   if dirty (storage-correctness order), then append the typed bytes to
   each `.seg-<txid>--<col>` with a buffered writer; flush to OS.
   (fsync deferred to commit, except: standalone commits fsync right
   before writing the marker.)

`merge` for one `(date, start_row, n)` at commit apply, under
`commit_lock` + the partition's `DiskTable` writer lock:

1. Resolve live storage dir (CURRENT). Row count must equal
   `start_row` (visible map) — else `LogGap` (a predecessor commit did
   not apply; same contract as `apply_append` today).
2. For each column: open live file append-mode, stream-copy segment
   bytes in (64 KiB buffer), fsync file. Segment length must be exactly
   `n × width` — else corruption (staging was fsynced/CRC'd by WAL).
3. fsync the dictionary (already flushed at stage), fsync live dir.
4. Publish (under `publish_lock` write): set visible rows =
   `start_row + n`, bump `DiskTable` generation (`note_append`
   precedent). `.rows` rewrite + segment deletion after lock release;
   marker deletion last.

Merge redo after a crash mid-merge: live file length may be anywhere
in `[start_row, start_row+n] × width` per column (columns fsynced at
different times). Redo truncates the column file to `start_row × width`
then re-copies the segment. This is safe **only** because the segment
is retained until publish completes and because no newer commit for
the same partition can have merged yet (commit order = log order =
merge order per partition; `commit_lock` + sequential apply enforce
it). Length > `start_row + n` at redo ⇒ a later commit already merged
⇒ `.rows.seq >= marker.seq` ⇒ skip (idempotent-complete check first).

New-partition optimisation (optional, not required for correctness):
if the partition had 0 visible rows and no live writers, segment files
can be *renamed* into the live dir as the column files instead of
copied. Skip in v1; merge-copy is O(delta) either way.

### 3.3 Crash-point table (Design A)

Recovery column assumes §2.4. "Visible" = row counts a new query can
observe. WAL seq references are to the marker record.

| # | Crash point | On disk | Recovery | Visible |
|---|---|---|---|---|
| A1 | Mid-parse / mid-stage (no chunk proposed or some chunks staged) | `.seg-*` partial; WAL has `TX_BEGIN`+some `TX_CHUNK` (replicated) | Orphan GC deletes segments; replicated: replay restages then GCs (no commit ≤ applied) | old state (0 new rows) |
| A2 | After a chunk fsynced to WAL/segments, before `CopyDone` | segments more complete | as A1 | old state |
| A3 | Client disconnect / `CopyFail` / data error, process alive | segments complete-ish | Abort path deletes/proposes `TX_ABORT`; original error reported | old state (0 new rows) |
| A4 | `CopyDone` received; stage-final failed (I/O, ENOSPC) | segments valid, no marker | Abort as A3; error `53100`/XX000 (§6) | old state |
| A5 | Segments fsynced; marker/journal write torn | `.tx/commit-*` absent or tmp leftover (rename never happened) | GC deletes segments + tmp | old state |
| A6 | Marker durable; crash before merge starts | marker + full segments | Roll-forward: merge all partitions, publish, `.rows`, cleanup | **full COPY** after recovery |
| A7 | Mid-merge: some columns/partitions appended, others not | live files partially grown; `.rows` still old | Roll-forward redo per §3.2 (truncate-to-start + re-copy from retained segments), fsync, publish | **full COPY** after recovery |
| A8 | Merge complete + fsynced; crash before `.rows` rewrite / publish | live files at end_row; `.rows.seq` < marker.seq | Roll-forward sees lengths == end (verify `.rows.seq` older) → publish only, rewrite `.rows`, cleanup | **full COPY** after recovery |
| A9 | Publish done in memory; crash before segment/marker deletion | `.rows` updated (or not — A8), stray `.seg-*` + marker | GC deletes segments+marker; `.rows.seq >= marker.seq` → no re-merge | **full COPY** |
| A10 | Crash after response sent | clean | — | full COPY (acknowledged = durable: marker fsync precedes publish precedes response) |
| A11 | Raft: leader dies after proposing chunks, before `TX_COMMIT` | followers staged; no commit in log | New leader never rolls forward; staging GC'd on recovery/next `TX_BEGIN` for the table (§5.2) | old state on all nodes |
| A12 | Raft: leader dies after `TX_COMMIT` committed, before client reply | commit in quorum log | New leader applies commit → full COPY visible; client sees disconnect/`OutcomeUnknown` and must re-read before retrying (duplicate risk is the client's, exactly as PostgreSQL commit-ack loss) | **full COPY** after failover apply |

The invariant reviewers should check in every row: visible is always
either the pre-COPY state or the post-COPY state, never a prefix —
because visibility changes only at publish, publish happens only after
the marker, and the marker is written only after segments are durable.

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
  `TX_ABORT` best-effort in replicated modes; delete segments
  standalone), then return the existing user-terminated error. The
  error code for client-aborted COPY is unchanged.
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

- **Concurrent COPYs / INSERTs, same table:** staging is per-txid and
  lock-free; commits serialise on `commit_lock` in log/apply order.
  Ranges are allocated at commit apply from the visible map, so two
  racing COPYs get disjoint ranges in commit order. Both succeed
  (absent schema change). This replaces today's Raft
  `pipeline_reserve` positional counters for the new path: counters
  become unnecessary because `start_row` is derived at apply time from
  applied state — but the pipeline *submit* lock still orders
  proposals. (Legacy `Append` replay keeps using `apply_append`.)
- **COPY vs sealed partition:** early validation catches `.closed` at
  stage time, but a partition can be sealed/closed *during* streaming
  (`SEAL TABLE` takes `commit_lock`; streaming doesn't). Commit apply
  re-validates: any touched date `.closed` ⇒ whole tx discarded,
  `PartitionClosed` (§6), zero rows anywhere. Sealing *after* commit
  includes the COPY rows (normal seal semantics).
- **COPY into clustered (sealed-body, open tail) partitions:** merge
  appends to the live generation's column files; `.parted` body_rows
  unchanged, new rows form the tail — today's append semantics
  (`catalog.rs:871-883`, seal comments). No special casing.
- **COPY vs ALTER:** COPY captures `(handle, schema_version)` at start.
  ALTER commits bump the version. COPY commit checks version equality
  under `commit_lock`; mismatch ⇒ discard staging, `SchemaChanged`
  (40001), zero rows. ALTER does not wait for streaming COPYs (only for
  their commits, via `commit_lock`); COPYs that commit before the ALTER
  merge into the old generation and are then picked up by the ALTER
  build (built under `commit_lock` after the Raft pipeline barrier,
  §2.5). Deviation from PostgreSQL (which would block the ALTER) is
  documented in §4.7.
- **Queries during staging/merge:** invisible until publish (§2.5);
  already-acquired snapshots keep watermarks ≤ old visible count and
  merge appends land strictly after them.

### 3.6 INSERT through the same mechanism

`append_partitioned` (`exec.rs:1148`) is reworked internally; its
callers (`execute_insert`, `try_fast_insert`) keep their signatures:

- Build → stage chunks → ONE commit. Manual WAL: single `Batch` frame
  `[TX_BEGIN, TX_CHUNK…, TX_COMMIT]` — crash-atomic in the log exactly
  as today's `Batch` of `Append`s, and now also *visibility*-atomic
  because publish happens only at the `TX_COMMIT` sub-entry after all
  merges. Raft: one `pipeline_submit` with the same sub-entries → one
  Raft entry (bridge already packs a statement into one `Batch`,
  `raft.rs:2191`). Standalone: journal marker.
- Standalone single-partition INSERT crash mid-write: A5/A6 rows
  apply — previously a durable prefix was possible (§1.2).
- `try_execute_insert_many`: each execute becomes its own tx
  (stage+commit per execute). Failure of execute *s* still commits
  executes `< s` (existing contract, `InsertManyFailure.
  committed_executes`), but each individual execute is now
  all-or-nothing *and* atomically visible. The accumulator
  checkpoint/rollback logic (`exec.rs:2270+`) stays; only the flush
  calls change.
- Cost: one extra sequential write+read of the payload (segment write,
  merge copy) vs today. WAL payload bytes are unchanged in replicated
  modes (chunks carry the same `ColumnData`). Perf gate in §8.

### 3.7 What a failed COPY leaves behind (summary)

Zero rows everywhere; possible dictionary growth (§2.6); possible WAL
bytes for proposed chunks; no segment files after abort/GC; no
`.schema`/`.rows` change; metrics record an error statement with
`rows_ingested_delta = 0`.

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
may contain them, newline/CR already forbidden in symbols). Lines
starting with `#` are comments (parser change; also gives us a place for
a future `#version` line). `parse_schema_text` accepts v1 and v2 mixed;
v1 columns get ids by position (1..=n) — sound because a valid
directory's partitions all share one schema order today. The next
`write_schema_file` for a partition rewrites it as v2. Recovery-on-open
(storage-correctness) optionally rewrites all `.schema` files to v2
under the writer lock; read-only opens leave v1 untouched and work
positionally.

`validate_schema` additionally requires: unique names (existing),
unique non-zero ids when present. `TableHandle` gains
`schema_version: u64` (1 at CREATE, +1 per ALTER; persisted in `.rows`
per partition and derivable at discovery from the first `.schema`…
versions across partitions may legitimately differ *before* recovery
roll-forward — recovery (§2.4) runs before discovery completes, so the
catalog only ever exposes the marker/roled-forward version).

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
2. acquire commit_lock (via apply layer / standalone committer, §2.5)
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
     write tmp/.schema (final schema text), tmp/.gen-meta (schema_version+txid)
     fsync every new file, fsync tmp dir
   REORDER-only and attribute-only ALTERs skip generation builds:
   only .schema / .attrs rewrites are needed (files untouched) —
   special-cased as "metadata-only" builds (empty tmp; marker still
   carries the change; commit = .schema flips).
4. COMMIT MARKER (§2.2): WAL AlterTable / Raft entry / .tx/alter-<txid>
   fsync (dir too, standalone).
5. PUBLISH (publish_lock write):
     per partition: rename tmp -> gen-<n> (retry loop), fsync part dir,
       flip CURRENT (atomic_write_current), write .schema (final text,
       atomic), rewrite .attrs keys (rename/drop/add; §4.3.1),
       update .rows (schema_version=new, gen=<n>)
     rewrite <root>/<table>.cluster if cluster_by changed (tmp+rename+fsync)
     swap catalog handle: build new TableHandle (new schema, version+1,
       fresh DiskTable/MemTable), retire old, insert under catalog lock
   release locks; best-effort delete old generations + tmp leftovers
   (Windows: mapped old-gen files resist -> recovery GC, §2.4 step 4)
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
- **ALTER COLUMN TYPE / USING:** implicit conversions without USING are
  exactly: identity (same type ⇒ no-op rewrite skipped at build),
  long↔float (long→float `as f64`; float→long trunc-toward-zero
  saturating, NaN→NULL), long↔timestamp (identity bits),
  bool→long/float (0/1), long→bool (0=false, else true; NULL→false —
  bool has no NULL), float→bool likewise. Everything else (anything
  to/from symbol, timestamp→bool/float) requires USING (42804).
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
arise (§2.5). Mem COPY/INSERT staging is in-memory (§3 with the mem
staging map keyed by txid; commit = append staged vecs under the
`MemTable` write lock + cache invalidation, same publish discipline).
Mem engines have no `.rows`/generations/markers on disk; WAL-mode mem
nodes (in-memory engine + WAL dir, cf. `meta_path` fallback in
`raft.rs:343`) stage/restage from the log exactly like disk nodes'
segment files.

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
     `{table_id, old_name, new_name}`. `table_id` is a new stable
     per-handle id (assigned at CREATE, persisted… where? folded into
     the rename marker and into `<root>/<name>.cluster` companions is
     overkill: the marker + per-dir rename existence checks make
     roll-forward possible without it. `table_id` in the marker is the
     *catalog* identity (u64 from an engine counter persisted in
     `.repl_state`-style root file? Standalone has no such counter —
     derive from CREATE marker seq / random at CREATE stored in first
     partition `.schema` header comment `#table <id>`. Resolve in
     implementation; recovery only needs old→new names + per-dir
     existence, which the marker carries.)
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
  (both NotFound). The distinction **is** available from `.rows`: if
  `.rows` says rows>0 (or gen exists) and the column file is missing,
  that is corruption/moved-dir, not emptiness. Rule change (with
  storage-correctness recovery already truncating to visible):
  missing file + visible rows == 0 ⇒ empty (today's case); missing
  file + visible rows > 0 ⇒ `CorruptColumnFile` error, never silent
  empty. This also hardens §4.5's legacy-missing-column detection
  (repair fills before queries run, under lock).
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
| 10 | `TX_BEGIN` | txid, table, schema_version, purpose (Copy/Insert) |
| 11 | `TX_CHUNK` | txid, chunk_seq u64 (per tx, monotonic), partitions: `[(date, columns)]` |
| 12 | `TX_COMMIT` | txid, table, schema_version, partitions: `[(date, start_row, row_count)]` |
| 13 | `TX_ABORT` | txid |
| 14 | `ALTER_TABLE` | txid(=alter id), table, expected_version, final_schema (v2), final_cluster_by, ops `[AlterOp]` |
| 15 | `RENAME_TABLE` | txid, old_name, new_name |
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
Backward-compatible decode: `record.rs` `Reader::finish` already
rejects trailing bytes; decode attempts the v1 layout first (name+type
only, cluster flag trailing as today) and only if that does not consume
the payload exactly, retries v2. Old binaries meeting new kinds fail
decode (`CorruptLog`) — mixed-version clusters must stop, upgrade all
nodes, then start (same constraint class as kinds 8/9 in earlier
phases; no version handshake exists today — §10 open question).

### 5.2 Replay idempotence (apply semantics)

All new kinds apply through `apply_log_record_inner` under
`repl_write_lock` + snapshot gate (existing), plus `commit_lock` taken
in the apply layer (§2.5). `applied_seq` advances only after the kind's
merge/publish completes, giving the redo rules of §3.2/§4.3.

- `TX_BEGIN`: create staging state `{txid → StagingTx}` (disk: nothing
  to create — segment files lazily; mem: empty map entry). If staging
  for txid exists (replay after partial apply), **delete its segments
  and start over** — restaging from `TX_CHUNK`s that follow is
  deterministic. GC rule: beginning a tx for table T deletes staging
  of any *other* txid for T (abandoned by a dead leader, §3.3 A11).
  Duplicate `TX_BEGIN` for same (txid) with same version ⇒ no-op
  restart staging; version mismatch ⇒ discard + `LogGap`-class error.
- `TX_CHUNK`: staging must exist; `chunk_seq` must equal
  `next_expected` (duplicate `<` ⇒ skip — covers Raft tiered-commit
  replays, §1.4/RaftMetaFile::update_committed; gap `>` ⇒ `LogGap`,
  fail-stop: indicates log corruption or a bug, never guess).
  Append each partition's columns to `.seg-<txid>--<col>` (intern
  symbols; dict flush ordering §2.1). Mem: append to staging map.
- `TX_COMMIT`: schema_version must equal the handle's current version
  and every `(date,start_row)` must equal the visible end for that
  date — else: if `.rows.seq >= this record's seq` ⇒ already applied,
  no-op (idempotent-complete); else if version mismatch ⇒ **discard
  staging, record outcome `SchemaChanged`, return Ok** (record is a
  no-op discard; this is the poison-record pattern of invalid
  `SealPartition`, `apply.rs:157-178` — expected races must not
  fail-stop the SM). Otherwise merge+publish per §3.2, delete staging,
  record outcome Ok.
- `TX_ABORT`: drop staging (idempotent; missing ⇒ no-op).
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

Statement-shaped `Batch` packing: INSERT leader wraps
`[TX_BEGIN, TX_CHUNK…, TX_COMMIT]` in one `Batch` (one frame/one Raft
entry). COPY chunks are individual `Batch[TX_CHUNK]` records as
streamed; `TX_COMMIT` final. Nested `Batch` still rejected
(`apply.rs:179`).

### 5.3 Leader client outcome protocol (Raft/manual)

Raft SM apply returns per-entry results to the bridge; TX/ALTER apply
additionally writes `Engine.tx_outcomes: Mutex<HashMap<txid, Result>>`
(pruned when the waiting client collects, plus a size cap with
oldest-evict for dead clients). Leader threads:

- Manual: `log_and_apply_batch_locked` returns the apply result
  directly (same thread) — outcome = apply result.
- Raft: `pipeline_submit` → await reply (existing `await_pipeline_reply`,
  no locks held) → read outcome map. `TX_COMMIT` discarded-as-stale
  (above) surfaces as `Err(SchemaChanged)` to the COPY/INSERT client
  even though the SM advanced. Timeout before outcome ⇒
  `OutcomeUnknown` (40001) — rows may commit on failover (A12);
  client must re-read (§6).

### 5.4 Mode-by-mode behaviour

| Aspect | Standalone | Manual leader/follower | Raft |
|---|---|---|---|
| Staging write | client thread → segment files | leader apply (under `repl_write_lock`) → segments; followers on replay | SM apply → segments |
| Marker | `.tx/` journal file | WAL frame fsync (group commit) | quorum commit |
| Merge+publish | committer thread under `commit_lock` | apply thread | SM apply thread |
| Abort cleanup | delete segments | `TX_ABORT` record (best-effort) + GC | `TX_ABORT` proposal (best-effort) + GC on next `TX_BEGIN`/recovery |
| Leader loss mid-COPY | n/a (process death = A1) | old leader fenced; new leader's log lacks `TX_COMMIT` ⇒ staging GC'd | A11/A12 |
| ALTER build location | committer | leader pre-log build for validation errors? **No** — leader validates by planning only; build runs in apply on every node (leader included) so all nodes execute identical code. Leader *does* run the §4.4 validations that need data scans (SET SORTED) at plan/validate time on the leader before proposing, to fail fast without logging a poison record; followers trust the record (same precedent as seal validation: leader validates, apply trusts/skips-invalid). | same + pipeline barrier before proposing |
| Reads on follower mid-COPY | — | visible counts unchanged until `TX_COMMIT` applies | same |

Snapshot interplay (§2.2 markers): `create_snapshot` holds
`repl_write_lock` + gate, so no merge/publish can be in flight; any
`.seg-*` present belongs to an uncommitted tx (commit apply would hold
the lock) ⇒ add `.seg-` files, `.tx/` dir, and `.alter-tmp-` dirs to
`is_skipped_rel`. Raft snapshot packaging inherits this (it packages
`create_snapshot` output). Install: incoming tree has no staging; WAL
resets to manifest seq; `.rows` checkpoints in the snapshot are exactly
at that seq. Backup/restore: offline tree copy includes everything
(`.rows`, generations, journals, segments if a crashed dir is backed
up untouched) — a restored crashed dir recovers identically on first
open (§2.4); a cleanly stopped dir has no staging. Documented ops
change: none required; optionally note "backup after crash is safe;
first open of the restore rolls forward or discards per markers".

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
  does today; `.rows` `gen=-` until then. Appends/COPY merges target
  `resolve_storage_dir` result, unchanged.
- **`.attrs` v1**: parser ignores unknown lines; new `grouped` lines
  only written by new code. Old binary reading new `.attrs`: ignores
  `grouped` (its parser already ignores non-`sorted` lines) but **not**
  the rest of a downgrade:
- **Downgrade to the old binary is unsupported** (v2 `.schema` lines
  parse as unknown types in old `parse_schema_text`; new WAL kinds
  fail decode). Upgrade is stop-all → upgrade all → start (§5.1).
  Backups taken by new code restore only into new code; document in
  `docs/OPERATIONS.md` (implementation task T15).
- **WAL**: kinds 1–9 replay unchanged; legacy `Append` apply path
  (`apply_append` + overlap verification) retained indefinitely.
- **Snapshots**: manifests are path lists — new files (`.rows`,
  `.gen-meta`) ride along automatically; skip-list additions (§5.4)
  keep staging out. Old snapshot → new binary: `.rows` absent ⇒
  derived at recovery (§2.3). New snapshot → old binary: unsupported
  (same downgrade rule).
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
| COPY commit (delta = D rows) | stage-write D + merge read/write D (+ WAL D in repl modes, same as today) | fsyncs O(touched cols); `.rows` rewrites O(P_touched) | O(delta), **never O(base)** |
| INSERT 1 stmt (delta D) | stage D + merge D (+ WAL D) vs today columns D + WAL D | as COPY | O(delta); ~+1 sequential pass vs today |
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
at next open) — documented capacity note.

Perf gates (validate, don't assume; harness `ingest_bench` /
`copy-profile` timers in `copy.rs`): COPY text/binary median rows/s
within 15% of the ~1.4M rows/s baseline on the same machine; INSERT
executemany within 20%; metadata-only ALTERs on a 1B-row fixture
complete in seconds (dominated by O(P) fsyncs — measure the fsync
count; if dir-fsync per partition dominates, batching `.rows`/
`.schema` dir fsyncs per date-dir is a follow-up optimisation, not a
correctness blocker).

---

## 9. Fault-injection test plan

Existing hooks reused: `set_seal_fault` points 1–5, WAL
`set_fault_fsync`, Raft `FaultControl` (edge cut/delay,
`set_apply_paused`, `fail_next_apply`). New hooks (same
`fault-inject` feature + `#[cfg(test)]` gating): `set_tx_fault(point)`
in the tx/segment module and `set_alter_fault(point)` in the ALTER
build module, points named after §3.3/§4.3 steps (after-stage,
after-marker, mid-merge-after-k, after-publish, mid-build, after-flip-k,
mid-schema-rewrites, mid-table-rename). Each test: arm point → run op →
simulate crash (drop engine without flush for in-process points;
subprocess `kill` for true-crash points, `tests/repl_process.rs` /
`tests/cluster_crash.rs` patterns) → reopen → assert §3.3 row outcome
(count ∈ {0, full}, checksum equality, no orphan `.seg-`/`.alter-tmp-`
after recovery, reopen idempotent).

| ID | Test | Asserts |
|---|---|---|
| F1 | Crash at every A-point (table above), standalone, multi-partition COPY incl. new partitions | 0-or-full; recovery clean; second open no-op |
| F2 | Same, manual-WAL leader + follower lagging at each point | follower converges to leader state; never prefix |
| F3 | Raft 3-node: kill leader after chunks / after commit (A11/A12), `FaultControl` cuts during apply | survivors converge 0-or-full; client gets disconnect/`OutcomeUnknown`, never success-with-prefix |
| F4 | Concurrent reader loop during COPY + INSERT + ALTER (extend `consistent_reads_during_apply` precedent) | every observed count ∈ {0, N} per statement; ALTER readers get old schema or `SchemaChanged`, never mixed |
| F5 | Concurrent COPY+INSERT same table; two COPYs; COPY vs SEAL racing commit | all committed work present exactly once; sealed-date COPY ⇒ error + 0 rows everywhere |
| F6 | COPY errors: bad row after >chunk_rows rows; CopyFail; disconnect mid-stream; ENOSPC injection (fault hook / small tmpfs) | 0 rows; original error codes; dict may grow (§2.6 assert: symbols resolvable, rows 0) |
| F7 | Crash at every ALTER point (build/marker/flips/schema rewrites) × {rename col, retype, add column} | old-or-new schema+data, never mixed; `.schema`/`.rows`/`.cluster` consistent after recovery |
| F8 | RENAME TABLE crash mid-renames; Windows rename-under-mmap variant (`#[cfg(windows)]`) | roll-forward completes; in-flight query errors or sees old table, never empty columns (§4.8 rule) |
| F9 | Snapshot taken during COPY staging and during ALTER build; install on follower | snapshot excludes staging; installed node recovers to pre-commit state; later log replays commit cleanly |
| F10 | Backup of crashed dir (marker present, segments present) → restore → open | recovers full COPY / new schema (crash-consistent backup property, §5.4) |
| F11 | Gateway COPY pass-through with leader kill mid-stream | client error, no retry duplication, followers 0-or-full |
| U1 | Unit: `.schema` v2 round-trip incl. percent-encoded symbol defaults, float round-trip; v1 parse | exact |
| U2 | Unit: WAL v1/v2 schema decode compat; TX chunk dup/gap; commit redo length states | exact |
| U3 | Unit: ALTER validation matrix (every rejection in §4.4/§4.7 with SQLSTATE) | exact codes |
| P1 | Perf: COPY/INSERT benches vs baseline (§8 gates); metadata ALTERs on 1B fixture (`tests/bench_1b_gen.rs` pattern, reduced scale in CI) | gates in §8 |

Existing tests that change expectation: `tests/ingest_copy.rs`
`copy_mid_error_keeps_committed_chunks` → inserts nothing;
`src/pg/copy.rs` unit tests asserting chunk-commit
(`copy.rs:2046,2128` "rows before the marker still land") → 0 rows.

---

## 10. Ordered implementation tasks

Each task is sized for one worker, names its files, and includes its
tests. Dependencies: T1–T3 independent; T4 needs storage-correctness
merged; T5 needs T4; T6 needs T2+T5; T8 needs T5+T6; T10–T12 need
T1+T4; T13 needs T4+T5+T11. Docs (T15) last. No task changes files
owned by another in-flight task.

1. **Schema v2 types.** `src/types.rs`: `ColumnDef.id/default`,
   `ColumnDefault`, `.schema` v2 parse/format (v1-compatible),
   `validate_schema` id checks; fix all `ColumnDef` constructors
   (compiler-guided across `src/sql/catalog.rs`, `src/table.rs`,
   `src/repl/record.rs`, tests). Tests: U1 in `types.rs` unit tests.
2. **WAL v2 + new kinds.** `src/repl/record.rs`: schema v2 encode with
   v1-fallback decode; kinds 10–16 + `AlterOp` encode/decode;
   `src/error.rs` new variants (`SchemaChanged`, `DependentColumn`).
   Tests: U2 round-trips in `record.rs`.
3. **SQLSTATE mapping.** `src/pg/mod.rs::map_engine_error`: 42701,
   2BP01, 55000 for PartitionClosed/SchemaMismatch, 53100 ENOSPC.
   Tests: extend pg unit tests for mapping.
4. **Visible checkpoint + recovery hooks.** `src/partition.rs`
   (`.rows` read/write, gen-meta validation, tx-aware
   `recover_partition_dir` variant truncating to visible, orphan
   `.seg-`/`.alter-tmp-` GC), `src/table.rs` (writers resolve via
   visible map), `src/database.rs::recover_all` marker roll-forward
   step (standalone journals; stub for ALTER journals until T11).
   Depends on storage-correctness recovery-on-open. Tests:
   recovery unit tests (crash-simulated dirs) in `partition.rs` +
   `tests/` roundtrip.
5. **TX staging engine.** New `src/sql/tx.rs`: `StagingTx` state,
   segment file IO (`.seg-<txid>--<col>`), mem staging map,
   `stage_chunk`, `merge_publish` (truncate-to-start redo), abort/GC,
   `set_tx_fault` hooks. Wire `DiskTable.visible` map + `publish_lock`
   in `src/sql/catalog.rs` (`TableHandle` fields: `schema_version`,
   `retired`, `commit_lock`, `publish_lock`; `snapshot()` validation +
   `SchemaChanged`). Tests: tx unit tests (redo states, GC) + F1
   library-level.
6. **Apply layer.** `src/repl/apply.rs`: TX_BEGIN/CHUNK/COMMIT/ABORT
   dispatch (commit_lock-in-apply with guard parameter following
   `apply_log_record_locked`), outcome map on `Engine`
   (`sql/mod.rs` field), stale-commit discard-not-poison. `src/repl/
   raft.rs`: SM apply outcome plumbing (no behaviour change to
   pipeline). Tests: `tests/repl_apply.rs` additions (chunk dup/gap,
   stale commit discard, redo idempotence).
7. **Snapshot skip-list.** `src/repl/snapshot.rs::is_skipped_rel`:
   `.seg-` segments, `.tx/` dir, `.alter-tmp-` dirs. Test: snapshot
   during staging (F9 library part).
8. **append_partitioned rework + INSERT.** `src/sql/exec.rs`:
   three-branch (standalone/manual/Raft) stage+commit through
   `tx.rs`; Batch packing `[TX_BEGIN, TX_CHUNK…, TX_COMMIT]`;
   `try_execute_insert_many` per-execute tx; delete Raft
   `start_row` reservation for the new path (keep legacy `Append`
   apply). Tests: `tests/sql_engine.rs` atomic-visibility during
   apply; F4/F5 library parts; executemany prefix contract re-asserted.
9. **COPY frontend.** `src/pg/copy.rs` (`CopyInState` staging,
   finish/abort/drop semantics, `staged_rows`), `src/pg/mod.rs`
   (`start_copy_in` leader+version check, `on_copy_fail` abort,
   metrics only post-commit), `src/bin/esuyo-server.rs` help text.
   Tests: rewrite chunk-commit tests (§9), F6.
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

## 12. Open questions for the owner

Only items I could not settle from the task text or the code:

1. **Rolling upgrades.** New WAL kinds break old followers (§5.1). Is
   stop-all → upgrade-all → start acceptable operationally, or must a
   later phase add a version handshake + emission gate so a cluster
   can roll node-by-node (with COPY atomicity/ALTER unavailable until
   the gate opens cluster-wide)?
2. **Stale-handle query aborts vs blocking.** Concurrent queries during
   ALTER may fail with `SchemaChanged` (40001) under this design
   (§2.5) where PostgreSQL would block. Is retryable-failure
   acceptable, or is blocking-until-DDL-done required (which implies
   statement-duration table locks through the async pg layer)?
3. **COPY commit after ALTER.** A COPY that streamed under schema v1
   but commits after an ALTER v2 fails entirely (40001, zero rows) in
   this design instead of waiting for a fresh COPY restart. Acceptable
   for long backfills that race a schema change, or should the server
   auto-restart staging under the new schema when target columns still
   resolve identically?
4. **Bool NULL.** Bool columns have no NULL encoding today; conversions
   to bool map NULL→false (§4.4). Should v2 fix bool nullability
   (e.g. a third byte value) as part of ALTER work — a storage-format
   break — or leave it as a documented wart?
5. **Transient disk during ALTER.** Retype/copy builds temporarily
   duplicate the rewritten columns (§8). Is there a deployment disk
   budget that requires build-in-place or extent tricks instead?
6. **`table_id` persistence.** §4.8 needs a stable table id for rename
   markers; I proposed hiding it in a `.schema` header comment. If
   you prefer a root-level registry file (`<root>/.tables`), that also
   becomes the place a future online-upgrade handshake (§5.1) would
   live — pick one direction now?
