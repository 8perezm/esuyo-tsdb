# Real transactions for writes (`BEGIN` … `COMMIT` / `ROLLBACK`)

Status: **IMPLEMENTED** for DML on both in-memory and disk tables
(including disk `UPDATE`/`DELETE`/`TRUNCATE`, savepoints, and atomic
multi-table commit). **Phase 2 transactional DDL is still open**: DDL
inside a block uses the publish-first immediate fallback described in
§1.5/§3. See Limitations for the remaining refusals.

This note is the contract the code follows. It builds on the
atomic-COPY substrate (`docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md`,
`docs/INGEST.md`) and adds a dedicated transactional disk-DML path:
one durable commit marker decides publish-vs-discard, then a single
in-memory publish makes the change visible everywhere at once.

**The one-sentence design:** inside an explicit block, `INSERT`,
`INSERT … SELECT`, `COPY FROM`, `UPDATE`, `DELETE`, `UPDATE … FROM`,
`DELETE … USING` and `TRUNCATE` are *staged per session* — invisible to
every other session and unwritten to durable committed state. For
in-memory tables this uses a private shadow handle; for disk tables a
sparse overlay holds tombstones (row bitmaps), sparse update patches
and staged inserts, merged into snapshot reads (never a whole-table
copy). `COMMIT` publishes the whole block as one atomic decision:
in-memory staged inserts still use the COPY substrate
(`TxBegin`/`TxChunk`/`TxCommit`), while disk DML/staged inserts publish
as ONE `TxDmlCommit` record (WAL kind 38) in manual WAL/Raft or one
fsynced `.tx/txdml-<txid>` journal in standalone mode, with all tables
of the block in that single record. Recovery and followers apply the
same record all-or-nothing; old binaries refuse kind 38 rather than
misapplying it. DDL (`CREATE`/`DROP`/`ALTER`/`RENAME TABLE`, `SEAL`,
`COMPRESS`, `VACUUM`, …) still runs immediately with warnings.

---

## 1. Semantics

### 1.1 Visibility and atomicity

- Inside `BEGIN` … `COMMIT`, staged rows and disk overlays are
  invisible to all other sessions until the commit marker applies. At
  `COMMIT` they appear all at once, across every day partition and
  every table touched, on every node. In-memory staged inserts use the
  COPY substrate (`TxBegin`/`TxChunk`/`TxCommit` and the group/journal
  decision); disk DML, disk truncates and disk staged inserts publish
  as ONE `TxDmlCommit` record (WAL kind 38, or the fsynced standalone
  journal `.tx/txdml-<txid>`) whose per-table tombstones, sparse update
  patches and staged insert columns are applied in a single batch. A
  block may stage several tables (INSERT, UPDATE, DELETE, TRUNCATE and
  COPY FROM mixed); the commit is all-or-nothing across all of them.
  Disk snapshots merge the session's sparse overlay (tombstone bitmaps,
  sparse absolute update patches, staged inserts) into committed reads;
  specialised fast paths decline to the generic engine path while staged
  disk changes exist, so no path answers from committed state alone. No
  whole-table copy is made.
- `ROLLBACK`, client disconnect at any point, and server crash before
  `COMMIT` discard the block. Because staging is memory-only, even a
  hard crash between staging and commit leaves no trace (no WAL
  records were written yet) — strictly stronger than the COPY
  frontend's land-then-commit, whose pre-marker crash needs recovery
  truncation.
- A crash *during* `COMMIT` lands in the commit substrate's decision
  matrix: before the commit marker/journal is durable nothing is
  published (recovery discards the staging); after it, recovery redoes
  the publish. The client sees either `COMMIT` or an error; a
  post-marker failure surfaces as an error with the outcome owned by
  recovery, exactly as a COPY commit failure does today. Standalone
  `TxDmlCommit` recovery reads `.tx/txdml-<txid>` at startup; WAL/Raft
  recovery and followers apply the record through the same
  `apply_tx_dml_commit` path.
- In-memory shadow tables are private memory images: their `COMMIT`
  publishes the cloned partitions into the live in-memory handle (and
  rebuilds a keyed table's PK index). They are not written to WAL or
  replicated in this phase (§2, §3). An optimistic conflict check
  refuses the whole `COMMIT` with `40001` if a shadowed table's handle,
  schema, rewrite generation, or row counts changed concurrently, so a
  block never silently overwrites another session's committed write.
- Disk overlays publish through the single `TxDmlCommit` record:
  pre-commit validation checks schema version, closed partitions,
  PK/UNIQUE constraints and effective row validity before logging; the
  WAL/journal write is the decision point, and apply/recovery is
  idempotent on log position/journal replay so kill -9 at any commit
  step sees all or nothing. Standalone recovery reads surviving
  `.tx/txdml-<txid>` journals at `Engine::open_with_options`; manual
  WAL uses the write barrier + repl write lock + ack, and Raft uses the
  write gate + pipeline barrier + `wait_applied_through_log` +
  `propose_blocking`.
  Disk-table blocks use the engine's table-granularity writer locks plus
  commit-time PK/UNIQUE revalidation instead (§1.5).

### 1.2 Isolation level actually provided

**Read committed** for committed data that is not shadowed — the level
the server already advertises (`transaction_isolation = read
committed`). Every statement sees the latest committed state at
statement start (the engine's per-statement visible-watermark
snapshots), including data committed by other sessions after this
block began, for tables read before/without a shadow.

**A session reads its own writes, and shadow tables are snapshot
isolated.** For in-memory tables, staged rows are appended to the owning
session's scans as an extra in-memory source, and once a table has a
shadow all reads and writes resolve the private shadow for the rest of
the block: other sessions' later commits are not visible to it, and its
own UPDATE/DELETE changes are visible to every query shape. For **disk
tables**, the session's writes live in a sparse `DiskTableOverlay`:
deleted-row bitmaps (`DeletedState`, rows/8 — absolute positions, never
a table copy), sparse update patches with typed column successors, and
the staged insert buffer. Snapshot reads merge the committed partition
with that overlay (tombstones hide old rows, updated positions return
their successor values, staged inserts appear as an extra source), and
`tx_dml_effective_disk_rows` supplies the same effective view to
commit-time PK/UNIQUE validation. Specialised fast paths (sample-by,
latest-on, streaming joins) decline to the generic engine path whenever
the block holds staged rows or disk overlay patches rather than answer
from committed state alone; symbols that exist only in staged rows are
pre-interned so symbol-partition pruning cannot hide them. The one
remaining stream refusal: `COPY … TO STDOUT` (and `SUBSCRIBE`) by this
session while rows are staged/shadowed/overlaid fails with SQLSTATE
`0A000`, because those streams serve committed state and cannot carry
the overlay — refused loudly, never a silently-incomplete answer. Reads
in a block with an empty buffer and no shadow/overlay behave exactly as
autocommit reads.

Other sessions are unaffected: a subscriber (`COPY … SUBSCRIBE`)
receives rows only at their commit marker, as with COPY today — a
staged row produces no tick until `COMMIT` publishes it.

### 1.3 Failed blocks (25P02)

A statement error inside a block (type error, staging-bound
exceeded, failed COPY, …) puts the block in the PostgreSQL failed
state: every further statement is rejected with SQLSTATE `25P02`
(“current transaction is aborted…”) until `ROLLBACK`, or
`ROLLBACK TO SAVEPOINT` when a savepoint was taken before the error.
`COMMIT` of a failed block follows PostgreSQL: the whole buffer is
**discarded**, the command tag is `ROLLBACK`, and nothing staged by
the block is published — never a silently-published successful
prefix. (By construction a failed statement stages nothing anyway:
INSERT builds its partitions before merging; COPY merges only at a
successful CopyDone.) If the block also ran an immediate
(non-transactional, §1.5) statement, the failed `COMMIT` repeats a
WARNING listing those effects as still applied.

### 1.4 Savepoints

Correct, implemented against the in-memory buffer, shadows and disk
overlays:

- `SAVEPOINT name` snapshots per-partition column lengths for the
  staged buffer, complete partition images for every in-memory shadow
  table, and a clone of the session's disk overlay map (tombstone
  bitmaps, update patches and staged disk inserts).
- `ROLLBACK TO [SAVEPOINT] name` truncates every staged partition back
  to the snapshot (partitions first staged after it are dropped),
  restores each shadow's partition image and the saved disk overlay
  map, and drops shadows created after the savepoint; it destroys
  savepoints taken after the target (the named savepoint survives, as
  in PostgreSQL) and clears the failed state. Keyed shadow and disk PK
  indexes are rebuilt after restore.
- `RELEASE [SAVEPOINT] name` destroys the named savepoint and every
  savepoint taken after it.
- Unknown names fail with SQLSTATE `3B001`
  (`invalid_savepoint_specification`) and put the block in the failed
  state. Reusing a name shadows the earlier savepoint; rollback and
  release address the most recent one. Unquoted names fold to lower
  case; quoted names keep their case.
- Savepoints cover only staged changes: after a publish-first immediate
  statement (§1.5) every savepoint snapshot is rebased to the now-empty
  buffer, so `ROLLBACK TO` discards rows staged after the publish but
  can never unpublish them.

### 1.5 Transactional DML and the remaining immediate statements

For **in-memory tables**, `INSERT`, `INSERT … SELECT`, `UPDATE`,
`DELETE`, `UPDATE … FROM`, and `DELETE … USING` are fully
transactional through the per-session shadow table (opening summary / §1.1):
every statement executes against the shadow, reads its own writes,
stays invisible to other sessions, is undone by `ROLLBACK`/savepoint,
and becomes visible atomically at `COMMIT`. A statement that would push
the shadow past the query memory limit is restored and fails `53200`.

For **disk tables**, `INSERT`, `INSERT … SELECT`, `COPY FROM`, `UPDATE`,
`DELETE`, `UPDATE … FROM`, `DELETE … USING`, and `TRUNCATE` are fully
transactional through the sparse per-session overlay (§1.2):
`UPDATE`/`DELETE` stage tombstones/patches against committed
partitions, `TRUNCATE` stages tombstones for every row (the live PK
index is left intact until a successful commit), and staged inserts
join them in the same overlay. Reads merge overlay with committed
snapshot for the owning session; `ROLLBACK`, savepoints and dropped
connections drop/restore the overlay; nothing is written to disk or log
until `COMMIT`. Disk `COMMIT` publishes every table's deletions,
updates and inserts as ONE atomic `TxDmlCommit` record (WAL kind 38;
standalone `.tx/txdml-<txid>` journal; see §2), and rebuilds keyed PK
indexes after publishing. Competing DML takes
table-granularity write locks held to block end: a second writer that
touches the locked table waits, rechecks after the first block commits
or rolls back, and `INSERT`-only transactions keep flowing without
taking the conflicting lock. Unique/PK constraints are revalidated at
commit time against the effective overlay, so conflicts yield the
normal `23505`/`40001` outcomes; PK-column `UPDATE` remains rejected by
the planner, and `INSERT … ON CONFLICT` on a keyed disk table inside an
explicit block is refused/publish-first rather than staged (use plain
`INSERT` or commit first).

DDL (`CREATE`/`DROP`/`ALTER`/`RENAME TABLE`, `SEAL`, `COMPRESS`,
`VACUUM`, …) cannot stage yet — it restructures committed state (Phase
2 transactional DDL is still open) — so inside a block it **runs
immediately, in statement order**, under two loudness rules rather than
being refused:

1. any staged rows are **published first** (committed through the
   ordinary path, visible to other sessions from that moment), with a
   WARNING, so a dependent UPDATE/DELETE sees exactly the rows the
   block had written; then
2. the statement itself executes at once, with a WARNING that it is
   **not covered by this transaction**.

Each such effect is recorded for the block. A later `ROLLBACK` — or a
`COMMIT` of a failed block (§1.3) — repeats a WARNING listing precisely
which changes remain applied; a successful `COMMIT` needs no recap.
`ALTER TABLE` deserves a specific note: it bumps the table's
`schema_version`, and staged rows record the version they were built
against. Because publish-first empties the buffer before the ALTER
runs, rows staged *after* the same session's ALTER record the new
version and commit normally (in every mode — the COPY frontend
captures the handle's current version when the commit transaction is
created). A *concurrent* ALTER by another session leaves a version
mismatch instead: further staging and the COMMIT fail with `40001`
and the block's staged rows are discarded, never landed against the
wrong schema.
The statements are never silently swallowed and `ROLLBACK` never lies:
what remains is exactly what was warned about. Only DDL remains on this
immediate path (Phase 2 would require staging schema state and a
multi-effect schema commit marker); transactional DML on both in-memory
and disk tables is covered by the shadow table / disk overlay and the
single `TxDmlCommit` marker.

**Role catalog DDL (round 10).** Catalog-mutating role DDL —
`CREATE`/`ALTER`/`DROP ROLE` (and `USER`), `CREATE`/`DROP SEQUENCE`,
`ALTER DEFAULT PRIVILEGES`, `GRANT`, `REVOKE`, and `ALTER … OWNER TO` —
lives in the role catalog, which commits immediately and cannot stage.
Inside an explicit block these statements therefore follow the same
publish-first rule as table DDL above: staged rows are published first,
a WARNING states the DDL “was applied immediately and is not covered by
this transaction”, and the effect is recorded for the `ROLLBACK` /
failed-`COMMIT` recap. They are **not** silently rolled back and **not**
refused (PostgreSQL rolls them back; esuyo warns loudly instead — see
`docs/roles10.md` and `role_ddl_in_block_warns_and_survives_rollback`).
Rows staged *after* the DDL still roll back normally; a savepoint
rollback never unpublishes the DDL. `SET`/`RESET ROLE` are session-local
state, not catalog DDL, and keep their existing handling.

**Driver experience (autocommit off).** Python drivers (psycopg and
friends) open a block implicitly on first statement. The ordinary
script — create two tables, insert into both, select them back,
delete, update, `commit()` — runs unchanged: INSERTs, UPDATEs,
DELETEs and TRUNCATE execute against the session shadow/disk overlay
and stay invisible outside until commit; selects see the session's own
rows; only DDL still applies immediately with WARNINGs (watch the
connection's notice handler). `rollback()` genuinely discards every
in-memory shadow change, disk overlay change and still-staged row on
every table; a failed block's `commit()` discards everything and
answers `ROLLBACK`. `scripts/psycopg_tx_check.py` runs the literal
psycopg3 form of this script (commit, rollback, and error variants) and
is part of the test evidence.

### 1.6 Bounds

Staged bytes are bounded by the query memory limit
(`esuyo_query_memory_limit`, server flag / `SET`, engine default
half of RAM): the INSERT that would exceed it fails with SQLSTATE
`53200`, stages nothing, and puts the block in the failed state.
In-memory shadow tables count their estimated partition bytes in the
same bound: creating a shadow that would exceed it fails before the
statement, and any shadow DML that grows past it is restored to its
pre-statement image and fails `53200` (statement-atomic). COPY FROM
has the same bound, checked per chunk flush against buffer +
already-staged bytes, so a huge in-block COPY fails at CopyDone with
`53200` and stages nothing from that COPY. The COPY
handler resolves the effective limit at COPY start (session `SET`
wins over the server flag), because the COPY data path runs without
the statement memory guard installed — the same resolved bound
governs `INSERT`, `INSERT … SELECT`, executemany and pipelined
statements staging into the block. The bound
is on the retained estimate (fixed-width columns exact, text/numeric
cells estimated with per-cell overhead). `0` disables it, as for
query memory generally. Statement timeouts/cancels apply to
`COMMIT`'s land/publish phase cooperatively, as for COPY.

Serial sequences are **not** transactional (as in PostgreSQL):
values allocated by staged INSERTs are consumed even on rollback;
the durable high-water only ever moves forward. Symbols interned
for an `INSERT … RETURNING` inside a block stay in the dictionary
even if the block rolls back (ids remain unused; the dictionary is
append-only by design).

### 1.7 Autocommit is untouched

Outside an explicit block every statement takes exactly its previous
path — fast INSERT, deferred executemany coalescing, direct append —
with one added relaxed-atomic load (`explicit_tx_any_active`)
guarding the staging hooks, true only while some session is inside
`BEGIN`. Inside a block, pipelined/deferred executemany batches are
denied the coalesced multi-execute writer (which bypasses session
staging) and run through the plain per-execute path instead, so
every execute stages. `scripts/small_insert_bench.py` standalone
numbers before and after are in the task report; they are unchanged
within noise (the branch measured before/after on the shared bench
host).

## 2. Replication, Raft, and log compatibility

In-memory staged inserts still drive `CopyTxState` with purpose
`Copy`: the log gains ordinary `TxBegin` / `TxChunk` / `TxCommit`
records (batch sync / ack-mode / Raft propose rules unchanged,
including the leader checks at `CopyTxState::new` — a follower's
`COMMIT` fails `25006` and its block has already ended, nothing
published). Followers apply them through the existing TX apply
path; a diverged follower fences/resyncs exactly as for COPY.

**Disk DML uses WAL kind 38 (`TxDmlCommit`).** Registered in
`docs/WAL-KINDS.md`; the record is a single framed payload carrying
every table's `TxDmlTableCommit` (deleted ranges/tombstones, updated
typed column patches, and staged insert partitions). Manual WAL logs
and applies it with the write barrier, replication write lock and
ack-mode; Raft wraps it in one `propose_blocking` entry behind the
write gate, pipeline barrier and `wait_applied_through_log`.
`Engine::apply_tx_dml_commit` is shared by leader apply, follower
apply and standalone journal recovery, so all paths publish tombstones,
update patches and inserts atomically and rebuild keyed PK indexes.
Old binaries refuse unknown kind 38 as `CorruptLog` rather than
silently misapplying a transaction; this build replays old logs
unchanged. Staged rows occupy no log positions until `COMMIT`, so a
long-open block does not block follower apply progress.

**Multi-table decision.** A block staging several in-memory tables
lands one per-table transaction per table, then commits them behind a
single decision (`commit_copy_txs` in `src/sql/exec.rs`):

- *Manual WAL / Raft:* every table's `TxCommit` is wrapped in one
  `Batch` record — one log frame, one Raft entry — so followers
  apply the decision atomically at a single log position. Schema
  version, table existence, and closed-partition state for *all*
  tables are prechecked under the write barrier/gates before the
  record is written, so a follower never publishes one table and
  discards another.
- *Standalone:* a group decision in `.tx/`: an intent file
  (`txg-<gid>`, listing every txid) is fsynced before any per-table
  journal COMMIT; after all journal COMMITs are durable a decided
  file (`txg-<gid>.decided`) is fsynced; only then are tables merged
  and published. Recovery (`recover_copy_journals`) rolls grouped
  journals forward only if the decided file exists — a crash before
  it discards every grouped journal even if some carry COMMIT, and
  a crash after it redoes all of them. Ungrouped (COPY) journals are
  unchanged. A post-decision apply failure bans writes and retains
  the journals + group files for recovery redo.

**Older versions:** for in-memory-only staged inserts a binary older
than this change replays a transaction commit identically to a COPY
commit — the records are the COPY frontend's (`Batch` already existed).
A log containing disk `TxDmlCommit` (kind 38) is refused by old
binaries rather than misapplied (the registry in `docs/WAL-KINDS.md`
is the upgrade gate). Conversely this build replays old COPY logs and
old `Batch` records unchanged. Standalone disk commits use a durable
per-transaction journal (`.tx/txdml-<txid>`, fsynced) recovered at
startup; manual WAL and Raft use the kind-38 record with the existing
sync/ack/apply rules. There is no `TxBegin` anchoring an open block
for disk DML, so long-open disk blocks do not hold back follower apply
progress.

Manual replication and Raft blocked-watermark behaviour is
inherited: staged rows occupy no log positions until `COMMIT`, so a
long-open block never blocks follower apply progress; long-lived
followers are not held behind an open block the way an in-flight
COPY's `TxBegin` anchors `blocked_before`. The commit itself is one
COPY transaction per table, decided together for in-memory tables, or
one `TxDmlCommit` record for disk tables.

**In-memory shadow commit is currently node-local.** Publishing a
shadow into a live in-memory handle does not yet emit a WAL/journal
record or a follower/Raft apply; in-memory tables are not durable across
restart, and a replicated in-memory table's UPDATE/DELETE block will
not converge on followers in this phase. Disk `TxDmlCommit` is
replicated and recovered as above.

## 3. Limitations

1. **`COPY … TO STDOUT` / `SUBSCRIBE` by the owning session while
   rows are staged/shadowed/overlaid** fails `0A000` (§1.2) — those
   streams serve committed state only. Commit first, then copy out.
2. **DDL inside a block is still immediate** (Phase 2 open;
   `CREATE`/`DROP`/`ALTER`/`RENAME TABLE`, `SEAL`, `COMPRESS`,
   `VACUUM`, … — §1.5): warned at execution and recapped at `ROLLBACK`
   / failed `COMMIT`. Staged/shadow/overlay rows published in front of
   them become visible to other sessions at that point. DML on both
   in-memory (shadow table) and disk (overlay + `TxDmlCommit`) tables
   is transactional.
3. **In-memory shadow changes are not replicated/WAL-logged** in this
   phase (§2): a COMMIT is node-local and lost on restart (as for
   in-memory tables generally). Disk-table `TxDmlCommit` (kind 38) is
   WAL-logged, replicated and Raft-applied.
4. **Conflict policy**: in-memory shadow commits are optimistic and
   fail the whole block with `40001` on any concurrent committed change.
   Disk DML takes table-granularity write locks held to block end (a
   second writer touching a locked table waits and rechecks after
   commit/rollback; INSERT-only transactions keep flowing), with
   commit-time PK/UNIQUE revalidation producing `23505` or `40001`.
   PK-column `UPDATE` is rejected by the planner, and
   `INSERT … ON CONFLICT` on a keyed disk table inside a block is
   refused/publish-first rather than staged.
5. Embedded (non-pgwire) callers have no explicit blocks: `Engine::
   execute` stays autocommit. Blocks exist per pgwire connection.
6. **COPY into keyed tables** is still refused (`0A000`,
   pre-existing limitation); use `INSERT … ON CONFLICT`. COPY TO by a
   session with staged/overlay changes is refused (§1.2).
7. **Unique enforcement is deferred to `COMMIT` inside a block**
   (found by the 2026-12-17 differential proof, `scripts/txdml_proof/`):
   a staged `INSERT` duplicating a PK or a UNIQUE-index key succeeds
   as a statement and the whole block fails `COMMIT` with `23505`
   (nothing published). PostgreSQL raises `23505` at the `INSERT` and
   the block enters the failed state, from which `ROLLBACK TO
   SAVEPOINT` can resume the outer transaction; here the block is
   lost instead. Final committed contents agree in both. Known
   deviation from the PostgreSQL 18 behaviour the owner asked for;
   statement-time checking against the effective overlay is the fix
   when it is scheduled.
8. **Staged `TRUNCATE` does not exclude readers.** PostgreSQL takes
   an `AccessExclusive` lock, so concurrent readers block until the
   block ends; esuyo readers keep seeing the committed rows (correct
   visibility, no lock wait). Writers are still serialized by the
   table-granularity locks / commit-time generation checks.
9. **Same-session `UPDATE`-then-`TRUNCATE` of one table in a block**
   fails `COMMIT` with retryable `40001` (the `UPDATE`'s recorded
   touch sees the truncate's layout-generation bump), where
   PostgreSQL commits the truncated state. Prefer
   truncate-then-write, or split the block. (First recorded in
   `docs/merge-txdml.md`.)
10. **Isolation level selection is cosmetic.** The level actually
    provided is read committed (§1.2, with the snapshot-isolated
    shadow exception). `SET TRANSACTION ISOLATION LEVEL …` is
    remembered so `SHOW transaction_isolation` reports it back, but
    `SERIALIZABLE` / `REPEATABLE READ` do not change execution:
    no serialization-failure (`40001`) detection beyond the
    optimistic shadow/touch checks above is promised for them.

## 4. Crash matrix

| Point | Outcome |
|---|---|
| Crash/disconnect while staged, before COMMIT | Block gone; nothing landed; zero rows anywhere |
| Crash during COMMIT land (pre-marker) | COPY-substrate recovery discards staging; zero rows |
| Crash before `TxDmlCommit` journal/WAL is durable (standalone journal write, WAL append, Raft propose) | Nothing applied; recovery ignores absent/partial journal; zero disk changes on every node (200-round kill -9 harness) |
| Crash after `TxDmlCommit` durable, before/after apply | Recovery replays the kind-38 record / `.tx/txdml-<txid>` through `apply_tx_dml_commit`; all changes present, all-or-nothing across tables |
| Crash after commit marker durable | Recovery redoes publish; all rows, on every node |
| Crash mid multi-table COMMIT land (pre-decision) | Standalone: grouped journals discarded even if COMMITted; WAL: no `Batch` record, nothing applies; zero rows on every table |
| Crash after multi-table decision (post-marker / decided file / `TxDmlCommit`) | Recovery redoes every table; all rows, on every node |
| Crash after publish, before client reply | Rows present; client cannot know — re-read before retry (same ambiguity as COPY commit) |
| ROLLBACK / ROLLBACK TO on a live server | Buffer dropped/truncated in memory; in-memory shadows and disk overlays dropped/restored; no log records (immediate DDL remains, with a WARNING recap) |
| COMMIT of a failed block | Whole buffer, shadows and disk overlays discarded, tag `ROLLBACK` (§1.3) |
| Concurrent committed change to a shadowed in-memory table | Optimistic precheck fails `COMMIT` with `40001`, whole block discarded, live rows untouched |
| Concurrent writer touching disk rows staged by another block | Second writer waits on the table-granularity lock, rechecks after commit/rollback; commit-time PK/UNIQUE revalidation yields `23505`/`40001`; INSERT-only tx flows |
| Oversize / refused statement (e.g. COPY TO while staged) | Statement error + failed state; shadow/overlay DML restored to pre-statement image; buffer holds only earlier successful statements |
| Crash after in-memory shadow COMMIT | Node-local memory publish only; no WAL record and in-memory tables do not survive restart (§2, §3) |

## 5. Tests

- `tests/transactions_pg.rs`: two-connection visibility (staged rows
  invisible, atomic appearance at COMMIT across two day partitions
  and across two tables), rollback, error → `25P02` → rollback,
  failed-block COMMIT discards everything and tags `ROLLBACK`,
  savepoint rollback/release (incl. unknown savepoint `3B001`),
  in-memory UPDATE/DELETE transactional commit/rollback and savepoint
  restore, read-your-own-writes across UPDATE/DELETE/INSERT…SELECT,
  concurrent INSERT isolation + commit conflict `40001`, DDL inside a
  block still executing in order with WARNINGs and publish-first
  semantics, ROLLBACK recap of immediate DDL effects, COPY FROM
  in a block (commit, rollback, failed-COPY discards only its rows,
  second-table COPY committing atomically with the first),
  read-your-own-writes (scans, aggregates, joins, staged-only
  symbols, insert-select sources) vs the one remaining `COPY TO`
  refusal, memory bound (`53200`, nothing staged),
  disconnect-mid-block rollback, server restart/crash between
  staging and commit (nothing, either table) and after commit
  (rows), extended-protocol visibility + Describe types, and the
  autocommit-off driver script end to end (create two tables,
  insert into both, select, delete, update, commit; rollback and
  error variants).
- `scripts/psycopg_tx_check.py`: the same autocommit-off script
  driven by a real psycopg3 connection (notice handler asserts the
  WARNINGs), commit/rollback/error variants.
- Engine unit tests in `src/sql/explicit_tx.rs`: staging invisibility,
  commit publish, savepoint truncation, bound, multi-table staging.
- Journal-group recovery unit test in `src/partition.rs`:
  undecided groups discard even COMMITted journals; decided groups
  roll every journal forward.
- Replication: `tests/transactions_repl.rs` (manual WAL and Raft:
  leader/replica/cluster see single- and multi-table blocks only at
  the commit marker, converge atomically after; disk `TxDmlCommit`
  kind-38 replication/apply tests); subscriber visibility is covered in
  `tests/transactions_pg.rs` (COPY SUBSCRIBE sees nothing before
  COMMIT, the tick after).
- Disk transactional DML tests in `tests/transactions_pg.rs`
  (`disk_tx_dml_*`): invisible staged UPDATE/DELETE/TRUNCATE/INSERT,
  read-your-own-writes, rollback/savepoint restore, atomic multi-table
  commit, PK/UNIQUE revalidation, second-writer wait + INSERT-only flow,
  standalone journal recovery, and TRUNCATE commit/rollback preserving
  or rebuilding the PK index.
- Proof harnesses in `scripts/txdml/`:
  `diff.py` (2000 differential scenarios vs PostgreSQL 18.7,
  including restarts), `stress.py` (concurrency model + wait/flow),
  `kill9.py` (200 kill -9 rounds across commit steps, all-or-nothing),
  `raft.py` (real 3-node Raft leader election, pre-commit invisibility,
  commit/rollback, duplicate PK, follower catch-up, leader failover),
  `copy_truncate.py` (COPY/TRUNCATE differential incl. keyed PK index),
  `perf_ab.py` (autocommit + INSERT-only tx A/B, <2% regression gate).
- Second-round proofs in `scripts/txdml_proof/` (2026-12-17, against
  merged main): `diff2.py` (2000 fresh-seed scenarios over keyed +
  unkeyed + unique-index tables incl. in-tx TRUNCATE vs PostgreSQL
  18.7 — 0 unexplained differences; deviations in §3 items 7–9),
  `kill9_proof.py` (200 cycles × staged/during-commit/after-commit),
  `raft_proof.py` (30 rounds: commit-through-leader identity, leader
  kill during COMMIT, follower restart catch-up, lagging follower
  under live tx load), `concurrency_proof.py` (same-row race
  classification vs PostgreSQL — wait + re-evaluate matches; races
  vs INSERT/COPY/SEAL/VACUUM/ALTER/DROP; 16-session mixed load with
  watchdog). Result JSONs are copied to
  `scripts/txdml_proof/results/`.
