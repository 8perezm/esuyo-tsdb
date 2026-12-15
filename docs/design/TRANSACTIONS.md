# Real transactions for writes (`BEGIN` … `COMMIT` / `ROLLBACK`)

Status: **IMPLEMENTED**, including multi-table blocks (see
Limitations for the one remaining refusal).
This note is the contract the code follows. It builds on the
atomic-COPY substrate (`docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md`,
`docs/INGEST.md`): one durable commit marker decides publish-vs-discard,
then a single in-memory publish makes the change visible everywhere at
once.

**The one-sentence design:** inside an explicit block, `INSERT` and
`COPY FROM` rows are *staged in memory* in the owning session's buffer
(per table, across day partitions) — invisible to every other session,
unwritten to disk or log — and `COMMIT` publishes the whole buffer
through the existing COPY transaction machinery
(`TxBegin`/`TxChunk`/`TxCommit`), so all modes (standalone journal,
manual WAL replication, Raft) inherit its all-or-nothing publish,
crash recovery, and follower convergence. For a multi-table block
there is still exactly one decision: in WAL modes every table's
`TxCommit` rides in a single `Batch` record; in standalone mode a
journal group (intent file → per-table journal COMMITs → decided
marker) is the decision, and recovery rolls grouped journals forward
only when the decided marker is durable. `ROLLBACK`, a dropped
connection, or a crash before `COMMIT` discards the buffer; nothing
was ever landed, so there is nothing to undo.

---

## 1. Semantics

### 1.1 Visibility and atomicity

- Inside `BEGIN` … `COMMIT`, staged rows are invisible to all other
  sessions until the commit marker applies. At `COMMIT` they appear
  all at once, across every day partition and every table touched,
  on every node: the publish is the COPY substrate's single
  `publish_visible_batch` per table, driven by one decision (one
  `Batch` record in WAL modes; the journal-group decided marker in
  standalone mode). A block may stage several tables (INSERT and
  COPY FROM mixed); the commit is all-or-nothing across all of them.
- `ROLLBACK`, client disconnect at any point, and server crash before
  `COMMIT` discard the block. Because staging is memory-only, even a
  hard crash between staging and commit leaves no trace (no WAL
  records were written yet) — strictly stronger than the COPY
  frontend's land-then-commit, whose pre-marker crash needs recovery
  truncation.
- A crash *during* `COMMIT` lands in the COPY substrate's existing
  decision matrix: before the commit marker is durable nothing is
  published (recovery discards the staging); after it, recovery
  redoes the publish. The client sees either `COMMIT` or an error;
  a post-marker failure surfaces as an error with the outcome owned
  by recovery, exactly as a COPY commit failure does today.

### 1.2 Isolation level actually provided

**Read committed** for committed data — the level the server already
advertises (`transaction_isolation = read committed`). Every
statement sees the latest committed state at statement start (the
engine's per-statement visible-watermark snapshots), including data
committed by other sessions after this block began. There is no
repeatable-read snapshot for the block as a whole.

**A session reads its own staged rows.** Staged rows are appended to
the owning session's scans as an extra in-memory source (the generic
gather sites re-apply the statement's filters/aggregates/joins over
committed + staged data), so plain `SELECT`s, aggregates, joins,
`INSERT … SELECT` sources, and `UPDATE`/`DELETE` targets inside the
block all see them. Specialised fast paths (sample-by, latest-on,
streaming joins) decline to the generic engine path while the block
holds staged rows rather than answer from committed state alone;
symbols that exist only in staged rows are pre-interned so
symbol-partition pruning cannot hide them. The one remaining
refusal: `COPY … TO STDOUT` (and `SUBSCRIBE`) by this session while
rows are staged fails with SQLSTATE `0A000`, because those streams
serve committed state and cannot carry the overlay — refused loudly,
never a silently-incomplete answer. Reads in a block with an empty
buffer behave exactly as autocommit reads.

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

Correct, implemented against the in-memory buffer:

- `SAVEPOINT name` snapshots per-partition column lengths.
- `ROLLBACK TO [SAVEPOINT] name` truncates every partition back to
  the snapshot (partitions first staged after it are dropped) and
  destroys savepoints taken after it; the named savepoint survives,
  as in PostgreSQL. It also clears the failed state.
- `RELEASE [SAVEPOINT] name` destroys the named savepoint and every
  savepoint taken after it.
- Unknown names fail with SQLSTATE `3B001`
  (`invalid_savepoint_specification`) and put the block in the failed
  state. Reusing a name shadows the earlier savepoint; rollback and
  release address the most recent one. Unquoted names fold to lower
  case; quoted names keep their case.
- Savepoints cover only staged rows: after a publish-first immediate
  statement (§1.5) every savepoint snapshot is rebased to the now-empty
  buffer, so `ROLLBACK TO` discards rows staged after the publish but
  can never unpublish them.

### 1.5 Statements that run immediately inside a block

`INSERT … SELECT` is fully transactional (it stages; its sources read
committed + this session's staged rows, §1.2). `UPDATE`, `DELETE`, and
DDL (`CREATE`/`DROP`/`ALTER`/`RENAME TABLE`, `SEAL`, `COMPRESS`,
`VACUUM`, …) cannot stage — they patch or restructure committed state —
so inside a block they **run immediately, in statement order**, under
two loudness rules rather than being refused:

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
what remains is exactly what was warned about. Making UPDATE/DELETE/DDL
themselves transactional would require staging tombstone/patch state
alongside the append buffer and a multi-effect commit marker; until
then this is the contract, and it keeps ordinary autocommit-off driver
scripts (create, insert, select back, delete, update, commit) working
end to end.

**Driver experience (autocommit off).** Python drivers (psycopg and
friends) open a block implicitly on first statement. The ordinary
script — create two tables, insert into both, select them back,
delete, update, `commit()` — runs unchanged: inserts stage and are
invisible outside until commit, selects see the session's own rows,
and the DELETE/UPDATE/DDL apply immediately with WARNINGs (watch the
connection's notice handler). `rollback()` genuinely discards every
still-staged row on every table; a failed block's `commit()` discards
everything staged and answers `ROLLBACK`. `scripts/psycopg_tx_check.py`
runs the literal psycopg3 form of this script (commit, rollback, and
error variants) and is part of the test evidence.

### 1.6 Bounds

Staged bytes are bounded by the query memory limit
(`esuyo_query_memory_limit`, server flag / `SET`, engine default
half of RAM): the INSERT that would exceed it fails with SQLSTATE
`53200`, stages nothing, and puts the block in the failed state.
COPY FROM has the same bound, checked per chunk flush against
buffer + already-staged bytes, so a huge in-block COPY fails at
CopyDone with `53200` and stages nothing from that COPY. The COPY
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

No new record kinds. `COMMIT` drives `CopyTxState` with purpose
`Copy`: the log gains ordinary `TxBegin` / `TxChunk` / `TxCommit`
records (batch sync / ack-mode / Raft propose rules unchanged,
including the leader checks at `CopyTxState::new` — a follower's
`COMMIT` fails `25006` and its block has already ended, nothing
published). Followers apply them through the existing TX apply
path; a diverged follower fences/resyncs exactly as for COPY.

**Multi-table decision.** A block staging several tables lands one
per-table transaction per table, then commits them behind a single
decision (`commit_copy_txs` in `src/sql/exec.rs`):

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

**Older versions:** a binary older than this change replays a
transaction commit identically to a COPY commit — the records are
the COPY frontend's (`Batch` already existed). Nothing new is
introduced that an old reader would meet as `CorruptLog`.
Conversely this build replays old COPY logs unchanged. The
behaviour difference is purely *when* records are written (at
`COMMIT`, not per statement).

Manual replication and Raft blocked-watermark behaviour is
inherited: staged rows occupy no log positions until `COMMIT`, so a
long-open block never blocks follower apply progress; long-lived
followers are not held behind an open block the way an in-flight
COPY's `TxBegin` anchors `blocked_before`. The commit itself is one
COPY transaction per table, decided together.

## 3. Limitations

1. **`COPY … TO STDOUT` / `SUBSCRIBE` by the owning session while
   rows are staged** fails `0A000` (§1.2) — those streams serve
   committed state only. Commit first, then copy out.
2. **`UPDATE`/`DELETE`/DDL inside a block are immediate**, not
   transactional (§1.5): warned at execution and recapped at
   `ROLLBACK` / failed `COMMIT`. Staged rows published in front of
   them become visible to other sessions at that point (inherent to
   preserving statement order).
3. Embedded (non-pgwire) callers have no explicit blocks: `Engine::
   execute` stays autocommit. Blocks exist per pgwire connection.

## 4. Crash matrix

| Point | Outcome |
|---|---|
| Crash/disconnect while staged, before COMMIT | Block gone; nothing landed; zero rows anywhere |
| Crash during COMMIT land (pre-marker) | COPY-substrate recovery discards staging; zero rows |
| Crash after commit marker durable | Recovery redoes publish; all rows, on every node |
| Crash mid multi-table COMMIT land (pre-decision) | Standalone: grouped journals discarded even if COMMITted; WAL: no `Batch` record, nothing applies; zero rows on every table |
| Crash after multi-table decision (post-marker / decided file) | Recovery redoes every table; all rows, on every node |
| Crash after publish, before client reply | Rows present; client cannot know — re-read before retry (same ambiguity as COPY commit) |
| ROLLBACK / ROLLBACK TO on a live server | Buffer dropped/truncated in memory; no log records (immediate §1.5 effects remain, with a WARNING recap) |
| COMMIT of a failed block | Whole buffer discarded, tag `ROLLBACK` (§1.3) |
| Oversize / refused statement (e.g. COPY TO while staged) | Statement error + failed state; buffer holds only earlier successful statements |

## 5. Tests

- `tests/transactions_pg.rs`: two-connection visibility (staged rows
  invisible, atomic appearance at COMMIT across two day partitions
  and across two tables), rollback, error → `25P02` → rollback,
  failed-block COMMIT discards everything and tags `ROLLBACK`,
  savepoint rollback/release (incl. unknown savepoint `3B001`),
  UPDATE/DELETE/DDL inside a block executing in order with WARNINGs
  and publish-first semantics, `INSERT … SELECT` staging
  transactionally, ROLLBACK recap of immediate effects, COPY FROM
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
  the commit marker, converge atomically after); subscriber
  visibility is covered in `tests/transactions_pg.rs`
  (COPY SUBSCRIBE sees nothing before COMMIT, the tick after).
