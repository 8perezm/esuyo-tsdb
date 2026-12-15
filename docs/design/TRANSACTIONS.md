# Real transactions for writes (`BEGIN` … `COMMIT` / `ROLLBACK`)

Status: **IMPLEMENTED** (single-table write blocks; see Limitations).
This note is the contract the code follows. It builds on the
atomic-COPY substrate (`docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md`,
`docs/INGEST.md`): one durable commit marker decides publish-vs-discard,
then a single in-memory publish makes the change visible everywhere at
once.

**The one-sentence design:** inside an explicit block, `INSERT` and
`COPY FROM` rows are *staged in memory* in the owning session's buffer —
invisible to every other session, unwritten to disk or log — and
`COMMIT` publishes the whole buffer through the existing COPY
transaction machinery (`TxBegin`/`TxChunk`/`TxCommit`), so all modes
(standalone journal, manual WAL replication, Raft) inherit its
all-or-nothing publish, crash recovery, and follower convergence.
`ROLLBACK`, a dropped connection, or a crash before `COMMIT` discards
the buffer; nothing was ever landed, so there is nothing to undo.

---

## 1. Semantics

### 1.1 Visibility and atomicity

- Inside `BEGIN` … `COMMIT`, staged rows are invisible to all other
  sessions until the commit marker applies. At `COMMIT` they appear
  all at once, across every day partition touched, on every node:
  the publish is the COPY substrate's single
  `publish_visible_batch` per table, driven by one `TxCommit` record.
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

One deliberate deviation from PostgreSQL, in the direction of
loudness rather than wrongness: **a session does not see its own
staged rows in its queries.** Merging pending rows into an arbitrary
`SELECT` (aggregates, joins, windows) cannot be done correctly by
bolting them onto a result set, so while the block holds staged rows
the following fail with SQLSTATE `0A000` and a clear message,
*never* a silently-incomplete answer:

- any `SELECT` (simple or extended protocol, including streamed
  shapes and data-modifying statements that read first), and
- `COPY … TO STDOUT` by the same session (including `SUBSCRIBE`).

Reads in a block with an empty buffer behave exactly as autocommit
reads. `INSERT … RETURNING` is unaffected: it returns the statement's
own rows from the builder capture. `INSERT … SELECT` inside a block
is refused (`0A000`), since its source would read committed state
only and could silently omit staged rows when the source is the
staged table.

Other sessions are unaffected: a subscriber (`COPY … SUBSCRIBE`)
receives rows only at their commit marker, as with COPY today — a
staged row produces no tick until `COMMIT` publishes it.

### 1.3 Failed blocks (25P02)

A statement error inside a block (type error, refused statement,
staging-bound exceeded, failed COPY, …) puts the block in the
PostgreSQL failed state: every further statement is rejected with
SQLSTATE `25P02` (“current transaction is aborted…”) until
`ROLLBACK`, or `ROLLBACK TO SAVEPOINT` when a savepoint was taken
before the error. `COMMIT` of a failed block is **not** special-cased
to PostgreSQL's silent-rollback-and-succeed: the staged rows were
still publishable only if the failing statement staged nothing —
by construction a failed statement stages nothing (INSERT builds its
partitions before merging; COPY merges only at a successful
CopyDone) — so `COMMIT` after an error publishes the rows staged by
*successful* earlier statements and reports any failure. Clients
that follow the usual “any error ⇒ rollback” pattern get exactly
PostgreSQL's outcome (nothing applied); clients that `COMMIT` after
an error get the successful prefix — documented here because it
differs from PostgreSQL, where `COMMIT` of an aborted block rolls
back. (The aborted state itself, and `ROLLBACK TO` clearing it,
match PostgreSQL.)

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

### 1.5 What is refused inside a block, and why

`UPDATE`, `DELETE`, and all DDL (`CREATE`/`DROP`/`ALTER`/`RENAME
TABLE`, `SEAL`, `COMPRESS`, `VACUUM`, `INSERT … SELECT`) are refused
inside an explicit block with SQLSTATE `0A000` and a message saying
the statement would apply immediately and could not be rolled back.
Making them transactional would require staging tombstone/patch
state alongside the append buffer and a multi-effect commit marker;
the previous behaviour — apply now, let `ROLLBACK` lie — is the one
unacceptable option. These statements keep working unchanged in
autocommit mode.

**Driver experience (autocommit off).** Python drivers (psycopg and
friends) open a block implicitly on first statement. Consequences,
all loud rather than wrong:

- `INSERT` / `COPY FROM` batches now genuinely roll back on
  `rollback()` — the guarantee users always believed they had.
- Code that issues `UPDATE`/`DELETE`/DDL (or reads the table it just
  inserted into) inside the implicit block now errors (`0A000`) and
  the block enters the failed state; callers must `commit()` /
  `rollback()` and retry in autocommit, or `set autocommit` after
  opening. This is a behaviour change from the fake-transaction era,
  where such code “worked” but rollback silently did nothing.
  Migration note: to keep old code running, either use
  `autocommit=True` (writes apply per statement, as before) or end
  the implicit block before `UPDATE`/`DELETE`/DDL/read-back.

### 1.6 Bounds

Staged bytes are bounded by the query memory limit
(`esuyo_query_memory_limit`, server flag / `SET`, engine default
half of RAM): the INSERT that would exceed it fails with SQLSTATE
`53200`, stages nothing, and puts the block in the failed state.
COPY FROM has the same bound, checked per chunk flush against
buffer + already-staged bytes, so a huge in-block COPY fails at
CopyDone with `53200` and stages nothing from that COPY. The bound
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

**Older versions:** a binary older than this change replays a
transaction commit identically to a COPY commit — the records are
byte-for-byte the COPY frontend's. Nothing new is introduced that an
old reader would meet as `CorruptLog`. Conversely this build replays
old COPY logs unchanged. The behaviour difference is purely
*when* records are written (at `COMMIT`, not per statement).

Manual replication and Raft blocked-watermark behaviour is
inherited: staged rows occupy no log positions until `COMMIT`, so a
long-open block never blocks follower apply progress; long-lived
followers are not held behind an open block the way an in-flight
COPY's `TxBegin` anchors `blocked_before`. The commit itself is one
COPY transaction's worth of records.

## 3. Limitations and the multi-table follow-up

1. **One table per block.** A block stages writes for a single
   table — the first one written. Writing a second table (INSERT or
   COPY) is refused (`0A000`) at the offending statement; the block
   enters the failed state. Day partitions within the table are
   fully supported (one `TxCommit` over all partitions).
   *Why:* the TX substrate's `StagingTx`/`TxBegin`/`TxCommit` are
   per-table records. True cross-table atomicity needs either a
   multi-table commit record carrying every table's partition list
   (new kinds, next free numbers after 26) with apply-side staging
   keyed by `(txid, table)`, or a decision record plus roll-forward
   over per-table transactions — both need changes in
   `repl/apply`, snapshot manifests, and the standalone journal,
   which were out of scope for landing correct single-table
   semantics first. The refusal (never a partial cross-table
   publish) is the safe interim. The engine-side buffer is already
   shaped for it: `ExplicitTxState.partitions` is per-table by
   construction today only because `table` is a scalar; widening it
   to `BTreeMap<String, …>` plus a `TxBegin` per table under one
   `Batch` decision record is the planned path.
2. **No read-your-own-writes** for arbitrary queries (§1.2).
3. **`INSERT … SELECT`, `UPDATE`, `DELETE`, DDL refused** (§1.5).
4. **`COMMIT` after an error** publishes the successful prefix
   (§1.3) — differs from PostgreSQL; rollback-to-savepoint or full
   rollback is the way to discard.
5. Embedded (non-pgwire) callers have no explicit blocks: `Engine::
   execute` stays autocommit. Blocks exist per pgwire connection.

## 4. Crash matrix

| Point | Outcome |
|---|---|
| Crash/disconnect while staged, before COMMIT | Block gone; nothing landed; zero rows anywhere |
| Crash during COMMIT land (pre-marker) | COPY-substrate recovery discards staging; zero rows |
| Crash after commit marker durable | Recovery redoes publish; all rows, on every node |
| Crash after publish, before client reply | Rows present; client cannot know — re-read before retry (same ambiguity as COPY commit) |
| ROLLBACK / ROLLBACK TO on a live server | Buffer dropped/truncated in memory; no log records |
| Second table / oversize / refused statement | Statement error + failed state; buffer holds only earlier successful statements |

## 5. Tests

- `tests/transactions_pg.rs`: two-connection visibility (staged row
  invisible, atomic appearance at COMMIT across two day partitions),
  rollback, error → `25P02` → rollback, savepoint rollback/release
  (incl. unknown savepoint `3B001`), refused UPDATE/DELETE/DDL and
  INSERT…SELECT in a block, second-table refusal, COPY FROM in a
  block (commit, rollback, and failed-COPY discards only its rows),
  read-your-own-blocked error vs empty-block reads, memory bound
  (`53200`, nothing staged), disconnect-mid-block rollback, server
  restart between staging and commit (nothing) and after commit
  (rows), extended-protocol visibility + Describe types.
- Engine unit tests in `src/sql/explicit_tx.rs`: staging invisibility,
  commit publish, savepoint truncation, bound, second-table refusal.
- Replication: `tests/transactions_repl.rs` (manual WAL leader +
  replica see the block only at its commit marker, converge after)
  and a Raft variant when the cluster harness is available;
  subscriber visibility is covered in `tests/transactions_pg.rs`
  (COPY SUBSCRIBE sees nothing before COMMIT, the tick after).
