# Online backup, incremental backup, and point-in-time recovery

Status: **implemented** on branch `feat/online-backup` (Phase 1 +
Phase 2 seq-form PITR). This document records the design, what
shipped, and — honestly — what did not.

## Problem

The offline backup path requires a stopped data directory: column
files are memory-mapped and appended in place, so copying a live
tree can tear across files (symbol dictionary vs column tail vs
schema) and produce a backup that passes its own CRCs yet mixes
states that never coexisted. Operators needed backups of a running
server (and, in a cluster, preferably of a follower) with a
well-defined cut position.

## Design

### One consistency mechanism

Online backup reuses the replication snapshot
(`src/repl/snapshot.rs::create_snapshot_opts`) as its only
consistency cut — there is no second copy path to drift:

- A brief fence (snapshot gate + repl write lock) yields the
  **blocked-durable applied seq** (`wal_seq`) and term. The seq
  never passes an open transaction's first chunk.
- Sealed partitions are immutable and are copied whole.
- Append-only column files are copied truncated to exactly their
  published visible row counts at the cut, so a tail appended
  after the fence can never leak in.
- For a *backup* (unlike a replication snapshot meant for replay),
  open-transaction staging is excluded entirely
  (`SnapshotCopyOptions::exclude_open_tx_staging`): the ship loop
  takes committed state only. Replication snapshots keep the
  `open_tx` rules; an uncommitted COPY publishes nothing either way.
  Superseded layout generations (non-live `gen-*` dirs at the cut)
  are likewise skipped by the backup ship loop instead of failing
  it — the snapshot-entry-vs-staging-tree mismatch behind the
  under-load and post-ALTER backup failures.
- The phase-2 copy holds only the seal-publish guard + catalog
  read guard, so writers keep running. `SnapshotCopyOptions` adds
  rate pacing (MiB/s), a progress callback, and cooperative
  cancellation around the identical copy loop.

The snapshot tree is then shipped as a **v3 backup manifest**
(additive on v2/v1; v1/v2 backups still verify/restore):
`wal_seq`, `term`, `kind`, the WAL lineage id, `base_crc` (payload
CRC32C of the record at `wal_seq`), source mode/node id, per-table
logical stats (row count +
CRC32C over sorted text rows, computed from a static open of the
staging tree), and per-file size/CRC/SHA-256/source-mtime entries.
Sizes/CRCs/SHA-256s are recomputed from the shipped staging bytes,
and plain verify/restore check the SHA-256 whenever recorded —
CRC32C alone is linearly patchable, so CRC-only integrity was not
enough on the default path. The tree is written `0700`/`0600`
regardless of umask (a backup is a full data copy), and concurrent
backups to one destination are serialised process-wide so a failing
sibling cannot delete a completed backup. The
manifest is written tmp+rename **last**: a killed backup has no
manifest and is refused as incomplete; a failed backup removes
everything it created.

### SQL surface and authorization

`BACKUP TO '<server-side dir>' [INCREMENTAL FROM '<parent>']
[RATE LIMIT <MiB/s>]` is parsed by the ts_syntax pre-parser (like
`VACUUM`), planned as `LogicalPlan::Backup`, and executed
**without** WAL logging or the replicate-write gate: it is a
node-local read of local files (it works on followers exactly like
on a leader). Over the wire, the pg layer authorizes it in
`handle_sql_inner` — the single funnel for the simple and extended
protocols — against the configured admin user (`42501` otherwise);
Describe (extended-protocol planning) returns the result columns
`(dest, wal_seq, term, files, bytes)` without executing. The
gateway classifies `BACKUP` as leader-bound `Write`, so backing up
*from a follower through a gateway* requires connecting to the
follower's pg listener directly (documented in OPERATIONS.md);
there is no backup-specific gateway routing.

`BACKUP` inside an explicit transaction block is refused with
SQLSTATE `25001` ("BACKUP cannot run inside a transaction block"),
checked in the SQL funnel before any publish-first staging flush
(and again in the executor as defence in depth) — a backup must
never ship staged rows a later `ROLLBACK` would erase. The refusal
error aborts the enclosing block, as any statement error does.

`esuyo-server admin backup --online <dest>` is a thin client over
that statement (`tokio-postgres`, now a server-feature runtime
dependency). Progress callbacks exist in the library API but are
not streamed over the wire; the CLI prints the final result row.

### Incremental backups

A child backup references (does not copy) every file that is
unchanged since its parent: same size, same CRC, same SHA-256
(where recorded), and same recorded source mtime. Everything else
is copied. The effective file set of a chain is exactly the **leaf**
manifest's files/dirs, with `reffile` entries resolved to the
nearest ancestor that holds them (size/CRC/SHA checked): files
that exist only in an ancestor — e.g. a dropped table's generation
between parent and child — are not materialised on restore. (The
previous root→leaf union overlay resurrected exactly those files.)
The child manifest stores
`incr_from <absolute parent path> <parent manifest CRC>`; restore
and verify resolve the chain, refusing loudly on a
missing parent, parent CRC mismatch, a referenced file the chain
does not hold with the recorded size/CRC, or a cycle. A
sibling-relocation fallback (same directory name next to the child)
tolerates moving a whole backup set, still CRC-checked.

### Phase 2: WAL archiving and PITR

`--archive-wal <dir>` runs a background archiver thread in
`esuyo-server` copying WAL segments (tmp+rename; the active
segment's *valid frame prefix* — complete, CRC-valid,
seq-contiguous frames — is re-copied on every cycle as it grows:
the active segment is preallocated, so length-based skipping
froze the archive at its first snapshot). Each copy is length-
and CRC-verified against the parsed prefix. The archiver records
the source timeline's lineage id in the archive
(`.esuyo-wal-lineage`). `restore --until <wal_seq>
--wal-dir <archive>` restores an online base backup and replays
records `base_seq+1 ..= until_seq` through the normal replication
apply path (`Engine::apply_log_record`) on a temporary replica
scaffolding, then removes the scaffolding WAL and leaves a plain
data directory whose seeded `.repl_state` is anchored at
`until_seq`. Replay stops exactly at the seq boundary;
transaction atomicity is inherited from the apply path (a
transaction whose commit record is past the cut is not published).
An archive gap refuses loudly and removes the partial tree.
PITR also refuses a **foreign timeline** before touching the
target: archive lineage ≠ base-backup lineage, or the archived
record at `base_seq` not matching the backup's `base_crc`, is a
hard refusal (either check is conclusive when present; a legacy
v2 base with neither replays unchecked — documented limitation).

**Not delivered:** the timestamp form of `--until`. WAL records
carry no wall-clock commit timestamp, so only numeric seq targets
are accepted; the CLI says so instead of guessing. Also not
delivered: backup encryption, progress streaming over the wire,
and client-disconnect cancellation — killing `admin backup
--online` does not stop the server-side backup (no wire-level
cancel sink exists in the pg layer for it); the backup completes
and lands valid, which operators must not mistake for an abort.

### Tiered storage

There is no tiered-storage policy/locations machinery in this
codebase (no `.tier-policy`/`.tier-locations` files are produced),
so there is nothing tier-specific to snapshot: the snapshot walk
copies whatever root files exist. If tiering lands later, its
files ride along under the same rules as other sealed files.

## Cluster restore runbook

See `docs/OPERATIONS.md` §2, "Restoring one cluster node from an
online backup": take an online backup (preferably from a
follower), stop only the broken node, restore into its directory,
start it with its normal replication flags; its persisted applied
seq is the backup's `wal_seq` (restore seeds `.repl_state` with
applied/synced = `wal_seq`, the snapshot base at the same seq, and
the source lineage — no copied mode/node lines) and normal
snapshot/WAL catch-up converges it. Never run the restored copy
beside its still-live original (shared identity/lineage).

**New Raft cluster from a backup:** restore into the first node's
directory and start the cluster (fresh or reused ids). Raft startup
recognizes the restored shape (empty WAL, applied == snapshot base,
no Raft meta coverage) and seeds the log base — WAL floor reset to
`wal_seq`, base LogId recorded purged/snapshot/snapshot_installed/
committed — before damaged-log reconciliation, so the restored
prefix reports as applied history, the node can win election over
empty peers, and followers behind the base converge by snapshot
install. Any other shape (existing log history or meta coverage)
is left to the normal startup paths.

Round-3 correction (the end-to-end behaviour above initially did
not hold): log-base seeding alone is insufficient to bootstrap.
Openraft reports a node carrying any log id as already initialized,
so the bootstrap `initialize()` is skipped on a restored node; with
no persisted membership it stays a voteless learner, never
campaigns, and no leader is ever elected. Seeding therefore also
persists the configured peer set as the voting membership at the
base LogId (exactly what `initialize()` would install) plus an
uncommitted vote for the restored node in the backup term; normal
election then takes over at `term + 1`. The manual-mode analogue:
a restored/snapshot-installed tree has an empty WAL (next seq 1)
with `applied_seq` at its snapshot base, so leader tail records
failed `append_at` as a permanent log gap; manual startup now
resets the empty WAL's floor to the snapshot base for exactly that
shape, mirroring the Raft seeding. A corrupt source is likewise no
longer shipped silently: both backup paths verify column files
against their `.checksums` sidecars and refuse unless explicitly
allow-corrupt, in which case the manifest marks the files
(`source_corrupt` lines) and verify/restore refuse by default.

## Verification status (honest)

Covered by `tests/backup_online.rs` (21 tests: online backup vs
the WAL-prefix oracle under concurrent writers; quiesced prefix
equality incl. DELETE/SEAL/UPDATE; incremental chain restore +
broken-chain refusal; manifest-less (killed) backup refusal; deep
verify pass + tampered-data refusal; PITR to base/after seqs incl.
UPDATE/DELETE replay and gap refusal; restored-backup +
WAL-tail-replay convergence; SQL `BACKUP TO` happy path, syntax
refusals, in-memory refusal, rate-limited backup, and BACKUP over
the extended protocol; plus the review-fix regressions: clustered
ALTER then backup, DROP+CREATE incremental non-resurrection,
BEGIN…BACKUP refusal (25001, both variants), mixed-load backup
loop, archiver active-prefix growth with PITR at every seq,
foreign-timeline PITR refusal, concurrent same-destination
backups, CRC-collision tamper caught by plain verify, seeded
restored `applied_seq`, orphan-staging sweep, and tightened
backup modes). Raft log-base seeding from a restored backup is
covered by a unit test in `src/repl/raft.rs`. Gates run on Linux: `cargo fmt --check`
clean; `cargo clippy --all-features --all-targets -- -D warnings`
clean; full `cargo test --all-features --no-fail-fast` green
(549 lib unit tests + all integration binaries, incl.
`backup_online` 10/10, `backup_offline` 4/4, `backup_snapshot`
7/7). One unrelated flake was observed and re-verified green:
`indexes::drop_table_removes_its_indexes` failed once under heavy
machine load (`DROP TABLE`: directory not empty) and passed on
immediate rerun and in the full green run; neither that test nor
`src/sql/catalog.rs` was touched by this branch.

Not covered by automated tests here (proof obligations, to be run
separately and reported as-is): 100-round under-load oracle loops,
kill −9 of server/backup client mid-backup, disk-full (RLIMIT)
during backup, backup racing tier MOVE/VACUUM publishes beyond the
snapshot tests, insert-latency p50/p99/max during a large backup,
A/B/A/B binary regression measurement, 10k-partition directory
listing cost, and a live 3-node cluster rebuild. The snapshot
mechanism's own under-load/kill coverage in
`tests/backup_snapshot.rs` is the existing evidence base for the
cut; the backup layer adds manifest/chain/PITR proofs on top.
