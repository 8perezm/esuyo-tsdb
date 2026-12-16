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
- Open-transaction staging files follow the snapshot `open_tx`
  rules; an uncommitted COPY publishes nothing.
- The phase-2 copy holds only the seal-publish guard + catalog
  read guard, so writers keep running. `SnapshotCopyOptions` adds
  rate pacing (MiB/s), a progress callback, and cooperative
  cancellation around the identical copy loop.

The snapshot tree is then shipped as a **v2 backup manifest**
(additive on v1; v1 offline backups still verify/restore):
`wal_seq`, `term`, `kind`, per-table logical stats (row count +
CRC32C over sorted text rows, computed from a static open of the
staging tree), and per-file size/CRC/source-mtime entries.
Sizes/CRCs are recomputed from the shipped staging bytes. The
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

`esuyo-server admin backup --online <dest>` is a thin client over
that statement (`tokio-postgres`, now a server-feature runtime
dependency). Progress callbacks exist in the library API but are
not streamed over the wire; the CLI prints the final result row.

### Incremental backups

A child backup references (does not copy) every file that is
unchanged since its parent: same size, same CRC, and same recorded
source mtime. Everything else is copied. The child manifest stores
`incr_from <absolute parent path> <parent manifest CRC>`; restore
and verify resolve the chain root→leaf, refusing loudly on a
missing parent, parent CRC mismatch, a referenced file the chain
does not hold with the recorded size/CRC, or a cycle. A
sibling-relocation fallback (same directory name next to the child)
tolerates moving a whole backup set, still CRC-checked.

### Phase 2: WAL archiving and PITR

`--archive-wal <dir>` runs a background archiver thread in
`esuyo-server` copying WAL segments (tmp+rename; the active
segment is re-copied as it grows). `restore --until <wal_seq>
--wal-dir <archive>` restores an online base backup and replays
records `base_seq+1 ..= until_seq` through the normal replication
apply path (`Engine::apply_log_record`) on a temporary replica
scaffolding, then removes the scaffolding so the result opens as a
plain data directory. Replay stops exactly at the seq boundary;
transaction atomicity is inherited from the apply path (a
transaction whose commit record is past the cut is not published).
An archive gap refuses loudly and removes the partial tree.

**Not delivered:** the timestamp form of `--until`. WAL records
carry no wall-clock commit timestamp, so only numeric seq targets
are accepted; the CLI says so instead of guessing. Also not
delivered: backup encryption, and progress streaming over the wire.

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
seq is the backup's `wal_seq` and normal snapshot/WAL catch-up
converges it. Never run the restored copy beside its still-live
original (shared identity/lineage).

## Verification status (honest)

Covered by `tests/backup_online.rs` (10 tests: online backup vs
the WAL-prefix oracle under concurrent writers; quiesced prefix
equality incl. DELETE/SEAL/UPDATE; incremental chain restore +
broken-chain refusal; manifest-less (killed) backup refusal; deep
verify pass + tampered-data refusal; PITR to base/after seqs incl.
UPDATE/DELETE replay and gap refusal; restored-backup +
WAL-tail-replay convergence; SQL `BACKUP TO` happy path, syntax
refusals, in-memory refusal, rate-limited backup, and BACKUP over
the extended protocol). Gates run on Linux: `cargo fmt --check`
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
