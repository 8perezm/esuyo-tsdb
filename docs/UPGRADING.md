# Upgrading and mixed versions

This file is the operational contract for moving a database across builds.
It is a **stop-all upgrade**: every node that shares data or a replication
stream must run the same build. There is no rolling upgrade and no downgrade.

## What changed between the two builds used for the compatibility check

| | earlier build (`e256738`, "merge subscription hardening") | this build |
|---|---|---|
| Replication protocol (`PROTO_VERSION`) | 4 | **5** |
| WAL record kinds | 1–19 | 1–22 (adds 20 compress, 21 vacuum, 22 update) |
| `.schema` format marker | absent (v1) | `ESUYO-FORMAT-2-REQUIRES-V2-OR-NEWER` (disk format v2) |

Two guards make a mixed-version deployment fail closed:

1. **On-disk format marker.** Every `.schema` file this build writes starts
   with a `ESUYO-FORMAT-<n>` line. This build reads a directory without a
   marker as format 1 and refuses any marker greater than 2 with
   `unsupported on-disk format: version <n> ... upgrade all binaries`.
   The marker deliberately has no `:` or `#`: an older binary, which has no
   marker parser, rejects the `.schema` line outright and skips/refuses the
   table instead of reading a generation whose UPDATE overlay, compression
   or vacuum it cannot see. (Before this marker, an old binary opened a new
   UPDATE directory and silently returned the **pre-UPDATE** values — the
   exact silent-corruption case this guard exists to prevent.)
2. **Replication handshake.** Challenge advertises `PROTO_VERSION`. A peer
   on any other version is refused with
   `unsupported replication protocol version ... stop-all upgrade: upgrade
   every node together`, before any WAL frame is exchanged. The same
   Challenge/Hello/Welcome handshake is used by manual replication, the
   admin protocol and Raft RPCs. Independently, a record that cannot be
   decoded still poisons the follower and ends the session
   (`cannot decode a replication record ... mixed-version replication is
   unsupported`); that is the last line of defence if versions ever match
   while a payload does not.

Verified on the Linux test node with the real `e256738` and current
binaries: an old data directory + WAL opens in the new build with identical
query answers and the new build keeps writing to it; an old binary opening
a new directory is refused; an old follower joining a new leader, a new
follower joining an old leader, and an old node joining a new Raft cluster
are all refused with no data copied and no divergence.

One purely additive on-disk change rides along and needs no migration:
raw partition generations gain a `.checksums` sidecar (per-column-file
length + CRC32C, trailer-CRC'd) used to detect silent bit rot in
checkpointed data (`docs/OPERATIONS.md` §6.3). An older directory has
no sidecars and opens unverified; sidecars appear at the next
checkpoint, generation publish, or deferred sync. There is **no**
disk-format-version bump for this: the sidecar is a new sibling file,
never referenced by `.schema`, and the format marker above still
governs downgrade refusal. (Compressed partitions are covered by
their container CRCs and carry no sidecar verdict.)

## Standalone (single node, no replication)

1. Stop the old server cleanly and wait for the PID to exit. Do not leave a
   writer holding `<data-dir>/.lock`.
2. Copy the whole data directory, **including `wal/`**, to safe storage.
   This is the only rollback path; there is no in-place downgrade.
3. Replace the binary with this build. Do not run the old binary against
   this directory again.
4. Start the new server with the same `--data-dir`, `--listen`, WAL and auth
   options. The first open reads the v1 WAL and data files normally; the
   v2 format marker is written when the next schema/generation write
   happens.
5. Before accepting writes, compare query answers on the new build with a
   snapshot of the answers recorded on the old build (row counts and a
   representative `SELECT ... ORDER BY ...`). They must be identical.
6. Once the v2 marker exists, the old binary will refuse the directory. To
   roll back, restore the complete backup and keep using the old binary;
   never point the old binary at a directory written by this build.

## Manual replication (leader + followers, `--follow`)

1. Stop **every** node — leader and all followers. A mixed-version pair
   cannot be repaired by restarting one side.
2. Back up every node's data directory, including `wal/` and `.repl_state`.
3. Install this build on every node.
4. Start the leader first, then each follower with `--follow` pointing at
   the new leader's `--repl-listen` address. All nodes must advertise
   protocol v5; a v4 peer is refused at the handshake in either direction.
5. Confirm each follower is subscribed and has caught up (`admin status`
   on the leader, follower row counts) before resuming client writes.
6. If a follower was previously poisoned by an undecodable record, it keeps
   refusing until restarted on the new build; recreate it from a clean
   directory and let it re-bootstrap from a leader snapshot if necessary.
7. Do not add an old-binary follower to a v5 leader "just to read". It will
   not receive data and will log the version refusal; it can never be used
   as a failover candidate.

## Raft (auto-elected cluster, `--raft-id` / `--raft-peer`)

1. Stop the whole cluster. Raft needs quorum, so take every node down; do
   not attempt a one-node-at-a-time replacement.
2. Back up each node's data directory and WAL.
3. Install this build on every node.
4. Start all nodes with the same `--raft-peer` set and their original
   `--raft-id`. The smallest-id peer bootstraps an uninitialised cluster;
   the others join through the same v5 handshake used by manual
   replication. A v4 node cannot join a v5 cluster (and a v5 node cannot
   join a v4 cluster): its RPC handshake is refused, so it never becomes a
   voter and never applies a log entry.
5. Wait for leader election and verify cluster membership and that every
   node has the same applied sequence before resuming writes.
6. Never mix builds inside a running Raft cluster. There is no membership
   trick that makes a v4 node safe to add to a v5 leader — layout records
   (kinds 20/21/22) would be undecodable to it.

## Record kinds that require v5

Kinds **20** (`CompressPartition`), **21** (`VacuumPartition`) and **22**
(`UpdateCommit`) exist only in this build. A v4 peer cannot decode them; the
handshake refusal keeps such a peer out entirely, and the
undecodable-record guard refuses a session that somehow receives one.
Deleting or vacuuming data does not lower the protocol version: once any
node has run this build, treat the whole deployment as v5.

## Backup manifest v2 (online backups)

Online/incremental backups write manifest **v2**
(`esuyo-backup\t2`, additive `kind`/`wal_seq`/`term`/`table`/
`incr_from` lines and `file`/`reffile` entries carrying a source
mtime). This is a backup-format addition, not a data-directory
format change: **v1 offline backups written by earlier builds
still verify and restore in this build** (`tests/backup_offline.rs`
pins the v1 path; `tests/backup_online.rs` pins v2). Conversely, an
earlier binary cannot read a v2 manifest (unknown header) — under
the stop-all/no-downgrade rule above, restore v2 backups only with
this build or newer. No new WAL record kinds were added for online
backup (`BACKUP TO` is a node-local admin statement and is not
logged or replicated).

## Cross-build check used to validate this document

Both builds were compiled on the Linux test node from a `git archive` of
`e256738` and from this branch; all servers used loopback ports with
per-process timeouts. The checks above were exercised end-to-end, and the
on-disk marker and handshake-version rules are covered by
`tests/upgrade_compat.rs` and `src/repl/net.rs` unit tests.
