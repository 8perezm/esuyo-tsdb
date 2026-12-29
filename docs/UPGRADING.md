# Upgrading and mixed versions

This file is the operational contract for moving a database across builds.
It is a **stop-all upgrade**: every node that shares data or a replication
stream must run the same build. There is no rolling upgrade and no downgrade.

Placeholder convention for this guide: `<name>` marks a value you
substitute for your own directory or address. Command blocks in this
guide use concrete `./db`-style paths; substitute your data directory
for `./db` where your deployment differs.

## Version guards

Older builds used earlier replication protocols, fewer WAL record
kinds and no `.schema` format marker. This build uses protocol **11**,
WAL record kinds up to 38 (including 20 compress, 21 vacuum and
22 update) and writes
`ESUYO-FORMAT-11-REQUIRES-V11-OR-NEWER` (disk format v11).

On-disk format version history (the number lives in the single named constant
`DISK_FORMAT_VERSION` in `src/types.rs`; every future format bump changes that
one constant): v1 had no marker; v2 added WAL kinds 20/21/22 (compress, vacuum,
update); v3 added the NULL boolean storage sentinel (`BOOL_NULL` = 2, which a
v2 binary would misread as `true`); v4 adds materialized views (WAL kinds
34/35/36 plus the on-disk matview registry); v5 length-prefixes the shared
symbol dictionary (`<data-dir>/sym`) so `SYMBOL`/`VARCHAR`/`TEXT` values may
contain `\n`/`\r` (any character except NUL), and bumps the replication
protocol to v7. Disk format v6 (protocol v8, issue #226) moves declared
`TEXT`/`VARCHAR`/`CHAR`/`JSON`/`JSONB`/`NAME` columns out of the global
dictionary into per-partition offsets+blob storage (`SYMBOL` stays
interned). Disk format v7 (protocol v9, issue #226 round 2) adds
dictionary-reference records inside that per-partition blob: while a
partition column holds at most 16,384 distinct values, repeats are
stored as 9-byte references to the first-occurrence literal (the local
dictionary lives in the blob itself); past the threshold writers store
literals only. No global dictionary is ever used for these columns. Disk format v9 adds the per-partition `.manifest` and per-table `<table>.durable` records. Disk format v10 (protocol v10) makes WAL frames v3: every frame carries the proposing leader id, and pre-v10 WALs/data directories are refused loudly. Disk format v11 (protocol v11) changes the kind-21 vacuum record payload: it now carries the source layout plus tombstone/UPDATE overlay identities and their stored pointer CRCs instead of a predicted post-vacuum layout. Protocol v12 (disk format stays v11, issue #485 round 2) appends a trailing optional `deleted_min_pos` (lowest tombstoned position removed by the vacuum) to the kind-21 payload: a v11 peer cannot decode the appended field and refuses the frame, mixed-version pairs are refused at the handshake, and no other on-disk structure changes. There is no backwards compatibility and no conversion: this
build refuses any other marked format version with a clear error, so a
v5 (or older) data directory must be recreated — stop every node,
upgrade all binaries, and reload the data. Disk format v4 is the standalone
downgrade fence for materialized views: a v3 binary cannot decode the matview
publish/drop/rename records. An old binary opening a matview-bearing data
directory still starts, but it skips every table and partition stored in
format 4 with a warning (`unsupported on-disk format: version 4 ... stop every
node, upgrade all binaries, then restart`), leaves those files untouched, and
answers `table not found` for the views; the other tables keep working.
Upgrade every binary before creating the first materialized view. The
protocol handshake provides the stop-all contract for streaming peers. A v7 binary refuses every older marked directory (v1–v6) outright: recreate the directory with this build and reload (there is no migration code). (Earlier builds behaved differently: a v5 binary opened v1–v4 directories
normally and kept writing to them: on the first writer open it migrated
the `sym` dictionary in place to the length-prefixed format (write
`sym.tmp`, fsync, atomic rename, fsync the directory; indexes preserved,
column data untouched; a crash before the rename leaves the old file
intact). Read-only opens dual-read the legacy line format and never
migrate. An older binary refuses a migrated directory twice over: the
v5 `.schema` marker once a schema is rewritten, and the dictionary's
non-UTF-8 magic header (`0xFF…`) immediately, so it fails loudly instead
of misreading symbols. There is no in-place downgrade: roll back by
restoring the pre-upgrade copy.

Two guards make a mixed-version deployment fail closed:

1. **On-disk format marker.** Every `.schema` file this build writes starts
   with a `ESUYO-FORMAT-<n>` line. This build reads a directory without a
   marker as format 1 and refuses any marker other than 6 with
   `unsupported on-disk format: version <n> ... requires format version
   6 exactly; older data directories are not converted — recreate the
   directory with this build`.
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

An old data directory + WAL opens in this build with identical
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
   options. The first open reads the v1 WAL and data files normally,
   migrates the `sym` dictionary in place (see above), and the
   v5 format marker is written when the next schema/generation write
   happens.
5. Before accepting writes, compare query answers on the new build with a
   snapshot of the answers recorded on the old build (row counts and a
   representative `SELECT ... ORDER BY ...`). They must be identical.
6. Once the v5 marker exists (or `sym` has been migrated), the old binary will refuse the directory. To
   roll back, restore the complete backup and keep using the old binary;
   never point the old binary at a directory written by this build.

## Manual replication (leader + followers, `--follow`)

1. Stop **every** node — leader and all followers. A mixed-version pair
   cannot be repaired by restarting one side.
2. Back up every node's data directory, including `wal/` and `.repl_state`.
3. Install this build on every node.
4. Start the leader first, then each follower with `--follow` pointing at
   the new leader's `--repl-listen` address. All nodes must advertise
   protocol v7; a peer on any other protocol version is refused at the
   handshake in either direction.
5. Confirm each follower is subscribed and has caught up (`admin status`
   on the leader, follower row counts) before resuming client writes.
6. If a follower was previously poisoned by an undecodable record, it keeps
   refusing until restarted on the new build; recreate it from a clean
   directory and let it re-bootstrap from a leader snapshot if necessary.
7. Do not add an old-binary follower to a v7 leader "just to read". It will
   not receive data and will log the version refusal; it can never be used
   as a failover candidate.

## Raft (auto-elected cluster, `--raft-id` / `--raft-peer`)

1. Stop the whole cluster. Raft needs quorum, so take every node down; do
   not attempt a one-node-at-a-time replacement.
2. Back up each node's data directory and WAL.
3. Install this build on every node.
4. Start all nodes with the same `--raft-peer` set and their original
   `--raft-id`. The smallest-id peer bootstraps an uninitialised cluster;
   the others join through the same v6 handshake used by manual
   replication. A node on any other protocol version cannot join: its
   RPC handshake is refused, so it never becomes a voter and never
   applies a log entry.
5. Wait for leader election and verify cluster membership and that every
   node has the same applied sequence before resuming writes.
6. Never mix builds inside a running Raft cluster. There is no membership
   trick that makes an older node safe to add to a current leader —
   newer record kinds would be undecodable to it.

## Record kinds beyond the older protocols

Kinds **20** (`CompressPartition`), **21** (`VacuumPartition`) and **22**
(`UpdateCommit`), and later kinds for views, functions, indexes, the
role catalog, table constraints, explicit-transaction commits and
materialized-view publish/drop/rename (kinds 34/35/36) (kinds up to 38), exist only in current builds. A peer on an older
protocol cannot decode them; the handshake refusal keeps such a peer
out entirely, and the undecodable-record guard refuses a session
that somehow receives one.
Deleting or vacuuming data does not lower the protocol version: once any
node has run this build, treat the whole deployment as protocol v7.

## Mixed builds inside one protocol version

The stop-all rule above also covers builds that share protocol **7**
and disk format **5**: a build-to-build change that alters seal or
replay descriptors need not move either version number, so the
handshake cannot refuse a mixed pair. One measured case:
the seal-over-compressed-generation fix in this build leaves the
layout descriptor untouched on a clean compressed seal, while a
pre-fix node applying the same seal record performs its legacy
in-place heal — rewriting `.layout` at `epoch + 1` with the run-based
body CRC and publishing no new generation. In a mixed cluster the
pre-fix node's `.layout` therefore diverges from every fixed node's
(counts and data files can still agree at first), and after a restart
the pre-fix node fail-stops on the replay fence while the fixed nodes
continue without it; the divergent node cannot be repaired by
restarting it on the fixed binary alone. Rule: **stop every node,
upgrade all nodes together, then restart** — for this fix exactly as
for a protocol bump. A node found with the legacy healed descriptor
(epoch ahead of its peers with the run-based body CRC over an
unchanged compressed generation) must be rebuilt from a fixed peer's
snapshot after the stop-all upgrade; do not resume writes on it
first.

## Backup manifests

Backups carry a manifest (`esuyo-backup\t<n>` header). This build
writes manifest **v3** and its backup reader accepts versions 1, 2
and 3, so an offline backup written by an earlier build verifies
and restores here. Conversely, an earlier binary may not read a
newer manifest — under the stop-all/no-downgrade rule above,
restore a backup only with the build that wrote it or a newer one
that accepts its version. (`BACKUP TO` is a node-local admin
statement and is not logged or replicated.)

## Embedded library users (`esuyo_tsdb` as a crate)

`EngineOptions` gained a public field, `sync_on_commit` (default `true`:
every acknowledged write is on stable storage). Code that builds
`EngineOptions` with an exhaustive struct literal no longer compiles
(`missing field sync_on_commit`). Build it from the default instead:
`EngineOptions { sync_on_commit: false, ..Default::default() }`.
New fields can be added the same way in later builds, so prefer
`..Default::default()` always. Single-row `INSERT` through the library is
slower with the safe default (one flush per statement); batch with
multi-row `INSERT`/`COPY`, or set `sync_on_commit` to `false` for bulk
loads and call `Engine::sync()` before relying on the data.

## Checking an upgrade yourself

After a stop-all upgrade, before resuming writes:

1. Start the new build on the upgraded data directory and confirm
   it opens without a format refusal.
2. Compare query answers (row counts and a representative ordered
   `SELECT`) with the pre-upgrade snapshot you recorded; they must
   match.
3. Run `./target/release/esuyo-server admin verify-data ./db` (where `./db` is the upgraded data directory from step 1); it must exit 0.
4. In a cluster, confirm `admin status` on every node shows the
   same protocol version and matching applied sequences, and that
   a probe write replicates to all nodes.
5. Take a fresh backup with the new build and verify it
   (`admin verify --deep`) before deleting the pre-upgrade copy.
