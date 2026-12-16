# Operations runbook: health/metrics endpoints and backup/restore

This document covers the operability surface of `esuyo-server` and
`esuyo-gateway`: the optional HTTP `/health` / `/ready` / `/metrics`
endpoint, and offline backup/restore of a data directory.

## 1. Health, readiness and metrics endpoint

Both binaries accept:

```
--metrics-listen <addr|off>          # default: off
--metrics-allow-non-loopback         # explicit opt-in (see below)
```

Example:

```
esuyo-server --data-dir /var/lib/esuyo/data \
             --metrics-listen 127.0.0.1:9187
esuyo-gateway --listen 127.0.0.1:6543 --node ... \
              --metrics-listen 127.0.0.1:9188
```

Safety rules, enforced at startup (the process exits with code 2):

- The endpoint is **off by default**; `--metrics-listen off` is the
  explicit spelling of the default.
- A **non-loopback** `--metrics-listen` address (including
  `0.0.0.0`) is refused unless `--metrics-allow-non-loopback` is
  also given. Even then, treat the port as trusted-internal only:
  there is no authentication on it (by design — put it behind your
  usual network controls), but nothing secret is exposed (below).

### Endpoints

| Path      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                    | Success | Failure |
|-----------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------|---------|
| `/health` | Process is up and (for the server) the data directory is writable — probed by creating/removing a scratch file in the data dir. In-memory engines and the gateway report healthy.                                                                                                                                                                                                                                            | `200 ok` | `503` when the data dir is not writable |
| `/ready`  | Accepting queries. Standalone/manual leader/manual replica: yes. Fenced node: no. Raft: yes only in `leader`/`follower` state with no recorded Raft failure; `candidate`/`learner`/`shutdown`/unknown (election in flight) report not-ready. Gateway: yes only when a leader (or standalone fallback) is known from the latest status poll. | `200 ready` | `503 not ready` |
| `/metrics`| Prometheus text exposition (format 0.0.4, `text/plain`).                                                                                                                                                                                                                                                                                                                                                                       | `200` | — |

Other paths are `404`, methods other than `GET`/`HEAD` are `405`.
Request heads are capped at 8 KiB and a 2 s read timeout; responses
`Connection: close` with `Cache-Control: no-store`.

### Metrics inventory

Common counters/gauges:

- `esuyo_up`, `esuyo_ready`, `esuyo_data_dir_writable`
- `esuyo_connections_current`, `esuyo_connections_total`
- `esuyo_statements_total{kind,result}` — `kind` is the statement's
  first keyword, reduced to a fixed allow-list
  (`select|insert|create|drop|update|delete|copy|show|set|reset|begin|commit|rollback|explain|with|alter|truncate|other|empty`);
  `result` is `success|error`.
- `esuyo_statement_latency_seconds_{bucket,sum,count}` — one
  histogram over all statements; buckets at
  1ms/5ms/10ms/25ms/50ms/100ms/250ms/500ms/1s/2.5s/5s/10s/+Inf.
- `esuyo_rows_ingested_total` — rows from `INSERT` and `COPY FROM`.

Server-only gauges (from the live engine + filesystem at scrape
time): `esuyo_wal_bytes` (WAL `*.seg` files),
`esuyo_partitions_total`, `esuyo_sealed_partitions_total`,
`esuyo_tables_total`, `esuyo_role{role=...}`,
`esuyo_replication_{applied_seq,last_write_seq,term,lag_records}`,
and in Raft mode `esuyo_raft_state{state=...}`,
`esuyo_raft_is_leader`, `esuyo_raft_leader_id`,
`esuyo_raft_commit_index`, `esuyo_raft_last_log_index`,
`esuyo_raft_elections_total`. Replication lag is: manual leader —
last-write minus the smallest replica ack (0 with no replicas);
manual replica/standalone — WAL-last minus applied; Raft — last
log index minus applied (or minus commit before the first apply).

Gateway-only gauges: `esuyo_gateway_nodes_total`,
`esuyo_gateway_healthy_nodes_total`, `esuyo_gateway_leader_known`,
plus per-node series labelled by **index** (never by address):
`esuyo_gateway_node_{healthy,lag_records,lag_ms,term,applied_seq,reads_total,writes_total,in_flight}`.
The gateway has no data directory or WAL, so those server gauges are
absent there; its `esuyo_rows_ingested_total` stays 0 because
backend `CommandComplete` tags are relayed undecoded.

### What is never emitted

No SQL text, no credentials, no client/backend addresses, no table
or column names. Label values (`kind`, `result`, `role`, `state`,
gateway `role`) come from fixed allow-lists and are additionally
sanitised to `[a-z0-9_-]` before rendering.

### Counting notes / limitations

- Server statements are recorded in the engine (`execute` /
  `execute_params_typed` paths) plus, for session statements
  (`SET`/`SHOW`/`BEGIN`/… answered by the pg frontend), at the
  frontend layer. `COPY FROM` is recorded at `CopyDone` with the
  committed row count and the time since `COPY` started. Simple
  single-table `SELECT`s over disk tables and streamable `COPY TO`
  do bypass the engine `execute` path, but their response stream
  records one statement when it finishes — as a success, or as an
  error when it surfaces a cancel/timeout — so they are counted in
  `esuyo_statements_total` and the latency histogram exactly like
  the materialised routes. Non-streamable `COPY TO` still runs an
  engine `SELECT` and is counted as one there. Pipelined `executemany`
  batches coalesced by the frontend's deferred-insert fast path also
  bypass the per-statement recorder and are under-counted. Replication
  follower-apply work is not counted as client statements.
- With `--statement-timeout-ms`, a timed-out statement keeps running
  on its engine thread (existing semantics); its eventual completion
  is recorded when the engine thread finishes, which can lag the
  error already returned to the client.
- Gateway statements are recorded **per backend attempt**: a batch
  retried after a leader change counts once per attempt. An attempt
  counts as an error when the backend sent an `ErrorResponse` or the
  attempt transport-failed / was refused as not-leader;
  client-disconnect attempts are not recorded.
- Scrape-time filesystem scans (partition counts, WAL bytes,
  writability probe) are O(partitions). Scrape at normal Prometheus
  intervals (≥15 s), not in a tight loop.

## 2. Backup and restore (stopped data directory)

Commands (`backup`/`restore` refuse while a server holds the
data-dir lock — see below; `verify` is read-only):

```
esuyo-server admin backup  <data-dir> <dest>
esuyo-server admin restore <backup-dir> <data-dir>
esuyo-server admin verify  <backup-dir>
```

Library equivalents: `esuyo_tsdb::ops::{backup_data_dir,
restore_backup, verify_backup}`.

### Layout and manifest

A backup is a directory containing:

```
<dest>/.esuyo-backup-manifest     # manifest (below)
<dest>/data/...                   # byte copy of the source tree
```

The manifest is tab-separated text:

```
esuyo-backup\t1
created_unix_ms\t<milliseconds>
dir\t<escaped relative path>            (one per directory)
file\t<crc32c hex>\t<bytes>\t<escaped relative path>   (one per file)
end\t<file count>\t<total bytes>\t<manifest crc32c>
```

The trailing CRC covers every preceding line, so a tampered or
truncated manifest is detected as well as tampered data files.
Relative paths are slash-joined with `\`, tab, CR and LF escaped.

Guarantees:

- `backup` copies, then **verifies the copy** (every file's size and
  CRC32C re-computed, manifest CRC checked, no extra/missing files)
  before reporting success (`BACKUP files=N bytes=M dest=...`).
- `restore` **verifies the whole backup before touching the
  target** — a corrupted backup is refused with the destination
  untouched — then copies and re-verifies the restored tree
  (`RESTORE files=N bytes=M dest=...`).
- Both refuse a destination/target that exists and is non-empty
  (backup destination included), refuse source/destination overlap
  (one inside the other), and refuse symlink/special files in the
  source tree.
- `backup` holds the **source** data-directory lock for the whole
  run and `restore` holds the **target's**, so both refuse —
  exit 1, "… is locked by another process …; stop the running
  server first" — while a server holds the directory, instead of
  copying a torn mix of live files. The root `.lock` file is lock
  state, not data: it is never backed up or counted (a directory
  holding only `.lock` still counts as an empty restore target).
- A failed restore removes everything it created: a target it
  created is deleted outright, and a pre-existing empty target is
  emptied again (including the lock file the restore created), so
  no half-restored tree a server could open as valid is left
  behind. A refused restore (corrupt backup, non-empty target,
  locked target) leaves the target as found, lock file included.
- `verify` takes no lock and writes nothing — not even a `.lock`
  file in the backup directory — so it is safe at any time,
  including while a server runs on the original directory.
- Restored trees are byte-identical to the backed-up tree (file
  contents; timestamps and ownership are not preserved).

### Runbook

1. **Stop the server** serving the data dir (graceful shutdown;
   confirm the process is gone and the pg port is closed). This is
   enforced, not just advised: `backup` (source) and `restore`
   (target) hold the data directory's advisory lock
   (`<data-dir>/.lock`) for the whole run, and refuse with exit 1
   while a server holds it. Do not work around the lock (e.g. with
   a raw file copy against a live dir): column files, the symbol
   dictionary and WAL segments are updated in place, so a live copy
   can tear across files and silently produce a backup that
   verifies (it is self-consistent CRC-wise) yet mixes states.
   There is no online file-copy backup; see §3.
2. Take the backup on the same filesystem if possible (the copy is
   plain file I/O; cross-filesystem works too):
   `esuyo-server admin backup /var/lib/esuyo/data /mnt/backups/esuyo-2026-12-13`
3. Verify independently at any time: `esuyo-server admin verify
   /mnt/backups/esuyo-2026-12-13` → `VERIFY files=N bytes=M ...`,
   exit 0. Any CRC/size/manifest mismatch exits 1 naming the file.
4. Restore into a **new, non-existent or empty** directory:
   `esuyo-server admin restore /mnt/backups/esuyo-2026-12-13 /var/lib/esuyo/data-restored`
   A non-empty target is refused unchanged.
5. Start the server on the restored dir, then sanity-check:
   `/health` and `/ready` (with `--metrics-listen`), a `SELECT
   COUNT(*)` per table, and `SHOW esuyo_status`. Only then point
   traffic at it and retire the old directory.

### Consistency under concurrent writes (verified limits)

The offline `backup`/`restore` path is stopped-directory only: it
holds the source/target advisory lock and refuses a live directory
(§2 runbook step 1, §3). There is deliberately **no online file-copy
backup**. A "backup under load" is therefore produced in one of two
ways, both covered by `tests/backup_offline.rs` and
`tests/backup_snapshot.rs`:

1. **Standalone / stopped directory.** Run the mixed load
   (INSERT/COPY/DELETE/ALTER/DROP+RENAME/SEAL and serial inserts),
   stop cleanly at a statement boundary, then `backup`. The restored
   tree is byte-identical to that stopped tree and equals an exact
   *prefix* of the committed statement history. A raw copy of the
   live tree is **not** supported and can tear across column files,
   the symbol dictionary and the WAL even when its own CRC passes.
2. **Replication leader (online).** `repl::snapshot::create_snapshot`
   takes the snapshot gate + repl write lock, so it cuts at a
   statement boundary while writes continue. Its manifest `seq` is
   the *blocked-durable* applied seq (never past an open COPY's first
   chunk). The snapshot tree, and a follower bootstrapped from it and
   replayed to the leader's tail, equal exactly the state from
   applying WAL records `1..=seq` to an empty engine: no torn files,
   no resurrected DELETE rows, no duplicate serial ids.

Limits, pinned by those tests:

- The cut is at a *statement* boundary, never inside one. An open
  COPY's staging rows stay invisible until its `TX_COMMIT`; an
  aborted COPY's tail is discarded, never resurrected. The follower
  replays the open transaction's records from `seq + 1`.
- Physical layout (seal timing, row order) is node-local. Comparisons
  are on total-ordered logical contents; order-only queries over tied
  timestamps can still differ between a sealed and an unsealed node
  (see `tests/replica_consistency.rs`).
- SERIAL high-water (`.seq`) is copied by both mechanisms. A
  bootstrap follower promoted to leader continues the sequence;
  Raft mode refuses serial DDL/ingest outright (`0A000`).
- An interrupted/tampered offline backup is detected by the manifest
  CRC / per-file size checks; `restore` refuses a corrupt backup and
  leaves a non-empty target untouched, and removes a partial tree it
  created. A failed snapshot install rolls back to the old root
  (reopening engine + WAL) and a retry succeeds; a corrupt incoming
  tree is rejected before any root rename.
- A restored copy of a node that is still live in its cluster shares
  identity/state lineage with the original; see the cautions below.

### DELETE lifecycle: space is reclaimed only by vacuum

`DELETE FROM t WHERE …` **does not free disk space** (decision D3 in the
DELETE design). It marks rows with a tombstones bitmap: a `.deleted`
pointer file plus a `.del-<txid>.bm` bitmap in each affected partition
root. Readers ignore marked rows immediately, but the column files keep
every physical byte until a *vacuum* rewrites the generation with only
the survivors:

- **Seal / close:** the next `SEAL TABLE t` (or an automatic seal, or a
  clustered `CLOSE`) rewrites sealed partitions without tombstones and
  garbage-collects their pointer/bitmap. On a replicated leader the seal
  is logged (`SealPartition`) and applied by every node, so reclamation
  happens at the same log position everywhere. An `ALTER TABLE` that
  rewrites the generation also drops the tombstones it carries forward.
- **`VACUUM` statement:** `VACUUM [TABLE] t[, ...] [FOR DATE 'YYYY-MM-DD']`
  (options `(ANALYZE)`/`(VERBOSE)` accepted and ignored; bare `VACUUM`
  targets every table; without `FOR DATE`, every partition of the
  table). It rewrites each tombstoned partition with survivors only —
  open, closed, plain, clustered (order preserved, `.parted`
  recomputed) and compressed (decoded, filtered, re-compressed)
  partitions alike — while INSERTs keep flowing (the rewrite builds
  off-lock in the background; only the flip is a short guarded
  publish). The statement waits for its publishes and returns the bare
  PG tag `VACUUM`. It is crash-safe at every step (a failed build,
  e.g. disk-full, leaves the old generation and its tombstones fully
  intact) and idempotent. On in-memory tables it is a successful
  no-op (mem DELETE already reclaims at publish). What it does **not**
  reclaim: symbol-dictionary entries (append-only; a symbol whose
  rows all died keeps its slot).
- **Auto-vacuum sweep (opt-in, off by default):** by default the
  sweep never reclaims anything — the default waste ratio is `1.0`,
  which no partition can exceed, so there is no unrequested ~2x disk
  rewrite at open / after DELETEs / on the periodic timer, and no
  sweep latency on the DELETE path. Opt in by lowering the ratio
  (e.g. `ESUYO_VACUUM_MIN_RATIO=0.2`): then, at engine open, after
  each successful `DELETE`, and on a periodic timer
  (`ESUYO_VACUUM_SWEEP_SECS`, default 60), partitions whose tombstone
  waste exceeds the configured ratio **and 10 MiB** are vacuumed in
  the background (`EngineOptions::vacuum_min_waste_ratio` /
  `vacuum_min_waste_bytes`, env overrides
  `ESUYO_VACUUM_MIN_RATIO` / `ESUYO_VACUUM_MIN_BYTES`). On replicated
  nodes only the leader sweeps, logging a `VacuumPartition` record
  (kind 21) per partition; followers apply it deterministically and
  never sweep locally, so every node's files stay byte-identical.

A partition can therefore be logically empty while its files stay large.
That is expected; check logical size with `SELECT COUNT(*)`, not `du`.

**Never hand-remove `.deleted` pointer files, `.del-*.bm` bitmaps, or
`.layout` descriptors.** They are the committed delete state and the
physical-layout identity of a generation, written under fsync + atomic
rename discipline (design §4.6, §6.2, §18). Deleting them out of band
resurrects rows, breaks the descriptor fence on replicas, and makes a
cluster diverge silently until a full snapshot resync. Stop the server
and use backup/restore if you need to move or replace a data directory;
do not edit it in place.

### Raft / replication cautions

The backup contains everything in the data dir except the `.lock`
file, including `.repl_state`, the WAL directory and any Raft state
files. Restoring
is therefore "rewind this node to the backed-up state", perfect for
disaster recovery of a whole cluster taken while stopped. For
re-joining a *live* cluster, prefer a fresh data dir and let
snapshot/WAL catch-up populate it: starting a restored copy beside
its still-live original gives two nodes the same identity/state
lineage, which Raft/mode discipline may (rightly) reject or, worse,
diverge. When in doubt: whole-cluster stop → backup → whole-cluster
restore.

## 3. Why there is no online backup

The replication snapshot machinery (`repl::snapshot`) exists to
install a leader snapshot *over* a follower's root under the
snapshot gate — it swaps the directory tree wholesale. It is not a
safe or simple "copy the live tree" primitive: column files are
memory-mapped and appended in place, and no existing code path
produces a consistent live file copy. Rather than improvise one,
backup is defined strictly for stopped directories, where the copy
is trivially consistent — and the data-dir advisory lock enforces
that definition: `backup`/`restore` refuse to run against a
directory a server currently holds. If downtime must shrink, stop
writers, stop the server, backup, restart — the copy is fast local
file I/O.

## 4. Upgrades: data written by an earlier build

The on-disk and log formats have changed several times: `.schema`
v2 headers and `numeric(p,s)` typmods (including the variable-length
representation for `p > 38` and unconstrained columns), `.repl_state`
fields such as `synced_seq` and `needs_snapshot`, `.seq` sequence
high-water files, `.deleted` pointers / bitmaps and `.layout`
descriptors, new WAL record kinds (DELETE commit 17, sequence
allocation 18, explicit `setval` 19, compression layout event 20,
vacuum layout event 21, UPDATE commit 22), numeric data tags (8–10) and
the UUID column data tag 12 (replication protocol v5; older peers are
refused at handshake), cluster generations, and Raft state. This build also
stamps every `.schema` file with an `ESUYO-FORMAT-<n>` on-disk format
marker; a marker this build cannot read is a hard refusal. See
`UPGRADING.md` for the exact stop-all procedure.

### Direction of compatibility

| Operation | Result |
|---|---|
| New binary opens an **old** data directory | **Supported.** All old spellings are read and no rewrite is performed (schema v1/v2-without-typmod, WAL frames v1/v2, old record kinds/tags, old `.repl_state` without the new fields, absent `.seq`/`.deleted`/`.layout`). Rows compare equal and the new build keeps writing. |
| Old binary opens a **new** data directory | **Refused (no downgrade).** The v2 `.schema` format marker is not a valid column line for a v1 reader, so the table is skipped/refused rather than read with stale UPDATE values. Do not restore a new-build backup into an old build. |
| New leader + new follower, or old leader + old follower | **Supported** (same protocol version). |
| Old leader + new follower | **Refused at the replication handshake** (protocol version mismatch); the reverse is refused the same way. |

### Upgrade procedure (stop-all)

1. Stop **every** node and gateway (and any admin client). Live
   mixed-version replication is not supported: v2 peers silently
   skipped WAL records they could not decode and drifted apart while
   still ACKing progress, and v3 peers cannot decode the UUID column
   data tag 12 or default schema tag 11, so the transport now bumps to
   protocol v5 (adding record kinds 20/21/22) and refuses an older peer
   at the handshake with an error
   naming the expected version. A refusal is deliberate — do not
   "work around" it by running mixed versions.
2. Upgrade all binaries to the same build.
3. Start the nodes. Each node opens its existing data directory as-is;
   there is no migration step, no format conversion and no data copy.
   WAL replay and (in Raft mode) the usual snapshot catch-up populate
   any new in-memory fields.
4. Verify with `SELECT`/`COUNT` that every table's rows match the
   pre-upgrade snapshot before resuming writes.

5. In a **replicated** cluster, all layout changes after the upgrade —
   seals (including auto-seal on a date roll), close-seals and
   vacuum-on-seal rewrites — must be issued as SQL (`SEAL TABLE`,
   `CLOSE`, or a logged auto-seal) on the leader, never by editing
   generation directories or `.layout` files on a node by hand. The
   layout regime is leader-logged and descriptor-verified (design
   §8.4.3 rule 5): a follower that seals locally and diverges from the
   log is fenced and must be healed by a leader snapshot. Upgrade every
   voter to the new binary and bootstrap the layout base before any
   `DELETE` is accepted; mixed-version peers are refused at the
   handshake.

### What is safe to keep from an older build

- Column files, symbol dictionaries, `CURRENT`/generation directories,
  `.attrs`, sealed clustered partitions, `.deleted` bitmaps and
  `.layout` descriptors are read unchanged.
- `.checksums` sidecars (§6.3): an older directory has none and is
  treated as unverified (bit-rot detection simply inactive) until
  the next checkpoint/publish/sync writes one. No migration step;
  see `UPGRADING.md`.
- `.repl_state`: unknown keys are ignored and missing keys take their
  zero/default value. An old state has no `synced_seq`, so the new
  build starts with `replay_floor = 0` and replays the whole WAL;
  replay is idempotent for every old record kind.
- `.seq`: absent means an empty sequence state — correct for tables
  without serial columns. Serial columns added only in a new build
  allocate from the persisted high-water written thereafter.
- WAL: old frames (kinds 1–16, data tags 0–7, frame format v1 or v2)
  decode unchanged. The later kinds 17–19 and data tags 8–10 need the
  new build. A new build that receives a record it genuinely
  cannot decode (corruption, or a future kind) **refuses the follower
  session and poisons the node** rather than silently skipping it;
  the error names the upgrade requirement. A poisoned node must be
  restarted after the peer is upgraded.
- A directory killed with `kill -9` (including with an open
  transaction) opens normally: uncommitted journal state is
  discarded and committed records are replayed.

### Downgrades and backups

Never run an older build against a directory written by a newer one.
Backups taken by a new build restore only into a new build. When
replicating, upgrade the whole cluster at once; a single old peer
will be refused until it is upgraded.

### Serial sequences: gaps are normal (no gapless mode)

A `SERIAL` / `BIGSERIAL` / `SMALLSERIAL` column is backed by an owned
sequence whose durable high-water lives in `<data-root>/.seq` (design
`NUMERIC-TYPES.md` §10, decision D7). The leader allocates in blocks of
**1024**: reserving a block advances the persisted high-water and fsyncs
`.seq` (temp file + fsync + rename + parent-dir sync) **before** any value
from that block is handed to a client. WAL `SeqAlloc` records then apply
with absolute max-set semantics. Consequences for operators:

- **Gaps are expected, not corruption.** An aborted statement, a crash, a
  restart, a promoted follower, or simply reaching the end of a 1024-value
  block discards that block's unused tail. PostgreSQL also permits gaps;
  because our block size is fixed, a small insert wastes up to 1023 ids on
  the first write, which is a larger gap than PG's default per-session
  sequence cache. There is no gapless mode.
- **Ids are never reused.** On restart the leader resumes from the
  persisted high-water and discards its live in-memory block; no table scan
  reconstructs `MAX(id)+1`. The high-water is authoritative, so do not
  expect contiguous ids or derive the next id from stored rows.
- `setval` is the only way to move the high-water backwards. It is an
  explicit operator action replayed in WAL log order (absolute set, not
  max-set); issue it on the leader in a replicated cluster so every node
  observes the same value.
- **Exhaustion errors**: `SMALLSERIAL` stops at 32767, `SERIAL` at
  2147483647, `BIGSERIAL` at `i64::MAX`, each with `22003`
  ("nextval: reached maximum value…"). There is no `CYCLE` in v1.
- `.seq` is carried by both backup mechanisms and by snapshots (§2). A
  restored or snapshot-bootstrapped node continues the sequence from the
  captured high-water; replaying WAL after the snapshot can only advance it.
  A backup taken by a newer build restores **only** into a newer build
  (§4): an older binary cannot decode the numeric typmods, the newer WAL
  record kinds, or the `.seq` state.

### Verification performed

The matrix above was exercised on the Linux test node against
binaries built from commits `937cef7`, `1c789a0` and `59c4117`: each
created a directory with SQL and COPY (all fixed types, clustered
and sealed tables, DELETEs, ALTER/RENAME, serial/numeric where the
build supported them, and a transaction left open at an unclean
`kill -9`), the current build reopened it and every row compared
equal, and writes continued and survived a second restart. Both
mixed-version leader/follower directions were checked: with the v3
handshake bump they refuse the peer at connect time (the follower
applies no records at all) instead of the v2 behaviour where an old
follower silently skipped new-kind records and diverged.
`tests/upgrade_compat.rs` and the
`undecodable_record_poisons_node_and_explains_upgrade` unit test
guard the on-disk contract and the refusal behaviour.

## 5. Allocator / RSS tuning

`esuyo-server` does **not** set a glibc arena limit by default. A
30-minute soak against the same workload showed that a startup
`mallopt(M_ARENA_MAX, 2)` cut anonymous RSS about 4x (287 MB vs
1.17 GB at 30 min, with the same ~59 MB dataset), so arena retention
is real: glibc keeps a heap of freed pages per concurrently
allocating thread. Column-file pages are file-backed (mmap), count
in RSS but are reclaimable, and are not part of this effect.

However, a cap is **not applied** because it costs throughput where
it matters. Through the PG wire on a 20M-row `trades` / 2M-row
`quotes` dataset, six query shapes at 1 and 8 clients plus 32-client
INSERTs were measured for caps 2/4/8/16 and uncapped, three
alternating repetitions, `flock -x`, medians relative to uncapped:

| cap | worst shape | throughput vs uncapped |
|---|---|---|
| 2 | window, 8 clients | 0.18x |
| 4 | window, 8 clients | 0.39x |
| 8 | window, 8 clients | 0.64x |
| 16 | SAMPLE BY, 1 client | 0.87x |

No cap kept every shape within 3% of uncapped, so capping is not
recommended: two arenas serialise allocation across the 8 client /
32 insert threads. The earlier claim that the cap was free was based
on a small fixed dataset without parallel scans and is withdrawn.

**Operator override.** `MALLOC_ARENA_MAX` is still honoured natively
by glibc, so an operator who prefers lower RSS over peak throughput
can opt in, e.g.:

```
MALLOC_ARENA_MAX=2   esuyo-server ...   # lowest RSS, highest allocation contention
MALLOC_ARENA_MAX=8   esuyo-server ...   # intermediate
MALLOC_ARENA_MAX=0   esuyo-server ...   # glibc default/unlimited (the shipped behaviour)
```

`malloc_trim(0)` reclaims only a small part of the retained heap and
is not a substitute for the cap.

## 6. Durability guarantees

This section is the contract for what a client acknowledgement
(or an apparently successful query) means under power loss. It
covers the WAL modes (`--wal-sync`), the manual-replication ack
modes (`--ack-mode`), Raft, the no-WAL standalone paths, directory
fsyncs at publish points, and bit-rot detection in checkpointed
column files.

### 6.1 What an ack means: `--wal-sync` × `--ack-mode`

`--wal-sync` sets when WAL appends reach stable storage. `always`
fsyncs per append. `batch` (the default) is group commit: the
first committer that finds no fsync in flight starts one
immediately (no coalescing delay); committers arriving during the
wave wait and are released only when their sequence is durable —
an append still returns only once its bytes are synced, so `batch`
has the **same** guarantee as `always`, with better throughput
under concurrency. `none` writes without fsyncing.

`--ack-mode local` (default) acks the client once the leader's own
append returns. `--ack-mode replicas=N` additionally waits until
N manual replicas have acked progress; a replica acks only after
its WAL append has been synced through (same group-commit wait)
and applied — a replica never acks bytes that are merely written
to its OS. If the WAL layer records a genuine fsync failure
(sticky sync error), further appends are **refused** with an error
until the sync succeeds or the node restarts: the node stops
acking rather than acking unsynced data.

| `--wal-sync` | `--ack-mode` | Power-loss guarantee for an acked statement |
|---|---|---|
| `always` | `local` | **Durable.** Survives on the leader. |
| `batch` | `local` | **Durable.** Same as `always` (group commit). |
| `none` | `local` | **None.** Acked after `write()` only; statements may be lost or torn (recovery truncates a torn WAL tail by CRC/length, so loss is silent). Do not use where durability matters. |
| `always` / `batch` | `replicas=N` | **Durable on N+1 nodes**, provided every counted replica also runs `always`/`batch`. A replica running `none` acks unsynced bytes and silently downgrades the guarantee to its row above — keep replica `--wal-sync` at `batch` or `always`. |
| `none` | `replicas=N` | **None**, despite N: neither side fsyncs before acking. |
| Raft (manual ack modes refused) | — | **Quorum-durable.** `--wal-sync none` and `--ack-mode replicas=N` are refused at startup in Raft mode. Under `always` and `batch` alike, entries are fsynced before they count toward a quorum, so an acked statement is committed by a majority and survives minority loss. |

Unacked statements have no guarantee in any mode: they may or may
not be present after recovery, but a single statement is never
partially applied (WAL frames are CRC-framed and statement batches
are crash-atomic).

Standalone (no-WAL) COPY follows the journal path: segment fsyncs
plus a journal COMMIT fsync precede the ack, and a deferred
live-file sync failure after that point reports *committed* (the
journal is retained for redo on restart and writes are banned
until then) rather than erroring a statement that will in fact
survive. In **library mode without a WAL**, `Table::append` alone
does not fsync column files — acked rows can be lost or torn on
power loss (torn tails reconcile by length on reopen). Call
`Table::sync()` (alias of `flush()`) after appends whose survival
matters; see the crate-level docs in `src/lib.rs`.

### 6.2 Directory fsyncs at publish points

A file rename/truncate is only power-loss durable once its parent
directory is fsynced. Outcome-deciding publish points therefore
fsync the directory **strictly** (errors propagate; the operation
fails loud or bans writes rather than reporting success): schema
and attribute atomic writes, ALTER journal write and removal,
cluster-config and `CURRENT` generation flips, primary-key file
publishes, segment publish after segment fsync, COPY journal
discard, DROP config removals, view/index stores, generation
removal on rollback, and the live-partition deferred sync
(including the `.checksums` sidecar write in §6.3).

A few sites remain best-effort by design; each is idempotent or
covered by a strict sync elsewhere, so a lost directory update
cannot change an outcome:

- **Recovery cleanup** (journal deletes, orphan/generation GC,
  withdrawn-segment cleanup): whatever the crash resurrects is
  re-collected at the next open.
- **Post-publish journal removals**: the publish itself was
  strict-synced first; a resurrected journal replays as an
  idempotent roll-forward/redo to the same outcome.
- **Merge zero-copy renames**: covered by the strict deferred
  sync/checkpoint that follows, plus the redo journal.
- **`.layout` descriptors**: re-derivable from the generation
  directories; inconsistency is healed by derivation.

Residual risk, stated plainly: a small number of catalog-metadata
writes still use best-effort directory syncs. In the worst case a
crash loses a just-created catalog object (view/index definition)
while its data survives — recreate the object; table data is not
affected.

Checkpoint syncs (round 2): the checkpoint that advances the
`synced_seq` watermark syncs **exactly the data tree** (every
regular file under the data root, then directories deepest-first)
instead of `syncfs`-ing the whole filesystem — a whole-filesystem
sync flushes unrelated processes' dirty pages on a shared host
and was measured stalling a writer for ~700 ms after a large
COPY. The throttled *periodic* checkpoint (the replay-tail bound
on the leader write path) runs on a detached thread and certifies
at most the `applied_seq` sampled when it started, so INSERTs
never wait on it; apply-time durability checkpoints (schema
epochs, DELETE/UPDATE commits, drops) remain synchronous. See
`docs/durability-perf.md` for the measurements, including the
inherent one-follower-fsync-per-row cost of
`--ack-mode replicas=1` for synchronous clients.

### 6.3 Bit-rot detection in checkpointed column files

Torn writes are reconciled by length/CRC framing, but silent
bit rot inside an already-checkpointed (closed) partition's
column files has no framing to catch it. Each raw partition
generation therefore carries a `.checksums` sidecar in its
storage directory: a `# esuyo-checksums v1` header, one
`<name> <len> <crc32c-hex>` line per fixed/variable column file
(including `~var` blob files; tombstone `.del-*.bm` files are
excluded — they are already CRC-checked via the `.deleted`
pointer), and a `#end <crc>` trailer over all preceding bytes so
sidecar corruption itself is detected. The sidecar is written
atomically (temp + fsync + rename + directory fsync) at
checkpoint, at generation publish, and at deferred live sync.
Compressed partitions keep their container CRCs instead and need
no sidecar. Pre-existing directories without a sidecar are
*unverified* (no format-version bump; the file is purely
additive — see `UPGRADING.md`).

Enforcement, in order:

1. **Recovery** verifies the sidecar before truncating files to
   their shortest column length. A CRC mismatch over the recorded
   length refuses the partition: it is skipped byte-for-byte
   untouched (with a startup warning) while every other partition
   opens normally. A file *longer* than recorded (live appends
   after the checkpoint) verifies its recorded prefix; the tail
   is the live append region. A file *shorter* than recorded is
   treated as stale-from-truncation (recovery truncation plus WAL
   replay re-land the rows). A malformed sidecar (bad trailer,
   unparseable line) is a hard refusal.
2. **Scans** refuse instead of serving wrong bytes: the partition
   carries its recovery-time verdict, and a failed CRC surfaces
   as `CorruptColumnFile` (SQLSTATE `XX001`; WAL corruption is
   `XX002`, `CorruptLog`) on the read path. Bit rot that occurs
   *while the server is running* is not re-checked per query —
   use the two verifiers below.
3. **`VERIFY TABLE <name>`** (SQL, always fresh): per-partition,
   per-column status — `ok`, `ok-prefix` (longer than recorded,
   prefix verified), `mismatch`, `shorter-than-recorded`,
   `unverified` (no sidecar), `missing-file`, `sidecar-corrupt`,
   or `in-memory`. Read-only; modifies nothing.
4. **`esuyo-server admin verify-data <data-dir>`**: the same check
   offline over the whole tree, pure read (no lock, no recovery).
   Exit 0 = clean (sidecar-less partitions report `NO-SIDECAR
   unverified`), 1 = any mismatch or corrupt sidecar, 2 = usage
   error. Run it after suspected media errors and before trusting
   a restored directory.

Torn-tail healing (startup replay only): when WAL overlap
verification finds a divergently torn append tail above the
replay floor, replay truncates the partition to the record start
and re-lands the record from the WAL. The live replication stream
never heals silently — divergence there refuses loudly. One
corner remains boot-refusing by design: corruption inside the
checkpointed prefix of a partition *with* a sidecar. Remedy: stop
the server, delete the affected partition's `.checksums`, and
restart — recovery falls back to unverified length-based
truncation and WAL replay heals the tail (a new sidecar is
written at the next checkpoint). Prefer restoring from backup:
deleting the sidecar trades detection for availability, and
prefix rot would then pass silently.

Tombstone/update pointer deferral: a live pointer whose
`snapshot_end` exceeds the recovered physical rows is normally a
hard boot refusal — silently dropping it would resurrect acked
deletions. One crash shape is exempted when a WAL sits beside
the data root: a power loss mid-DROP (`remove_dir_all` of the
partition directories, before the drop is journaled) can leave
`.deleted` behind after the column files are gone. In that case
recovery *defers* validation to WAL replay, which re-applies the
resolving DROP/DELETE record; handle seeding likewise skips the
pointer with a warning, so the boot succeeds and access to the
affected partition fences loudly per-query if replay never
resolves it. WAL-less standalone directories keep the hard
refusal unchanged.
