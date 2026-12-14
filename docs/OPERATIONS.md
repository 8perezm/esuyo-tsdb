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
  committed row count and the time since `COPY` started; `COPY TO`
  executes an engine `SELECT` and is counted as one. Pipelined
  `executemany` batches coalesced by the frontend's deferred-insert
  fast path bypass the per-statement recorder and are under-counted.
  Replication follower-apply work is not counted as client
  statements.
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
