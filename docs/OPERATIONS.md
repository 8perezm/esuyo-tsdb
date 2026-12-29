# Operations runbook: health/metrics endpoints and backup/restore

Placeholder convention for this guide: `<name>` marks a value you
substitute before running a command (for example your data directory
for `<data-dir>`). Syntax summaries and blocks fitted with the
`template` fence label are templates — substitute the values, then
run them; every other command block runs as-is with the values shown.

This document covers the operability surface of `esuyo-server` and
`esuyo-gateway`: the optional HTTP `/health` / `/ready` / `/metrics`
endpoint, and offline backup/restore of a data directory.

To identify a build, read either binary's `--version` output (also in its startup log line and in `admin status`): `X.Y.Z` is the semantic version, a `+<short sha>` suffix means the build is that many commits past the `X.Y.0` release tag, and `-dirty` means the tracked tree had uncommitted changes at build time.

## Log lines

Every server and gateway log line (stderr) starts with a UTC
timestamp in RFC 3339 form with milliseconds, followed by the log
message itself, unchanged:

```text
2026-12-27T22:19:46.123Z esuyo-server 0.1.0 listening on 127.0.0.1:5432 (user esuyo, auth scram, data ./db)
2026-12-27T22:20:01.456Z [gateway] leader changed: 127.0.0.1:5432@127.0.0.1:5433 -> 127.0.0.1:5442@127.0.0.1:5443 (term 7)
```

So incidents (stalls, guard snapshots, replication refusals,
failovers, boot/recovery) can be placed in wall-clock time from the
log alone, and the gateway logs each leader change (and the first
leader it observes) as `[gateway] leader ...` lines. Because only
the timestamp prefix is added, existing log searches for the
message text keep matching. Stdout is unaffected: `--version`,
admin replies and `admin verify-data` reports carry no timestamp.


## 1. Health, readiness and metrics endpoint

Both binaries accept:

```text
--metrics-listen <addr|off>          # default: off
--metrics-allow-non-loopback         # explicit opt-in (see below)
```

Example (template — substitute your own data directory, paths shown
are illustrative):

```sh template
esuyo-server --data-dir ./db \
             --metrics-listen 127.0.0.1:9187
esuyo-gateway --listen 127.0.0.1:6543 --node 127.0.0.1:5432@127.0.0.1:5433 \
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
`esuyo_tables_total`, `esuyo_drop_trash_dirs`,
`esuyo_drop_trash_bytes` (deferred-delete `.drop-trash-*`
generations still on disk; excluded from the table/partition
counts and reaped in the background once their readers end),
`esuyo_role{role=...}`,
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

## 2. Backup and restore (offline, online, incremental, PITR)

Commands (`backup`/`restore` refuse while a server holds the
data-dir lock — see below; `verify` is read-only). This is a syntax
summary (a template), not a copy-paste block:

```text
esuyo-server admin backup  <data-dir> <dest> [--allow-corrupt]
esuyo-server admin backup  --online <dest> [--addr host:port] [--user name]
       [--password-file path] [--incremental-from <parent>] [--rate-limit-mb-s <n>]
       [--allow-corrupt]
esuyo-server admin restore <backup-dir> <data-dir> [--until <wal_seq> --wal-dir <archive>]
       [--allow-corrupt]
esuyo-server admin verify  <backup-dir> [--deep]
```

Library equivalents: `esuyo_tsdb::ops::{backup_data_dir,
backup_data_dir_allow_corrupt, backup_online, restore_backup,
restore_backup_allow_corrupt, restore_backup_until,
restore_backup_until_allow_corrupt, verify_backup, verify_backup_deep,
archive_wal_segments}`.

`admin backup --online` additionally needs the `pg-client` Cargo
feature (tokio-postgres wire client; **on by default**). A minimal
server built with `--no-default-features --features server` excludes
the client stack and still builds/runs everything else — that one
command then fails with a clear "built without the pg-client
feature" error (offline backup/restore/verify and server-side SQL
`BACKUP TO` are unaffected).

Feature sets verified to compile: the default set
(`server,pg-client`), `--no-default-features --features server`
(server without the wire client), `--no-default-features
--features pg-client` (library only; the client dependency is
unused without `server`, since the only wire-client call site is
the server binary), and bare `--no-default-features` (library
only, no frontends). The shipped `esuyo-server`/`esuyo-gateway`
binaries require the `server` feature in all cases.

### Online backup (running server)

`admin backup --online <dest>` sends the admin-only SQL statement
`BACKUP TO '<dest>'` to a running server (`--addr` defaults to
`127.0.0.1:5432`, `--user` to `esuyo`, password from `--password-file`
or `ESUYO_PASSWORD`). `<dest>` is a **server-side** path; the backup
lands on the server host. The statement is node-local and never
replicated: it works on a follower too (point `--addr` at the
follower's pg listener; `BACKUP` is leader-bound through the
gateway, so a gateway address always lands on the leader). Over the
wire it is authorized against the configured admin user (`42501`
otherwise) on both the simple and extended protocols. `BACKUP` is
refused inside an explicit transaction block
(`BEGIN` … `BACKUP TO` → SQLSTATE `25001`, "BACKUP cannot run inside
a transaction block", as in PostgreSQL): a backup ships committed
state only and never staged rows a later `ROLLBACK` would erase;
the refusal also aborts the enclosing block. Killing the
`admin backup --online` client does **not** cancel the server-side
backup — it runs to completion on the server; treat client kill as
"backup may still appear", not as an abort. Backup trees are
written with tightened permissions (`0700` directories, `0600`
files) regardless of the server umask, because a backup is a full
data copy. Concurrent backups to the *same* destination are
exclusive: the first backup holds the destination (in-process and,
via a sibling `.<dest-name>.backup-lock` file next to the
destination, across processes); every other attempt is refused
immediately with a clear "backup destination … is already in use …
wait for it to finish or choose a different destination" error and
writes/deletes nothing, so a failing sibling can never delete a
completed backup. The lock file is intentionally left behind (it is
never unlinked: removing a held lock file would let a third backup
lock a fresh inode concurrently). Both backup paths build into a
hidden staging sibling (`<dest-parent>/.<dest-name>.staging-<pid>-…`),
write the manifest there last (after every data file was fsynced),
verify the staging tree, and only then publish it onto the
destination with one atomic rename — the manifest *at the
destination* is the completion marker. Each staging tree first
gets a small provenance marker file (`.esuyo-backup-in-progress`,
naming the pid and the exact destination; it is removed before
the publish rename, so a published backup keeps its usual shape
and manifest digest). A backup killed mid-run therefore leaves
the destination absent or empty (never a half-written tree that
looks like a backup), and the next run to that destination —
holding the destination lock — sweeps only a staging sibling
that is positively provenanced: exactly
`.<dest-name>.staging-<dead-pid>-…` in the destination's parent,
not a symlink, carrying a valid marker for this destination and
pid. It then succeeds: no manual deletion is needed. Cleanup
never infers ownership from a directory's shape, and the
destination itself is never swept: any pre-existing tree at the
destination — a complete backup, a manifest-less partial tree
left by an older direct-write build, an ordinary user
directory that merely contains a `data/` subdirectory, or a
directory holding only a `.lock` file — is
refused as a non-empty target and left byte-identical, with an
error telling you to remove it yourself if you no longer need
it. (That one manual delete after an upgrade is the price for
trees wedged by the old direct-write builds; it is far cheaper
than ever deleting a user path.) A symlink destination is
likewise refused as a symlink — never followed, unlinked, or
replaced. A destination that carries a manifest is a complete
(or corrupt) backup: verify it, restore from it, or remove it
yourself.
In SQL directly:

```sql
BACKUP TO 'esuyo-backup-2026-12-13';
BACKUP TO 'esuyo-backup-ops-2026-12-14' INCREMENTAL FROM 'esuyo-backup-2026-12-13' RATE LIMIT 50;
```

The cut reuses the replication snapshot (`repl::snapshot`): a brief
fence picks the blocked-durable WAL seq, sealed/immutable files are
copied whole, and append-only column files are copied truncated to
exactly their published visible row counts. Writers keep running
during the copy phase; the result is the state at exactly the
recorded `wal_seq`/term in the manifest — never a torn mix. The
shipped data tree carries the root catalogs with it — `.roles`
(roles, memberships, grants, standalone-sequence definitions,
object owners/default privileges and per-role GUC defaults),
`.views/`, `.functions/`, `.indexes/`, `.matviews/` and `.seq`
(serial/sequence high-waters) — so a restored tree reopens with
the same users, grants and objects and needs no WAL replay for
them; replication snapshots and snapshot installs carry the same
files the same way. The statement returns one row `(dest, wal_seq, term, files, bytes,
source_corrupt, manifest_sha256)`: `source_corrupt` is empty for a
clean source and carries a visible `source_corrupt:<count>:<files>`
marker on an `ALLOW CORRUPT` backup (the `admin backup --online`
success line prints the same marker). `manifest_sha256` is the
SHA-256 of the manifest file bytes: pin it outside the backup
directory (monitoring, ticket, printed log) — it is the anchor a
later `admin verify` output can be compared against.
`--rate-limit-mb-s` throttles the copy (MiB/s, server-side). Progress
is reported by the library API (`OnlineBackupOptions::progress`),
not streamed over the wire. A backup killed mid-run publishes
nothing: the destination stays absent/empty (the manifest is
written last inside the hidden staging tree and only reaches the
destination with the final rename), so `verify`/`restore` never
see a partial backup at the destination and a retry to the same
destination succeeds without manual cleanup. A failed backup
removes everything it created (its staging trees).

Library engines need replication state for the cut: every
`esuyo-server` disk engine has it; a library engine opened without
`EngineOptions::replication` gets a clear refusal.

### Corrupt sources: backup refuses, or ships explicitly marked

Before copying, both backup paths check every partition's column
files against its `.checksums` sidecar (§7.3): each recorded file
must reach its recorded (checkpointed) length with a matching
prefix CRC32C, and (offline) every column of a partition must hold
the same number of complete rows, as in §7.3 item 4 — this catches
a truncated column even when no sidecar exists yet. Manifest CRCs
alone are self-consistent — they are
computed from whatever bytes were copied — so without this check a
damaged source (truncated/zeroed/bit-rotted column file) would be
backed up silently and even pass `verify --deep`.

- **Offline** (`admin backup`, server stopped) is strict: a recorded
  file that is shorter, missing, prefix-mismatching, or whose
  sidecar is malformed refuses the backup **before any destination
  bytes are written**, naming every offending file, e.g.
  `backup refused: 1 source file(s) failed their .checksums
  sidecar / metadata check (2026.12.11/t/qty (shorter than recorded …))`.
  The metadata audit covers the symbol dictionary's per-entry CRCs,
  `.attrs` (strict shape + `#end` CRC trailer), `.compression`
  manifests (header CRC + strict parse) and `.layout`/`.parted`
  descriptors — the same checks `admin verify-data` runs — so a
  damaged metadata file refuses both backup paths by name.
- **Online** checks the staged snapshot bytes with the same rules,
  and the snapshot capture itself refuses (naming the file) when a
  column file required by a partition with visible rows is absent
  from the live tree at the cut. A staged file shorter than
  recorded is re-checked against the live source file *in the same
  generation* (append-only prefixes are immutable, so post-cut
  growth to the recorded length proves a race, while a live file
  still missing/short/mismatching in that generation is
  corruption — a column file deleted from the live tree is never
  silently shipped absent). A live file whose generation was
  *replaced* after the cut (seal/vacuum flipped `CURRENT`, or the
  table was dropped) is unverified, never corrupt, so concurrent
  VACUUM/compaction/DROP of other tables cannot false-refuse a
  healthy backup. Plain `verify` and `restore` additionally scan
  the backup's effective file set: a schema-listed column file
  missing from the backup (e.g. taken before this fix) refuses
  both, even with no `source_corrupt` mark.
- Partitions with **no sidecar** (never checkpointed/sealed, pre-F3
  trees) ship as *unverified* — counted in the offline summary
  (`source_unverified_partitions=N`) and the server's online-backup
  source-check log line — never refused for absence alone. A
  schema-listed column file missing from a partition that carries
  data (any non-empty column or recorded entry) **is** refused.
- Verification is prefix-scoped, and the reports say so: a file
  whose recorded prefix matched but which extends past the
  recorded checkpoint length (stale sidecar tail / post-cut
  appends), or which has no sidecar entry at all, counts as
  **partially verified** (`source_partially_verified_files=N`),
  with `source_verified_bytes` (bytes actually CRC-verified)
  against `source_total_bytes` (column bytes examined) in the
  offline summary, the online source-check log line, and
  `BackupReport`. `source_verified_files` alone never means the
  whole file was covered.

To ship a backup of a known-damaged source anyway, pass
`--allow-corrupt` (offline/online CLI, SQL `BACKUP TO … ALLOW
CORRUPT`, library `*_allow_corrupt` / `OnlineBackupOptions::allow_corrupt`).
The backup then completes but is **marked**: the manifest gains one
`source_corrupt\t<rel> (<detail>)` line per failing file, and
downstream handling refuses by default — plain `admin verify`
prints `VERIFY-SOURCE-CORRUPT …` lines and exits 1, `verify --deep`
fails, and `admin restore` refuses (target untouched) unless
`--allow-corrupt` is given there too. The offline summary reports
`source_verified_files=N source_unverified_partitions=N
source_corrupt_files=K` so scripts can gate on K. Restoring a
marked backup with `--allow-corrupt` copies the damaged bytes
exactly as backed up; `admin verify-data` on the restored tree
(§7.3) then names the same files against their sidecars.

#### Backup parallelism is bounded (`ESUYO_BACKUP_THREADS`)

The parallel source scan, the copy+prefix-verify pass and the
post-write deep verify run on a dedicated bounded thread pool,
never on rayon's global all-cores pool: by default
`min(8, cores/2)` workers (at least 2 on hosts with ≥2 cores), so
an online backup on a live node cannot saturate every core with
CRC/SHA-256/copy work and starve foreground INSERTs. Set
`ESUYO_BACKUP_THREADS=<n>` to override (positive integer, clamped
to 1..=64; invalid values fall back to the default). Raising it
speeds large offline backups on an otherwise idle stopped node;
lowering it (e.g. `2`) minimises interference on a busy live node.

#### Known limit: all-zero columns with no sealed row record

A partition whose every column file is zero-length is
indistinguishable from an honestly empty partition from the column
bytes alone, so freshness of the `.checksums` sidecar is what
normally proves damage (a file shorter than recorded is refused,
above). One case is now refused explicitly: a **sealed**
generation whose `.layout` records `body_rows > 0` while no column
file carries any bytes (e.g. every column zeroed and the sidecar
removed or regenerated over the emptiness) — an honest empty seal
records `body_rows = 0` and is never refused. The residual gap,
documented rather than silently shipped: an **unsealed** (or
plain-sealed without a `.layout` row record) partition whose every
column file is zeroed *and* whose sidecar is absent or regenerated
over the emptiness still verifies as an empty partition, because
the tree carries no other surviving row-count evidence to refuse
it by without also refusing legitimately empty partitions. Keep
sidecars (let checkpoints/seals run) and treat any external
zeroing of a whole partition's columns as data loss to investigate,
not as an empty-table signal.

### Incremental backups

`--incremental-from <previous backup>` (or the SQL form) references
files unchanged since the parent — same size, same source mtime,
same CRC and (v3 manifests) same SHA-256 — instead of copying them.
The effective file set of a chain is exactly the **leaf** manifest's
files, with `reffile` entries resolved to the holding ancestor;
files that exist only in an ancestor (e.g. a dropped table's
generation) are never copied on restore. The child manifest carries
`reffile` entries and an `incr_from` pointer (absolute parent path +
parent manifest CRC) and the bytes stay in the parent's `data/`.
Keep the whole chain together; copy/move chains as a unit (a
sibling-relocation fallback by directory name exists, still
CRC-checked). Verify/restore resolve the chain and refuse loudly
(`broken incremental chain …`) on a missing parent, a parent CRC
mismatch, a referenced file the chain does not hold, or a cycle —
before touching any target. Anything changed or new is copied.

### Point-in-time recovery (WAL archiving + `--until`)

Run the server with `--archive-wal <dir>` to continuously archive
WAL segments (sealed segments are immutable; the active segment's
*valid frame prefix* is re-copied on every cycle as it grows — the
active segment file is preallocated, so its physical length never
changes while it grows; each archived copy is length- and
CRC-checked and published tmp+rename). The archiver records the
source timeline's lineage id in the archive
(`.esuyo-wal-lineage`). PITR **refuses a foreign timeline**: if the
archive's lineage id differs from the base backup's, or the archived
record at the base seq does not carry the payload CRC the backup
recorded (`base_crc`), the restore is refused before touching the
target. (Legacy v2 base backups carry neither lineage nor anchor
and replay unchecked — a documented limitation; new backups always
carry both.) Then:

```sh template
esuyo-server admin restore ./backup-online ./db-pitr --until 12345 --wal-dir ./wal-archive
```

restores the base backup and replays archived WAL records
`base_seq+1 ..= until_seq` through the replication apply path.
Replay is transaction-atomic: it stops exactly at `until_seq`, and
an uncommitted transaction's staged rows stay invisible. A missing
archived record (archive gap) refuses loudly and leaves no
half-restored tree. `--until` takes a numeric WAL seq only —
archived WAL records carry no wall-clock commit timestamp, so the
timestamp form of PITR is not supported. The base backup must
record `wal_seq` (online/incremental backups do; offline v1 backups
do not).

### Deep verify

`admin verify --deep` verifies sizes/CRCs/chain as usual, then
restores into a scratch tree, opens it read-only, and compares
per-table row counts and content CRCs against the v2 manifest's
`table` lines. It catches a backup that is CRC-clean but logically
wrong (e.g. files from two different cuts). The scratch tree is
removed afterwards.

### Layout and manifest

A backup is a directory containing:

```text
<dest>/.esuyo-backup-manifest     # manifest (below)
<dest>/data/...                   # byte copy of the source tree
```

The manifest is tab-separated text. Offline backups write v1;
online/incremental backups write the additive v3 (v1/v2 backups
still restore and verify in this build; v2 file lines carry no
SHA-256 and are judged by CRC+size+mtime only):

```text
esuyo-backup\t1|2|3
created_unix_ms\t<milliseconds>
kind\tonline|incremental|offline                  (v2+ only)
wal_seq\t<n>   term\t<n>                           (v2+ only, online/incr)
lineage\t<wal lineage id>                          (v3 only, online/incr)
base_crc\t<crc32c hex of payload of record wal_seq> (v3 only, online/incr)
mode\t<manual|raft>   node\t<node id>              (v3 only, online/incr)
table\t<name>\t<rows>\t<content crc32c>            (v2+ only, per table)
incr_from\t<absolute parent path>\t<parent manifest crc32c>   (incremental only)
source_corrupt\t<escaped "rel (detail)">        (v3, allow-corrupt backups only)
dir\t<escaped relative path>                       (one per directory)
file\t<crc32c hex>\t<bytes>\t<escaped relative path>   (one per file, v1)
file|reffile\t<crc32c hex>\t<bytes>\t<source mtime ms>\t<escaped path>   (v2)
file|reffile\t<crc>\t<size>\t<mtime ms>\t<sha256>\t<path>     (v3)
end\t<file count>\t<total bytes>\t<manifest crc32c>
```

v3 plain `verify`/`restore` check the per-file **SHA-256** whenever
recorded, so a same-size/same-CRC32C content patch (CRC32C is
linearly patchable) is caught on the default path, not only by
`--deep`.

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
  (backup destination included), refuse a symlink
  destination/target (checked with `symlink_metadata`, never
  followed or replaced), refuse source/destination overlap
  (one inside the other), and refuse symlink/special files in the
  source tree. A refused non-empty target is left byte-identical;
  the error names the directory and tells you to remove it
  yourself if it is an incomplete backup left by an older build.
- `backup` holds the **source** data-directory lock for the whole
  run and `restore` holds the **target's**, so both refuse —
  exit 1, "… is locked by another process …; stop the running
  server first" — while a server holds the directory, instead of
  copying a torn mix of live files. The root `.lock` file is lock
  state, not data: it is never backed up or counted (a directory
  holding only `.lock` still counts as an empty restore target).
  For a backup destination that tolerance does not apply: any
  pre-existing entry there, `.lock` included, refuses the backup
  and is left byte-identical.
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

1. Pick the path. For a **live** server use `--online` (above) —
   it never stops writers and cuts at a recorded WAL seq. For a
   **stopped** directory, stop the server serving the data dir
   (graceful shutdown; confirm the process is gone and the pg port
   is closed). The offline path is enforced, not just advised:
   `backup` (source) and `restore` (target) hold the data
   directory's advisory lock (`<data-dir>/.lock`) for the whole
   run, and refuse with exit 1 while a server holds it. Do not work
   around the lock (e.g. with a raw file copy against a live dir):
   column files, the symbol dictionary and WAL segments are
   updated in place, so a live copy can tear across files and
   silently produce a backup that verifies (it is self-consistent
   CRC-wise) yet mixes states. Use `--online` for live servers.
2. Take the backup on the same filesystem if possible (the copy is
   plain file I/O; cross-filesystem works too):
   `esuyo-server admin backup /var/lib/esuyo/data /mnt/backups/esuyo-2026-12-13`
3. Verify independently at any time: `esuyo-server admin verify
   /mnt/backups/esuyo-2026-12-13` → `VERIFY files=N bytes=M src=…
   integrity=sha256 manifest_sha256=<hex>`, exit 0. Plain verify
   checks every file's recorded SHA-256 and the manifest digest
   (when recorded) in addition to CRC32C, so a content change that
   also rewrites the recorded CRC32C still fails (`SHA-256 mismatch`
   / `manifest SHA-256 mismatch`). Any digest/size/manifest mismatch
   exits 1 naming the file. Compare `manifest_sha256` with the value
   printed/recorded at backup time: digests stored *inside* the
   backup directory are unkeyed, so anyone who can rewrite the whole
   directory can recompute them — the pinned external value is what
   anchors the backup. Backups taken before per-file SHA-256 existed
   (v1/v2 manifests) still verify and restore, but print a
   `VERIFY-LEGACY-CRC-ONLY` notice and `integrity=legacy_crc_only`:
   for those, integrity rests on CRC32C alone, which detects
   accidental corruption but not a rewrite that fixes the CRCs.
4. Restore into a **new, non-existent or empty** directory:
   `esuyo-server admin restore /mnt/backups/esuyo-2026-12-13 /var/lib/esuyo/data-restored`
   A non-empty target is refused unchanged.
5. Start the server on the restored dir, then sanity-check:
   `/health` and `/ready` (with `--metrics-listen`), a `SELECT
   COUNT(*)` per table, and `SHOW esuyo_status`. Only then point
   traffic at it and retire the old directory. A restore of an
   online/incremental backup reports its position honestly:
   `admin restore` prints `applied_seq=<wal_seq>` (the backup's cut
   point) and the restored tree's seeded `.repl_state` carries that
   applied/synced/last-write sequence, so the node reports
   `SHOW esuyo_applied_seq` at the backup seq — not 0 — before any
   further replication (and a follower/seed bootstrapped from it
   resumes from that base instead of re-pulling the whole log).
   An offline restore is a faithful copy of the stopped directory
   (including its own `.repl_state`/WAL), prints `applied_seq=-`,
   and replay on open advances `applied_seq` from the copied state.

### Consistency under concurrent writes (verified limits)

The offline `backup`/`restore` path is stopped-directory only: it
holds the source/target advisory lock and refuses a live directory
(§2 runbook step 1). A "backup under load" is produced by the
online path (or the equivalent replication snapshot), covered by
`tests/backup_online.rs`, `tests/backup_offline.rs` and
`tests/backup_snapshot.rs`:

1. **Standalone / stopped directory.** Run the mixed load
   (INSERT/COPY/DELETE/ALTER/DROP+RENAME/SEAL and serial inserts),
   stop cleanly at a statement boundary, then `backup`. The restored
   tree is byte-identical to that stopped tree and equals an exact
   *prefix* of the committed statement history. A raw copy of the
   live tree is **not** supported and can tear across column files,
   the symbol dictionary and the WAL even when its own CRC passes.
2. **Online backup (running server).** `admin backup --online`
   (SQL `BACKUP TO`) reuses the replication snapshot cut below and
   ships it as a v3 backup at a recorded `wal_seq`: writers keep
   running, append-only files are copied only to their visible
   prefixes, and the restored tree equals exactly the WAL prefix
   state at that seq (see the limits below).
3. **Replication leader (snapshot).** `repl::snapshot::create_snapshot`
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
  digest / per-file SHA-256 and size checks (legacy manifests: CRC
  only, reported as such); `restore` refuses a corrupt backup and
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

Automatic failover timing, at the production defaults: when a leader
dies, the survivors elect a new leader in about 2 seconds and writes
resume on it (see `docs/RAFT.md` for the budget breakdown). A leader
that is frozen or partitioned rather than dead is detected the same
way — through missed heartbeats — after which the majority elects a
new leader while the frozen node is unreachable; when it comes back
it rejoins as a follower and catches up. Through the gateway, leader
discovery after an election is normally within a poll or two, but if
a node stops answering status polls altogether (frozen or
partitioned, rather than dead), that node's poll can take up to
3 seconds to time out, so discovery of a leader elected mid-round
can take a few seconds longer; answers from healthy nodes are used
as soon as they arrive. A client connected directly to a node must
expect a connection failure, a not-leader error, or a write timeout
during the election window and reconnect or retry against the new
leader; a write issued through the gateway during an election is
retried onto the new leader without client retry (see
`docs/GATEWAY.md`).

An **offline** backup contains everything in the data dir except
the `.lock` file, including `.repl_state`, the WAL directory and
any Raft state files. An **online** backup ships the data tree
only (committed state at `wal_seq`; no WAL), and restore seeds a
fresh `.repl_state` with `applied_seq`/`synced_seq`/`last_write_seq`
= the backup `wal_seq`, the snapshot base (`snap_base_*`) at the
same seq, and the source WAL lineage — deliberately without copied
`mode`/`node_id` lines, so the restored tree reports the recovered
position instead of seq 0 and joins under its own configured
identity. Restoring
is therefore "rewind this node to the backed-up state", perfect for
disaster recovery of a whole cluster taken while stopped. For
re-joining a *live* cluster, prefer a fresh data dir and let
snapshot/WAL catch-up populate it: starting a restored copy beside
its still-live original gives two nodes the same identity/state
lineage, which Raft/mode discipline may (rightly) reject or, worse,
diverge. When in doubt: whole-cluster stop → backup → whole-cluster
restore.

### Restoring one cluster node from an online backup

An online backup ships the data tree only; restore seeds a
`.repl_state` anchored at the backup's `wal_seq` (applied seq =
snapshot base, carrying the source lineage id but no copied
mode/node identity), so a restored tree is that node's data *as of*
`wal_seq` under its own configured identity. To rebuild one
member without stopping the cluster:

1. Take (or reuse) an online backup from any live node — prefer a
   follower (`--online --addr <follower-pg>`), so the leader is not
   the one paying the copy. The manifest records `wal_seq`/`term`.
2. Stop only the node being rebuilt. Restore the backup into its
   (emptied) data dir, or into a fresh dir if the old one is
   corrupt: `admin restore <backup> <data-dir>`.
3. Start the node with its normal replication flags (`--follow
   <leader-repl>` for manual mode, or its usual `--raft-peer`
   set). Its persisted applied seq is the backup's `wal_seq`; the
   normal snapshot/WAL catch-up replays everything after it and
   the node converges. If the leader has already compacted past
   `wal_seq + 1`, catch-up falls back to a fresh snapshot, as usual.
4. Verify convergence (`SHOW esuyo_status`, applied seq == leader,
   row counts) before returning the node to service.

**Bootstrapping a brand-new Raft cluster from an online backup.**
Exact supported procedure (all steps with the server stopped on the
new nodes; fresh node ids are fine — identity comes from the new
nodes' Raft configuration, never from the backup):

1. Take an online backup from any node of the old cluster (leader or
   follower; verify it without `--allow-corrupt` marks, §2 above).
2. Restore it into the smallest-id node's fresh data dir
   (`admin restore <backup> <data-dir>`) and start the other
   nodes empty — the restored seed heals them by snapshot
   install (step 4). (Restoring into a larger-id node and
   starting it is refused: see "Joining an existing Raft
   cluster from a restored backup" below.)
3. Start all nodes with the **new** peer set (their usual
   `--raft-peer` flags / Raft config, e.g. ids 21/22/23). A
   restored node recognizes the restored-backup shape (empty WAL,
   `applied_seq` == the seeded snapshot base, no Raft meta coverage
   yet) and seeds its log base at `wal_seq`: WAL floor reset to
   `wal_seq`, base log id recorded as purged/snapshot/committed.
   **Only the smallest-id restored node** — the designated
   bootstrap node — additionally persists the configured peer set
   as its voting membership plus an uncommitted vote for itself in
   the backup term. (Membership seeding is load-bearing:
   Openraft treats any node carrying a log id as already
   initialized, so the normal bootstrap `initialize()` is skipped;
   without a persisted membership the restored node would be a
   voteless learner that can never campaign and no leader would
   ever be elected. A restored node with a larger id therefore
   cannot bootstrap the cluster by itself: for a new cluster
   always make the restored seed the smallest-id node, or restore
   the backup into the smallest-id node's dir.)
4. The restored node campaigns at `term + 1`, wins over empty peers
   (longer log), and heals followers that cannot match the base by
   snapshot install; new entries append at `wal_seq + 1` everywhere.
   In manual (non-Raft) mode the same shape is handled at engine
   startup: an empty WAL whose `applied_seq` equals its snapshot
   base has its floor reset to that base, so the leader's tail
   records starting at `wal_seq + 1` append normally instead of
   failing as a log gap forever (follower-backup restores must not
   freeze at the backup seq).
5. Verify before trusting it: a leader is elected, a probe write
   replicates to all nodes, `SHOW esuyo_status` applied seqs agree,
   and a table dump equals the backup's state (plus the probe).
   Kill and restart one node: it rejoins from the same base/tail
   without operator action.

This seeding runs only for that exact shape — a node that already
has log history or Raft meta coverage is untouched.

**Joining an existing Raft cluster from a restored backup (new
node id) is refused at startup.** A backup-restored tree is
seeded only as a bootstrap on the smallest peer id (above). A
restored node with a larger raft id refuses to start in Raft
mode with a clear error naming the supported alternatives, and
its tree is not modified: measured behaviour showed no safe
seeding for this case (seeding membership/a self-vote makes the
node campaign against the live leader and breaks `add-node`
with `has to forward request to: None, None`; seeding only a
fabricated log base makes the leader's catch-up-free
AppendEntries panic the follower and the node never converges —
in either direction, behind or ahead of the leader). To grow a
live cluster by one node, start the new node on an **empty**
data directory with the full peer set including itself and add
it from the leader (`admin --addr <leader-raft> add-node
<id>=<raft-addr> --cluster-secret-file <secret>`): snapshot
install populates it to the leader's exact row prefix (verify
with row dumps and `admin verify-data` `corrupt=0`). To use a
backup's contents, bootstrap a *new* cluster from it on the
smallest-id node (procedure above) — never inject a restored
tree, behind or ahead, into a live cluster as a seeded member.
Rebuilding an existing member in place (same id, stopped node,
restore into its dir) is the separate procedure above.

Do **not** start the restored copy *beside* its still-live original
as an additional node: it shares node identity/lineage. Replace
the original node with the restored copy, or give it a fresh
identity and let it bootstrap empty.

### Recovering a cluster that cannot elect a leader (fenced nodes)

This section covers one specific failure: a Raft cluster in which
the only nodes that could form a majority are *fenced*, so no
leader is ever elected and writes are refused. It happens after an
upgrade when a node was fenced by an older build (see
[A node whose log no longer matches its state](RAFT.md#a-node-whose-log-no-longer-matches-its-state)):
the older build recorded the fence but not the commit point the
current build needs before a fenced node may vote. A fenced node
with no recorded commit point never votes and never campaigns, so
an election that needs its vote can never succeed. In a three-node
cluster the other two nodes still form a majority and elect a
leader that heals the fenced node — leave such a cluster alone
and let it heal. The deadlock is specific to clusters where every
majority needs a legacy-fenced node's vote, above all a two-node
cluster.

Run every command in this section from the directory in which you
built the server, and use `./target/release/esuyo-server` — the
binary produced by the documented release build (see `docs/RAFT.md`)
— in every command below.

Symptoms:

- No node reports `raft_state=leader` for minutes, and writes
  fail with "not leader" / "current leader unknown".
- Either one node's term keeps climbing as it campaigns alone
  (the other node is the fenced one), or every term stays frozen
  (every node is fenced, so nobody campaigns).

**Warning — a wrong reset can discard acknowledged data.**
Resetting a node means losing everything stored only on that
node. Never reset the node that holds the most committed data,
and never edit a meta file until you have identified that node
with `admin status` (procedure A) or verified that every node's
data is identical (procedure B). If neither check comes out
clean, stop and contact support rather than editing files.

#### Confirm the diagnosis

1. Stop client writes. Start the nodes if they are not running,
   and ask each one for its status over its Raft listener (ports
   as in your usual run commands, see `docs/RAFT.md`):

   ```sh template
   ./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt status
   ./target/release/esuyo-server admin --addr 127.0.0.1:26533 --cluster-secret-file secret.txt status
   ```

   Confirm that no node reports `raft_state=leader`, and record
   each node's `applied_seq`, `last_log_index` and `wal_last_seq`.
   Those three numbers decide which procedure below applies.
2. Stop every node and confirm the processes are gone. The fence
   lives in the sibling meta file next to each data directory
   (`<data-dir>.raft_meta.json`, outside the data directory):

   ```sh template
   grep -o '"fenced":[^,]*' node1.raft_meta.json
   grep -o '"fenced":[^,]*' node2.raft_meta.json
   ```

   The diagnosis is confirmed when the node(s) whose vote the
   election needs show `"fenced":true` and the file carries no
   `"fenced_committed"` entry with a value (the older build
   wrote none). If a node shows `"fenced":false`, it is not
   fenced and this procedure does not apply to it.

#### Procedure A — the keeper node still has its log

Use this when at least one node reports `wal_last_seq` above 0
(its log survived). Do not use this procedure when every node
reports `wal_last_seq=0`; use procedure B instead. That node is
the keeper: work out which one
from the status output above — the highest `applied_seq`, then
the highest `last_log_index`. In a two-node cluster this is the
node whose log contains every acknowledged write; the other
node's copies are rebuilt from it. If the two nodes tie on both
numbers, either can be the keeper (the step-5 checks below
confirm the result either way); pick the smaller node id.

1. With every node stopped, take an offline backup of **every**
   node (§2 runbook), not only of the keeper, so that a wrong
   keeper choice can still be undone. For a two-node example:

   ```sh template
   ./target/release/esuyo-server admin backup node1 backup-node1
   ./target/release/esuyo-server admin backup node2 backup-node2
   ```

   (In a larger cluster, back up each node's data directory the
   same way.) A backup covers that node's data directory —
   including `.repl_state` and the WAL inside it — but **not**
   the sibling Raft meta file next to it,
   `<data-dir>.raft_meta.json` (for example,
   `node1.raft_meta.json` beside the `node1` data directory).
   Copy that file too, before you edit or delete anything, for
   every node:

   ```sh template
   cp node1.raft_meta.json node1.raft_meta.json.before-recovery
   cp node2.raft_meta.json node2.raft_meta.json.before-recovery
   ```

   Keep the backups and the meta copies until the cluster is
   verified below.

   **If verification fails, or you picked the wrong keeper:**
   stop writes and every node, then restore from the backups
   (§2): restore each backup into a fresh, empty directory,
   put the saved meta file back beside the restored directory
   under the name that directory implies, and start the
   restored nodes **instead of** the originals — never start a
   restored copy beside a live original. For the example above:

   ```sh template
   ./target/release/esuyo-server admin restore backup-node1 node1-restored
   ./target/release/esuyo-server admin restore backup-node2 node2-restored
   cp node1.raft_meta.json.before-recovery node1-restored.raft_meta.json
   cp node2.raft_meta.json.before-recovery node2-restored.raft_meta.json
   ```

   Then start each restored node with its usual flags (with
   `--data-dir` pointing at its restored directory) and stop
   and contact support if the restored cluster does not match
   the status numbers and counts recorded during the diagnosis.
2. Reset each non-keeper node: delete its data directory **and**
   its sibling meta file, so it starts again empty and unfenced.
   Before running these deletions, confirm again from the status
   numbers that the node you are about to reset is not the
   keeper: if the node you reset holds acknowledged entries
   that the keeper lacks, those acknowledged entries — and the
   only copy of that acknowledged data and log — are lost for
   good. For node2, with node1 as keeper:

   ```sh template
   rm -rf node2
   rm node2.raft_meta.json
   ```

   Check the paths twice before running this: everything under
   them is discarded. Writes that were never acknowledged and
   existed only on a reset node are lost; acknowledged writes
   are not, because the keeper's log holds them (that is what
   the status check in step 1 of the diagnosis established).
3. With every node still stopped, clear the fence on the keeper
   only, leaving its data, WAL and the rest of the meta file
   untouched:

   ```sh template
   sed -i 's/"fenced":true/"fenced":false/' node1.raft_meta.json
   ```

4. Start the keeper first, then the reset nodes, each with its
   usual flags. The keeper campaigns, the empty nodes vote for
   the longer log and catch up by log replication or snapshot.
5. Verify before resuming writes: `admin status` (commands
   above) shows exactly one `raft_state=leader`; issue one probe
   write on the leader; then, on every node, confirm the row
   counts and a checksum agree, and that `applied_seq` has
   caught up to the leader's. A freshly restarted node can
   briefly show fewer rows while its log replays — judge it by
   its caught-up `applied_seq`, not by the first count you see.
   Compare, per table, on each node:

   ```sql template
   SELECT COUNT(*), SUM(id) FROM your_table;
   ```

   (Use a column that exists in your table; the point is that
   the same query returns the same result on every node.)

Clearing the fence on the keeper alone is **not** enough: a
keeper that stays fenced never campaigns, and a fenced peer
never votes for it. Either reset the peer as in step 2 or clear
its fence too — then verify as in step 5 either way. If no
leader appears within about 30 seconds, or
the counts disagree after catch-up, stop writes and contact
support. Do not then reset the keeper: it is the copy the
recovery depends on.

#### Procedure B — every node's log was reset (`applied_seq` and `wal_last_seq` are 0 everywhere)

Use this when the diagnosis numbers show `applied_seq=0`,
`wal_last_seq=0` and `last_log_index=0` on **every** node: each
node's log was discarded when it was fenced (the discarded
segments were copied to `<wal>/damaged-<unix seconds>/` —
preserve that directory until recovery is verified). There is
no log left to elect on or to rebuild a wiped node from, but
each data directory still holds its rows.

1. While the fenced nodes are running, compare every table on
   every node with the same count/checksum query as in
   procedure A step 5. Continue **only if every result is
   identical on every node**. If any table differs, stop and
   contact support: do not clear any fence, because electing
   either node could then lose rows only the other one holds,
   and neither log can recreate them.
2. Stop every node, confirm the processes are gone, and take an
   offline backup of each data directory (§2 runbook):

   ```sh template
   ./target/release/esuyo-server admin backup node1 backup-node1
   ./target/release/esuyo-server admin backup node2 backup-node2
   ```

   As in procedure A step 1, each backup covers that node's
   data directory but **not** its sibling Raft meta file
   (`<data-dir>.raft_meta.json`, for example
   `node1.raft_meta.json`), so copy that file for every node
   before editing anything:

   ```sh template
   cp node1.raft_meta.json node1.raft_meta.json.before-recovery
   cp node2.raft_meta.json node2.raft_meta.json.before-recovery
   ```

   **If verification fails:** stop writes and every node, then
   follow the restore in procedure A step 1
   (`./target/release/esuyo-server admin restore` each backup
   into a fresh, empty directory, put the saved
   meta file back beside its restored directory, and start the
   restored nodes instead of the originals — never beside a
   live original), and contact support if the restored cluster
   does not match the diagnosis.
3. With every node still stopped, clear the fence in **every**
   node's meta file:

   ```sh template
   sed -i 's/"fenced":true/"fenced":false/' node1.raft_meta.json
   sed -i 's/"fenced":true/"fenced":false/' node2.raft_meta.json
   ```

   Do not delete any data directory in this procedure.
4. Start every node. An election can now happen; the elected
   leader keeps its data directory's rows and the followers keep
   theirs (verified identical in step 1).
5. Verify as in procedure A step 5: one leader in `admin
   status`, one probe write on the leader, and identical
   counts/checksums with caught-up `applied_seq` on every node.

#### When to contact support instead

Stop and contact support, without editing meta files or
deleting data directories, when any of these holds:

- the status numbers do not match either procedure (for
  example, the highest `applied_seq` is tied but the nodes'
  row counts or checksums differ);
- in procedure B, any table's count or checksum differs
  between nodes;
- no leader is elected within about 30 seconds of following
  the procedure, or a probe write is not applied identically
  by every node;
- a node fails to start, or reports errors about its log,
  WAL or meta file.

## 3. How online backup stays consistent

A running server's column files are memory-mapped and appended in
place, so a naive file copy can tear across files and mix states
that never coexisted. The online path therefore does not copy the
live tree directly: `backup_online` reuses the replication
snapshot cut (`repl::snapshot::create_snapshot_opts`). A brief
fence (snapshot gate + repl write lock) picks the blocked-durable
WAL seq; sealed partitions are immutable and copied whole;
append-only files are copied truncated to exactly their published
visible row counts at that seq. For a *backup* (unlike a replication
snapshot meant for replay) open-transaction staging is excluded
entirely: the ship loop takes only committed state, and superseded
layout generations (`gen-*` dirs no longer pointed to by `CURRENT`
at the cut) are skipped rather than treated as corruption — so
backups under mixed load, and after `ALTER TABLE` on clustered
tables, succeed instead of failing on transient files. The copy
phase then runs
with writers live (only the seal-publish guard + catalog read
guard held), is paceable (`--rate-limit-mb-s`) and cancellable, and
the shipped bytes are re-CRC'd (and SHA-256'd) into a v3 manifest
recording `wal_seq`/`term`, the WAL lineage id and base record
CRC, and per-table logical stats. The manifest is
renamed in last (inside the hidden staging tree), so an
interrupted backup is detectably incomplete rather than silently
wrong, and the destination itself is only ever replaced by the
single publish rename of a verified tree. Orphan staging trees
left by a killed backup (`<dest-parent>/.<name>.staging-<pid>-…`,
both the snapshot-capture and the publish staging trees) are
swept on the next backup to that destination only when their pid
is dead and they carry the provenance marker this build writes
first into every staging tree; anything else in the parent —
including a hidden directory that merely has a staging-like
name — is left untouched. The destination itself is never
swept or deleted: a pre-existing tree there (complete backup,
legacy manifest-less partial, or user data) is refused
byte-identical, and a symlink destination is refused as a
symlink. The offline
path is unchanged and
still requires a stopped directory (data-dir lock enforced);
restore/verify accept v1 (offline), v2 and v3
(online/incremental) manifests.

## 4. Upgrades: data written by an earlier build

The on-disk and log formats have changed several times: `.schema`
v2 headers and `numeric(p,s)` typmods (including the variable-length
representation for `p > 38` and unconstrained columns), `.repl_state`
fields such as `synced_seq` and `needs_snapshot`, `.seq` sequence
high-water files, `.deleted` pointers / bitmaps and `.layout`
descriptors, new WAL record kinds (DELETE commit 17, sequence
allocation 18, explicit `setval` 19, compression layout event 20,
vacuum layout event 21, UPDATE commit 22, materialized-view publish/drop/
rename 34/35/36), numeric data tags (8–10) and the UUID column data tag 12
(replication protocol v5; older peers are refused at handshake), cluster
generations, and Raft state. This build also stamps every `.schema` file
with an `ESUYO-FORMAT-<n>` on-disk format marker (v3, bumped for matviews
so a v2 binary refuses a matview-bearing directory); a marker this build
cannot read is a hard refusal. See
`UPGRADING.md` for the exact stop-all procedure.

### Direction of compatibility

| Operation | Result |
|---|---|
| New binary opens an **old** data directory | **Supported.** All old spellings are read and no rewrite is performed (schema v1/v2-without-typmod, WAL frames v1/v2, old record kinds/tags, old `.repl_state` without the new fields, absent `.seq`/`.deleted`/`.layout`). Rows compare equal and the new build keeps writing. |
| Old binary opens a **new** data directory | **Refused (no downgrade).** The v3 `.schema` format marker (bumped for materialized views) exceeds a v1/v2 reader's maximum, so the directory is refused outright rather than silently answering `table not found: "mv"` for a view the old binary cannot decode. Do not restore a new-build backup into an old build. |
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
- `.checksums` sidecars (§7.3): an older directory has none and is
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
sequence whose durable high-water lives in `<data-root>/.seq`. The
leader allocates in blocks of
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

### Checking this yourself after an upgrade

Stop every node, install the new build everywhere, then (per
[UPGRADING.md](UPGRADING.md)): start the new build on the old
directory, confirm row counts and a representative ordered
`SELECT` match your pre-upgrade snapshot, run
`admin verify-data`, and only then resume writes. A peer on a
different replication protocol version is refused at connect time
(the follower applies no records), and a record this build cannot
decode poisons the follower with an explanation instead of being
silently skipped.

## 5. Allocator / RSS tuning

Arena retention is real: glibc keeps a heap of freed pages per
concurrently allocating thread, so anonymous RSS can stay well
above the live working set after a peak — in constant-volume
tests most of the post-seal anonymous growth was free pages
stranded in fragmented arenas while live data stayed flat
(dozens of arenas per process). To counter that, on Linux with glibc
`esuyo-server` and `esuyo-gateway` apply allocator tuning at
startup and run a small housekeeping thread:

- `mallopt(M_ARENA_MAX, 16)`: cap the number of per-thread arenas
  (glibc default is 8 per core), halving the number of fragmented
  free pools that can never coalesce back to a heap top.
- `mallopt(M_TRIM_THRESHOLD, 65536)`: return freed heap-top pages
  to the OS sooner, per arena (glibc default is 128 KiB).
- A thread calling `malloc_trim(0)` every 10 seconds, handing the
  main arena's free heap top back to the OS.

In constant-volume tests this tuning roughly halved retained
anonymous RSS versus the untuned build at the same statement
count, with the query workload within +2% in ABBA speed tests.
Keep monitoring RSS anyway: tuning reduces retention, it cannot
make a growing live working set flat. Column-file pages are
file-backed (mmap), count in RSS but are reclaimable, and are not
part of this effect.

Operators may override either knob with the environment
(`MALLOC_ARENA_MAX`, `MALLOC_TRIM_THRESHOLD_`); a valid positive
value there wins over the built-in default. Note that aggressive
caps (`MALLOC_ARENA_MAX` of 8 or less) serialise allocation across the
many concurrently running threads and could slow the query paths
in speed tests, and lowering the mmap threshold
while capping arenas regressed queries by more than 25%, so the
mmap threshold is left at the glibc default:

```sh template
MALLOC_ARENA_MAX=32   ./target/release/esuyo-server --data-dir ./db --listen 127.0.0.1:5432   # example override: looser cap, more retained RSS
```

**Operator memory ceilings.** `--query-memory-limit-bytes` and
`--result-memory-limit-bytes` set per-session safety ceilings, not
just defaults: when the operator value is positive, a non-superuser
session may only lower it (a smaller positive value) or reset it to
the operator value (`RESET` / `SET ... TO DEFAULT`); raising it or
setting `0` (disabled) fails with SQLSTATE `42501`
(`permission denied to set parameter "..."`). Superuser sessions are
unrestricted. The effective current user decides, so
`SET ROLE <plain>` from a superuser login is gated like a plain
login until `RESET ROLE`. A startup-packet
`options=-c esuyo_query_memory_limit=...` value above the operator
limit is dropped for non-superuser logins (the session then uses
the login role's stored value when it has one, else the operator
value — identically on direct connections and through the
gateway). An operator value of `0`
(no limit) leaves the setting fully client-controlled. The
process-wide `--total-memory-limit-bytes` budget has no session
setting and applies to every session regardless.

### Writer priority under mixed load

While clients are writing (INSERT, UPDATE, DELETE, MERGE, COPY, TRUNCATE, COMMIT), write statements run on a dedicated writer lane, and SELECT scans run on a separate scan pool with one thread fewer than the machine has cores, at a lower scheduling priority. Writes therefore do not queue behind long scans. When no client is writing, scans use every core as before.

The price is about one core's share of reader throughput while writers are active (roughly 15-18% on a 6-core machine in our measurements); single-reader latency without writers is unchanged.

Environment variables, read by the server process:

| Variable | Default | Effect |
|---|---|---|
| `ESUYO_WRITER_LANE` | on | `0` turns the writer lane and the scan reservation off (all statements share one pool, as in earlier builds). |
| `ESUYO_WRITER_SCAN_THREADS` | cores - 1 (at least 1) | Scan threads used while writers are active. Lower favours writers more; set it to the core count to give readers every core. |
| `ESUYO_WRITER_SCAN_NICE` | `10` | Unix nice value of those scan threads (0-19; higher favours writers more). |

The scan reservation is not used on machines with 2 cores or fewer.

## 6. Storage tiers: operations notes

With `--tier <name>=<path>` (repeatable) the server keeps daily
partitions across several directory roots; the data dir is always the
`hot` tier. Placement state lives in the hot root as small text files
(operator-visible, safe to inspect, do not hand-edit while the server
runs):

| File | Meaning |
|---|---|
| `.tiers` | `<tier>\t<root>` per extra tier (persisted at open) |
| `.tier-locations` | `<YYYY.MM.DD>\t<tier>` durable placement record |
| `.tier-policy` | `<tier>\t<days>` automatic age policy |
| `.tier-move-<date>.journal` | in-flight move journal (transient; settled at open) |
| `<tier-root>/.tier-staging/` | move staging area (transient) |

Operational rules:

- **Missing tier root = refused boot.** A tier recorded in `.tiers`
  whose root directory does not exist makes the open fail loudly.
  Storage accounting is defined by these files: partitions placed in
  the missing tier would otherwise be invisible. Fix the mount/path
  and restart; there is deliberately no “start without it” flag.
- **Capacity precheck.** A move refuses (with a `StorageFull`-style
  error naming the tier and free bytes) when the target filesystem
  cannot hold the full partition plus 1 MiB margin — checked before
  any journal or copy starts. Watch per-tier free space before bulk
  `MOVE PARTITIONS … OLDER THAN …` runs; moves are sequential per
  statement and a failure stops the statement (already-moved dates
  stay moved).
- **Policy mover.** `SET TIER POLICY warm AFTER '30 days', cold AFTER
  '365 days'` persists and starts the background sweeper
  (`--tier-policy-scan-secs`, default 30). Sweeps are best-effort per
  partition: failures are logged (`warning: tier policy move …`) and
  recorded as the tier registry’s last error; they never abort the
  sweeper or the server. `--tier-move-rate-bytes-per-sec` caps copy
  throughput so ingest keeps priority. A MOVE of a partition that is
  being written faster than the move rate may fail with a retryable
  error; move cold partitions instead.
- **Backup/restore and snapshots collapse tiers.** Offline backup
  reads the live copy from whichever tier holds each date and writes
  a single hot-layout tree (tier state files are excluded); a backup
  with a recorded tier root missing is refused rather than silently
  incomplete. Replication snapshot install does the same collapse
  onto the follower’s hot root — placement never travels, and each
  node re-derives its own layout from its own `--tier` flags/policy.
- **After a snapshot install**, the follower’s previously tiered date
  directories may remain orphaned under its old tier roots
  (unreferenced by the placement record). They are safe to delete
  once the node is healthy and caught up.
- **Introspection:** `SHOW TIERS` / `pg_tier_partitions` list one row
  per date (tier, bytes, rows). A mapped date whose live directory
  vanished still lists with 0 bytes so the damage stays visible.
- Journal recovery at open rolls interrupted moves forward (COMMIT
  journal present) or back (no COMMIT); a corrupt journal refuses the
open with the exact file named — repair by restoring the recorded
  tier roots, then restart (recovery is idempotent).

## 7. Durability guarantees

This section is the contract for what a client acknowledgement
(or an apparently successful query) means under power loss. It
covers the WAL modes (`--wal-sync`), the manual-replication ack
modes (`--ack-mode`), Raft, the no-WAL standalone paths, directory
fsyncs at publish points, and bit-rot detection in checkpointed
column files.

### 7.1 What an ack means: `--wal-sync` × `--ack-mode`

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
matters; see the crate-level docs in `src/lib.rs`. The SQL
`Engine` surface defaults the other way: a disk engine opened
without replication syncs before acking each autocommit write
(`EngineOptions::sync_on_commit`, default `true`); set it to
`false` to batch and call `engine.sync()` at your own durability
points. Replicated/server engines are unaffected (WAL sync).

### 7.2 Directory fsyncs at publish points

A file rename/truncate is only power-loss durable once its parent
directory is fsynced. Outcome-deciding publish points therefore
fsync the directory **strictly** (errors propagate; the operation
fails loud or bans writes rather than reporting success): schema
and attribute atomic writes, ALTER journal write and removal,
cluster-config and `CURRENT` generation flips, primary-key file
publishes, segment publish after segment fsync, COPY journal
discard, DROP config removals, view/index stores, generation
removal on rollback, and the live-partition deferred sync
(including the `.checksums` sidecar write in §7.3).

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

Checkpoint syncs: the checkpoint that advances the
`synced_seq` watermark syncs **exactly the data tree** (every
regular file under the data root, then directories deepest-first)
instead of `syncfs`-ing the whole filesystem — a whole-filesystem
sync flushes unrelated processes' dirty pages on a shared host
and can stall a writer after a large
COPY. The throttled *periodic* checkpoint (the replay-tail bound
on the leader write path) runs on a detached thread and certifies
at most the `applied_seq` sampled when it started, so INSERTs
never wait on it; apply-time durability checkpoints (schema
epochs, DELETE/UPDATE commits, drops) remain synchronous. This includes the
inherent one-follower-fsync-per-row cost of
`--ack-mode replicas=1` for synchronous clients.

### 7.3 Bit-rot detection in checkpointed column files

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
   offline over the whole tree, pure read (no lock, no recovery),
   plus a column-length audit that needs no sidecar: every column
   of a partition must hold the same number of complete rows. A
   column file truncated by whole rows or by part of a row, columns
   that disagree on the row count, a variable-length column whose
   offset entries and data blob disagree, and a compressed
   partition whose files disagree with its manifest are all
   reported as `LENGTH …` lines naming the counts. Beyond the
   column data it also audits the metadata files the engine relies
   on when opening a tree — each partition's attribute flags
   (`.attrs`), its sealed-layout descriptor (`.layout`) and symbol
   partition index (`<symbol>.parted`), the table's cluster setting
   (`<table>.cluster`), the replication state file (`.repl_state`),
   the symbol dictionary (`sym`, length-prefixed entries since disk
   format v5; the legacy one-symbol-per-line format is also audited):
   it must have no duplicate entries and no torn final entry, must
   decode as UTF-8, and must contain every symbol id the columns
   actually use — and
   the `.schema` table header of each partition. Metadata that
   disagrees with the column data, cannot be parsed, or was cut
   short is reported as a `META <partition> <details>` line and
   counts as corruption. One shape is reported as a `WARN …` line
   instead and does not affect the exit code: after
   `ALTER TABLE … DROP COLUMN` (or a column type change), the
   published layout descriptor still describes the pre-ALTER
   columns, because ALTER does not rewrite it — the engine loads
   that shape cleanly, so it is stale by construction, not damage.
   Files the engine can rebuild from the data itself are not
   flagged merely for being absent. The same metadata audit, with
   the same `META`/`WARN` classification, is part of the offline
   backup pre-check, so a backup is refused (unless run with
   `--allow-corrupt`) exactly when verify-data would report
   corruption, and accepted in the `WARN` shape above. The checks are
   structural cross-checks against the data, not checksums: a
   same-length rewrite that keeps every cross-check passing (for
   example different text on a dictionary line) cannot be detected,
   because the dictionary carries no checksum of its own. Exit 0 =
   clean, 1 = any mismatch, corrupt sidecar, length problem or
   metadata problem, 2 = usage
   error. The summary line reports `partitions=N corrupt=M
   unprotected=K`; when K is above zero it also prints
   `K partitions unprotected (no checksum yet)`. Unprotected
   partitions are raw partitions that have not been checkpointed
   or sealed yet, so they have no sidecar to compare against:
   unequal or partial column lengths in them are still caught by
   the length audit, but same-length damage inside their files
   cannot be detected until the next checkpoint or seal writes a
   sidecar (compressed partitions are protected by their container
   checksums instead and are never counted unprotected). Run it
   after suspected media errors and before trusting a restored
   directory.

   One limit of the `.schema` `#table` identity check is worth
   stating plainly. The `#table` number is a table *identity*
   assigned at CREATE and carried across `RENAME TO` unchanged, so
   a renamed table verifies clean under its new name: the accepted
   numbers are the current name's derived id and the id recorded
   for that name in `.repl_state` (`name_epoch` lines). When the
   tree carries any such line, a missing or zero line for a name
   that still has partitions, together with a foreign `#table` id,
   is reported as corruption. When the tree carries **no**
   `name_epoch` lines at all (`.repl_state` deleted or never kept
   with the copied data, or a pre-epoch tree), there is nothing to
   compare against: the check accepts any single identity number
   the table's partitions agree on, because that is exactly what a
   completed rename leaves behind. Hand-copying, swapping or
   hand-restoring another table's directories under a different
   name in such a tree is therefore **not** detected, and neither
   is a uniform rewrite of every partition's `#table` id. Name
   reuse after a rename (a fresh table under the old name beside
   the renamed one) likewise shares the original identity number
   by design and cannot be separated by this offline check;
   restoring a pre-rename copy over the renamed name also matches
   the recorded identity. Keep `.repl_state` with the data you
   back up or archive, and treat `verify-data` rc=0 in an
   epoch-less tree as "internally consistent", not as proof that
   the directories were never copied by hand. If the server was
   killed mid-rename, restart it once so the rename finishes or
   rolls back and its epoch record lands, then verify. The same
   first start heals an upgraded pre-epoch tree: on writer open the
   server backfills a `name_epoch` line (seq 0, the table's carried
   identity, persisted atomically) for every live table that lacks
   one, so a tree left "mixed" by an older build (records for some
   tables, none for a renamed older table) becomes complete before
   any audit runs; read-only opens never write, and a tree never
   opened by this build keeps the no-evidence fallback above. Each
   cluster node backfills from its own catalog — the identity
   written is the converged `#table` id, identical on every node,
   and seq 0 cannot stale-skip any record, so local backfill cannot
   diverge. After upgrading such a tree, start the server once
   before offline verify/backup.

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
