# Independent review: online backup / restore / PITR

Reviewer harness: `scripts/review_backup/rb.py` (+ probes `probe1.py` …
`probe12.py`, `eio_shim.c`), run on the Linux benchmark laptop against a
from-source debug build of this tree. All product-source claims below were
reproduced with the harness; counts are from the run logs under
`~/bench/wt-review-backup/run/` on the laptop.

Branch under review: `feat/online-backup` merged with `main` (this worktree).
Design doc: `docs/design/ONLINE-BACKUP.md`.

## Headline findings

### HIGH-1 — Online backup fails outright under mixed concurrent load (~50–70%)

`BACKUP TO` frequently errors with

```
corrupt replication log: snapshot file "<part>/.seg-<txid>--<col>" missing from staging tree
```

i.e. the backup layer requires every snapshot-manifest entry to still exist
in the staging tree, but snapshot copy legitimately omits transient
open-transaction segment files that were published (renamed away) after the
fence. The failure is loud and the destination is cleaned up (absent, no
staging leftovers) — no bad backup is produced — but backups taken during
normal mixed traffic fail most of the time. Authors' own under-load test
(4 autocommit insert writers, one backup) does not exercise explicit
transactions + DDL + COPY + seal churn together.

Measured (harness `underload`, 9 writer threads: single-row INSERT,
multi-row INSERT, COPY, UPSERT, UPDATE, DELETE, explicit cross-table
transactions held open ~3 ms, TRUNCATE/ALTER churn, SEAL/VACUUM/COMPRESS
loop): 100 rounds, first BACKUP attempt failed in 69 rounds; after one
immediate retry, 47 rounds still had no backup at all. In the 53 rounds
where a backup succeeded, every coherence check passed (see negatives).

Minimal repro: the harness underload writer set, or `probe3.py` combos
(`tx` + `ddl`, 1/10 failures; full set, ~50%). Single-pattern writers
(tx alone with 3 ms holds, inserts alone) passed 12/12 in `probe2.py`, so
the trigger is the combination/rate, plausibly the race window widening
under contention.

### HIGH-2 — Backup after ALTER TABLE on a clustered table always fails until server restart

Deterministic, no load needed:

```sql
CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym);
INSERT INTO t VALUES (...);
ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77;
BACKUP TO '/tmp/bk';
-- ERROR corrupt replication log: snapshot file "1970.01.01/t/gen-000001/.layout"
--        missing from staging tree
```

Every subsequent online backup fails the same way (also after DROP COLUMN)
until the server is restarted; after restart backups work again. Plain
(non-clustered) tables are unaffected (`probe7.py`: seal/no-seal variants
fail, plain-table variant passes). Same root class as HIGH-1: snapshot
entries for superseded layout generations are not present in the staging
tree, and the backup ship loop treats that as corruption.

### HIGH-3 — Incremental restore resurrects files deleted between parent and child

`resolve_chain` overlays manifests root→leaf as a union (`src/ops.rs`
"Overlay root -> leaf"): files that exist in an ancestor but were deleted
before the child (e.g. a dropped table's partition generation, its
`CURRENT` pointer and `.layout`) remain in the effective file set and are
copied on restore. Consequences, reproduced two ways:

* Depth-10 chain with DROP TABLE + CREATE TABLE (same name/schema) between
  links: restoring link4 yields 130 rows in `t` (100 dropped rows
  resurrected + 30 new) instead of the live 30. `--deep` verify catches
  this (row count vs manifest), plain `restore` does not.
* Minimal (`probe8.py`): parent taken on sealed `t` (100 rows); DROP +
  CREATE + 30 rows; full backup restores correctly (30), incremental child
  restores the OLD 100 rows and loses the new 30 — parent-only
  `CURRENT`/`gen-000001` files are copied over the child's flat layout and
  the engine then reads the old generation.

Correct semantics would be: effective set = leaf manifest entries, with
`reffile` entries resolved to the holding ancestor — ancestor-only files
must not be copied.

### HIGH-4 — BACKUP inside an explicit transaction ships uncommitted (even later-aborted) rows

```sql
BEGIN;
INSERT INTO t VALUES (..., qty=990);          -- staged, uncommitted
BACKUP TO '/tmp/bk';                           -- succeeds
ROLLBACK;                                      -- row never commits anywhere
-- restored backup CONTAINS qty=990
```

Both the commit and abort variants leak the staged row into a backup that
verifies (plain and deep) and restores it as committed data. Mechanism:
open-transaction `.seg-*` staging files are included in the snapshot for
replay purposes; the shipped backup drops `snapshot.manifest` (which
carries the `open_tx` section) and the restored engine publishes the orphan
segment files on open. Deep verify agrees because table stats were computed
from the same staging-engine open. This breaks the design's central claim
("the seq never passes an open transaction's first chunk" ⇒ backup = state
at `wal_seq`): the backup contains rows whose commit record is after
`wal_seq` — or nonexistent.

Relatedly, under-load backups whose snapshot races a committing tx are the
HIGH-1 failures; when there is no race, the leaked-segment path makes them
"succeed" incorrectly.

### HIGH-5 — `--archive-wal` archiver freezes the active segment; PITR then cannot reach most of the WAL

With a server running `--archive-wal <dir>` (segment size 16 KiB forced for
the test; default is 64 MiB), the archiver copies the *active* segment once
— when it contains only 394 bytes of records (seqs 148–151) inside a
64 MiB preallocated file — and never updates it again, because
`archive_wal_segments` skips a destination whose length equals the source
length, and the preallocated length never changes while the segment is
active. The archived segment is a 64 MiB file (real zeros, not sparse) of
which only the first 394 bytes are records.

Consequence: `restore --until <seq>` against the archiver-produced archive
fails loudly ("archived WAL record 152 is missing (archive gap)") for every
seq ≥152 of a 230-seq stream, even though the same restore against a copy
of the source WAL segments (post-shutdown) succeeds to the final seq.
PITR through the documented continuous-archiving path is therefore broken
beyond the first snapshot of each active segment; failures are loud (no
wrong data), which is the only saving grace. The authors' PITR test
archives once via the library call after writes quiesce, which masks the
freeze.

Before the gap, the boundary sweep is clean: 145/145 seqs from base to 151
restore to exactly the model state (including multi-record explicit
transactions, COPY batch, ALTER, SEAL/VACUUM windows), kind 29 (CREATE
FUNCTION) and kind 31 (CREATE INDEX) replays verified callable/indexed at
their seqs. Kind 30/32 probes were rerun against the corrected archive
(see final PITR section).

### HIGH-6 — PITR replays a foreign timeline's WAL silently

Restoring cluster A's base backup with cluster B's WAL archive (`--until`
any seq > base) *succeeds* and applies B's records (6 foreign rows
verified in the restored tree, values from B). There is no
timeline/cluster identity check in the archive or the replay path — the
manifest carries `term`, but both sides were term 1 and no lineage
identifier is compared. A mislabelled or swapped archive directory
silently produces a tree mixing A's base with B's writes. (The same
applies to any two standalone servers with matching schemas.)

### HIGH-7 — A new Raft cluster bootstrapped from an online backup never converges

An online backup of a Raft node ships no usable Raft state: no
`.repl_state`, no WAL (see MED-3). Restoring such a backup *into a live
existing cluster node in the same slot works* (the node re-bootstraps and
converges — verified for both the manual leader/follower topology and a
Raft 3-node cluster), but bootstrapping a **new** 3-node Raft cluster from
the backup fails, whether the new cluster reuses the source node IDs
(1,2,3; `probe12.py`) or uses fresh IDs (21,22,23; harness `cluster`
phase):

* the restored node becomes leader with the backup's data visible
  (44 rows in the fresh-ID case; 30/30 in the same-ID case),
* a subsequent client write to the leader is **acknowledged**,
* the followers never converge: after 60 s they are still at
  `applied_seq=2`, `role=replica`, and queries return
  `table not found: "rt"` — they never receive the restored state or the
  new write.

That is a silent divergence: the leader acks writes the followers never
see, with no error on any side. An operator following the documented
"restore backup → form cluster" path gets a cluster that looks elected
and healthy (`SHOW esuyo_status` shows a leader) but is permanently
split. The supported split is: restore into an already-formed cluster
node (same slot), let it re-bootstrap from the leader, then promote via
normal election.

### MED-1 — Concurrent BACKUPs to the same destination can delete a successful backup

Three simultaneous `BACKUP TO` the same dest: in 2 of 6 trials (plus 1 of 3
in an earlier run) at least one caller reported OK but the destination was
ABSENT afterwards — a failing sibling's cleanup (`remove_dir_all(dest)` for
a dest that did not exist at its start) deletes the completed backup.
Other trials show spurious `No such file or directory` errors from the
shared manifest temp name (`<manifest>.tmp-<pid>` — same pid for all
concurrent backups in one server). No lock prevents concurrent backups to
one destination. Concurrent backups to *different* destinations all
succeeded and deep-verified.

### MED-2 — Incremental integrity is CRC32C-only, and plain verify/restore trust it fully

A backup file replaced with different content of the same size and same
CRC32C (constructed by damaging one byte and patching 4 bytes to restore
the CRC — CRC32C patching is linear and trivial) keeping the recorded
mtime passes plain `verify` and `restore`; the restored tree silently
contains the altered values (`probe11.py`: collided `qty` column of a full
online backup — plain verify OK, plain restore OK with corrupted rows,
`--deep` verify correctly refuses with "content CRC mismatch"). Plain
verify/restore are the documented default path, so backup integrity
against a writer to the backup store is only CRC32C-deep; `--deep` is the
only integrity check with logical coverage. (Same-size/same-mtime content
change *without* CRC collision is correctly refused — CRC mismatch,
verified on an incremental parent.)

### MED-3 — Restored online backups carry no replication identity/seq state

Online/incremental backups ship no `.repl_state` and no WAL (snapshot
excludes both; `snapshot.manifest` is dropped at ship time). A restored
standalone server reports `applied_seq=0`, not the manifest `wal_seq`.
`docs/OPERATIONS.md` §2 runbook step 3 claims the opposite for cluster
restore ("Its persisted applied seq is the backup's `wal_seq`"). In
practice the node must re-bootstrap (snapshot/WAL catch-up from seq 0);
see cluster results below for whether convergence still succeeds.

### LOW-1 — Server-side backups are not cancellable by killing the client

SIGKILL of `admin backup --online` (25/25 trials) does not stop the
server-side backup: the destination appears, complete and valid, seconds
later. An operator who kills the client believes the backup aborted.

### LOW-2 — Killed server backups leak orphan staging trees

SIGKILL of the server mid-backup (25/25) is safe (destination absent,
source restarts intact), but leaves `.bk.staging-<pid>-<ts>` full data
copies in the destination's parent directory indefinitely. They are
world-readable under a default umask (see security section).

### LOW-3 — Backup file permissions follow server umask; no warning documented

With umask 022 the backup tree is `0755` dirs / `0664` files (world-
readable); with umask 077 it is `0700`/`0600`. Nothing in the backup code
tightens modes, and neither `docs/OPERATIONS.md` nor
`docs/design/ONLINE-BACKUP.md` mentions backup permissions. Everything in
the data directory ships verbatim — including a cluster-secret file placed
inside the data dir (reproduced: shipped byte-identical). The server
password itself is *not* stored in the data dir/backup (no password or
SCRAM material found in a scram-auth server's backup). There is no SQL
role catalog in this build (no `CREATE ROLE`; see below), so no password
hashes exist to leak today — but any secret file an operator places in the
data tree is copied.

## Things that held up (negatives, with evidence)

* **Coherence of successful backups under load:** in all 53 successful
  underload rounds (100 attempted), restored state matched an independent
  model: no torn rows (`px == qty` invariant), no duplicate serial ids,
  keyed/UPSERT state coherent (`v == id*10`, unique keys), cross-table
  transaction atomicity (markers in tables `a`/`b` always equal sets),
  BEFORE-sentinel present / AFTER-sentinel absent in every round,
  ALTER ADD/DROP COLUMN never half-applied. Plus per-round
  `verify --deep` on every successful backup.
* **kill -9 (server / client / manifest window):** 25 server kills → all
  destinations absent (never silently bad), source restarts with all rows
  coherent. 25 client kills → all VALID (LOW-1). 40 manifest-window kills
  → 38 VALID / 2 ABSENT / 0 refused-but-present / 0 bad. Destination is
  always either complete-and-deep-valid or refused/absent.
* **Destination validation:** inside-data-dir (lexical, missing parents,
  via symlink into data, `..` traversal), dest == data dir, dest = parent
  of data dir, dest = `/`, existing non-empty dir, existing file, parent
  is a file, empty string — all refused with the pre-existing content
  intact. Empty dir, symlink-to-empty-dir outside, quote/newline/trailing-
  slash names, deep missing parents, relative paths (land in server CWD),
  SQL-injection-looking names — handled sanely, tables intact.
* **Non-admin BACKUP (42501):** held for simple query, extended protocol,
  prepared statements, leading comments/whitespace/newlines, inner
  comments, lowercase, multi-statement simple query (`SELECT 1; BACKUP…`),
  semicolon-first — for a non-admin user under trust auth, with admin
  controls succeeding on the same vectors (raw pgwire client, fixed
  startup packet; `probe5.py`).
* **Disk-full / EIO:** ENOSPC via filled `/dev/shm` → loud 53100, dest
  absent, no staging leftovers, server unaffected. RLIMIT_FSIZE on the
  offline CLI → loud failure, dest refused. LD_PRELOAD EIO on write /
  rename / fsync (path-gated) → loud failure, dest absent, server alive.
* **Incremental chain mechanics (where not superseded by HIGH-3):**
  depth-10 chain verifies deep at every link; parent deleted → verify/
  restore refuse loudly with no target created; sibling relocation of the
  whole set works; parent manifest CRC mismatch (swapped different
  backup) refused; hand-crafted self-cycle refused (no hang); same-size
  content change with preserved mtime refused by CRC.
* **PITR boundary sweep:** every seq before the archiver gap (HIGH-5)
  restores to exactly the independent model state at that seq — see §PITR.
  Corrupt/truncated archived segments at valid record offsets are refused
  loudly, never silently applied.

## Security notes

* Backup authorization over the wire is a first-word check
  (`sql_is_backup`) in the single pg funnel — effective against every
  vector tried, but it is a textual check; the multi-statement simple
  query path is safe because the server re-enters the funnel per
  statement. `PREPARE` is unsupported (`0A000`), closing the
  prepare-then-execute route.
* The admin check compares the connection user to the single configured
  `--user`. Under `--auth trust` any client can claim that name (documented
  loopback-only trust mode; not a backup bug).
* `tokio-postgres` promotion (owner asked for exact statement): it was
  already a dev-dependency (`Cargo.toml` dev-dependencies, retained) and
  already in `Cargo.lock` (0.7.19, with all its transitive deps locked).
  The branch adds it as an *optional* dependency under the `server`
  feature (default-on) so `esuyo-server admin backup --online` can act as
  a pg client. No new crates enter the lockfile and no versions change;
  the cost is that shipped server binaries now link a PostgreSQL client
  stack (postgres-protocol/types, whoami, rand, …) that previously only
  test binaries linked. Builds with `--no-default-features` exclude it.
  The CLI parses responses from whatever server `--addr` points at —
  standard client exposure, worth knowing if operators point it at
  untrusted endpoints.

## Scope corrections vs. the review brief

* WAL kinds 33–37 do not exist in this tree. `docs/WAL-KINDS.md` lists
  33 (role catalog), 34–36 (matviews), 37 (constraints) as belonging to
  feature branches "not on main"; the merged tree has kinds 29–32 only
  (UDF create/drop, index create/drop). `CREATE MATERIALIZED VIEW` is
  explicitly unsupported, `CREATE ROLE/USER` do not exist, and
  `ADD CONSTRAINT`/`ADD CHECK` are unsupported. PITR replay therefore
  covered kinds 29–32 plus the pre-existing kinds; there are no
  role/matview/constraint records to replay in this build.
* `--prefer-follower` only changes which pg listener the operator points
  at (documented); BACKUP is node-local. Follower backups were tested
  direct-to-follower.

## PITR results (final)

Harness `pitr` phase plus `probe9.py`/`probe10.py`. Base backup taken at
`wal_seq=7` (standalone, `--archive-wal` with 16 KiB segments), then a
224-record stream (seqs 7..230) mixing single/multi-row inserts, an
explicit multi-record transaction, COPY, UPDATE, ALTER, SEAL/VACUUM,
CREATE FUNCTION (kind 29), CREATE INDEX (kind 31) and their drops
(kinds 30/32).

* **Boundary sweep:** restoring `--until <seq>` for every seq 7..230 and
  comparing the full dumped state against an independent model: all seqs
  before the archiver gap restore exactly (147/224 in the final run; the
  gap point moves run-to-run — seq 152 in the first run, 154 in the
  second — because it depends on when the archiver first snapshots the
  active segment, HIGH-5). Every mismatch in the sweep is the archiver
  gap refusal; there were **no** model mismatches at any seq where the
  restore succeeded. Against a corrected archive (source WAL segments
  copied after graceful shutdown) PITR succeeds to the final seq 230,
  confirming the replay engine itself is sound and only the continuous
  archiver is broken.
* **Kind replay (kinds 29–32, corrected archive):** kind 29
  (CREATE FUNCTION) replays and is callable at/after its seq; kind 31
  (CREATE INDEX) replays and the index is usable; kinds 30/32 (drops)
  replay cleanly. No kind 33–37 records exist in this build (see scope
  corrections).
* **Archive attacks (valid record offsets, `probe10.py`):** flipping a
  byte at offset 100 and at offset 8000 of the active segment, truncating
  the segment to 8000 bytes, and zeroing bytes 8000–8200 are **all refused
  loudly** ("archived WAL record N is missing (archive gap); refusing to
  restore past it") with no target tree produced. Missing segment,
  duplicate segment under a later name, `until` below the base seq,
  `until` beyond the archive, and a missing archive directory are likewise
  refused. `until == base` with the archive directory absent succeeds
  (INFO: no replay is needed, so this is arguably correct, but it is
  undocumented).
  *Methodology note:* an earlier corrupt/truncate attempt at a large
  offset (past the valid records, inside the 64 MiB preallocated padding)
  "succeeded" — correctly, since no records were damaged; the valid-offset
  versions above are the meaningful ones.
* **Foreign timeline (HIGH-6):** cluster A's base + cluster B's archive
  restores and applies B's records silently.

## Incremental results (final)

Depth-10 chain (full + 9 incrementals, with ALTER, SEAL, DROP+CREATE in
the middle). Deep verify passes at every link **except link4** — the
first link after DROP TABLE + CREATE TABLE — which fails deep verify
(row count 130 vs manifest 30) and, per HIGH-3, plain-restores wrong
silently. All chain-integrity attacks refuse loudly: parent deleted,
parent replaced by a different backup, hand-crafted self-cycle (no hang),
parent byte-flip, same-size content change with preserved mtime
(CRC mismatch). Sibling relocation of the whole chain verifies. The
CRC-collision demonstration on a live leaf file is in MED-2 (`probe11.py`);
on a full backup the plain path is silently wrong and `--deep` catches it.

## Cluster results (final)

Harness `cluster` phase (`cluster3.log`) plus `probe12.py`.

* **Manual leader/follower:** follower catches up from the leader;
  `BACKUP TO` on the follower (SQL) and `admin backup --online
  --prefer-follower` (CLI) both produce valid backups; a backup taken on
  the follower, restored into a brand-new follower node, converges to the
  leader's row count with `role=replica`; restoring a backup onto a live
  cluster node in the same slot converges.
* **Raft 3-node (existing cluster):** elects a leader, all three nodes
  converge on writes; backup taken on a follower is valid and deep-checks;
  restoring that backup onto node 3 of the live cluster converges.
* **Raft 2-node:** restoring a backup into the member slot converges.
* **New Raft cluster from backup:** FAILS to converge (HIGH-7) — both
  with fresh IDs (21/22/23: followers stuck at `table not found` after
  60 s while the leader acks a write) and with the source IDs reused
  (1/2/3, `probe12.py`: leader at `applied_seq=3`, followers frozen at
  `applied_seq=2`).

## Performance (NOT quiet-valid — indicative only)

The perf phase could not be run under the `quiet` wrapper (both cargo
slots were held by other workers and laptop load was ~39), so these
numbers are **not timing-valid** under the bench rules and are recorded
only as an indication that backup does not catastrophically stall reads:

* Dataset: 1,000,000 rows loaded in 27.9 s, 200.9 MB on disk (5M-row
  target was reduced for time).
* A/B/A/B ×3 trials (idle vs during-backup point reads): p50 ≈ 1 ms in
  both conditions; p99 idle 4.2–5.4 ms vs during-backup 5.9–7.2 ms; max
  spikes up to 21 ms during backup. No multi-second stalls observed.
* Old-binary idle baseline (different binary, same loaded machine):
  p50 0.27 ms, p99 3.18 ms — included only to show the absolute floor on
  this loaded laptop; not a controlled comparison.

## Gates (cargo)

Run on the laptop against this tree (`~/bench/wt-review-backup/gates.log`):

* `cargo fmt --check` — **PASS** (exit 0).
* `cargo clippy --all-features --all-targets -- -D warnings` — **not
  completed**: terminated (exit 143) by the bench cargo-slot wrapper
  before producing output; a retry never obtained a slot (both slots
  were held for ~2 h by other workers' full-suite/build jobs on the
  shared laptop).
* Targeted backup tests (`backup_online`, `backup_offline`,
  `backup_snapshot`) and full `cargo test --all-features` — **not run**:
  queued inside the slot wrapper for over 70 minutes without starting;
  the reviewer terminated its own gates process at 04:12 to meet the
  review deadline and deleted its target directory. These gates are
  therefore **unverified by this review** — nothing above should be read
  as claiming the tree is fmt/clippy/test clean beyond the fmt result.
  The leader should rerun clippy + the targeted tests + one full suite
  on an idle machine before merging on green-gates grounds.

## Harness / reproducibility

`scripts/review_backup/rb.py` phases: `underload`, `kill9`, `failures`,
`incremental`, `pitr`, `cluster`, `perf`, `securityprobe`; probes
`probe1.py`–`probe12.py` scope individual findings (notably `probe5.py`
raw-pgwire auth evidence, `probe8.py` HIGH-3 minimal repro, `probe11.py`
MED-2 CRC collision, `probe12.py` HIGH-7 same-ID new cluster);
`eio_shim.c` is the LD_PRELOAD EIO injector. Logs cited are under
`~/bench/wt-review-backup/run/` on the laptop (`underload100.log`,
`failures4.log`, `incremental6.log`, `pitr2.log`, `cluster3.log`,
`kill9.log`).
