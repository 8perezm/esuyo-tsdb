# Durability and crash-recovery audit (branch review/durability)

Status: COMPLETE with gate caveats below. Scope: process crash (kill -9),
simulated power loss (fsync-durability replay), disk faults (EIO via
LD_PRELOAD shim), bit rot at rest, and replication/Raft ack durability.
Product source unchanged; only this document and
`scripts/review_durability/` were added. All runs were on the Linux bench
(`agent@192.168.5.56`, `~/bench/wt-review-durability/src`, binary built
from this tree at 00:19 and snapshotted as `esuyo-server-snap` for harness
runs). Workload time is bench time, Dec 16 00:07–00:46.

Central promise under test: an acknowledged write is never lost, a crash
never leaves a state that never existed, and recovery always completes
(idempotently).

## Method (external, author tests not trusted)

- `shim.c` — LD_PRELOAD flight recorder: logs open/write/pwrite/seek/
  ftruncate/fallocate/rename/unlink/mkdir/rmdir/link/fsync/fdatasync/
  syncfs/sync/close under `$SHIM_ROOT` with payload blobs; dup/fcntl
  tracking added after discovering WAL sync waves run on `try_clone()`d
  fds (log.rs:1306) invisible to a naive shim. Fault modes
  `SHIM_FAIL_FSYNC_AFTER=N` / `SHIM_FAIL_WRITE_AFTER=N` return EIO.
- `powerloss.py` — replays the op log through a durability model
  (contents survive only to last fsync plus torn writes; directory
  entries only to last parent-dir fsync) at 204 crash points, boots each
  reconstruction with the real server, verifies acked writes, all-or-none
  for unacked, and second-restart idempotence. Two tearing models:
  *monotonic* (per-file writeback frontier — realistic for page-cache
  writeback of sequential appends) and *independent* (per-write random
  tearing — adversarial, overstates within-page interleaving).
- `kill9.py` — SIGKILL process group at seeded moments per phase with
  client ack tracking (8 phases × 2–3 kills).
- `bitrot.py` — pristine raw/sealed/compressed/deleted datasets, one
  file corrupted per probe (flip/truncate/zero), restart + canonical
  queries, classified PASS-DETECT / PASS-REPAIR / FAIL-SILENT / FAIL-HANG.
- `eio.py` — shim EIO gates: leader fsync, leader write, manual replica
  fsync (power-loss-reconstruct the acking replica and check acked rows).
- `raft_powerloss.py` — 3-node Raft under per-node recording; common
  crash time; per-node monotonic reconstruction (data dir + sibling
  `.raft_meta.json`); restart and check convergence + acked preservation.

Harness bugs found and fixed during the audit (none are product bugs):
clone-fd invisibility in the shim, port allocator exhaustion in
`common.py`, CSV COPY probing (see incidental finding), kill9 writer-id
collision with setup ids, bitrot targeting the empty `1970.01.01` epoch
partition instead of the data partition.

## Baseline / gates (honest status)

- `cargo fmt --check`: **PASS** (rc=0, empty diff) on bench.
- `cargo test --all-features --no-fail-fast` (baseline1, timeout 1500):
  **killed by timeout at ~00:32 mid `raft_cluster` suite (exit 124)**.
  Counted before the kill: **1413 tests ok, 0 FAILED lines** in the log.
  Compilation was already warm; the suite simply outran 25 minutes.
- Baseline2 (timeout 5400, launched 00:32): **still queued for a cargo
  slot at report time** (log 0 bytes; both slots held by other tenants'
  long builds/tests). The full suite therefore did **not** complete in
  this audit window. Re-run baseline2 to green before merge.
- `cargo clippy --all-features --all-targets -- -D warnings`: **NOT RUN**
  (slot starvation; multiple tenant cargos queued ahead). This is a gap,
  not a pass. No clippy result is claimed anywhere below.

## Guarantee table (code-derived, with empirical verdicts)

| Mode | Client ack happens after | Power-loss guarantee for acked write | Empirical |
|---|---|---|---|
| Standalone/manual leader, `--wal-sync batch` (default), INSERT | WAL frame fsync (group-commit `wait_synced`), then apply | WAL record durable (presized segment: zeros fsynced at creation, rename + dir fsync strict; per-commit fsync). Replay re-applies positionally. Columns may be torn/lost but rebuilt from WAL. | powerloss monotonic **204/204 PASS** (insert/copy/delete/update/alter/truncate/drop in workload); kill9 insert/copy PASS. Leader fsync-EIO and hay-write-EIO poison with no post-error acks. |
| Standalone/manual, `--wal-sync always` | same, inline/group fsync | same | Not separately probed (batch path covers the sync machinery; Always adds inline sync in `append_locked`). |
| Standalone/manual, `--wal-sync none` | OS write only | **None.** Acked writes may vanish on power loss. Documented in REPLICATION.md. (`none` refused in Raft mode.) | By construction; not probed (documented contract). |
| Manual leader, `--ack-mode replicas=N` | leader WAL fsync + apply + N replica acks | **Replica ack is not an fsync ack under `batch`** — see F1. Leader copy durable; replica copy durability rests on page cache + later flusher waves. | EIO replica attempts inconclusive (fault window narrower than harness timing); code path unambiguous — F1. |
| Raft (3-node) | majority fsync (log store `append_at` + `wait_synced_through`) + commit + leader apply | Acked = durable on a majority. Vote/meta: temp+fsync+rename+parent-dir-sync before answering. | 2 of 3 power-loss cuts converged with acked preserved; cut 1 non-convergence — F7 (model-caveated). |
| COPY (WAL modes) | chunk records fsynced in WAL; `TxCommit` fsync (per wal-sync) before ack | Same as INSERT, per mode. | kill9 copy PASS; powerloss COPY stmt PASS all cuts. |
| COPY (no-WAL standalone journal) | segment fsyncs, journal COMMIT fsync, merge, deferred live fsync; failure bans writes | Deferred-sync failure returns error but journal COMMIT retained → rows redo at restart despite client error — F2. | Code-derived (exec.rs:11632-11644); not empirically probed in no-WAL mode. |
| Standalone no-WAL library engine INSERT | dictionary fsync-if-dirty **before** column bytes; columns buffered, no column fsync on success path | **Acked INSERT not power-loss durable** in this mode (columns are the only copy) — F6. Server disk mode always attaches WAL. | Code-derived (table.rs:1603/1652/1737); not empirically probed. |
| DELETE / UPDATE (WAL modes) | `*Commit` record fsynced in WAL; apply fsyncs bitmap/patch pointer before advancing applied | Durable per wal-sync; checkpoint after commit syncfs + marker. | kill9 delete/update PASS; powerloss PASS. |
| DELETE / UPDATE (standalone journal) | journal record fsync + dir sync, pointer flips strict | Durable; post-marker failures map to OutcomeUnknown. | Code-derived. |
| ALTER (WAL modes) | AlterTable WAL record fsynced; generation rename + dir sync strict, `CURRENT` flip strict, `.schema` rename + dir sync strict; `.attrs` rewrite `write_attrs_atomic_full` has **no dir sync** — F5 | Main publish durable; `.attrs` rename may revert (flags recomputed on some paths, trusted on others). | kill9 alter PASS; powerloss ALTER checks PASS all 204 monotonic cuts. |
| ALTER (standalone journal) | `.tx/alter-<txid>` file fsync; journal **dir** sync best-effort — F5 | Marker durability relies on best-effort sync. | Code-derived (schema_alter.rs:4472). |
| VACUUM / SEAL / COMPRESS | generation build fsync, rename + dir sync strict, `CURRENT` flip strict | Durable; `.layout` write best-effort dir sync (healed on recovery). | kill9 seal/vacuum PASS. COMPRESS bitrot scenario produced no distinct compressed files (SKIP) — see Not tested. |
| TRUNCATE / DROP TABLE | WAL record (WAL modes) / fs removal + parent dir sync checkpoints | Durable per wal-sync; rename/drop checkpoint via syncfs. | kill9 truncate/dropcreate PASS (strengthened checks); powerloss PASS. |
| Sequences | `.seq` temp+fsync+rename+parent dir sync per 1024-block reserve before values handed out | No reuse after power loss (gaps allowed). | Code-derived; not directly probed. |

## Fault-inject hooks enumerated (code survey)

Production binaries carry none of these (feature/test only). Points:

- WAL: `set_fault_fsync` (all fsyncs), `set_fault_rotation_fsync`,
  segment-creation stages 1–5 (`set_segment_fault`, debug only).
- Column/dict: `set_column_write_fault` (Nth column write),
  `set_partition_truncate_fault`, `set_symbol_flush_fault`,
  `set_sync_dir_fault` (all strict dir syncs on the thread),
  `set_staging_sync_fault`, `set_sync_recording`/`take_synced_files`.
- COPY/TX: `set_tx_fault` points 1–6 (chunk land, commit verify,
  mid-publish, after publish moves, mid segment-rename, mid merge).
- DELETE points 1–9, UPDATE points 1–9, atomic-batch points 1–2.
- ALTER points 1–6; seal (cluster) points 1–5; vacuum points 1–6;
  compress points 1–5+; bg-seal/bg-vacuum pause points 1–3 + fail-build.
- Snapshot: `set_snapshot_parent_sync_fault` (Nth parent sync),
  `set_snapshot_phase2_vanish_fault`; epoch-marker fault
  (`set_epoch_marker_fault`); backup sync fault.
- Pause hooks: snapshot/delete/update pauses (concurrency, not crash).

Phases **without** a dedicated hook (probed externally instead):
WAL replay itself, checkpoint (`syncfs`+marker) apart from the epoch
marker fault, TRUNCATE/DROP as standalone ops, CREATE TABLE catalog
publish, index sidecar publish, vacuum-on-seal background publish
checkpointing, and Raft membership apply-time meta persist. External
probes: SIGKILL at seeded times (kill9.py), LD_PRELOAD power-loss
replay (powerloss.py), EIO injection (eio.py).

## Findings

### F1 — HIGH (code-proven): manual replica acks before fsync under `--wal-sync batch`; keeps acking after sticky WAL sync failure

`src/repl/log.rs:1598-1602` says it outright: under `Batch`, "`append_at`
(replica) callers do not block their ack on the fsync." The follower path
(`src/repl/net.rs:1884` `append_at`, `:1902` apply, `:1954-1960` MSG_ACK)
never calls `wait_synced_through`. `append_locked` checks only `broken`
(log.rs:1402), not the flusher's sticky `sync_error` (log.rs:~850 sets it;
`wait_synced` would error at log.rs:1274 but the replica path never waits).
Consequences under the default `batch` policy:

1. `--ack-mode replicas=N` client-acks rest on an OS-write-only replica
   copy. Leader loss + replica power loss in the gap loses acked writes.
2. After a replica WAL fsync failure (EIO/ENOSPC), the follower keeps
   appending (page cache) and acking forever; the leader client-acks
   indefinitely with zero durable replica copies.

`--wal-sync always` is safe here (inline sync in `append_locked`,
log.rs:1583-1591, fails the append). Raft is safe (log store waits
`wait_synced_through`).

Empirical status: **not cleanly reproduced** — the replica-test fault
window is narrower than the harness timing (threshold 12 fires during
CREATE replay: leader correctly times out with nothing acked;
threshold 14 fires at syncs #15–16 after all 30 stmts acked; threshold 18
never fires mid-run, only 7 coalesced `fdatasync` waves + ~12 other
regular syncs total). The code path is unambiguous regardless; treat as
proven-by-inspection, demonstration pending a wider fault window
(e.g. fail fsyncs by wall-clock arm time instead of count).

Fix direction: replica path waits `wait_synced_through(record.seq)`
before MSG_ACK (as Raft does), or at minimum refuses to ack while
`sync_error` is set.

### F2 — MEDIUM (code-derived): standalone COPY deferred-sync failure errors to client but rows survive (and journal discard is best-effort with ignored result)

`src/sql/exec.rs:11632-11644`: after merge publishes, deferred live fsync
failure → `ban_writes(...)` + `return Err(e)`. The comment states the
intent: "a crash here redoes the merge from the journal at restart" and
`tx_finish_deferred_sync` docs (tx.rs:2043-2046) say the journal is kept
for recovery redo on failure. So the client receives an error for a COPY
whose rows are visible in-process and will be present after restart —
outcome-unknown semantics without an outcome-unknown error kind.
Related: success path discards the journal with `let _ = journal.discard()`
(exec.rs:11653-55), and `CopyJournal::discard` (tx.rs:2597-2605) dir-syncs
best-effort despite its own comment requiring the removal to be dir-synced
"so a rolled-back COMMIT cannot reappear after a crash" — if the unlink
doesn't survive power loss, a discarded COMMIT journal resurrects and
re-redoes over the rollback. Both are no-WAL standalone-library paths;
server WAL mode unaffected.

### F3 — MEDIUM (empirical): bit-rot in raw column files is served silently once checkpointed; detection only via WAL replay overlap-compare

bitrot run 2 (data-partition targeting fixed): 65 probe verdicts —
28 PASS-DETECT, 14 PASS-REPAIR, 21 SKIP, **2 FAIL-SILENT** (one probe +
its restart-2 record). The failure: `deleted/colfile-flip` — one flipped
byte in `2026.12.11/t/px` (f64 column) after a DELETE checkpoint →
server starts and serves 1 wrong double (180 visible rows, 1 diff),
still wrong after second restart. The same flip in raw/sealed/compressed
scenarios → startup refused (PASS-DETECT), because WAL replay
overlap-compare catches the mismatch; once a checkpoint advances
`synced_seq` past the record there is no replay and no read-time checksum
on raw column files, so corrupted bytes are trusted (mmap'd) forever.
Repro: `python3 bitrot.py` (probe `deleted/colfile-flip`), or manually
flip byte 50% of `2026.12.11/t/px` in a deleted-scenario copy and
`SELECT px FROM t WHERE id=100`. Other detections confirmed: `.schema`
flip/zero, tombstone flip, `.repl_state` flip, sealed `.layout` flip all
refuse startup; truncated column files PASS-REPAIR (length reconciliation
+ WAL replay); WAL record flip at offset 60 PASS-REPAIR under checkpoint
state (records already applied).

### F4 — MEDIUM (model-dependent): recovery refuses to boot on torn column tail instead of truncating to checkpoint and replaying WAL

Under the independent-tear model, 12 of the first 50 power-loss cuts
(startup refusals, run aborted by harness port exhaustion): "corrupt
replication log: divergent overlapping Append … record row N != stored
row N" with stored rows zero/stale in one column while others match.
Same refusal signature in the eio replica reconstruction. Under the
monotonic-frontier model: 0/204. Reachability judgment: within-page
interleaving (the independent model's signature) is unrealistic for
4 KiB-granularity writeback of small appends, so most independent-model
refusals are probably unreachable on ext4 ordered mode; cross-column
tearing (different files' pages flush independently) is realistic, and a
torn frontier row whose length persisted (unwritten extent) would hit
the same compare-and-refuse path. Hardening opportunity regardless:
truncate columns to the checkpointed row count before WAL replay instead
of refusing on overlap mismatch for uncheckpointed tail rows.

### F5 — MEDIUM-LOW (code-derived): best-effort or missing dir syncs at several publish points

- `write_attrs_atomic_full` (attributes.rs:206-221): temp+fsync+rename,
  **no dir sync** — contrast `write_attrs_atomic_cluster` (:183-201)
  which strict-syncs with an F-06 comment. Used by ALTER publish
  (schema_alter.rs:1800). `.attrs` (sorted/grouped/cluster flags) rename
  may revert after power loss while `CURRENT`/`.schema` survive.
- `write_alter_journal` (schema_alter.rs:4448-4474): file fsynced, then
  `sync_dir_best_effort(&tx_dir)` despite the doc comment claiming the
  dir fsync makes "the marker itself durable before publish begins";
  `delete_alter_journal` (:4478-4483) likewise best-effort.
- `partition::sync_dir_best_effort` (partition.rs:85-95) ignores all
  errors (`let _ = f.sync_all()`); many callers in schema_alter.rs,
  bg_seal.rs, vacuum paths. `CopyJournal::discard` covered in F2.

Empirically benign in this audit's cuts (powerloss monotonic ALTER
checks passed 204/204), so impact is bounded to exotic flag-revert
states; still, commit points should use strict `sync_dir` (partition.rs
:122-147) as the codebase's own convention states.

### F6 — MEDIUM (code-derived, library mode): no-WAL standalone INSERT acks without any column fsync

`Table::append_inner` (table.rs:1594-1603) fsyncs the symbol dictionary
iff dirty, then `write_batch` (:1652) writes columns through buffered
writers; success returns at :1737 with no column `sync_all` (column
syncs exist only on rollback :1695ff and eviction paths). In server disk
mode a WAL is always attached and acks ride the WAL fsync (verified
empirically). In library `Database::open` mode without WAL, columns are
the only copy and an acked INSERT is not power-loss durable; torn
columns reconcile by length truncation on reopen, i.e. silent loss of
acked rows. If library mode is supported for durability-sensitive use,
document the contract or fsync columns on the append commit path.

### F7 — MEDIUM-LOW (empirical, model-caveated): Raft recon cut 1 did not converge in 45 s

3-node monotonic recon: cuts at frac 0.25 and 0.75 converged (40 and 50
rows, acked preserved, no partial statements). Cut at frac 0.50: nodes
1–2 at 100 rows, node 3 at 120 rows, unchanged for 45 s (all nodes
listening, no startup refusal). Likely artifact of independent per-file
frontiers ignoring cross-file ordering (columns-ahead-of-WAL states that
the WAL→apply fsync ordering forbids in reality), but a real divergence
in commit/applied state across recon nodes cannot be excluded from this
evidence. Needs an ordering-aware model (WAL frontier ≥ applied columns
frontier per node) plus retained recon logs to classify. Do not treat as
a proven Raft safety bug; do treat as an open follow-up.

### Incidental LOW: CSV COPY rejects timestamp fields containing a space

`COPY t FROM STDIN WITH (FORMAT csv)` fails every row whose TIMESTAMP
value contains a space (e.g. `2026-12-12 10:00:00`, unquoted) with
`line 1: column "ts": missing data for column "ts"` — with and without
an explicit column list, in any field order — while `FORMAT text` accepts
the same rows. Found by harness probing (snapshot binary); durability
impact nil (harnesses switched to text), but the error is misleading and
CSV ingest of default timestamp rendering is broken.

## Positive results (empirically verified)

- **Leader WAL durability (batch, the default):** 204/204 monotonic
  power-loss cuts boot, preserve every acked statement exactly once
  (insert ×40, COPY 20 rows, DELETE, UPDATE, ALTER, CREATE/INSERT/
  TRUNCATE/DROP t2), serve no partial unacked statements, and are
  idempotent across a second restart.
- **kill -9:** insert/copy/update/delete/alter/truncate/dropcreate/
  seal/vacuum phases (2–3 kills each, hundreds of acked stmts per phase)
  all restart cleanly with acked present exactly once, unacked
  all-or-none, no duplicate ids.
- **Leader EIO gates:** fsync-EIO at stmt 21 and write-EIO at stmt 28
  both produce outcome-unknown errors, poison the node (subsequent
  writes rejected read-only), never ack after the first error, and all
  previously acked statements survive restart; errored statements are
  whole-or-absent.
- **Bit-rot detection where it exists:** `.schema`, tombstone,
  `.repl_state`, sealed `.layout` corruptions refuse startup;
  WAL-record corruption and column truncation repair via replay.
- **Raft majority path:** 2 of 3 recon cuts converge with acked writes
  preserved and no partial statements.

## Model limitations

- Independent-tear mode overstates within-page interleaving (see F4);
  monotonic mode assumes per-file frontier ordering but directory-entry
  survival is still randomized per pending op, and cross-file ordering
  (e.g. WAL fsync before apply) is not enforced (see F7).
- `fdatasync` modeled as full-content durable (true size-metadata
  nuances ignored); `sync_file_range` logged but not credited.
- mmap writes are not recorded (observed server writes go through
  write/pwrite; a future mmap write path would be invisible).
- Crash points are op-index cuts of one recorded workload per harness;
  the 90-minute budget limited breadth (see Not tested).

## What could not be tested

- **Cargo gates incomplete:** full test suite did not finish (baseline1
  timeout-killed at 1413 ok / 0 failed; baseline2 still slot-queued at
  report time) and **clippy was not run at all** (slot starvation).
  `cargo fmt --check` PASS is the only completed gate.
- Requested volumes not met: 20 kills/phase (did 2–3 × 8 phases);
  300 power-loss cuts (did 204 monotonic + 50 independent-partial);
  Raft cuts 3 of 5 planned.
- ENOSPC / short-write / EDQUOT faults: shim injects EIO only (all-or-
  nothing per call); no partial-write or quota simulation. Author
  `diskfull_*` tests exist but were not trusted/duplicated here.
- Bit-rot on compressed generations (`.cz`/manifest), `.gidx`, and index
  sidecars: all SKIP — the compressed build produced no distinct
  compressed files (COMPRESS on the sealed clustered table left raw
  gen-000001 files), and no index was created in bitrot builds.
  Compressed-generation corruption is therefore **untested**, despite
  code reading that compressed generations carry CRCs.
- F2 (no-WAL COPY deferred sync) and F6 (no-WAL library INSERT):
  code-derived only; no library-mode harness was built.
- F1 empirical post-failure replica ack: fault window too narrow for
  count-based injection (see F1); needs time-armed injection.
- Raft split-brain with live network partitions, leader kill mid-
  election, and snapshot-install power loss: not probed (only
  crash-time reconvergence of a completed workload).
- `--wal-sync always` and `--wal-sync none` end-to-end power-loss runs:
  not probed (batch path + documented none contract).
- On-device power-loss (real ext4 torn-write behavior): all power-loss
  evidence is model-replay; reachability judgments in F4/F7 depend on
  filesystem writeback semantics, not device measurement.
