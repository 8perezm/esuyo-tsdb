# Independent review — online backup, round 3

Branch under review: `review/backup3` (= `fix/backup2` + `main`), worktree
`review-backup3`. Round-1 review: `docs/review-backup.md`. Fix claims: HIGH-1..7,
MED-1..3, LOW-2/3 fixed, 21 new tests in `tests/backup_online.rs`.
Reviewer: Hy4. Review window 2026-12-16 16:47–~19:17 UTC (2.5 h).

Method: worktree copied to `agent@192.168.5.56:~/bench/wt-review-backup3/src`
(laptop, release binary in `/dev/shm/review-backup3-target`, ports 20150–20199)
and to `miguel@192.168.5.40:~/bench/wt-review-backup3-srv` (server, gates).
All builds/tests wrapped in `flock -s -w 3600 ~/bench/bench.lock`, full suites
in a `suite-slot-*`, test executables deleted after each run. Harness:
`scripts/review_backup/{rb.py,probe*.py}` rerun against the **release** binary;
new checks in `scripts/review_backup3/{rb3_extra.py,rb3_more.py,pitr_seq_probe.py}`.

## Verdict

**Do NOT merge to main as-is.** Round 2 genuinely fixed HIGH-1..6, MED-1..3 and
LOW-2/3 (details below), but:

1. **BLOCKER (HIGH-7 not fixed):** a new Raft cluster bootstrapped from an online
   backup still does not converge — in this branch it does not even elect a
   leader. Reproduced twice in `rb.py cluster` (fresh IDs 21/22/23) and with
   `probe12.py` (source IDs 1/2/3).
2. **BLOCKER (HIGH, regression vs round 1):** restoring a follower backup into a
   new follower node, or onto a live cluster node in the same slot, no longer
   converges; both cluster runs fail identically (frozen at the backup's seq).
   Round 1 recorded these two cases as PASS. Likely related to seeding
   `.repl_state` at `wal_seq` (the MED-3 fix), but root cause not proven here.
3. **BLOCKER (MED):** full `cargo test --all-features --no-fail-fast` is **not
   green twice** — run 1 RC=101 (`indexes::server_tests::snapshot_carries_index_definitions`,
   `create snapshot: Io(NotFound)`), run 2 RC=0; the test fails 4/20 in a
   targeted repeat. Flaky, not deterministic, but in snapshot code touched by
   this branch.
4. **Should fix before merge (MED):** a backup of a tree with a corrupt column
   file copies the damage silently and even passes `verify --deep`.

The core single-node promise (backup under mixed load restores to a coherent
cut) is well supported by the evidence. The cluster/restore promises and the
gates are not.

## Gates

| Gate | Result |
|---|---|
| `cargo fmt --check` | PASS (rc 0, empty output) |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS (`Finished dev profile`, 0 `error`/`warning` lines in `clippy.log`) |
| `cargo test --all-features --no-fail-fast`, run 1 | **FAIL rc 101** — `--test indexes`: `server_tests::snapshot_carries_index_definitions` `panicked at tests/indexes.rs:1551:14: create snapshot: Io(Os { code: 2, kind: NotFound, ... })`; 31 passed / 1 failed in that target. All other targets passed. |
| run 2 | PASS rc 0 (all targets, doc-tests 2/2) |
| targeted repeat of that one test (20×, `--exact`) | 16 PASS / **4 FAIL** (runs 7, 11, 14, 18) — flaky, same panic |

Release warning count: 6 warnings from `cargo build --release` (`dead_code`);
clippy with `-D warnings` is clean.

## Round-1 findings — rerun status

| Finding | Status | Evidence from this branch |
|---|---|---|
| HIGH-1 backup fails under mixed load | **FIXED** | `rb.py underload 30`: 30/30 rounds PASS, 0 backup failures, writer errors only expected `SerializationFailure` on seal/ALTER races. `probe3.py`: all 6 writer combos 10/10 OK (round 1: 1/10 and ~50% failures). `probe2.py`: 4/4 patterns 12/12 OK. |
| HIGH-2 ALTER on clustered/sealed table | **FIXED** | `probe7.py`: seal-alter, noseal-alter, plain-table-alter, seal-only-then-insert all OK before, after ALTER and after restart. |
| HIGH-3 incremental resurrection | **FIXED** | `probe8.py`: child restores 30 new rows, `has_old=False`, same as full. `rb.py incremental`: link4 (first link after DROP+CREATE) deep verify PASS and dump equals live; 21/21 results, 0 fails. |
| HIGH-4 BACKUP inside tx ships uncommitted rows | **FIXED** | `rb.py failures`: `backup-in-explicit-tx-staged` and `-aborted-row` PASS, no dest, SQLSTATE `25001`. `probe1.py`: `in-tx BACKUP -> ERR ActiveSqlTransaction: BACKUP cannot run inside a transaction block`. |
| HIGH-5 archiver freezes active segment / PITR gap | **FIXED** | `rb.py pitr`: 223/224 boundary seqs restore exactly; the single mismatch at seq 176 is a **harness model artifact**, proved by `pitr_seq_probe.py`: `seq_after_TRUNCATE=7`, `seq_after_INSERT=8`, restore `--until 7` gives `k=[]` (correct), `--until 8` gives `k=[(9,90)]`. The harness checkpoints only after both statements. `probe10.py`: all 4 valid-offset archive mutations refused with "archive gap". Foreign timeline refused. |
| HIGH-6 foreign timeline PITR | **FIXED** | `pitr` `foreign-timeline-archive` PASS: refused with lineage mismatch, no target. |
| HIGH-7 new Raft cluster from backup | **NOT FIXED** | `rb.py cluster`, two runs: `raft-new-cluster-from-backup` FAIL — node 21 replica applied_seq=60, nodes 22/23 replica applied_seq=0, no leader after 45 s. `probe12.py` (IDs 1/2/3): `leader None`, all three `role=replica`. Round 1 had a leader but frozen followers; now no leader. |
| MED-1 concurrent backups delete a good backup | **FIXED** | `failures`: 6/6 `concurrent-same-dest-*` PASS (one OK + two "refusing to overwrite non-empty target", classify VALID); `concurrent-diff-dest` PASS. |
| MED-2 CRC32C-only integrity | **FIXED** | `rb3_extra.py sha256-collision`: CRC-preserving byte patch with preserved mtime → `plain_ok=False deep_ok=False restore_ok=False`, error `SHA-256 mismatch for "…/qty"`. |
| MED-3 restored backups carry no repl identity | **FIXED (single node)** | `underload` no `restored-applied-seq` INFO line → restored `applied_seq` matched manifest `wal_seq` in all 30 rounds. Online backup itself still has no `.repl_state` (`securityprobe`: `repl_state_in_backup=None`), as designed; restore seeds it. |
| LOW-1 client kill does not cancel backup | **NOT FIXED (acknowledged)** | `kill9`: 25/25 client kills → VALID backups. Design doc states client-disconnect cancellation not delivered. |
| LOW-2 killed backup leaks staging trees | **FIXED** | `kill9`: 25 server kills → 21 ABSENT / 4 VALID / 0 bad, `staging_leftovers=[]`; manifest-window kills 39 VALID / 1 ABSENT, 0 leftovers. |
| LOW-3 permissions follow umask | **FIXED** | `securityprobe`: with umask 022 **and** 077, `dest=0o700 manifest=0o600 datafile=0o600`. |

## New findings (round 3)

### HIGH — new Raft cluster from an online backup never converges (blocker)

Repro: `RB_ROOT=…/run ESUYO_BIN=…/release/esuyo-server python3 rb.py cluster`,
then `python3 probe12.py`. Output (both cluster runs and probe12):

```
RESULT cluster raft-new-cluster-from-backup FAIL 21:role=replica applied_seq=60
                                            22:role=replica applied_seq=0
                                            23:role=replica applied_seq=0
probe12: leader None; 1/2/3 all role=replica; no election after 45 s
```

In-cluster cases still work (`raft3-elects-leader PASS`, `raft3-converged-writes
PASS`, `raft-restored-node3-converges PASS`, `raft2-restore-converges PASS`), so
the defect is specifically bootstrapping a cluster from a restored backup.
`docs/design/ONLINE-BACKUP.md` claims this is fixed by Raft log-base seeding;
the end-to-end behaviour contradicts the unit test.

### HIGH — restoring a follower backup into a follower / live cluster node fails (regression)

Repro: `rb.py cluster` (both runs), cases after the manual leader/follower is
set up and a follower backup is taken:

```
RESULT cluster follower-backup-into-new-follower-converges FAIL
       leader_rows=117 status=role=replica applied_seq=107 wal_last_seq=0
RESULT cluster restore-onto-live-cluster-node FAIL converged=False
       status=role=replica applied_seq=113 wal_last_seq=0
```

`wait_dump_equal` waits 60 s; the nodes stay frozen at the backup's seq and
never receive the leader's tail. This is the documented cluster restore
runbook (`docs/OPERATIONS.md` §2) and round 1 reported both cases PASS.

### MED — corrupt column file is backed up silently and passes deep verify

Repro (`rb3_more.py::test_corrupt_column`): seed 100 rows, stop server,
truncate the `qty` column file to 16 zero bytes, then
`esuyo-server admin backup <data> <dest>`:

```
backup_rc=0  out='BACKUP files=22 bytes=67112962 ...'
deep_verify_ok=True  (VERIFY-DEEP files=22 ...)
online_backup_succeeded=[(... 'bk-online', 3, 1, 20, 3800)]
```

Manifest CRCs are computed from the damaged source, so verification is
self-consistent. No source data check/refusal. Severity MED because the
operator gets a "valid" backup of already-damaged data.

### MED — full suite flaky (gates not reliably green)

`indexes::server_tests::snapshot_carries_index_definitions` fails
`create snapshot: Io(NotFound)` in 1 of 2 full runs and 4/20 targeted reruns.
Not introduced by a test this branch touches (`tests/indexes.rs` unchanged),
but it exercises snapshot code the backup fix changes; needs investigation.

### LOW — `admin verify-data` is absent from this branch

The task asked for `esuyo-server admin verify-data` on a restored directory:

```
$ esuyo-server admin verify-data <restored-dir>
esuyo-server admin: admin expects one of status|promote|demote|compact|snapshot|
add-node|remove-node, got "verify-data"      (rc 2)
```

`docs/OPERATIONS.md` offline/online backup and restore commands work as
written; `verify-data` is only mentioned in `ROADMAP-V1.md` as fixed on a
different branch. Not a backup regression, but the requested verification
step cannot be performed here.

### INFO — `tokio-postgres` is a default-on runtime dependency

`Cargo.toml`: `default = ["server"]`; `server = [..., "dep:tokio-postgres",
...]`; `tokio-postgres = { version = "0.7", optional = true }`. So the shipped
default server binary still links the PostgreSQL client stack; only
`--no-default-features` excludes it. No lockfile version changes. Owner
decision still pending in `ROADMAP-V1.md`.

## Core consistency promise — evidence

* 30 underload rounds, each with 9 concurrent writer shapes (insert, multi-row
  insert, COPY, UPSERT, UPDATE, DELETE, explicit cross-table tx, TRUNCATE/ALTER
  churn, SEAL/VACUUM/COMPRESS), BEFORE/AFTER sentinels, `verify --deep`,
  restore and independent coherence checks: 30/30 PASS, 0 bad backups.
* `rb3_extra.py`: three-year daily partitions (1096 days) backup 6.43 s,
  deep verify + restore 1096/1096 rows PASS; clustered table with UPDATE
  overlay + DELETE tombstones + ALTER ADD COLUMN + SEAL + post-SEAL insert:
  backup/deep-verify/restore PASS, 172→172 rows with `px`/`qty` preserved;
  backup immediately after `SIGKILL` crash recovery: 500→500 rows PASS.
* Replica / Raft follower backups: `cluster` phase `backup-from-follower-sql`
  and `backup-from-follower-cli-prefer` both deep-VALID; `raft-backup-from-
  follower-sql` deep-VALID (but see cluster restore findings).
* All three data classes come from one cut: table rows, tombstones/overlays and
  schema/index definitions (`.indexes/*.sql`, `.functions/*.sql` in manifest),
  sequences/defaults ship as data-dir files; no torn rows observed.

## Failure behaviour

* `kill9` (25 server kills, 25 client kills, 40 manifest-window kills): never a
  bad/restorable-wrong backup; 0 staging leftovers (LOW-2 fixed).
* Destination validation (`failures`, 57 results, 0 fails): inside data dir,
  via symlink, == data dir, parent of data dir, `/`, existing file, non-empty
  dir, parent-is-file, empty string — all refused with content intact; empty
  dir / symlink to empty dir / quote/newline/trailing-slash / deep parents /
  relative paths handled sanely; SQL-injection-looking name leaves table intact.
* Disk-full-equivalent: RLIMIT_FSIZE 2 MiB on offline backup → rc 1, `io error:
  File too large (os error 27)`, no dest (PASS). Actual ENOSPC by filling shared
  `/dev/shm` was deliberately **skipped**. EIO injection on write/rename/fsync
  → loud `XX000 io error`, no dest, no leftovers, server alive (3/3 PASS).
* Concurrent backups: see MED-1. BACKUP during ALTER/TRUNCATE/SEAL/VACUUM/
  COMPRESS exercised by underload/probe3 with no backup failures; DROP+CREATE
  by probe8; SQL `CHECKPOINT` is unsupported in this build.
* Tamper detection (`rb3_extra.py`): bit flip → `CRC mismatch`; truncate →
  `size mismatch`; delete → `missing file`; reordered manifest → `manifest CRC
  mismatch`; version 2 → `unrecognised manifest line`; version 4 → `bad manifest
  header`; no manifest → `cannot read manifest`; CRC-collision → `SHA-256
  mismatch`. All refused by **plain** verify and restore, before any target
  tree is created (restore-over-non-empty: `refusing to overwrite non-empty
  target`, sentinel intact).
* Hostile-path entries (`../`, absolute) in a hand-crafted manifest are refused
  (`trailing content after manifest end line`); a symlink inside the backup is
  refused (`cannot walk backup tree: … symlink …`).
* Relocated backup restored and booted from a different path/name with 100/100
  rows — no absolute-path dependency.

## Operational / performance / security

* Valid `quiet` timing (laptop load ~1.5, 200 000 rows / 80.6 MB):
  idle p50 0.06–0.07 ms, p99 0.12–0.34 ms; during backup p50 0.06–0.07 ms,
  p99 0.21–0.81 ms, max ~1.13 ms. No multi-ms stalls. (Not a 20 GB dataset.)
* Online backup of a 67 MB data dir (mostly a preallocated 64 MB WAL segment)
  is ~10 KB because WAL is excluded; offline `admin backup` copies the WAL
  (67 MB). No streaming/100 GB test was performed.
* Modes are 0700/0600 for both umask 022 and 077; a secret file placed inside
  the data dir ships byte-identical (documented as "everything in the data
  tree ships"); no plaintext password or SCRAM material in the backup; no role
  catalog in this build.
* `admin backup --online <dest> --addr … --user …` works standalone (rc 0,
  deep verify OK). Non-admin BACKUP refused (`42501`) across simple, extended,
  prepared and comment/whitespace variants (`failures`, `probe5`).

## What I did not do / limitations

* No 20 GB-table backup/restore throughput figure, no 100 GB streaming or RAM
  profile, no A/B/A/B old-vs-new binary regression measurement.
* No true ENOSPC fill (shared `/dev/shm`); RLIMIT_FSIZE and LD_PRELOAD EIO used
  instead. (I patched **only the laptop scratch copy** of `rb.py` to skip that
  sub-test; the worktree harness is unchanged.)
* No restore from an actual older/newer *data-format* tree; only manifest
  version tampering (v2/v4) was tested. Restore on a different **host** was not
  tested — only a different path on the same host.
* The 30-round load uses the harness's 9 writer shapes; clustered table,
  3-year partitions, overlay/tombstones and crash recovery were tested
  separately, not simultaneously with a backup.
* No concurrent DROP TABLE / CHECKPOINT race beyond the cases above;
  `CHECKPOINT` SQL is unsupported here.
* Matviews, CREATE ROLE/USER, grants and constraints do not exist in this build
  (round-1 scope correction still applies); PITR replay covered kinds 29–32.
* Timestamp `--until` is not delivered (numeric seq only).
* Root cause of the cluster failures was not fixed or fully isolated; I only
  verified reproducibility and the observed frozen `applied_seq`.

## Cleanup

Server: test executables deleted after each suite (`CLEANUP_DONE`); the whole
`~/bench/wt-review-backup3-srv` tree (source copy, target, logs), the tarball
and my helper scripts were removed — 70 GB free after cleanup. Laptop:
`/dev/shm/review-backup3-target`, `~/bench/wt-review-backup3` (binary, logs,
data dirs) and the tarball removed — `/dev/shm` 30 GB free. No processes or
listeners in ports 20150–20199 remain, no server left running.
No product source (`src/`) was edited.

## Files changed

* `docs/review-backup3.md` (this report)
* `scripts/review_backup3/rb3_extra.py`
* `scripts/review_backup3/rb3_more.py`
* `scripts/review_backup3/pitr_seq_probe.py`
