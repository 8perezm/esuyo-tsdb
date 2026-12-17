# Independent review — online backup, round 4

Branch under review: `fix/backup3` (commit `cd1ed06`, merged with `main` in
`5bf0803`), worktree `review-backup4`. Round-3 review: `docs/review-backup3.md`.
Reviewer: DeepSeek. Window 2026-12-16 20:41–~22:00 UTC.

Method: worktree copied to `agent@192.168.5.56:~/bench/wt-review-backup4/src`
(laptop; release binary `/dev/shm/review-backup4-target/release/esuyo-server`;
timing under `~/bench/run/quiet`) and to `miguel@192.168.5.40:~/bench/wt-review-backup4-srv`
(server; gates under `~/bench/suite-slot-*`, full suites twice, targeted 3×).
New harness: `scripts/review_backup4/{rb4_util.py,cluster_rounds.py,cluster_special.py,corrupt_matrix.py,probe_online.py,stress_and_sql.py,perf.py}`.
Product source was **not** modified.

## Verdict: **NO-GO — do not merge as-is**

The round-4 fixes genuinely fix the round-3 cluster blockers, the snapshot
flake, and offline corrupt-source refusal. However two acceptance-level
problems remain:

1. **HIGH — online backup still ships a backup silently missing a whole column
   file, and it passes plain verify and `verify --deep` and restores rc=0.**
   This contradicts `docs/design/ONLINE-BACKUP.md` ("both backup paths verify
   column files against their `.checksums` sidecars and refuse unless
   `ALLOW CORRUPT`"). Offline refuses the same tree.
2. **HIGH (performance acceptance criterion) — the offline checksum pass makes
   backup 3.50× slower than `main` (81.9 s vs 23.4 s for a 5.36 GB table), far
   past "must not more than double".** Online new is 148 s; `main` has no
   online backup binary at all, so the requested `main` online A/B could not be
   measured (limitation below).

Additional MED/LOW defects are listed below.

## Findings

### HIGH-1 — online backup silently accepts a missing column file (blocker)

Repro: `scripts/review_backup4/probe_online.py` (`delete-column-raw-keyed`,
`delete-sealed-column-online`), release binary on the laptop.

* Raw keyed table `k (id LONG PRIMARY KEY, v LONG)`, delete `1970.01.01/k/id`
  while the server is running, then SQL `BACKUP TO`:
  `sql_ok=true` (backup dir created); server stderr:
  `online backup source check: verified_files=6 unverified_partitions=0 corrupt_files=0`;
  `verify` PASS, `verify --deep` PASS, `restore` rc 0. After restore,
  `verify-data` rc 1 reports `COLUMN .../k/id missing-file recorded_len=80`, and
  querying the restored `k` fails `corrupt column file: column "v" has 10 rows
  but earlier columns have 0` (restored `t` = 20 rows still loads).
* Sealed clustered table `t`, delete `1970.01.01/t/gen-000001/v` while live:
  SQL backup rc 0, log `verified_files=6 unverified_partitions=0 corrupt_files=0`,
  plain verify PASS, deep verify PASS, restore rc 0; restored server query
  `SELECT count(*) FROM t` fails `corrupt column file: column "v" has 0 rows but
  earlier columns have 20`; `verify-data` rc 1 reports the missing column.

Why: `src/ops.rs::scan_tree_source` `live_verdict` maps
`SidecarVerdict::Missing` to an empty arm (`// Generation replaced underfoot:
unverified`) and does not increment any counter or refuse. Online backup's
staged tree and live tree both lack the deleted column, so the whole column is
shipped as absent and the mismatch is swallowed. Offline `scan_tree_source`
(with `live_root=None`) records `... recorded in .checksums but missing from
source` and refuses.

Compare with round-4 corrupt flip/truncate which are refused correctly at the
wire, e.g. psycopg gets SQLSTATE `XX002`:
`corrupt replication log: backup refused: 1 source column file(s) failed their
.checksums sidecar check (1970.01.01/t/gen-000001/v (prefix CRC mismatch vs
.checksums: recorded c8f32011 over 160 bytes, computed ffed7c8f)); re-run with
--allow-corrupt (SQL: ALLOW CORRUPT) ...`.

### HIGH-2 — checksum verification triples offline backup time (acceptance failure)

Laptop under `~/bench/run/quiet`, synthetic 5.00 GiB table (33 LONG columns ×
20,300,001 rows = 5,359,200,264 data bytes; `.checksums` written by a real
server checkpoint and confirmed 33 entries; table count verified). Alternating
new/main order, same tree, each run under quiet:

| Operation | binary | run 1 | run 2 | mean | throughput |
|---|---|---:|---:|---:|---:|
| offline `admin backup` | new | 81.82 s | 81.89 s | 81.855 s | 65.5 MB/s |
| offline `admin backup` | main | 23.40 s | 23.35 s | 23.375 s | 229.3 MB/s |
| online `admin backup --online` | new | 147.93 s | 148.62 s | 148.275 s | 36.15 MB/s |
| online `admin backup --online` | main | rc 2 `unknown option --online` | rc 2 | — | — |

* Offline new/main ratio = **3.50×** (checksum pass alone ≈ 58.5 s ≈ 92 MB/s
  against 5.36 GB). This fails "checksum pass must not more than double".
* In full: new offline `BACKUP files=39 bytes=5426310715 ...
  source_verified_files=33`; new online `BACKUP-ONLINE ... files=37
  bytes=5359201606`.
* `main` is genuinely pre-online-backup: its help lists only offline backup,
  has no `--online` flag, and its binary contains no `BACKUP-ONLINE` strings.
  The requested online-vs-main A/B is therefore impossible; new online is
  1.81× new offline and 6.34× main offline for the same data.
* SQL workload regression check (same quiet slot, alternating):
  - INSERT 40,000 single-row autocommit statements: new 2.523 / 2.557 / 2.582 s
    (mean 2.554) vs main 2.556 / 2.533 / 2.561 s (mean 2.550): **+0.2%**.
  - COPY 2,000,000 two-column rows: new 0.438 / 0.434 / 0.440 s (mean 0.4373)
    vs main 0.461 / 0.451 / 0.446 s (mean 0.4527): **-3.4% (new faster)**; not
    a regression (slightly outside ±3% in new's favour).

### MED-1 — `admin backup --online` CLI discards the server's error message

For every refusal tested via CLI, the server sends a detailed error (psycopg
receives it in full), but the CLI prints only:

```
esuyo-server admin backup: online backup failed: db error
```

Repro: online flip/truncate/zero/hole/corrupt-sidecar and online delete-column
matrix; `probe_online.py` `online-flip-wire-vs-cli` shows psycopg's detailed
`XX002` text alongside `cli_out` `esuyo-server admin backup: online backup
failed: db error`. Cause: `src/bin/esuyo-server.rs::run_online_backup_cli`
formats the `tokio_postgres::Error` Display, which for `Kind::Db` prints only
"db error", instead of extracting `as_db_error().message()`/SQLSTATE. Operators
cannot tell a corrupt source from a permission or IO error. Server stays alive
and no destination is created in these cases (correct there).

### MED-2 — `.checksums` verification is prefix-only; stale/missing sidecar entries silently under-verified

Offline `corrupt_matrix.py` (all on a pristine tree with 5 sidecars):

* `extend-column` (append 16 bytes beyond recorded length): backup rc 0,
  `source_verified_files=16`, verify/deep verify PASS, no warning. (Prefix
  semantics: bytes beyond the recorded checkpoint are not covered.)
* `stale-sidecar-tail` (valid sidecar for first half of column, corrupted tail):
  backup rc 0, deep verify PASS, reported `source_verified_files=18`, no
  unverified/corrupt indication.
* `stale-sidecar-missing-entry` (valid sidecar rewritten without the sealed
  column's entry, that column corrupted): backup rc 0, deep verify PASS, not
  counted unverified or corrupt.

Online, `probe_online.py` `stale-sidecar-tail-online` gives rc 0,
`verified_files=7 unverified_partitions=0 corrupt_files=0`, verify/deep PASS.
Append-only prefixes beyond the last checkpoint are legitimately mutable on a
live server, but the reports (`source_verified_files` / `verified_files`) do not
state that these files/entries were only partially or not covered, and offline
could detect the stale shapes. Classify MED (verification coverage/documentation
gap); not a refusal regression for recorded bytes.

### LOW-1 — online accepts a symlinked column file, offline refuses

`corrupt_matrix.py` `offline symlink-column-file`: backup rc 1
`symlink ... is not supported in a backup source`, no dest. Online
`symlink-column-file`: backup succeeds rc 0, deep verify PASS (snapshot follows
the symlink and copies target content). Inconsistent source-type policy.

### LOW-2 — `ALLOW CORRUPT` CLI/SQL success output has no corrupt marker

Online/offline allow flows mark the manifest (`source_corrupt`), make plain and
deep verify refuse, and make strict restore refuse; `verify-data` names the
corrupt column after restore. However:
* Online CLI success output is only
  `BACKUP-ONLINE dest=... wal_seq=108 term=1 files=59 bytes=4629` (no
  `corrupt` token); server stderr has `corrupt_files=1`.
* SQL `BACKUP ... ALLOW CORRUPT` result row is the 5-column
  `[(dest, 108, 1, 59, 4629)]` (no corrupt marker). Offline CLI at least prints
  `source_corrupt`/stderr lines.
The manifest and stderr are correct; only the primary CLI/SQL result the
operator sees is unmarked. (Harness log fields `cli_mentions_corrupt`/`sql_row_marked`
were false positives because the temp root path contained the word `corrupt`;
the raw outputs above were checked directly.)

### LOW-3 — grammar accepts `BACKUP TO '<dir>' ALLOW` without `CORRUPT`

`stress_and_sql.py` `allow-alone`: SQL `BACKUP TO '...v-bad1' ALLOW` succeeds
and creates the backup. `ts_syntax.rs` breaks out of the clause loop leaving
`ALLOW`; replacement yields `SELECT 1 ALLOW` (alias), so the junk word is
accepted instead of rejected. `allow_corrupt` is not set (so healthy sources
behave normally, corrupt sources still refuse).

### INFO — offline backup cannot bootstrap a fresh-id Raft cluster

`cluster_rounds.py` was split: 15 rounds restored an online follower backup
into a new fresh-id 3-node cluster, 15 rounds restored an offline backup into
the same follower slot. The online→new-cluster rounds all pass (leader in
0.6–1.2 s, ~97–99 rows, kill -9 restart convergence). An offline backup of a
Raft node contains its old Raft meta/WAL; restoring it as a new-id node never
elects a leader (reproduced earlier as "offline new cluster: no leader in
20 s"). `ONLINE-BACKUP.md` scopes the bootstrap to a restored **online**
backup shape, so this is a documented scope gap rather than a regression, but
the task's request for offline+online cluster rounds should note that offline
restores only converge in-place/same-slot.

## What passed (evidence)

### Gates (server, commit `cd1ed06`)

| Gate | Result |
|---|---|
| `cargo fmt --check` | PASS rc=0 (`b4-gates1.log`: `FMT_RC=0`) |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS rc=0 (`CLIPPY_RC=0`; `Finished dev profile` 1m12s) |
| `cargo test --all-features --no-fail-fast` run 1 | PASS rc=0, 188 test-result lines, **2231 passed, 0 failed, 25 ignored**, slot 1 20:44:30–20:57:42 UTC |
| full suite run 2 | PASS rc=0, 188 test-result lines, **2231 passed, 0 failed, 25 ignored**, slot 1 21:03:23–21:16:54 UTC |
| targeted 3×: `backup_offline`(6), `backup_online`(23), `raft_cluster`(65,3 ignored), `raft_membership`(3), `raft_restart`(3) | run1/run2/run3 ALL rc=0, 100 passed / 0 failed each (only deterministic raft ignored) |
| targeted flake repeat `indexes::server_tests::snapshot_carries_index_definitions` ×20 | **20/20 PASS** (round 3 was 4/20 FAIL) |
| feature matrix | `cargo check --no-default-features --features server` PASS rc=0 (5 dead_code warnings; server builds without `tokio-postgres`). `cargo check --no-default-features` FAIL rc=101 (6 E0433; lib-only config not supported/documented). `--no-default-features --features pg-client` cancelled while waiting a cargo slot — not verified. Default features still include `server,pg-client`, so shipped binary still links the client stack. |

All test executables were deleted after each server run; target/worktree removed
after the final targeted run.

### Cluster / Raft

* `cluster_rounds.py 30 1`: **30/30 PASS, 0 FAIL** (15 online→new fresh-id
  cluster: leader 0.6–1.21 s, rows 97–99, each node kill -9+restart coherent;
  15 offline backup under cluster load ~1.0 s then same-slot restore and
  convergence; log `ROUNDS-DONE rounds=30 start=1 fails=0`).
* `cluster_special.py` (final fixed harness, release binary): **9/9 PASS** —
  all-three-restored-new-cluster (leader 52 in 0.92 s, `[True,True,True]`,
  same=True, write replicated), different-node-counts (3→1 and 1→3),
  wrong-raft-id clean startup refusal rc=2 (`--raft-peer list does not include
  this node's --raft-id 99`), restore-replacement-member, manual-follower
  regression (new-follower/onto-live-node/leader-bk-new-follower PASS),
  restore-validation (non-empty refused, restore-twice refused, non-empty+
  `--allow-corrupt` refused), backup-during-election 5/5 rows=79,
  sealed-cluster-backup, churn-cluster-backup 5/5 deep verify.
* Round-3 `scripts/review_backup/rb.py cluster`: 10/11 PASS; the one "FAIL"
  `raft-new-cluster-from-backup` is a stale harness expectation (expects 45
  rows, actual 59) — nodes converged and accepted a post-restore write;
  `probe12.py` PASS (leader 1, applied_seq=63, rows=59, write ok).
  `indexes::server_tests::snapshot_carries_index_definitions` flake is fixed:
  20/20 targeted passes; `snapshot.rs` `.sidx.tmp`/`.gidx.tmp` skip verified by
  `stress_and_sql.py sidx-gidx-tmp-skipped` (rc 0, listed=[]).

### Backup semantics / corrupt-source matrix

* `stress_and_sql.py`: **200/200 online backups under load**, 0 failures
  (dur 2.6 s), verify-vs-verify-data PASS (healthy rc 0, corruption injected
  rc 1 names column), verify writes nothing, legacy manifest v1/v2+v3
  verify/restore PASS, tampered/trailing manifest refused, `.sidx.tmp` skipped
  PASS. SQL grammar/auth/dest: comment/leading-ws/lowercase/rate-limit/quote-in-
  dest pass; empty dest, missing `FROM`, trailing garbage refused; intruder
  simple/multi/comment/lower variants refused `42501` (no dest); destinations
  inside data dir/dotdot/root/existing-file/symlink refused. Only unexpected
  acceptance is `ALLOW`-without-`CORRUPT` (LOW-3).
* Offline corrupt source (`corrupt_matrix.py`): flip-bit, truncate, zero,
  delete-column, hole-middle, corrupt-sidecar, corrupt-open-partition-sidecar
  all refused rc 1 naming offending file, no dest created. `--allow-corrupt`
  flows PASS: manifest marked, CLI `source_corrupt_files`, stderr lines, plain
  and deep verify rc 1 with `VERIFY-SOURCE-CORRUPT`, strict restore refused
  with target untouched, allow restore succeeds, `verify-data` on restored rc 1
  names the file. `missing-sidecar` and `open-partition-no-sidecar-flip` honestly
  report `source_unverified` counts. INFO limitations: extend-column, stale
  sidecar tail/missing entry (MED-2), symlink refused offline (LOW-1).
* Online corrupt source: flip/truncate/zero/hole/corrupt-sidecar are refused at
  the wire (rc 1, no dest, server alive) and psycopg sees the detailed corrupt
  error; CLI hides it (MED-1). Online allow flow manifests marked and
  verify/restore enforce strict refusal (LOW-2 output marker).
* Open-partition online matrix cases (`open-partition-no-sidecar-flip`,
  `corrupt-open-partition-sidecar`, `stale-sidecar-tail`) in `corrupt_matrix.py`
  aborted with harness `IndexError`: starting the server on a copied tree
  auto-creates `.checksums` in raw partitions (`k`, `o`) at startup/checkpoint,
  so the harness's "no sidecar" finder found none. `probe_online.py` covers
  stale-tail on raw keyed `k` (succeeds, `verified_files=7`).

### Smoke / misc

Full cluster and harness suite ran against the release binary (one build,
`cargo build --release --bin esuyo-server`; 5 dead-code warnings, clippy
`-D warnings` clean). Previous `rb.py` phases and `probe12.py` rerun PASS
except the stale cluster assertion noted above.

## Limitations / not done

* No `main` online A/B: `main` lacks the online backup feature entirely
  (`--online` rc 2). Online performance is reported absolute and against new
  offline/main offline only.
* 5 GB table was a synthetic raw table sized by inflating a real server-created
  template's column files (all-zero LONG columns) and letting the server write
  its own `.checksums` at checkpoint; row count 20,300,001 and 33 sidecar
  entries verified. It was not loaded via SQL COPY, and no 20 GB/100 GB stream,
  disk-full, kill-during-5GB-backup, or cross-host restore was run.
* `--no-default-features --features pg-client` feature check not completed
  (cancelled waiting for laptop cargo slot held by other workers); `--no-default-features`
  rc=101 and server-only rc=0 were observed.
* Online corrupt matrix's open-partition subcases and `keyed-table-flip`
  (harness mutation matched no keyed sidecar, so no-op INFO) are not product
  results; online delete-column was instead reproduced directly in `probe_online.py`.
* `sql_row_marked`/`cli_mentions_corrupt` log fields were path-substring false
  positives; raw CLI/SQL outputs were checked directly (LOW-2).
* No Rust source fixes were made by this reviewer (review-only task); the HIGH
  findings need author fixes and re-run.

## What changed in the branch (reviewed claims)

* Raft seeding (membership/vote/log base) and manual WAL floor: confirmed —
  online-restored fresh-id clusters elect/converge, manual-follower regression
  passes; offline Raft backup new-cluster remains out of scope by design.
* Source `.checksums` verification + `ALLOW CORRUPT`: offline recorded-prefix
  detection and allow flows work; **online silently accepts missing columns**
  (HIGH-1); stale/prefix coverage is under-reported (MED-2).
* `.sidx.tmp`/`.gidx.tmp` snapshot skip: verified; prior flake 20/20 pass.
* Optional `pg-client`: server builds without it; default still enables it;
  pg-client-only check incomplete.
* Performance vs `main`: INSERT/COPY unaffected; offline checksum pass adds
  3.5× time (HIGH-2).

## Files changed by this review

* `docs/review-backup4.md` (this report)
* `scripts/review_backup4/rb4_util.py`
* `scripts/review_backup4/cluster_rounds.py`
* `scripts/review_backup4/cluster_special.py`
* `scripts/review_backup4/corrupt_matrix.py`
* `scripts/review_backup4/probe_online.py`
* `scripts/review_backup4/stress_and_sql.py`
* `scripts/review_backup4/perf.py`

No product source, tests, Cargo files, or docs other than this report were
modified.

## Cleanup

Server: `~/bench/wt-review-backup4-srv` (target, source copy), main build
source/target, b4 logs/scripts removed; test executables deleted after every
run; no remaining processes; `/` 73 GB free (well above the 20 GB floor).
Laptop: `/dev/shm/review-backup4-run` (incl. 5 GB perf data), targets, main
binary `/dev/shm/esuyo-server-main-b4`, source copy `~/bench/wt-review-backup4`,
and b4 logs removed; no `esuyo-server` processes from this review and no
listeners on ports 20650–20699; `/dev/shm` returned to 29 GB free (other
workers' files untouched).
