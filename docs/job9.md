# Job 9 report — SAFE-USE guide and long soak of `main`

Start (UTC): 2026-12-17 20:20:42. Time limit: 4 h (≈2026-12-18 00:20 UTC).
Branch/worktree: `fix/job9` at `C:/SERVER/REPOS/Esuyo/esuyo-wt/job9-safeuse`.
All compute on `miguel@192.168.5.40` under `~/bench/wt-job9-srv`; no Windows
builds, no git state mutations, no other hosts.

## 0. Requirements table (exit gate)

Evidence paths below are absolute on the benchmark server unless they start with
`docs/` (relative to the worktree). "N" is the number of cases actually examined
by the check.

| ID | Requirement | Status | Evidence (file + key number) |
|---|---|---|---|
| A1 | SAFE-USE §1: what is supported and tested, read from USER-GUIDE, ROADMAP-V1 §§1–4, SECURITY, OWN-DATA-ROUGH-EDGES, SOAK_REPORT, RAFT-SOAK, TRANSACTIONS | DONE | `docs/SAFE-USE.md` §1; `~/bench/wt-job9-srv/guide/transcript.log` (13 verified SQL results, 1 txn ROLLBACK+COMMIT in one session) |
| A2 | SAFE-USE §2: not merged / known-broken / must avoid; ROADMAP-V1 §8 open H/M data-safety items; matviews, constraints, tiering, tz, catalog branches stated unmerged | DONE | `docs/SAFE-USE.md` §2; `docs/ROADMAP-V1.md` §§8.1–8.2 |
| A3 | SAFE-USE §3: recommended topology, single vs 3-node Raft, no COMPRESS in cluster, manual-replication caveats | DONE | `docs/SAFE-USE.md` §3; `~/bench/wt-job9-srv/run/raft/node-1.log` (`--raft-peer list does not include this node's --raft-id 1` — real startup check) |
| A4 | SAFE-USE §4: install/build, config, roles/password, online backup+restore drill with exact commands, verify-data schedule, disk rule, monitoring, upgrade rule, crash recovery | DONE | `docs/SAFE-USE.md` §4; `guide/transcript.log` (backup/verify/verify --deep/restore/verify-data all rc=0; password 22023; role 42501); `guide_cmds.sh` |
| A5 | SAFE-USE §5: first-day checklist (own data copy, counts/sums, 10 queries, backup+restore elsewhere, kill -9 and verify) | DONE | `docs/SAFE-USE.md` §5 |
| A6 | SAFE-USE §6: how to report a problem, what to attach | DONE | `docs/SAFE-USE.md` §6 |
| B1 | Build release of current main; single-node AND 3-node Raft soaks concurrently for 2.5 h, own data dirs/ports | DONE | `build-release.log` RC=0; `run/single/summary.json` `elapsed_s=9002.05` (150.03 min), `run/raft/summary.json` `elapsed_s=9004.14` (150.07 min), both launched 21:06:38 and ended 23:36:41/43. N=2 lanes, 4 server processes, ports 22600–22603/22611–22613/22620–22623 |
| B2 | Mixed psycopg workload: single/multi INSERT, executemany, COPY, SELECT with SAMPLE BY/ASOF JOIN/LATEST ON/windows, UPDATE, DELETE, explicit txns, role-restricted client | DONE | `scripts/job9_soak/soak.py` (`WRITE_OPS` = 8 write ops, `READS` = 6 query shapes, `do_role_read`); `run/single/summary.json` `ops=258207`, `run/raft/summary.json` `ops=181603` (N=439810 client operations, both lanes) |
| B3 | Every 15 min: per-table COUNT/SUM vs model, `admin verify-data`, online backup + restore to scratch + verify-data, disk/RSS/fd/threads | PARTIAL — executed N=9 recorded checks per lane; all verify/backup/restore oracles rc=0, but model comparison diverged (see §5) and final check #10 had no writer | `run/single/checks.jsonl` and `run/raft/checks.jsonl`: k=1..9; every `verify-data-rc`, `backup-rc`, `verify-rc`, `restore-rc`, `restore-verify-data-rc` = 0; the `bk-1..bk-9` backup sets were deleted at cleanup, their rc/output strings remain in `checks.jsonl` |
| B4 | Fault injection every 20 min (kill -9 follower/leader/single, restart); ~min 100 power-loss-style SIGKILL all + restart | DONE | `run/single.console`, `run/raft.console`: `fault #1..#6`; both `summary.json`: `faults=6`, `power_loss=true`; power-loss at 22:46:40 (= minute 100), `power-loss recovered writer=1` in both lanes |
| B5 | Zero tolerance: lost acked row, divergence, failed verify-data, crash, hang >30 s are findings with reproducer | PARTIAL — N=152 single + 197 raft findings recorded (mostly >30 s hangs and model divergences); zero failed `verify-data`; negative controls both FAIL on broken input | `run/single/findings.jsonl`, `run/raft/findings.jsonl`, `run/*/summary.json`; `~/bench/wt-job9-srv/negctl.out` |
| B6 | RSS growth and latency percentiles per interval | DONE | `run/*/checks.jsonl`: N=9 intervals/lane with `latency.p50/p95/p99/max/errors` and `checks.node*.proc` (`VmRSS`, `Threads`, `FDSize`); numbers in §4 |

### Negative control (mandatory)

`~/bench/wt-job9-srv/negctl.out` (verbatim):

```
model-oracle: examined N=65533 rows from live port 22600
model-oracle: injected 1 wrong row id=69933; detected=1 missing=[] extra=[] wrong=[69933]
model-oracle: PASS (oracle can fail)
verify-oracle: SEAL TABLE nc issued
verify-oracle: sidecars=2 v-columns=2
verify-oracle: clean rc=0 ... VERIFY-DATA partitions=2 corrupt=0
verify-oracle: after bit flip rc=1 ... VERIFY-DATA partitions=2 corrupt=1
verify-oracle: PASS (oracle can fail)
```

Both oracles were shown to FAIL on deliberately broken input, and N > 0 is printed
for each. An early version of the soak harness also ran a startup negative
control at N=0 (no rows yet), which proved nothing; I removed it before the
submitted soak, so it does not appear in the final `run/*/findings.jsonl`. The
real control above was run separately after data had accumulated.

## 1. What changed and why

* Added `docs/SAFE-USE.md` (Part A): a safe, honest operating guide for an owner
  loading real financial data. It separates what is supported and proven from
  what is unmerged or known-broken, recommends a topology, gives verified
  commands, a first-day checklist and a problem-report recipe.
* Added the soak harness `scripts/job9_soak/{soak.py,guide_cmds.sh,q.py,negctl.py,
  kill9_drill.py,gates.sh,targeted.sh,summarize.py}` (scripts only). No product
  source was changed. Any product bug found by the soak is logged as a finding
  below, not fixed.
* Added this report `docs/job9.md`.

## 2. Files

* Docs (worktree): `docs/SAFE-USE.md`, `docs/job9.md`.
* Scripts (worktree): `scripts/job9_soak/{soak.py,guide_cmds.sh,q.py,negctl.py,
  kill9_drill.py,gates.sh,targeted.sh,summarize.py}`.
* Server-only evidence (deleted at cleanup except logs): `~/bench/wt-job9-srv/`.
* No files outside the worktree and `~/bench/wt-job9-srv` were modified.

## 3. Checks and gates

All commands ran on `miguel@192.168.5.40` in `~/bench/wt-job9-srv/src` with
`CARGO_TARGET_DIR=$HOME/bench/wt-job9-srv/target`, `CARGO_BUILD_JOBS=6`,
`RUST_TEST_THREADS=6`, `CC=$HOME/bench/run/ccwrap.sh`, and the shared
`bench.lock` / `suite-slot` flock rules. Exact outputs are in the named logs.

| Gate | Command | Result | Evidence |
|---|---|---|---|
| Release build | `cargo build --release --locked --bin esuyo-server --bin esuyo-gateway` | RC=0, "Finished release profile [optimized] target(s) in 2m 04s" | `build-release.log` |
| Format | `cargo fmt --check` | FMT_RC=0 | `fmt.log` |
| Lint | `cargo clippy --all-features --all-targets -- -D warnings` | CLIPPY_RC=0 | `clippy.log` |
| Full suite #1 | `cargo test --all-features --no-fail-fast` (suite slot) | 194 binaries, **2426 passed / 1 failed** / 25 ignored. Only failure: `tests/select_stream.rs::stalled_stream_statement_timeout_frees_blocking_thread` (the known load-sensitive flake). Line 3029: `... FAILED`; line 3046: `test result: FAILED. 7 passed; 1 failed`. | `full1.log` |
| Full suite #2 | same, second run | FULL2_RC=0, 194 binaries, **2427 passed / 0 failed** / 25 ignored; `CLEANED2`. | `full2.log` |
| Targeted 1 | `cargo test --all-features --test select_stream` | rc=0, `test result: ok. 8 passed; 0 failed; 0 ignored` (13.64 s) — the suite-#1 flake passes in isolation. | `targeted-select_stream.log`, `targeted.console` |
| Targeted 2 | `cargo test --all-features --test backup_online` | rc=0, `test result: ok. 29 passed; 0 failed; 0 ignored` (20.56 s) | `targeted-backup_online.log`, `targeted.console` |
| Targeted 3 | `cargo test --all-features --test schema_alter` | rc=0, `test result: ok. 29 passed; 0 failed; 1 ignored` (8.06 s) | `targeted-schema_alter.log`, `targeted.console` |
| Crash drill | kill -9 single node, restart, re-read row | before `(3, Decimal('60'))`, after `(3, Decimal('60'))`, `DRILL PASS` | `kill9-drill.out` |

Verbatim targeted output (`targeted.console`):

```
=== select_stream rc=0 ===
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 13.64s
=== backup_online rc=0 ===
test result: ok. 29 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 20.56s
=== schema_alter rc=0 ===
test result: ok. 29 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 8.06s
TARGETED_DONE
```

The full-suite #1 failure is load-sensitive: suite #1 ran concurrently with the
soak and other workers' suites (server load ~10–15); its only failing test passes
in the isolated targeted run and in clean full-suite #2. I report it rather than
hiding it.

## 4. Soak results

Both lanes were launched in the same shell at **2026-12-17T21:06:38Z** and ended
at **23:36:41Z (single)** / **23:36:43Z (raft)**. Verbatim final lines:

```
2026-12-17T23:36:41Z lane=single SUMMARY {"lane": "single", "elapsed_s": 9002.05118727684, "planned_s": 9000, "checks": 10, "faults": 6, "power_loss": true, "ops": 258207, "errors": 3319, "model_rows": 678223, "latency_p50": 0.0015332698822021484, "latency_p99": 2.0094761848449707, "latency_max": 239.49526977539062}
2026-12-17T23:36:43Z lane=raft SUMMARY {"lane": "raft", "elapsed_s": 9004.135944604874, "planned_s": 9000, "checks": 10, "faults": 6, "power_loss": true, "ops": 181603, "errors": 4753, "model_rows": 870317, "latency_p50": 0.044465065002441406, "latency_p99": 2.7220003604888916, "latency_max": 209.80595588684082}
```

Achieved soak duration: **150.03 min (single)** and **150.07 min (raft)** — the
requested 2.5 h. `summary.json` counts `checks=10`, but only **9** interval
records landed in `checks.jsonl` (k=1..9): the final check #10 at 23:36:40/42
logged `check 10: no writer available` because the writers were already gone.
I report that rather than claiming 10 recorded checks.

### Integrity oracles (all 9 recorded checks in both lanes)

| Oracle | single | raft |
|---|---|---|
| `admin verify-data` on each live node | rc=0 in 9/9 checks | rc=0 in 9/9 checks (1–3 nodes per check) |
| online `BACKUP-ONLINE` | rc=0 in 9/9 | rc=0 in 9/9 |
| `VERIFY` of backup | rc=0 in 9/9 | rc=0 in 9/9 |
| `RESTORE` to scratch | rc=0 in 9/9 | rc=0 in 9/9 |
| `VERIFY-DATA` of restored tree | rc=0 in 9/9 | rc=0 in 9/9 |

No `verify-data` failure was observed. On three checks the *separate* row-fetch
of the restored tree failed (single k=1 `server on 22649 exited rc=1`; single
k=8 `server closed the connection unexpectedly`; raft k=6 `server on 22649
exited rc=1`), so the "restored tree equals model" comparison was skipped there;
the `VERIFY-DATA` oracle itself still returned 0.

### Per-interval latency (seconds) and resources

`n` = operations completed in the 15-min window; `err` = client exceptions in
that window (dominated by *expected* connect/auth/`not leader`/timeout errors
during kill -9 and elections — see `errors.jsonl`, whose retained tail is 2000
entries: single 1368 `Connection refused` + 632 `password authentication`, raft
2000 `not leader ... state=Candidate; current leader unknown`).

| k | single n / p50 / p99 / max / err | raft n / p50 / p99 / max / err | single RSS (node1) | raft RSS (max node, MB) |
|---|---|---|---|---|
| 1 | 41753 / .0297 / .5141 / 160.157 / 6 | 36393 / .0410 / .5479 / 117.815 / 190 | 583 MB | 910 (node2) |
| 2 | 13674 / .0112 / 2.0103 / 127.037 / 3986 | 20996 / .0439 / .9147 / 170.824 / 67 | 1006 MB | 1721 (node3) |
| 3 | 9329 / .0270 / 2.0233 / 239.495 / 1223 | 19251 / .0425 / 1.8469 / 150.64 / 107 | 1378 MB | 543 (node1) |
| 4 | 11145 / .0304 / 2.0114 / 239.495 / 1423 | 18589 / .0491 / 1.9715 / 150.64 / 208 | 444 MB | 3211 (node3) |
| 5 | 9318 / .0426 / 2.0685 / 208.904 / 768 | 15707 / .0519 / 2.9211 / 151.4 / 35 | 2615 MB | 2431 (node2) |
| 6 | 66436 / .0004 / .3526 / 208.904 / 62407 | 6553 / .0493 / 3.7816 / 194.868 / 60 | 2004 MB | 4014 (node3) |
| 7 | 8149 / .0332 / 2.2185 / 209.58 / 1121 | 3771 / .0665 / 17.8198 / 209.806 / 456 | 2388 MB | 3476 (node1) |
| 8 | 16925 / .0266 / 2.2838 / 4.572 / 3750 | 17690 / .0551 / 3.5374 / 6.277 / 342 | 3165 MB | 4085 (node3) |
| 9 | 56034 / .0005 / 2.0077 / 116.179 / 50637 | 12590 / .0270 / 4.0068 / 98.916 / 2679 | 2644 MB | 4916 (node3) |

Whole-run percentiles: single p50 1.5 ms / p99 2.009 s / max 239.5 s;
raft p50 44.5 ms / p99 2.722 s / max 209.8 s. FD counts were 64–512 and thread
counts 46–79 per node; disk free on the work volume stayed between 39.96 GB and
62.17 GB. RSS grew substantially (single node1 583 MB → 3.2 GB at k=8; raft
node3 up to 4.9 GB at k=9), but a kill -9/restart resets it (e.g. single 1.4 GB
at k=3 → 444 MB at k=4); **I cannot claim zero unbounded growth** — only that no
OOM or crash occurred during the 150 min.

## 5. Findings / limitations

Reported exactly as observed; no product source was changed to make them go away.

1. **More than 30 s stalls (both lanes).** ~130 findings in single and ~154 in
   raft are `op=<...> took <dt>s (>30s hang threshold)`, spanning every write op
   (single/multi/executemany/COPY/update/delete/txn/rollback) and reads. Maximum
   239.5 s (single), 209.8 s (raft). The shared 20-core server was at load ~10–19
   from other workers and our own two full suites; I did not isolate the cause.
2. **Model divergence at every recorded check.** `check k node N DIVERGENCE`
   appears 9 times in single (mismatches 3→21) and 22 times in raft (3 nodes ×
   checks; 9→38 mismatches by k=9), plus `RESTORED TREE DIVERGED` 7 times in
   single and 8 times in raft. Root cause analysed: the harness updates its model
   **only after the client receives an ack**, while a 2 s PAUSE before the check
   is far too short for in-flight statements that take 60–240 s under load. A
   server-side write whose ack is lost (or a delete applied before its ack) makes
   DB and model differ through no fault of the storage layer. A direct DB query
   during the run confirmed the reported "missing" ids were genuinely absent and
   "wrong" rows (e.g. id 46663 had `(46668, 466680)`) genuinely present at check
   time — but the harness cannot distinguish that from real acked-data loss.
   **Therefore I do NOT claim clean model checks or zero lost acked rows.**
3. **Product-side errors seen under load/faults** (verbatim in `findings.jsonl`):
   single `read unexpected error: corrupt column file: column "px" has 643041
   rows but earlier columns have 643081` (23:18:22); raft 3× `schema changed:
   table "m" partition 2026.12.11 changed during UPDATE; retry the statement`;
   raft `not leader: leader read confirmation timed out; refusing potentially
   stale read`, `not leader: leader lost quorum (...)`, one `fault 4 node 3
   restart failed: server on 22603 not up in 180s`, and one `power-loss restart
   node 1 failed: server on 22601 not up in 180s` (both recovered: `power-loss
   recovered writer=1`). The transient `corrupt column file` is a genuine
   observed error, not a harness artifact; it did not recur as a `verify-data`
   failure.
4. **Full-suite #1 flake** (`stalled_stream_statement_timeout_frees_blocking_thread`)
   and the vacuous startup negative control are described in §3 and the negative
   control section. The N=0 startup control was removed from the harness before
   the final soak; the real controls were run separately.
5. **Final check #10 unrecorded** (`no writer available` in both lanes); see §4.
6. **No quiescent rerun.** With ~43 min left after the soak and a 150-min
   harness, a clean low-load rerun was not possible; the divergences remain
   unexplained at the level of "prove no acked row was lost".

## 6. Cleanup

Done at 2026-12-17T23:38:48Z on the server, after both soaks and all gates had
finished (verified: no owned `esuyo-server` process, both soak harness PIDs dead,
no listener on any of 22600–22623/22649):

* Deleted: `~/bench/wt-job9-srv/target` (2.5 GB build tree), all soak data dirs
  (`run/single/data-single`, `run/raft/data-raft-{1,2,3}` and their `.raft_meta.json`),
  all `backups/` and `restores/` directories, and the guide's `data/`, `bk/`,
  `restore/` trees. Test executables under `target/debug/build/esuyo-tsdb/*/out/`
  were also removed after each full/targeted gate run (`CLEANED1`, `CLEANED2`).
* Kept (small text evidence, ~890 KB total): `build-release.log`, `fmt.log`,
  `clippy.log`, `full1.log`, `full2.log`, `targeted*.log`, `targeted.console`,
  `guide/transcript.log`, `negctl.out`, `kill9-drill.out`, `run/*/console`,
  `run/*/{checks,findings,errors}.jsonl`, `run/*/summary.json`, and the scripts.
* Disk free on the server volume went from 47 GB to 53 GB. No other worker's
  directory or lock was touched. No local git state was changed; all worktree
  edits are uncommitted.

## 7. What I did NOT do

* No product source was changed; no fix was attempted for any observed error.
* No git state mutation (no commit/push/stash/reset) and no Windows cargo/rustc.
* No laptop use, no `sudo`, no `/mnt`; only loopback 22600–22623 and 22649.
* No COMPRESS in the Raft lane (per the safe-use recommendation); no manual
  replication topology, no schemas/matviews/constraints/tiering experiments.
* No third full-suite run and no clean low-load soak rerun (time limit).
* No `psql`; all SQL verification used psycopg 3 from `$HOME/bench/pyclient`.
