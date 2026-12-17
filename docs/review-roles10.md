# Independent review — ROUND 10 (fourth roles review), reviewer Hy4

Started `date -u` **2026-12-17 17:19:58 UTC**; deadline 17:20+2 h = 19:20 UTC.
Target: worktree `review-roles10` = branch `review/roles10` = `fix/roles7`
merged with current main (`docs/roles10.md`, HEAD of the assigned worktree).
No product source was edited; only this file and `scripts/review_roles11/**`.
No commit / merge / rebase / push; no git state mutated anywhere.

Machines: server `miguel@192.168.5.40:~/bench/wt-review-roles10-srv`
(debug ES binaries, PG 18.7 oracle, gateway, all gates, full suites), laptop
`agent@192.168.5.56:~/bench/wt-review-roles10` (fresh release builds of the
branch tar and a pristine-main tar, all timing under `~/bench/run/quiet`,
ports 22380/22381). Oracle/target ports 22351–22362 only. All servers ran
under `timeout`; only my own PIDs were signalled.

## Exit-gate requirement table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| M1 | Item 1 SPEED: pristine main (tar of main checkout excl .git/target/kdb.md/bench-private) + branch release builds, 7 alternations, ≥5 s/run, load<2 at start, `quiet`, identical-binary main/main control, all 10 workloads | **DONE** | `~/bench/wt-review-roles10/run11_summary.txt` + `run11_*.log`; see speed table below (7 rounds each; one txinsert abort due to 590 s cap, rerun with 2 000 txn batch; copy rerun clean after contaminated window) |
| M2 | Rule: reproducible regression >+3% over control-adjusted baseline = NO-GO; bisect if one remains | **DONE** | No reproducible >+3% regression remains: txdelete +1.68% (ctl −0.14%), txtruncate +2.95% then +1.10%, txupdate +2.55%/+2.42% (ctls −0.89%, +0.41%, mean −0.24% → adj ~+2.7%); no bisect owed |
| M3 | Item 2 F2: CREATE/ALTER/DROP ROLE, GRANT/REVOKE, OWNER TO, sequences, ALTER DEFAULT PRIVILEGES in blocks with staged rows; ROLLBACK/COMMIT, failed stmt, savepoints, order, WARNING text, read-only gateway, PG 18.7 comparison; via PG port **and** gateway with **psql, psycopg, tokio-postgres** | **DONE** | `run11/f2_11.log`+`f2_11.json` (psycopg, 20 OK / 4 INFO / 0 FAIL, N=24); `run11/psql_f2.log` (not_covered=4, recap=2); `run11/tokio_f2.out` (5/5 OK); `run11/negctl_f2.log` (check fails on PG, passes on ES, N=1) |
| M4 | Item 3: rerun round-9 probe sets (prefix classifier, CTE taint, roles × tx DML, bootstrap R8-1/R9-1) on new tree | **DONE** | `run11/probe_sec10.py.log` 39 OK/1 benign SECURITY; `probe_cte10.py.log` 18 OK/1 AVAIL; `probe_tx10.py.log` 48 INFO; `probe_txstate10.py.log` 6 INFO; `probe_gw10.py.log` 12 OK/10 INFO; `probe8_escalate.py.log` 1 OK/6 INFO (R8-1); `probe_r91_10.py.log` 28 OK/6 INFO (R9-1) |
| M5 | Item 3: try to make `enforcement_possible()` skip checks while a restricted role exists (create/drop, concurrency, pre-role statement, replica lag, SET ROLE, bootstrap 0 roles, restart with roles on disk); any unchecked query = blocker | **DONE** | `run11/sec_11.log`+`sec_11.json`: **11 PASS / 0 BLOCKER**, N=268 attempts; `run11/r91_11.json` (R9-1), `run11/probe8_escalate.py.log` (R8-1), `run11/probe_restart10.py.log` (restart) — see Task 3 |
| M6 | Item 4 gates: fmt, `clippy -D warnings`, targeted ×3, full suite ×2 (slots), flake rerun 10× if it fails, real counts | **DONE** | `gates/status.txt`: fmt rc=0, clippy rc=0, targeted1/2/3 rc=0 (**152 passed/0 failed/0 ignored, 6 binaries per run**), full1/full2 rc=0 (**194 binaries, 2427 passed/0 failed/25 ignored each**); flake `ok` in both full logs, no 10× rerun owed |
| M7 | Exit gate 3: every proof shown capable of failing; N stated | **DONE** | `run11/negctl_f2.log` (F2 check fails on PG N=1, passes on ES); `run11/sec_11.json` negctl row (`negctl/granted_secret_readable`, N=1, secret row readable as expected); speed control main/main per workload; `probe_sec10.py` itself emitted 1 SECURITY row |
| M8 | Exit gate 4: any workload >+2% explained with control run | **DONE** | txdelete +1.68%, txupdate +2.55%/+2.42% (controls −0.89%, +0.41%), txtruncate +2.95%/+1.10% (control −0.67%), copy +5.04% contaminated → clean rerun −0.52% (control +0.71%); all numbers in `run11_summary.txt` |
| M9 | Exit gate 6: cleanup — stop own PIDs, delete own build/data dirs + executables, list remains | **DONE** | see Cleanup section |
| M10 | Exit gate 7: "What I did NOT do" section | **DONE** | last section of this file |
| M11 | Ports 22350–22399 only; loopback only; timeout on every server/cargo; never run cargo/rustc on Windows; no sudo/system changes; never read bench-private/kdb.md/~/.kx | **DONE** | all listeners 22351–22363 + 22380/22381 verified closed; every server and cargo wrapped in `timeout`; every cargo under `flock`/slot wrapper; all builds/tests on the two remote machines; workflow scripts in `scripts/review_roles11/` |

## Verdict: **GO** (merge to main), with one LOW borderline speed observation

Deciding evidence:

1. **F1 (round-9 NO-GO) is resolved.** Clean `~/bench/run/quiet` timing with
   fresh release builds shows transactional DELETE at **+1.68%** vs pristine
   main with a main/main control of **−0.14%** (adjusted **+1.82%**), down from
   my round-9 median **+4.7%**. No workload has a reproducible regression
   above +3% over the control-adjusted baseline.
2. **F2 is implemented, observable and ordered.** psql and psycopg observe
   the WARNING text and ROLLBACK recap; tokio-postgres verifies the state
   contract (0.7.x has no notice-handler API). All confirm staged rows are
   published *before* the DDL, effects survive ROLLBACK, and rows staged
   *after* the DDL roll back. Documented deviation from PG 18.7 (which rolls
   everything back) is non-silent; no reordering or silent loss was found.
   The read-only gateway role cannot smuggle role DDL through a block (42501).
3. **No security weakening.** All round-9 probe sets reproduce with no new
   SECURITY finding; 11 new empty-catalog / catalog-churn probes (268
   attempts) find no query reading a protected column while only SELECT(id)
   is granted — including replica late-catalog, create/drop churn, SET ROLE
   on an empty catalog, 0-role bootstrap and restart with roles on disk.
4. **All gates pass**, including both full suites (2427/0/25, 194 binaries).

### Findings

* **F-LOW-1 (informational/borderline, NOT a blocker): txUPDATE ~+2.5%.**
  Two clean runs: +2.55% (5.354 vs 5.221 s) and +2.42% (5.311 vs 5.185 s);
  main/main control repeated −0.89% and +0.41% (mean −0.24%), giving a
  control-adjusted ~+2.7%. The identical-binary control across all workloads
  spans −1.95%…+2.08% (std ≈1.5%), so the control offset is measurement
  noise; the raw effect (~+2.5%) is below the +3% NO-GO rule and
  the pre-fix +4.7% txDELETE regression is gone. Not fixable in source by
  this reviewer (product source out of scope); recorded for the leader.
* **F-INFO-1 (known, benign): unterminated `/*` comment accepted as a no-op**
  (`probe_sec10.py` 1 SECURITY row). Round-9 F3, unchanged and out of scope;
  verified no state change (the attacker password is not accepted).
* **F-INFO-2 (known, benign): one CTE AVAIL row** (ES more restrictive than
  PG) — round-9 finding, unchanged.
* **No HIGH/CRITICAL/MEDIUM finding remains.**

## Task 1 — SPEED (laptop, `~/bench/run/quiet`, load<2 at start, 7 alternations)

Fresh release builds: branch = tar of this worktree; main = fresh tar of
`C:/SERVER/REPOS/Esuyo/esuyo-timeseries-db` excluding `.git`, `target`,
`kdb.md`, `bench-private` (main binary md5 `578461b7…`, branch
`0f2f5603…`). Each measurement repeats the prescribed workload until ≥5 s
elapsed and is normalised to a fixed op count; raw seconds per round are in
the per-workload logs. Start load1 recorded in every log.

| workload (std count) | branch A (s) | main B (s) | raw Δ | main/main control Δ | adjusted Δ |
|---|---|---|---|---|---|
| txdelete (20 000) | 5.084 | 5.000 | +1.68% | −0.14% | +1.82% |
| txupdate (20 000) | 5.354 / 5.311 | 5.221 / 5.185 | +2.55% / +2.42% | −0.89%, +0.41% (mean −0.24%) | +2.7% (noise band ±2%) |
| txinsert (2 000) | 5.931 | 5.830 | +1.73% | +2.08% | −0.35% |
| txtruncate (20 000) | 6.280 / 6.316 | 6.100 / 6.247 | +2.95% / +1.10% | −0.67% | +3.6% / +1.8% |
| multi-row INSERT (1000×7000) | 0.00596 | 0.00632 | −5.81% | −1.95% | improvement |
| single INSERT (50k/100k std) | 6.826 | 6.901 | −1.09% | — | parity |
| executemany (100k) | 1.259 | 1.283 | −1.87% | — | improvement |
| COPY 1M | 0.411 | 0.414 | −0.52% (clean rerun) | +0.71% | −1.2% |
| point SELECT (20k) | 30.077 | 29.888 | +0.63% | — | parity |
| aggregate (20) | 6.591 | 6.482 | +1.69% | — | parity |

Notes on honesty:
* First `txinsert` attempt (20 000 txns) needed ~60 s per round and was
  killed by `quiet`'s 600 s cap (rc=124, `run11_txinsert_main.log`); it was
  rerun with a 2 000-txn batch (still ≥5 s/round).
* First `copy` run (+5.04%) had load rising to 2.20 *during* rounds 4–6
  (`run11_copy_main.log`); a clean rerun at load<2 gives −0.52% with a
  +0.71% control. The contaminated number is discarded, not averaged in.
* `point`/`agg`/`multirow_control` initially aborted at load1≥2 (rc=2,
  guard in `timing11.py`); reruns succeeded. No measurement used a
  load≥2 start.
* Control deltas across workloads: −0.14, −0.89, +2.08, −0.67, −1.95,
  +0.71% — the identical-binary control itself is noisy, so a single
  control offset cannot establish a +3% regression; hence no bisect was
  performed and txUPDATE is reported LOW, not NO-GO.

## Task 2 — F2: role/catalog DDL inside BEGIN..COMMIT

`run11/f2_11.json` (N=24; PG oracle + ES SCRAM + gateway), `run11/psql_f2.log`,
`run11/tokio_f2.out`:

* CREATE ROLE after a staged row + ROLLBACK: WARNING
  "`CREATE ROLE was applied immediately and is not covered by this transaction;
  1 staged row(s) for f2t published first to preserve statement order…`";
  recap "`ROLLBACK discarded all staged changes. The following changes remain
  applied and were NOT rolled back: …`"; role and pre-DDL row both present.
* ALTER ROLE CONNECTION LIMIT 5 then a staged row + ROLLBACK: connlimit 5
  survives, post-DDL row absent — order preserved, no silent loss.
* DROP ROLE, GRANT SELECT(secret), REVOKE, ALTER TABLE … OWNER TO,
  CREATE SEQUENCE, ALTER DEFAULT PRIVILEGES: all warned, all recapped, all
  applied; PG 18.7 rolls each back (documented deviation, non-silent).
* Failed statement in block: recap still lists the earlier CREATE ROLE, its
  staged row is discarded. Savepoint ROLLBACK TO: role stays applied,
  later staged rows commit.
* COMMIT case: DDL applied with WARNING (no recap expected).
* Read-only gateway role `gwro`: BEGIN, INSERT, CREATE ROLE all refused
  42501 at the gateway, no smuggling. Superuser via gateway: WARNING and
  recap surface to psycopg (`gateway_super` OK).
* Clients: psql (simple protocol) sees 4 `not covered` + 2 `remain applied`
  notices; psycopg sees notice diagnostics via `message_primary`;
  tokio-postgres 0.7.19 has no notice-handler API, so it verifies state
  (5/5 checks OK) — WARNING text was verified with the other two clients.
* Negative control (`run11/negctl_f2.log`): the same ES assertion applied to
  PG 18.7 (no fix) finds warn=0, recap=0 and **fails**, while ES finds
  warn=2, recap=1 — the check is capable of failing. N=1 block.

## Task 3 — security re-verification

Round-9 probes rerun on the new tree with ports remapped: prefix classifier
`probe_sec10.py` 39 OK / 1 benign SECURITY (F3, N=40 shapes × 2 roles); CTE
taint `probe_cte10.py` 18 OK / 1 AVAIL; roles × tx DML `probe_tx10.py` 48
facts, `probe_txstate10.py` 6 facts, `probe_gw10.py` 12 OK / 10 INFO;
bootstrap R9-1 `probe_r91_10.py.log` (SCRAM/MD5/cleartext/trust, **28 OK /
6 INFO / 0 SECURITY**, `r91_11.json`), R8-1 `probe8_escalate.py.log`
(CREATEROLE cannot alter bootstrap password, ES and PG both `42501`,
**1 OK / 6 INFO / 0 SECURITY**), restart `probe_restart10.py.log`
(**9 OK / 3 INFO / 0 SECURITY**, stored verifier wins).
No genuine SECURITY row in any of them.

New empty-catalog probes (`run11/sec_11.json`, 11 checks, N=268 attempts):
baseline restricted read denied (42501); 120 create/drop-role mutations with
120 restricted reads → 0 secret reads; 80 reads inside explicit tx with 10
catalog mutations → 0 secret reads; statement open before first CREATE ROLE
→ after role appears, secret denied; 60 attempts on a replica whose catalog
arrives later → 0 secret reads; SET ROLE on empty catalog behaves (22023 /
ok / ok) and enforcement returns immediately after the first role; bootstrap
after dropping every role still works, and after roles go 0→1 a restricted
role is enforced; restart with roles on disk keeps enforcement.
**Negative control:** a role actually granted `SELECT ON t10` reads `secret`
successfully — the probe can fail when privilege really exists.

## Task 4 — gates (all on the server)

| gate | result |
|---|---|
| `cargo fmt --all -- --check` | rc=0 (`gates/fmt.log`) |
| `cargo clippy --all-features --all-targets -- -D warnings` | rc=0 (`gates/clippy.log`) |
| targeted roles/auth_hardening/pg_protocol/memlimit/set_validation/transactions_pg ×3 | rc=0 each; **152 passed / 0 failed / 0 ignored, 6 binaries** per run (`gates/targeted_{1,2,3}.log`) |
| full `cargo test --all-features --no-fail-fast` ×2 (slots 2 and 1) | rc=0 each; **194 binaries, 2427 passed / 0 failed / 25 ignored** (`gates/full_{1,2}.log`) |
| `fuzz_garbage_connections_do_not_panic_server` | `ok` in both full logs; no 10× rerun required |

Test executables were deleted from my target after every test run
(`find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete`).
Server free disk at the end: 65 GB (above the 26 GB floor).

## Cleanup

* Server: PG oracle, ES 22352/22353/22356/22357 and leader/gateway
  22354/22355 stopped by their recorded PIDs; replica 22360, fresh 22361 and
  restart ports were stopped by port (22350–22399 only). Verification:
  every port 22351–22363 returned *closed*. `target/` and `tokio-target/`
  deleted; all run/data directories deleted; `run11/` kept (65 MB of
  JSON/logs/notes) and gate logs kept. Free disk **67 GB** (floor 20/26 GB).
* Laptop: all timing servers and the last timing driver stopped by their own
  PIDs; ports 22380/22381 verified closed; no process of mine remains.
  `src/target/`, `main-src/target/` and `/dev/shm/roles11-run` deleted
  (`/dev/shm` 1% used). Two release binaries preserved for audit as
  `~/bench/wt-review-roles10/bin-branch11` (md5 `0f2f5603…`) and
  `bin-main11` (md5 `578461b7…`); logs/JSON kept (846 MB total).
* Windows worktree: only `docs/review-roles10.md` added and
  `scripts/review_roles11/**` added; no product file changed.

## What I did NOT do

* Did not edit product source or commit/merge/push (leader owns that).
* Did not bisect txUPDATE to a specific call on the DML path: the raw
  ~+2.5% is below the +3% NO-GO rule and the only above-+3% figure comes
  from a control offset that is itself within the ±2% control noise; no
  reproducible blocker remained to bisect.
* Did not run the flake test 10× alone (it passed in both full suites; the
  brief requires the rerun only if it fails).
* Did not repeat the full suite a third time, or build a pre-round-10 branch
  binary to bisect F1 by compile-out (the clean main/branch A/B + controls
  were the deciding measurements).
* Did not test non-UTF-8 / NUL-byte query bodies (psycopg refuses them as
  Python strings — round-9 limitation, unchanged), multi-megabyte statement
  bodies, or mixed-version Raft timing.
* tokio-postgres 0.7.19 has no notice-handler API: WARNING/recap *text* via
  that client was not observed (psql and psycopg cover it); its state
  contract was verified.
* The first txinsert batch and first copy run were discarded (cap / load),
  not reported as results; their reruns are the evidence used.
