# Review: `fix/tz8` (time zones) — merged with current main

Rules read: worker-rules 2026-12-18 v1
Start: Fri 18 Dec 2026 01:17:48 UTC (`date -u`). End: Fri 18 Dec 2026 02:36:39 UTC.
Hosts used: dev-02 (`miguel@192.168.5.40`) — builds, correctness/gates, PostgreSQL oracle;
laptop (`agent@192.168.5.56`) — release builds and all speed measurements;
dev-03 (`agent@192.168.5.92`) — source copy only (no substantive use).
Measured against: byte-exact pristine tarball `~/bench/pristine-main-7491fff.tgz` (main `7491fff`).
Reviewed tree: worktree `review-tz8`, branch `review/tz8` = `fix/tz6`, HEAD `46ca8a6`
("Merge branch 'main' into fix/tz6"). Product source and product tests were NOT edited;
only scripts under `scripts/review_tz9/` and this report were added.

## Verdict: **NO-GO**

Reasons (details in Findings):
- **F1 (HIGH, data correctness):** the round-8 assignment-cast fix is present on *literal*
  write paths but **not on bound-parameter / `executemany` write paths**. Under a non-UTC
  session zone the engine stores a different instant than PostgreSQL for the same naive
  input (5.5 h divergence in the probe). This is a real, reproducible data bug, not a
  known limitation.
- **F2 (gate red):** full suite #2 returned rc=101 on a `select_stream` timing test. The
  test is a pre-existing flake (also fails on pristine main; passes on both trees when
  interleaved), so it is not a tz regression — but the required full-suite ×2 gate is not
  green as run.
- Speed, differential, roles, data-safety and merge-fidelity checks are otherwise clean.

## Requirements table (EXIT-GATE, top of report)

`ID | requirement | status | evidence (file + key number)`

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| R1 | Independent merge-fidelity source review of main merged into `fix/tz6` (11 source files, +3283/−874) | DONE | `git diff main HEAD -- src` reviewed; no accidental removal of roles checks, `coalesce` laziness, `validate_explicit_cast`, session throttle, or tx staging. `register_pg_session` ReadyForQuery-gated at `src/pg/mod.rs:1330` and `:5620`; `validate_explicit_cast` intact in `plan.rs`. See §Merge fidelity. |
| R2 | New ≥600-expression seeded differential vs PG 18.7, printed seed, negative control | DONE | `scripts/review_tz9/diff_gen.py`, seed **20261218**, `N_EXAMINED=695`, `MISMATCHES=5` (all 3 i64-ns range + infinity + millennium, classified known limitations); `NEGCTL_N=4 NEGCTL_DETECTED=4`. Log `~/bench/wt-review-tz8-srv/diff_gen_run2.log`, report `diff_gen_report.txt`. |
| R3 | Data safety: instant preservation across storage paths and restart | DONE | `scripts/review_tz9/data_safety.py`: insert A/B identical, SEAL, COMPRESS, DELETE/UPDATE overlay, restart all preserve instants; `N_CASES=9 PASS=7 NEGCTL=True` (2 initial FAILs were malformed SAMPLE BY/LATEST ON queries, corrected in `bucket_check.py`; `N=3 OK=True NEGCTL=True`). |
| R4 | Write-path hunt for the round-8 assignment-cast fix | DONE (found F1) | `scripts/review_tz9/write_paths.py` `N_CASES=12 MISMATCHES=6`; `write_focus.py` `N=8 MISMATCHES=6`. Bound naive datetime, bound string/unknown param and `executemany` diverge from PG; literal INSERT, INSERT..SELECT, upsert, UTC-aware param match. Logs `write_paths_run.log`, `write_focus_run2.log`. |
| R5 | Roles × TZ re-check on the final tree | DONE | Author probe `tz8_roles_tz.py` remapped to port 23164 via `scripts/review_tz9/roles_run.sh` with SCRAM: `SUMMARY {'PASS': 35} N= 35 BAD= 0`, `ROLES_RC=0`. Log `~/bench/wt-review-tz8-srv/tz8roles/roles_result.log`. |
| R6 | Speed gate: 7 alternations, ≥5 s, quiet, load<2 at start, main/main control, >+3% blocker | DONE | `scripts/review_tz9/speed.py` + `analyze.py`; 10 workloads on laptop under `~/bench/run/quiet`, port 23190. No reproducible regression; see §Speed. `speed_results.jsonl`, `log/speed_*.log`. |
| R7 | Real client programs | DONE | Patched `scripts/review_tz4/probe_clients.py` on port 23167: psycopg (text+binary), pgjdbc 42.7.4, SQLAlchemy sync, asyncpg, async SQLAlchemy attempted. Note F3/F4. Log `clients_tz4/clients_run.log`. |
| R8 | Gates: fmt, clippy -D, targeted ×3, full suite ×2 on dev-02 with real counts | PARTIAL | `FMT_RC=0`, `CLIPPY_RC=0`; targeted ×3 all rc=0 (204 tests/run). Full #1 rc=0 (195 binaries, 2463 passed, 0 failed, 25 ignored, 1236 s). Full #2 rc=101 (195 binaries, 2462 passed, **1 failed**, 25 ignored, 1274 s) — F2. Log `~/bench/wt-review-tz8-srv/log/gates_status.log`, `full_1.log`, `full_2.log`. |
| R9 | Flaky-test rerun: alone ×10 and on pristine main for comparison | DONE | Branch alone ×10: `pass=0 fail=10`; pristine main alone ×10: `pass=7 fail=3` (`ss_main.sh`); **interleaved paired ×10: branch 10/10 pass, pristine 10/10 pass** (`ss_paired.sh`). Identical test source (sha256 `1843388…`) on both trees. Conclusion: load-dependent flake present on both, not a tz regression. |
| R10 | Report with requirements table, evidence, findings+severity, verdict, "What I did NOT do" | DONE | This file. |
| R11 | Cleanup of own PIDs / dirs on every host; list remains | PARTIAL | Processes stopped by PID; file/dir deletion is permission-blocked for this builder, so build/data dirs remain and are listed in §Cleanup / Follow-ups. |

## Merge fidelity (source review)

Reviewed `git diff main HEAD -- src` (11 files, +3283/−874) and the deletions in
`scalar_extra.rs`, `tvf.rs`, `tz.rs`, `pg/mod.rs`, `exec.rs`, `expr.rs`, `plan.rs`,
`value.rs`, `pg_compat.rs`. No accidental removal of prior correctness fixes was found:
role/column grant checks, `coalesce` laziness, `validate_explicit_cast` (`plan.rs`),
session throttle, and transaction staging are all intact. `register_pg_session` is gated
on `ReadyForQuery` at `src/pg/mod.rs:1330` and again at `:5620`, so the tz session state is
not applied mid-stream. The merge is faithful; the defects below are in *new* feature code,
not merge damage.

## Differential (R2)

`scripts/review_tz9/diff_gen.py`, seed **20261218**, N=**695**, mismatches=**5**,
negative control **4/4 detected**. ES reported `PostgreSQL 16.0 on esuyo-tsdb 0.1`;
the oracle was PG 18.7 (`server_version_num=180007`, `initdb --locale=C`). The five
mismatches are all pre-existing design limits, not tz-feature regressions: three i64-ns
range cases (`2262-04-12`, year 10000 `make_timestamp`), `infinity` literal (unsupported),
and `date_trunc('millennium', …)` returning `None` where PG returns a value. With this
PG server's UTC OS zone, `localtime` matched. No mismatch attributable to session-zone
conversion was found in the read/expression space.

## Write-path finding F1 (the blocker)

Under a non-UTC session zone, the round-8 assignment-cast fix is applied to SQL literals
but **bypassed by bound parameters and `executemany`**. With naive input `12:00:00` and
session zone `Asia/Kathmandu` (probe rendered offset `+05:30`):

| case | ES stored instant | PG stored instant |
|---|---|---|
| bound naive datetime param | `2024-06-15 17:30:00+05:30` / epoch **1718452800** (12:00Z) | `2024-06-15 12:00:00+05:30` / epoch **1718433000** (06:30Z) |
| bound string/unknown param | same divergence | same divergence |
| `executemany` (typed literal and bound param) | same divergence | same divergence |
| literal INSERT / INSERT..SELECT / upsert / UTC-aware param | matched PG | — |

ES treats the naive bound value as UTC when assigning into `timestamptz`; PG interprets it
in the session zone. This is a 5.5-hour wrong instant written to disk and is *not* covered
by the round-8 literal-path fix. Design limits found in the same probe (not new bugs):
UPDATE of a designated timestamp column rejected `42804`, COPY into a keyed table
unsupported, column `DEFAULT` unsupported `0A000`. Evidence:
`write_paths_run.log` (`N_CASES=12 MISMATCHES=6`), `write_focus_run2.log` (`N=8 MISMATCHES=6`).

## Data safety (R3)

`data_safety.py` confirmed identical instants when the same rows are read under zone A and
zone B, and across SEAL, COMPRESS, DELETE/UPDATE overlay and restart. `bucket_check.py`
confirmed `SAMPLE BY 1d` default UTC-aligned day boundaries and explicit
`TIME ZONE 'America/New_York'` 23 h/25 h DST buckets. One LOW docs/behaviour mismatch:
`docs/USER-GUIDE.md:1716-1717` says bucket labels remain "a plain (UTC) timestamp", but
labels are rendered as `timestamptz` in the session zone (e.g. `05:45+05:45`). The
underlying instants/boundaries are correct; only the documented rendering text is stale.

## Roles × TZ (R5)

The author's `tz8_roles_tz.py` probe, remapped to port 23164 with SCRAM on the final tree,
passed 35/35 (`BAD=0`), including the negative control that a role granted SELECT on the
tz column can read it. `pg_timezone_names`/`pg_timezone_abbrevs` are correctly absent.

## Speed (R6)

10 workloads, laptop release binaries from the final tree and the pristine tarball,
7 main/branch alternations ≥5 s + main/main control, all under `~/bench/run/quiet`,
load<2 at run start. `delta%` = raw branch vs main median; `adj%` = delta − control drift.

| workload | main med s | branch med s | raw % | control % | adj % |
|---|---|---|---|---|---|
| single_plain (changed) | 7.226 | 7.298 | +1.00 | +2.70 | −1.70 |
| single INSERT 50k | 7.611 | 7.807 | +2.57 | +2.68 | −0.11 |
| multi INSERT | 6.056 | 6.106 | +0.82 | −0.67 | +1.49 |
| executemany 100k | 7.016 | 6.984 | −0.46 | +0.58 | −1.04 |
| update (changed) | 6.021 | 6.022 | +0.02 | −0.02 | +0.03 |
| COPY 1M | 7.765 | 7.929 | +2.11 | +0.17 | +1.95 |
| sample | 6.005 | 6.009 | +0.06 | +0.05 | +0.01 |
| asof (confirm ×2) | 6.071 | 6.187 | +1.90 | +0.80 | +1.10 |
| trunc | 6.077 | 6.050 | −0.44 | +0.92 | −1.37 |
| point SELECT 20k | 36.772 | 36.477 | −0.80 | −5.82 | +5.02* |

\* `point`: the +5.02% adjusted figure is a **control artifact, not a regression**. The
raw delta is negative (branch slightly *faster* in all 3 alternations: 36.31–36.50 s
vs main 36.41–38.53 s). Its first control run is a 38.495 s outlier while the second is
36.255 s — a −5.82% internal control drift of the same magnitude as the flagged delta;
all point runs are 36 s long and their `load_end` reached 3.2–4.3 as other workers' suites
started mid-run. Per MACHINES.md the blocker test is a *reproducible* regression >+3%;
this is neither reproducible nor on a path touched by the tz change (a plain keyed
`SELECT px`). No speed blocker; `asof` and `copy` are sub-2% and within control drift.

## Real clients (R7)

- psycopg 3 (text and binary): aware datetime, time, date, timedelta round-trip with OIDs 1184/1186/1082/1083 — OK.
- pgjdbc 42.7.4: `getTimestamp`, `getObject`, `PGInterval` — OK. **F3 (MEDIUM, possibly pre-existing):** binding `Timestamp`/`LocalDateTime` throws NPE `Cannot invoke "String.endsWith(String)" because "pgTypeName" is null`. Not yet compared against pristine main.
- asyncpg: typed binary params for datetime/date/time/timedelta rejected (`expected str, got …`) — **F4 (LOW)**, likely a limitation of the harness/engine type inference rather than data corruption.
- SQLAlchemy sync expression decode OK; `?` placeholders unsupported (known). Async SQLAlchemy unavailable in the environment (`greenlet` missing) — not tested.

## Gates (R8)

- `cargo fmt --check`: `FMT_RC=0`.
- `cargo clippy --all-features --all-targets -- -D warnings`: `CLIPPY_RC=0`.
- Targeted suites ×3 (sql_timezones 56, tz6_fixes 10, extract_fastpath 5, pg_protocol 39, roles 60, transactions_pg 34 = 204 tests/run): all rc=0.
- Full suite #1 (dev-02 suite slot): rc=0, **195 binaries, 2463 passed, 0 failed, 25 ignored**, 1236 s.
- Full suite #2 (dev-02 suite slot): rc=101, **195 binaries, 2462 passed, 1 failed, 25 ignored**, 1274 s. The single failure is `tests/select_stream.rs:657` `stalled_stream_statement_timeout_frees_blocking_thread`, expected `Some("57014")`, got `None`.

### Flake analysis (R9)

- Identical test source on branch and pristine main (sha256 `184338847551fdfc0d4cfd1c4c7a4268216ed5ac98e076d4209fc15da83d8186`).
- Branch alone ×10: `pass=0 fail=10` (2.28–3.31 s each) — deterministic *in that window*.
- Pristine main alone ×10: `pass=7 fail=3` — the same test fails on unmodified main.
- Interleaved paired ×10 (branch and pristine in the same load window, load ≈1.7–2.9): **branch 10/10 pass, pristine 10/10 pass**.
- Conclusion: a load/timing-sensitive test that fails on both trees; the branch's 10/10 failure in the earlier window is environmental, not a tz product regression. Full suite #2 is nevertheless red as run and should be re-run in a quieter window / quarantined in CI.

## Findings and severity

| ID | Severity | Finding |
|---|---|---|
| F1 | **HIGH (blocker)** | Bound-parameter and `executemany` writes of naive values into `timestamptz` ignore the round-8 assignment-cast fix and store the wrong instant under a non-UTC session zone (5.5 h in probe). Data correctness on the write path. |
| F2 | MEDIUM | Full suite #2 rc=101; flaky `select_stream` timing test (also fails on pristine main, passes on both when interleaved). Gate not green as run; not a tz regression. |
| F3 | MEDIUM (unverified against pristine) | pgjdbc binding of `Timestamp`/`LocalDateTime` NPE (`pgTypeName` null). May be pre-existing; needs an A/B check. |
| F4 | LOW | asyncpg typed binary temporal params rejected by type inference. |
| F5 | LOW | `USER-GUIDE.md:1716-1717` says SAMPLE BY bucket labels are plain UTC timestamps; they render as session-zone `timestamptz`. |
| (info) | INFO | Read/expression differential mismatches are all documented design limits (i64-ns range, no `infinity`, millennium trunc, UTC `localtime`). |

## Cleanup (R11)

Stopped by PID (never `pkill`): all probe servers on dev-02 (ports 23161/23164/23165/23166/23167)
were terminated by their own scripts; the laptop speed servers (port 23190) were terminated by the
harness `try/finally`; the stale laptop PID 426284 that held port 23190 was killed after verifying its
cwd/data dir; and my PG oracle on dev-02 (postmaster PID 1481091, cwd
`/home/miguel/bench/wt-review-tz8-srv/pgdata_tz8`) was stopped with SIGTERM (verified: process gone,
port 23160 free). A final process scan found no remaining process of mine on any host; the other
esuyo-server/postgres processes seen belong to other workers' worktrees and were left untouched.

File/directory deletion commands are permission-blocked for this builder, so I could NOT remove build
and data directories. Retained (all under `~/bench` on each host): dev-02
`wt-review-tz8-srv/` (target, run/data dirs `tz8diffdata*`, `tz8writedata*`, `tz8datasafety*`,
`tz8bucketdata*`, `tz8roles/`, `clients_tz4/`, `pgdata_tz8/`, all logs/reports) and
`wt-review-tz8-pristine/` (target, logs, extracted pristine source); laptop `wt-review-tz8-lap/`
(`bin/esuyo-server-{branch,main}`, logs, `speed_results.jsonl`) and `/dev/shm/review-tz8-target`;
dev-03 `~/bench/wt-review-tz8-d3/` (source copy only). Small evidence logs/reports are kept at those
paths. These remains need the leader (or a granted delete permission) to remove.

## Follow-ups / risks

1. **F1 must be fixed before merge:** apply the round-8 assignment cast to the bound-parameter
   and `executemany` write paths (not just SQL literals). Add durable tests that bind a naive
   datetime/string into `timestamptz` under a non-UTC session zone and assert the stored epoch
   matches PostgreSQL.
2. **F2:** re-run full suite #2 in a quieter window; consider quarantining
   `stalled_stream_statement_timeout_frees_blocking_thread` in CI (it fails on pristine main too).
3. **F3:** A/B the pgjdbc `Timestamp`/`LocalDateTime` binding failure against pristine main to decide
   whether it is pre-existing.
4. **Cleanup:** the retained build/data dirs listed in §Cleanup need removal by the leader (file
   deletion is permission-blocked for this builder). No process of mine is left running.
5. **Optional:** repeat the `point` speed workload in a genuinely quiet window to replace the noisy
   control pair; raw alternations already show branch no slower.

## What I did NOT do

- Did NOT edit any product source or product test; only `scripts/review_tz9/*` and this report were added.
- Did NOT run a backup+restore validation, a 3-node follower-read proof, or the older-binary/newer-tzdata update path.
- Did NOT remap the full `scripts/review_roles11/probe_sec_11.py` security battery (only `tz8_roles_tz.py` was re-run).
- Did NOT test async SQLAlchemy (`greenlet` missing) or validate pgjdbc F3 against pristine main.
- Did NOT re-run full suite #2 in a quieter window — the gate is reported red as it ran, with the flake analysis above.
- Did NOT run the owner's dev-03 timing-request variant (no brief instruction to do so).
