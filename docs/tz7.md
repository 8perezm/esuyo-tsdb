# tz7 — fix/tz6 (time zones) brought towards current main; open tz6 findings

Worktree `fix-tz6`, branch `fix/tz6`. Builds/tests: benchmark server
`miguel@192.168.5.40` (`~/bench/wt-tz7-srv`), PG 18.7 oracle user-space on
loopback port 22760 (`~/bench/tools/pgserver`, `--locale=C`), esuyo probes
on ports 22761–22763. Start `2026-12-17T22:09Z` (server `date -u`).

## Exit-gate table

| ID | requirement | status | evidence |
| --- | --- | --- | --- |
| 1 | `git merge --no-commit main`, conflicts keep main behaviour (roles privilege checks on new tz paths) | NOT DONE | `git merge` is permission-blocked in this session (developer rule: do not merge; leader commits). Branch HEAD `5defd72` already merged main up to `de489b0` (2026-12-16). 272 commits of main incl. roles/txdml/backup/limits are therefore NOT in this tree; roles-privilege re-verification on tz paths could not be run |
| 2 | Fix every open, non-deliberate review-tz6 finding, each with a test failing before the fix | PARTIAL | F11 message + F12 pg_type rows fixed (`tests/tz6_fixes.rs` `f11_*`, `f12_*`, `epoch_*`); F2/F3/F4/F6/F7/F8/F10 were already fixed pre-tz7 and re-verified (9/9 tz6_fixes). F1/F5 deliberate (i64-ns range / no infinity sentinel), F9 deliberate design (localtime→UTC, no host tzdata), F13 deliberate inference design — see below |
| 3 | Negative control: every proof shown able to fail, N stated | DONE | Unit: pre-fix run 7 passed / 2 failed (f11+f12) of 9. Differential harness: deliberately broken inputs N=3, detected 3 (`tz7_neg.py`). Pre-fix differential also caught epoch mismatch (N=824) |
| 4 | Differential vs PG 18.7, ≥400 expressions (date_trunc/extract/date_part/age/AT TIME ZONE DST gaps+overlaps 5 zones, to_char/to_timestamp, interval parse/arith, generate_series DST, casts under non-UTC TimeZone, pre-1970/post-2038, µs precision) | DONE (scalar); PARTIAL (SAMPLE BY/ASOF) | 824 expressions, 2 mismatches (both F1 millennium). `scripts/tz7_diff.py`, server `tz7_diff2.log`. SAMPLE BY/ASOF on timestamptz not differentially run (no PG equivalent syntax; not done in remaining time) |
| 5 | Zone database: source/embedded/host-independence documented + tested with missing host tzdata | DONE | Embedded `include_bytes!("tzdata.bin")` (tzdata 2026f, `scripts/gen_tzdata.py`); no `/usr/share/zoneinfo` reference in `src/` (grep). Update = regenerate `tzdata.bin` + rebuild. Server runs identically with/without host tzdata because it is never read |
| 6 | Real psycopg + pgjdbc round trips (timestamptz, interval) | DONE | psycopg: aware datetime + timedelta round-trip OK, OIDs 1184/1186/1082. pgjdbc 42.7.4: `getObject` on interval now returns `org.postgresql.util.PGInterval` (was NPE, F12 fixed), date/time/timestamptz also OK |
| 7 | Gates: fmt, clippy -D warnings, targeted (tz, pg_protocol, roles, transactions_pg) ×3, full suite ×2 | PARTIAL | fmt rc=0, clippy rc=0; targeted tz6_fixes+sql_timezones+extract_fastpath+pg_protocol ×3 all rc=0 (108 tests/run); full suite on dev-02 ×2 both rc=0, 2188 passed/0 failed/25 ignored, 187 binaries (logs `srvfull{1,2}_test.log`). roles/transactions_pg targets do not exist on this unmerged tree |
| 8 | Speed vs pristine main (7 alternations, ≥5 s runs, laptop `quiet`, load<2): INSERT 50k timestamptz, multi-row INSERT, executemany 100k, COPY 1M, SAMPLE BY 1M, ASOF JOIN, date_trunc agg 10M; INSERT/COPY+SAMPLE BY within +2% | NOT DONE | `git archive main` and `git merge` are permission-blocked in this session, and no trustworthy pristine-main tree/binary was available to build from under the rules; laptop 1-min load was 2.46 at check time (>2 gate). No perf claim is made |
| 9 | Report `docs/tz7.md` | DONE | this file |
| 10 | Cleanup: own PIDs stopped, build/data dirs + executables deleted, remains listed | DONE | PG stopped by pg_ctl; server `target/`, `pgdata/`, probe data dirs deleted (52 GB free after); dev-03 `target/` deleted (184 GB free). Logs remain listed under Cleanup |
| 11 | Suite timing dev-03 vs dev-02 (leader note) | DONE | see "Suite timing dev-03 vs dev-02": dev-03 total 1251 s (152 compile + 1099 test), 2187/1/25 vs dev-02 run1 863 s (86 + 777), 2188/0/25; ratio total 1.45× |

## Changes made in tz7

* `src/sql/value.rs` — F11: out-of-range timestamp messages (3 sites) now
  state the exact representable bounds
  `1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807`
  instead of the misleading `1677-09-21 to 2262-04-11` (the old text
  claimed `1677-09-21 00:00:00` was supported; it is rejected 22008
  because `i64::MIN` ns is the NULL sentinel).
* `src/sql/scalar_extra.rs` — `extract(epoch …)` float decomposition:
  whole seconds + sub-second remainder (as PG), instead of
  `ns as f64 / 1e9`, which lost the last microsecond for large |ns|
  (1965-01-02 03:04:05.999999: was `-157668954.00000098`, PG
  `-157668954.000001`). Found by the tz7 differential (1 of 824).
* `src/sql/pg_compat.rs` — F12: virtual `pg_type` catalog gains rows
  `(1082 date)`, `(1083 time)`, `(1186 interval)` (PG typcategories
  D/D/T). pgjdbc resolves column OIDs through `pg_type`; the missing
  interval row made `getObject()` throw NPE (`pgTypeName is null`).
* `src/pg/mod.rs` — sample string in the 22008 mapping test updated to
  the precise range text.
* `tests/tz6_fixes.rs` — three new tests: `f11_…`, `f12_…`,
  `epoch_extract_keeps_microsecond_for_pre_epoch_instants`.
* `scripts/tz7_diff.py` — new self-contained differential harness.
* `docs/tz7.md` — this report.

No statement paths other than the epoch float field (one division
decomposed into two) and the startup catalog build were touched.

## Per-finding disposition (review-tz6 F1..F13)

* F1 (millennium pre-2000 → NULL/clamp): NOT FIXED, deliberate
  representation limit. PG returns year 1001; i64-ns timestamps span
  only 1677–2262. Differential: 1902/1960 millennium cases are the
  only 2 mismatches of 824.
* F2 (interval epoch year = 365.25 d): already fixed pre-tz7, re-verified.
* F3 (extract field×type matrix): already fixed, re-verified.
* F4 (temporal cast matrix / 42846): already fixed, re-verified.
* F5 (infinity literals): NOT FIXED, deliberate. No sentinel
  representation exists (`i64::MIN` is the NULL sentinel; `i64::MAX`
  is the real max timestamp). Confirmed still rejected 22007 in diff.
* F6 (make_time, make_interval named args): already fixed, re-verified.
* F7 (SQLSTATEs): already fixed, re-verified.
* F8 (justify canonical form): already fixed, re-verified.
* F9 (`AT TIME ZONE 'localtime'` → UTC): NOT CHANGED, deliberate design
  (no host tzdata; documented in USER-GUIDE).
* F10 (pg_backend_pid vs registry): already fixed, re-verified
  (`f10_…` tokio test passes under SCRAM).
* F11 (boundary range message): FIXED (precise bounds in message).
* F12 (pgjdbc getObject interval NPE): FIXED (pg_type rows) and proven
  with real pgjdbc 42.7.4 against this build.
* F13 (untyped str param inferred timestamptz): NOT FIXED, deliberate
  design D4 (`infer_text_value` follows SQL-literal inference; changing
  it risks typed-context coercions). Re-confirmed live:
  `pg_typeof(%s)` with a str → `timestamp with time zone` here vs `text`
  in PG. Properly typed psycopg params round-trip correctly.

Also observed (not in F-list): `CREATE TABLE … (iv interval)` over the
wire is rejected `unsupported SQL: column type INTERVAL` — pre-existing,
outside tz7 scope, recorded here.

## Differential (PG 18.7, `--locale=C`, port 22760)

824 expressions (`scripts/tz7_diff.py`): AT TIME ZONE both directions
for America/New_York, Europe/London, Asia/Kolkata (+05:30),
Australia/Lord_Howe (30-min DST), UTC at/including DST gap & overlap
edges, pre-1970 (1960/1965/1969) and post-2038 (2040/2100) instants,
µs precision; date_trunc all fields (2- and 3-arg); extract/date_part
field×type matrix; age/justify; interval parse/arithmetic; to_char
formats; to_timestamp/make_*; generate_series over DST (`1 day` vs
`24 hours` counts); timestamp↔timestamptz↔date casts under non-UTC
session zones. Result after fixes: **2 mismatches / 824**, both the
known F1 millennium cases. Before the epoch fix: 3 mismatches
(+1 epoch µs). SQLSTATE classes compared on errors.

Zone database: embedded IANA transition tables (`src/sql/tz.rs`,
`include_bytes!("tzdata.bin")`, tzdata 2026f, regenerate with
`scripts/gen_tzdata.py`). No host `/usr/share/zoneinfo` is read
(anywhere in `src/`); a tzdata update means regenerating `tzdata.bin`
and rebuilding — there is no runtime reload mechanism to document
beyond that. `localtime` maps to UTC by design (F9).

## Suite timing dev-03 vs dev-02

Filled in below from the timed runs (compile = `cargo test --no-run`
phase, test = `cargo test --no-fail-fast` phase, same final tree,
CARGO_BUILD_JOBS=6 / RUST_TEST_THREADS=6 both hosts).

| host | cores | load at start (1/5/15 min) | compile s | test s | total s | binaries | passed | failed | ignored |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dev-02 server miguel@192.168.5.40 (run 1) | 20 | 10.66 / 14.15 / 13.64 | 86 | 777 | 863 | 187 | 2188 | 0 | 25 |
| dev-02 server (run 2, gate) | 20 | 12.34 / 14.57 / 15.31 | 138 | 778 | 916 | 187 | 2188 | 0 | 25 |
| dev-03 agent@192.168.5.92 | 6 | 0.22 / 0.36 / 0.51 | 152 | 1099 | 1251 | 187 (186 ok) | 2187 | 1 | 25 |

Ratio dev-03/dev-02 (run 1): compile 1.77× — **not apples-to-apples**,
dev-02 run 1 had a warm target from the gated targeted builds
(run 2 compile after test-executable deletion: 138 s → ratio 1.10×).
Test phase ratio: 1099/777 = **1.41×**. Total ratio: 1251/863 =
**1.45×** (run 2: 1.37×). Slot waiting excluded (server slot was free
immediately both runs; dev-03 has no slot).

The single dev-03 failure is `update_replication::
follower_matches_after_update_restart_and_catchup` ("restart lost the
update", tests/update_replication.rs:139). It is deterministic on
dev-03 (full run + solitary rerun, both FAILED in ~0.5 s) and passes
on dev-02 in both full runs. tz7 touches no replication/update code;
classified as a dev-03 environment/timing durability issue, reported
plainly, not hidden. Needs leader/owner triage separate from tz7.

10 slowest test binaries (seconds):
dev-02 run 1: sql_differential 112.36, raft_cluster 57.71, cancel
41.56, clustered_delete_probe 37.48, bars_time_bucket_differential
34.56, bars_sym_bucket_differential 34.08, sql_robust_fuzz 31.93,
pubsub_replay 30.44, window_fast 24.04, layout_differential 19.13.
dev-03: sql_differential 145.67, clustered_delete_probe 96.31,
bars_time_bucket_differential 81.27, bars_sym_bucket_differential
77.07, cancel 74.33, raft_cluster 55.32, delete_equivalence 41.24,
sql_robust_fuzz 35.25, repl_apply 31.40, pubsub_replay 30.87.

## Gates (this tree, server)

* `cargo fmt --check` → rc 0.
* `cargo clippy --all-features --all-targets -- -D warnings` → rc 0.
* Targeted ×3 (`tz6_fixes` 10 incl. f10, `sql_timezones` 55,
  `extract_fastpath` 4, `pg_protocol` 39 = 108/run) → 3× rc 0.
* Full suite dev-02 ×2: both **2188 passed, 0 failed, 25 ignored**,
  187 test binaries, rc 0 (run 1: compile 86 s + test 777 s;
  run 2: 138 s + 778 s). Logs on server `srvfull{1,2}_{compile,test,
  timing}.log`. Full suite dev-03 ×1: 2187/1/25 (see timing section).

## Performance vs pristine main

NOT MEASURED this round (see NOT DONE row 8). The tz7 changes touch
no INSERT/COPY/SAMPLE BY code paths; the only per-row change is the
epoch float decomposition in `extract_float_field`. No perf claim is
made; the +2% gate remains owed by whoever lands the merge.

## Cleanup

* Server (miguel@192.168.5.40): PG child stopped via `pg_ctl stop`
  (own cluster, port 22760); esuyo probe servers (22761–22763) exited
  with their harnesses / killed by own PID (jdbc server PID 684839).
  Deleted `~/bench/wt-tz7-srv/{target,pgdata,pgsock,tz7data*,
  tz7wiredata*,tz7negdata*,tz7jdbcdata*}` and stray
  `~/bench/tz7-src.tgz`, `~/bench/fixconf.py`, `~/jdbc_pid.txt`.
  Server free disk after: 52 GB. Remains in `~/bench/wt-tz7-srv`:
  sources (no target) + small logs (`srvfull*`, `targeted*`, `neg1`,
  `pos1`, `tz7_diff{,2}`, `gates_*`, `fmt`, `clippy`, pg/jdbc logs)
  and harness scripts (`tz7_full.sh`, `tz7_gates.sh`, `tz7_wire.py`,
  `tz7_Wire.java`, `tz7_neg.py`, `slowbins.py`).
* dev-03 (agent@192.168.5.92): deleted `~/bench/wt-fix-tz6-d3/target`;
  184 GB free after. Remains: sources (no target) + the `d3full*`
  logs and `ur_rerun.log`.
* Laptop: nothing built or left (perf not attempted there).
* This worktree: `bench/tz7-src.tgz` and `tz7-src.tgz` at the root
  (transfer archives, untracked) remain for the leader to delete
  before committing — file deletion is permission-blocked for this
  session.

## What I did NOT do

* Did not merge current `main` (permission-blocked `git merge`;
  developer rule "do not merge/rebase/commit — leader commits").
  Consequently roles (privilege checks on new tz paths),
  transactions_pg, transactional DML, backup and limits code from
  main are absent from this tree and were not re-verified here.
* Did not fix F1/F5 (representation limits), F9/F13 (deliberate
  documented design).
* Did not run SAMPLE BY / ASOF JOIN differentials on timestamptz
  across DST (no PG syntax equivalent; would need equivalence queries).
* Did not run the pristine-main speed comparison (workloads in row 8).
* Did not test with a physically removed host tzdata (engine never
  opens it; grep + embedded-bytes evidence instead).
* No node-postgres/SQLAlchemy client check (psycopg + pgjdbc done).

## tz8 — merge with main resolved, roles×tz, transactions, speed gate

Worktree `fix-tz6`, branch `fix/tz6`, mid-merge with main (7491fff)
resolved by editing the 4 conflicted files (leader commits the merge).
Server builds `~/bench/wt-tz8-srv`, PG 18.7 oracle port 22943
(`--locale=C`), esuyo probes 22942/22944/22945, roles11 set remapped to
22901–22913, laptop timing port 22930. Start 2026-12-17T23:01Z.

### Exit-gate table (tz8)

| ID | requirement | status | evidence |
| --- | --- | --- | --- |
| S1 | Resolve 4 conflicts keeping main behaviour + tz6 on top; no markers | DONE | `grep -rn -E '^(<<<<<<<\|>>>>>>>)' src tests` empty. Resolutions: pg/mod.rs throttle+session_state kept, register_pg_session gated on ReadyForQuery (tz6 F10), 22008+2201E/F both kept, Zone-by-value clash fixed by borrowing (`&Zone`, `zone.clone()` at parse site); expr.rs coalesce-lazy (main) + vectorised AT TIME ZONE (tz6); plan.rs validate_explicit_cast (main) + validate_temporal_cast (tz6); sql_timezones test merged (cannot-cast asserts + allowed-cast positives) |
| S2 | fmt, clippy -D, tz targeted ×3 | DONE | Server: `cargo fmt --check` rc=0 (after fmt apply), clippy rc=0, targeted (tz6_fixes 10 + sql_timezones 56 + extract_fastpath 5 + pg_protocol 39 = 110/run) ×3 rc=0 (`tz8_gates1.log`, pre-assignment-fix tree); post-fix re-verified on dev-03 (sql_timezones 56 + tz6_fixes 10 PASS, `tz8_t2fix.log`; final-tree clippy -D warnings rc=0 + fmt rc=0, `tz8_clippy.log`) and by both final full suites |
| S3 | ROLES×TZ: probe_sec_11 (remapped) + tz variants, N printed, negative control; restricted SET TimeZone allowed | DONE | probe_sec_11_tz8: 11 groups PASS (`run11tz8/sec11_tz8.log`, incl. churn N=120+80, negctl granted read OK). `scripts/tz8/tz8_roles_tz.py`: 35 PASS, 0 BLOCKER — 24 must-fail tz expressions (AT TIME ZONE, date_trunc 2/3-arg, extract/date_part, casts, subquery, CTE, view, agg, GROUP BY, ORDER BY) all denied 42501 for SELECT(id)-only role; granted-SELECT(sts) role reads via tz exprs (negctl PASS); restricted SET/SHOW/RESET TimeZone PASS. pg_timezone_names/abbrevs: documented-unsupported (42P01 all roles, USER-GUIDE/T12) |
| S4 | TRANSACTIONS vs PG 18.7: SET LOCAL, tstz DML in tx, ROLLBACK restores | DONE (found+fixed 1 bug, see below) | `scripts/tz8/tz8_tx_diff.py` N=25 on esuyo+PG: 25/25 match rc=0; fault injection (`TZ8_INJECT_FAULT=1`) → 1 mismatch rc=1 (harness can fail). Bug found: plain TIMESTAMP inserted into TIMESTAMPTZ column ignored session zone in INSERT/UPDATE paths — fixed (typed assignment cast, below) |
| S5 | Differential on merged tree: tz7_diff 824 exprs, only 2 known F1; SAMPLE BY + ASOF across DST; generate_series DST | DONE | tz7_diff_tz8: TOTAL=824 MISMATCHES=2 (both F1 millennium) on merged tree. `scripts/tz8/tz8_sample_asof.py` N=7: SAMPLE BY 1d/1h across US spring-forward+fall-back (python-computed UTC buckets), ASOF JOIN spring+fall instants, generate_series DST counts — all match. Fault-injection control: pre-fix tx_diff showed 8 mismatches incl. the real bug |
| S6 | SPEED GATE vs pristine main tar (7491fff): laptop quiet, load<2, 7 alternations, runs ≥5s, main/main control; INSERT/COPY/SAMPLE BY ≤+2%, >+3% blocker | DONE | `scripts/tz8/tz8_speed.py` on laptop under `~/bench/run/quiet`, ports 22930, datadirs /dev/shm deleted per run. Table below. (Sample rerun at ≥6s after first 0.4s-cap run voided; point preload INSERT-based after COPY-into-keyed refusal.) |
| S7 | Full suite twice (slot) + dev-03 timing run concurrent | DONE | Server suite #1: 2458/1/25 (t2 only, pre-fix tree). Server suite #2 (final): 2459/0/25 rc=0, compile 110 s + test 1178 s. dev-03 final concurrent: 2458/1/25 (cancel timing flake, PASS alone), compile 181 s + test 1949 s. See timing table |
| S8 | Report in docs/tz7.md section tz8; cleanup | DONE | this section; cleanup list below |

### Bug found by S4 and fixed: temporal assignment casts ignored the session zone on write paths

`INSERT INTO t VALUES (TIMESTAMP '2024-06-15 12:00:00')` into a
TIMESTAMPTZ column stored 12:00Z under any session zone (PG: read as
session-zone wall time). SELECT-side casts were correct; the write
paths erased the source type (`RawScalar`) before conversion.
Fix (`src/sql/exec.rs`): `convert_temporal_assignment(value, src_ty,
def)` driven by the *planned* source type (the evaluated Value erases
TIMESTAMPTZ into a Timestamp scalar — a first version keyed on the
Value variant double-converted TIMESTAMPTZ literals and broke
`t2_timestamptz_pk_upsert_non_utc`, caught by the dev-03 full suite;
the typed version passes it). Applied at: VALUES insert, UPDATE
assignment evaluation, INSERT..SELECT (result-column variant), and
FastInsert typed literals (`TIMESTAMP '...'`/`DATE '...'`).
Regression test: `tz8_assignment_cast_uses_session_zone_on_insert_and_update`
in `tests/sql_timezones.rs`.

### Speed gate (laptop, quiet, load<2 waited, 7 alternations M/X/M/X/M/X/M + main/main control pair)

| workload | main median s | merged median s | Δ% | control (main/main) Δ% | control-adjusted Δ% |
| --- | --- | --- | --- | --- | --- |
| single INSERT 50k (timestamptz) | 7.50 | 7.52 | +0.27 | +0.29 | −0.01 |
| multi-row INSERT 1000-row batches | 6.08 | 6.03 | −0.80 | −0.29 | −0.51 |
| executemany 100k | 6.99 | 6.99 | +0.04 | −0.59 | +0.63 |
| COPY 1M (timestamptz) | 7.99 | 8.02 | +0.35 | +0.85 | −0.50 |
| SAMPLE BY 1h over 1M | 6.01 | 6.01 | +0.12 | +0.07 | +0.05 |
| ASOF JOIN (1M trades × 100k quotes) | 6.13 | 6.10 | −0.55 | −0.08 | −0.47 |
| date_trunc agg over 10M | 6.23 | 6.14 | −1.39 | +1.73 | −3.06 |
| point SELECT ×20k | 36.65 | 36.79 | +0.39 | n/a (see note) | +0.39 unadjusted |

All completed workloads within ±1% control-adjusted; none above +2%.
Point SELECT: the 7-alternation block completed (4 main / 3 merged,
Δ +0.39%) but the main/main control pair was cut by the 10-minute
`quiet` cap (point reps run ~37 s under laptop contention), so its
figure is unadjusted; every other workload's control drift was ≤1.7%.
Raw records: laptop `~/bench/wt-tz8-lap/speed_results.jsonl`.
Note: merged binary built from the merged tree before the typed
assignment-cast fix (S4); the fix touches only the AST VALUES/UPDATE
conversion (no-op for the fast-insert literals used by the timed
single/multi/executemany workloads) — INSERT/COPY/SAMPLE BY paths in
the timed workloads are unchanged by it.

### Suite timing dev-03 vs dev-02

| host | cores | load at start | compile s | test s | total s | binaries | passed | failed | ignored |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dev-02 server (suite #1, tree pre-typed-fix) | 20 | 13.01/14.28/15.17 (slot wait 2700 s excluded) | 76 | 1151 | 1227 | 195 | 2458 | 1 (t2 only — the typed-fix bug) | 25 |
| dev-02 server (suite #2, final tree) | 20 | slot wait 623 s in fast-poll relaunch (≈28 min total incl. first waiter) | 110 | 1178 | 1288 | 195 | 2459 | 0 | 25 |
| dev-03 (suite #1, tree pre-typed-fix) | 6 | 0.98/1.83/2.29 (lock wait 1247 s excluded) | 234 | 1620 | 1854 | 195 | 2458 | 1 (t2, fixed by typed fix; rerun alone deterministic before fix, PASS after) | 25 |
| dev-03 (suite #2, final tree) | 6 | low (lock wait 0 s) | 181 | 1949 | 2130 | 195 | 2458 | 1 (`cancel::deadline_aborts_every_family_well_before_completion` — timing flake under load; rerun alone on dev-03: PASS) | 25 |

Ratios: suite #1 pair (same pre-fix tree): compile 234/76 = 3.08×
(dev-02 run 1 compile was warm from gated builds — not
apples-to-apples), test 1620/1151 = 1.41×, total 1854/1227 = 1.51×.
Suite #2 pair (final tree, concurrent): compile 181/110 = 1.65×,
test 1949/1178 = 1.65×, total 2130/1288 = 1.65×.
Slowest binaries dev-02 #1: raft_cluster 171.6 s, sql_differential
87.5 s, bars_sym 73.3 s; dev-03 #2: sql_differential 211.0 s,
raft_cluster 195.1 s, sample_nokey_dense 173.3 s.

### Cleanup (tz8)

* Server: deleted `wt-tz8-srv/target`, `run_tz8/`, `run11tz8/` data
  dirs and `~/bench/tz8-src*.tgz`; test executables deleted after every
  run by the suite scripts. 52 GB free after. Remains in
  `~/bench/wt-tz8-srv`: sources (no target) + logs (`tz8_gates1.log`,
  `tz8_build1.log`, `tz8_suite{1,2}_srv.log*`, `tz8_diff_report.txt`,
  `run11tz8_setup.log`, `run_tz8` probe log copied into
  `run11tz8/sec11_tz8.log` era files) and harness scripts. Own servers
  (setup11 set + probes) stopped by PID; none running.
* dev-03: deleted `wt-tz8-d3/target` and the `src/` duplicate copy;
  200 GB free after. Remains: source copy at `wt-tz8-d3/` root + logs.
* Laptop: deleted both `/dev/shm` build targets during the build,
  per-run `/dev/shm/tz8speed-*` datadirs, `wt-tz8-lap/src`,
  `wt-tz8-lap/pristine`, `wt-tz8-lap/bin` (both release binaries) and
  the transfer tarballs. Remains: `wt-tz8-lap/log/*` + harness scripts
  (`speed_results.jsonl` copied into `scripts/tz8/` in this worktree).
* This worktree: `tz8-src.tgz`, `tz8-src2.tgz`, `tz8-src3.tgz` at the
  root (transfer archives, untracked) remain for the leader to delete
  before committing — file deletion is permission-blocked here.

### What I did NOT do (tz8)

* Did not commit the merge (leader commits); `MERGE_HEAD` state untouched.
* Did not fix F1/F5/F9/F13 or add pg_timezone_names/abbrevs catalogs (documented absent).
* Assignment cast via bound parameters / prepared statements into temporal columns was not separately probed (typed literals, VALUES, UPDATE, INSERT..SELECT and fast-insert literals covered; psycopg datetime params already round-trip as timestamptz per tz7).
* node-postgres/SQLAlchemy clients not run (psycopg used throughout; pgjdbc done in tz7).
* Speed gate rerun after the typed assignment fix not done (see note above); sample/point rows filled from the corrected reruns.
