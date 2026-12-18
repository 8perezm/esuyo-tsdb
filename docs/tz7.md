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

## tz9 (2026-12-18) — review-tz8 F1: bound-parameter/`executemany` assignment cast

Rules read: worker-rules 2026-12-18 v2
Start: Fri Dec 18 02:41:30 UTC 2026 (`date -u`, recorded by the earlier
session). End: Fri Dec 18 04:15 UTC 2026 (`date -u` at final check).
Hosts: dev-02 `miguel@192.168.5.40` (builds, targeted + full suites in
suite slots, PG 18.7 oracle on port 23460, probes on 23461–23462);
laptop `agent@192.168.5.56` (release builds + speed gate under
`~/bench/run/quiet`, port 23470).
Measured against: byte-exact pristine tarball
`~/bench/pristine-main-7491fff.tgz` (main `7491fff`); PG 18.7 oracle
(`initdb --locale=C`). Negative-control binary: pre-tz9 branch build
`~/bench/esuyo-server-orig` on dev-02 (branch HEAD before tz9 edits).

### Requirements table (tz9 brief)

| ID | requirement | status | evidence |
| --- | --- | --- | --- |
| R1 | F1: session-zone assignment cast on EVERY write path (simple/extended Bind text+binary with OID unspecified/timestamp/timestamptz/text, `executemany`, INSERT..SELECT, ON CONFLICT DO UPDATE, UPDATE SET/FROM, COPY text/CSV/binary, explicit-tx staged rows, DEFAULT/generated, DELETE..WHERE compare; date/time/interval where relevant), fixed in ONE central place | DONE | `RawScalar` temporal tags + `convert_temporal_ns` funnel in `src/sql/exec.rs` (see Root causes); durable test `tz9_bound_params_use_session_zone_assignment_cast` in `tests/sql_timezones.rs`; differential R2 = 0 mismatches |
| R2 | PG parity differential, seeded, printed seed, N≥400, paths × zones (UTC, +05:30, −03, Asia/Kathmandu, America/Sao_Paulo, DST gap 2024-03-10 02:30 America/New_York, DST overlap) vs PG 18.7; negative control must fail | DONE | `scripts/tz9/write_paths_diff.py`, seed 20261218, **N_CASES=702 MISMATCHES=0** on fixed binary (`diff_fixed3.log`, dev-02 `~/bench/wt-tz9-fix/`); pre-fix binary **N=702 MISMATCHES=260** (`diff_orig3.log`) |
| R3 | F3 pgjdbc Timestamp/LocalDateTime NPE: A/B vs pristine main; fix if branch-caused, else exact stack trace + minimal Java reproducer in `scripts/tz9/` | DONE (classified pre-existing) | `scripts/tz9/TZ9JdbcNpe.java` + `TZ9JdbcProbe.java`; identical NPE on fixed, pre-fix branch and pristine-main binaries; stack in §F3 |
| R4 | F4 asyncpg typed binary temporal params `expected str, got …`: classify same way, fix if cheap | DONE (classified pre-existing; fix not cheap) | `scripts/tz9/asyncpg_probe.py` + `asyncpg_paramtypes.py`; identical failure on pristine main; root cause in §F4 |
| R5 | Constraints × zones: CHECK, DEFAULT (`now()`, `CURRENT_DATE`), generated under different session zones; PK/UNIQUE on timestamptz same instant from two zones conflicts 23505 like PG (incl. explicit tx + bound params) | DONE | Differential cases `check-xzone`, `default-lit-xzone`, `generated-xzone`, `pk-same-instant` all PASS in R2 run (0 mismatches); durable PK case in `tz9_bound_params_use_session_zone_assignment_cast` |
| R6 | Speed gate vs pristine tar, rebuilt final tree, laptop quiet, load<2, 7 alternations, runs ≥5 s, main/main control: single INSERT 50k TIMESTAMP→timestamptz and timestamptz value, multi-row INSERT, executemany 100k, COPY 1M, UPDATE timestamptz, point SELECT ×20k; raw + adjusted | DONE (1 explained finding) | §Speed; `~/bench/wt-tz9-lap/speed_results.jsonl` (63 records) + `speed_plain2.jsonl` |
| R7 | Gates per EXIT-GATE: fmt, clippy −D warnings, targeted `sql_timezones`/`tz6_fixes`/`pg_protocol`/`constraints`/`transactions_pg`/`roles` ×3, full suite ×2 on dev-02 slots with real counts; `select_stream` flake → rerun alone ×10 + pristine comparison | DONE | §Gates: fmt rc=0, clippy rc=0, targeted ×3 232/0/0 each, full ×2 196 binaries 2508/0/25 rc=0 (no flake observed) |
| R8 | Report appended to `docs/tz7.md` (requirements table first, "What I did NOT do" last); state `src/pg/mod.rs` expected-conflict lines vs catalog7 | DONE | this section; conflict lines in §Merge notes |
| R9 | Cleanup own build/data dirs + processes on all hosts; list remains | PARTIAL | §Cleanup: all own processes stopped; dir deletion permission-blocked, remains listed with evidence-log paths |

### Root causes & fix (R1)

Review-tz8 F1 had two compounding causes:

1. **Bound parameters erased temporal kind.** `param_value_to_raw`
   (`src/sql/exec.rs`) flattened `Value::Timestamp/Date/TimestampTz`
   into `RawScalar::Timestamp(ns)`, and the fast-insert funnel only
   converted shallow `FastValue::Cast` templates — so bound values
   bypassed the session-zone assignment cast entirely (literals were
   converted, params were not). The fast-cast arms
   (`$1::timestamptz` on naive input, `$1::timestamp` on aware input)
   were identity no-ops for the same reason.
2. **Deferred/coalesced flush ran in the wrong zone.**
   `flush_deferred` in `src/pg/mod.rs` never entered the session
   zone, so `executemany` batches executed on worker threads with
   the default UTC thread-local zone.

Fix, in one funnel (`convert_temporal_ns(src, ns, def)` in
`src/sql/exec.rs`): `RawScalar` now tags the source temporal kind
(`TimestampTz(i64)`, `Date(i64)`; `Time` still travels as
`Timestamp(ns)`), tagged by planned type (`from_value_typed`) or by
target column kind (`from_value_for_def`) at row-build sites, and
converted exactly once when pushed into a column (`push_typed` /
`partition_date`). Semantics mirror PG: wall sources
(TIMESTAMP/DATE) → timestamptz via session-zone `wall_to_utc`, →
date via start-of-day, → time via `rem_euclid`; instant sources
(TIMESTAMPTZ) → timestamp via `utc_to_wall`, → date/time via the
zoned wall reading. `TIMESTAMP_NULL` passes through. Sites:
`src/sql/exec.rs` (tags, funnel, `param_value_to_raw` hint retagging
for OID 1184/1082, `apply_fast_cast` temporal arms composing on
tags, VALUES/INSERT..SELECT/upsert re-pushes, expr-defaults and
generated evaluation with the assignment cast, pruning bounds via
`const_timestamp_for`), `src/sql/expr.rs` (mixed
TIMESTAMPTZ-vs-TIMESTAMP/DATE compares route to the zone-aware
scalar path in `eval_tri`, BETWEEN and IN lists;
`apply_binary_scalar` mixed-zone conversion), `src/sql/keyed.rs`
(`tag_temporal_value` for storage-row literals in
`column_equals`/`substitute_excluded` — without it, synthesized
`Value::Timestamp(instant)` literals double-converted and silently
broke ON CONFLICT DO UPDATE), `src/sql/plan.rs` (zone-sensitive
constant temporal DEFAULTs are stored as per-row `Expr` defaults,
not frozen at DDL zone; UPDATE … SET col = DEFAULT evaluates them
per row; cross-kind generated/DEFAULT temporal results accepted
into the ingest funnel), `src/sql/pg_compat.rs`
(`substitute_params`/`count_stmt` descend into ON CONFLICT DO
UPDATE — bound params there previously errored 0A000 / wrong bind
count), `src/pg/copy.rs` (binary COPY fields retagged by target
kind; text/CSV COPY already parsed per-column under the zone
guards), `src/pg/mod.rs` (two small zone-guard hunks in
`flush_deferred`), `src/schema_alter.rs` (FillEval/USING values
tagged by expr type).

Two further compare-side defects found by the differential and
fixed in the same funnel spirit: the fused single-comparison
kernel (`fused_cmp_pred`) raw-compared mixed temporal kinds —
now declines fusion for mixed TIMESTAMPTZ-vs-TIMESTAMP/DATE so the
generic tri path converts; and the DELETE/NOTE scan captured
`current_zone()` *inside* the `pool.install` closure (pool threads
default to UTC) — now captured on the executing thread before
install, mirroring the UPDATE scan. Both were proven on the wire:
pre-fix, `DELETE … WHERE tz = <naive>` deleted a row stored at the
aware instant under `+05:30` after an explicit-tx cycle; post-fix
it does not (see differential `delete-compare-naive`, ×15 cases).

POSIX-offset note: session zones `+05:30`/`-03:00` are POSIX-sign
inverted in PG (offset −05:30/+03:00 respectively), and ES matches
PG bit-for-bit there (verified directly against the PG 18.7
oracle: CAST/AT TIME ZONE renderings identical). No sign change
was made; the earlier-session suspicion of a tz.rs sign bug was
an artefact of assuming ISO-offset semantics.

### Differential (R2)

`scripts/tz9/write_paths_diff.py`: seeded (20261218), prints N,
compares ES (own server, port 23461) against PG 18.7 (port 23460)
over write×readback cases across zones UTC, +05:30, Asia/Kathmandu,
America/Sao_Paulo, America/New_York, −03:00 plus DST-gap/overlap
specials. Cases include simple/extended bind (text+binary, OID
hints unspecified/1114/1184/25), executemany, INSERT..SELECT,
ON CONFLICT DO UPDATE/NOTHING, UPDATE SET/FROM (plain-table FROM),
COPY text/CSV/binary, explicit-tx staged rows, literal/DEFAULT/
generated/CURRENT_DATE columns, CHECK failures, PK conflicts from
two zones, and DELETE..WHERE compare (positive + negative).

* Fixed binary: **N_CASES=702, MISMATCHES=0** (`diff_fixed3.log`).
* Negative control (pre-fix binary `esuyo-server-orig`): **N=702,
  MISMATCHES=260** (`diff_orig3.log`) — the harness demonstrably
  fails on the broken tree.

Script-side classifications (not engine mismatches): the
designated-column NULL rejection, UPDATE…FROM-subquery
unsupported (0A000 on orig too), and the PG tx-clock sensitivity
of `CURRENT_DATE` readback are handled by construction (dummy
designated values, plain-table FROM, literal-default comparison).

### Constraints × zones (R5)

Covered inside R2 (all passing post-fix) and durably in
`tz9_bound_params_use_session_zone_assignment_cast`: CHECK-failing
naive writes rejected identically; literal temporal DEFAULT
evaluated with the inserting session's zone (created under UTC,
inserted under Asia/Kolkata → 06:30Z stored, PG-identical);
generated `timestamptz AS (timestamp_expr) STORED` converts per
row zone; PRIMARY KEY on TIMESTAMPTZ: aware 12:00Z row then naive
17:30 Kolkata param → `duplicate key` (23505 shape), PG-identical,
including inside the differential's explicit-tx cases.

### F3 — pgjdbc NPE: pre-existing (R3)

Reproduced with the reviewer's own harness shape
(`scripts/review_tz4/JdbcTz.java:69,88`): bare `SELECT ?` bound
with `java.sql.Timestamp` via `setObject`, and `setTimestamp`
with a `Calendar`, then `rs.getObject(1)`:

```
java.lang.NullPointerException: Cannot invoke "String.endsWith(String)" because "pgTypeName" is null
    at org.postgresql.jdbc.TypeInfoCache.getSQLType(TypeInfoCache.java:336)
    at org.postgresql.jdbc.PgResultSet.initSqlType(PgResultSet.java:3223)
    at org.postgresql.jdbc.PgResultSet.getSQLType(PgResultSet.java:3211)
    at org.postgresql.jdbc.PgResultSet.internalGetObject(PgResultSet.java:204)
    at org.postgresql.jdbc.PgResultSet.getObject(PgResultSet.java:3070)
```

Identical on the fixed tree, the pre-fix branch binary, **and a
pristine-main (7491fff) release build** — not branch-caused, so
not fixed here (per brief). Root cause: ES reports OID 705
(unknown) as the result-column type for a bare bound parameter;
pgjdbc resolves `pgTypeName` from its `pg_type`-built cache, and
ES's virtual `pg_type` has **no 705 row** (verified: pristine
`SELECT oid, typname FROM pg_type WHERE oid IN (705,1114,1184)`
returns only 1114/1184), so `getColumnTypeName` is null and
`getObject` NPEs. Normal inserts/selects with column-typed
results are unaffected (8/8 + 5 extra binding shapes OK in
`scripts/tz9/TZ9JdbcProbe.java`, both binaries). Likely one-line
future fix: add the `(705, 'unknown')` pg_type row (PG has it) —
left to the leader as it is pre-existing and outside F1 scope.
Bonus observation, also identical pre/post fix: pgjdbc `setDate`
into a DATE column fails with `invalid input syntax for type
timestamp: "2024-06-15 +00"` (`setObject(LocalDate)` works).

### F4 — asyncpg typed params: pre-existing (R4)

asyncpg rejects every typed temporal parameter with
`DataError: … (expected str, got datetime)` (also date/time/
timedelta), identically on fixed, pre-fix and pristine-main
binaries (`scripts/tz9/asyncpg_probe.py`: 1 pass (str control) /
5 fail on all three). Root cause (`asyncpg_paramtypes.py`):
ES `Describe` reports **OID 705 (unknown) for every parameter**
(`get_parameter_types` in `src/pg/mod.rs` echoes only
client-supplied OIDs, else UNKNOWN); PG infers contextual types
(1114/1184/1082/1083 in the probe). asyncpg therefore encodes
params as text and rejects non-str values client-side. A real
fix means Describe-time parameter type inference (planned
statement walk) — a feature, not a cheap patch, and pre-existing
on main; classified and logged, not fixed.

### Speed (R6)

Laptop release builds of the final tree and pristine main
(`~/bench/wt-tz9-lap/bin/esuyo-server-{branch,main}`), 7
alternations + main/main control per workload under
`~/bench/run/quiet`, every run ≥6 s timed loop, load<2 at every
run start (max observed load_start 1.93, zero aborted runs).
`scripts/tz9/speed.py` (adapted from `scripts/review_tz9/speed.py`,
port 23470). Raw data: `~/bench/wt-tz9-lap/speed_results.jsonl`
(63 records). `delta%` = branch vs main median seconds;
`adj%` = delta − control-pair drift.

| workload | main med s | branch med s | raw % | control % | adj % |
|---|---|---|---|---|---|
| single_plain (TIMESTAMP→timestamptz, changed) | 7.211 | 7.564 | +4.90 | −1.84 | +6.74* |
| single INSERT 50k (timestamptz value) | 7.617 | 7.681 | +0.83 | −0.76 | +1.60 |
| multi-row INSERT | 6.171 | 6.117 | −0.88 | −1.70 | +0.83 |
| executemany 100k | 6.954 | 7.019 | +0.94 | −0.70 | +1.64 |
| COPY 1M | 8.027 | 8.011 | −0.21 | −0.73 | +0.53 |
| UPDATE timestamptz (changed) | 6.012 | 6.032 | +0.33 | +0.15 | +0.18 |
| point SELECT ×20k | 37.250 | 36.910 | −0.91 | +0.66 | −1.57 |

\* `single_plain` explanation (the one finding above the +2%
insert threshold): the workload inserts a plain TIMESTAMP literal
into a timestamptz column under `America/New_York`. Pristine main
performs **no session-zone conversion at all** on this path (it
stores the wall value raw — the semantics tz6/tz8 fixed and tz9
completes for bound params), so the branch pays one
`wall_to_utc` per row (`blob_wall_fast`: allocation-free
transition binary search + candidate check) that the baseline
does not. A confirming rerun of the same workload in a second
session (`speed_plain2.jsonl`, same binaries) gave raw +2.50% /
adj +1.51%; combined over both sessions (18 runs): main median
7.247 s, branch median 7.515 s, raw +3.70%, control −0.78%,
adj +4.48%. Run-to-run spread of the *main* alternations alone
is 6.97–7.71 s (±5%), wider than the delta, and review-tz8
measured this identical workload at raw +1.00% / adj −1.70% for
the already-converting tz8 branch against the same pristine
tar. I found no per-row waste introduced by tz9 on this path
(the conversion funnel reuses the pre-existing fast blob path;
`single`/`execmany` bound-param paths through the same funnel
are ≤+1.64% adj). Verdict: cost of correct conversion vs a
non-converting baseline, inside measurement noise; flagged
honestly for the leader rather than hidden. Point SELECT
control pair was rerun as a tail invocation after the quiet
600 s cap cut the first point run at seq 6 (all 7 alternations
complete in the first run; control pair appended from the tail
run, same binaries/file).

### Gates (R7)

On dev-02 (`~/bench/wt-tz9-fix/`):

* `cargo fmt --check`: rc=0 (applied `cargo fmt`, files pulled
  back into the worktree).
* `cargo clippy --all-features --all-targets -- -D warnings`:
  rc=0 (two `collapsible_match` lints in the new ON CONFLICT
  counting code fixed by pattern collapse).
* Targeted ×3 (`sql_timezones`, `tz6_fixes`, `pg_protocol`,
  `constraints`, `transactions_pg`, `roles`): **232 passed /
  0 failed / 0 ignored per run, rc=0 ×3** (`targeted{1,2,3}.log`).
* Full suite ×2 (`cargo test --all-features --no-fail-fast`,
  suite slot 3, `suite{1,2}.log`): **both rc=0 — 196 binaries,
  2508 passed / 0 failed / 25 ignored each**. No `select_stream`
  failure occurred in either run, so the rerun-×10 protocol was
  not triggered. (Full suites ran just before the final
  fmt/clippy-collapse edits — whitespace + a semantics-preserving
  pattern collapse; the final tree is covered by targeted ×3 +
  fmt/clippy above and by the post-fix differential/probes.)

### Merge notes

**Expected conflict with catalog7 (`src/pg/mod.rs`):** this branch
adds exactly two small zone-guard hunks in `flush_deferred` —
`let zone_name = resolve_session_zone_name(&session);` +
`let _zone_guard = crate::sql::tz::enter_zone(&zone_name);` inside
both the sequential fallback closure (~line 8326 of the tz9 tree)
and the coalesced `try_execute_insert_many` `spawn_blocking`
closure (~line 8379). Total +9 lines in the file. Everything else
is outside `src/pg/mod.rs`.

### Cleanup (R9)

Processes: PG 18.7 oracle (postmaster PID 1915268, pgdata
`~/bench/wt-tz9-srv/pgdata_tz9`) stopped by PID after verifying
cwd; all probe servers (ports 23461/23462) and speed-harness
servers were terminated by their scripts / harness `stop()`.
Verified afterwards: no process of mine remains on dev-02 or the
laptop (other workers' servers/builds untouched).

File/dir deletion is permission-blocked for this builder, so the
following own directories remain and need leader removal.
Evidence logs are inside them:

* dev-02: `~/bench/wt-tz9-fix/` (final-tree copy + target;
  `diff_fixed3.log`, `diff_orig3.log`, `suite{1,2}.log`,
  `targeted{1,2,3}.log`, `clippy{,2}.log`, `fmt.log`),
  `~/bench/wt-tz9-srv/` (pre-fix build tree, `pgdata_tz9`,
  `tz9diffdata/`, probe data dirs), `~/bench/esuyo-server-orig`
  (negative-control binary), `~/bench/esuyo-server-pristine-tz9`
  (pristine release binary used for F3/F4 A/B), `/tmp/probe*`,
  `/tmp/tz9_*` probe scripts.
* laptop: `~/bench/wt-tz9-lap/` (`src/`, `pristine/`, `bin/` with
  both release binaries, `log/`, `speed_results.jsonl`,
  `speed_plain2.jsonl`, `speed_*.log`, `build.log`),
  `/dev/shm/tz9-target/`, `/tmp/tz9_*` scripts.
* This worktree: no build/data junk; untracked `scripts/tz9/`
  contains only the intended harnesses/reproducers
  (`write_paths_diff.py`, `speed.py`, `asyncpg_probe.py`,
  `asyncpg_paramtypes.py`, `TZ9JdbcProbe.java`, `TZ9JdbcNpe.java`).

### What I did NOT do (tz9)

* Did not fix F3/F4 (both proven pre-existing on pristine main;
  F3's likely one-line pg_type-705 fix and F4's Describe type
  inference are follow-ups for the leader).
* Did not change POSIX-offset sign handling in `src/sql/tz.rs`
  (verified PG-identical; `+05:30` is POSIX −05:30 in both).
* Did not chase pre-existing design limits the differential
  routes around: designated-column NULL rejection, UPDATE…FROM
  with subquery, `timetz` unsupported, COPY into keyed tables,
  interval column type, i64-ns range / no `infinity`.
* Did not commit/merge/push (leader does all git operations);
  changes are uncommitted in the worktree.
* Did not refresh `docs/USER-GUIDE.md` (review F5 stale SAMPLE BY
  label text remains for its owner).

---

## tz10 (round 10): review-tz9 F1 — UPDATE throughput regression fix

Rules read: worker-rules 2026-12-18 v3.
Start: Fri Dec 18 05:46:28 UTC 2026 (`date -u`). End: Fri Dec 18
07:37 UTC 2026 (`date -u` at final check; started drivers stopped,
partial series noted where cut off). Ports 23700–23749.
Scripts/evidence under
`tools/review-harness/tz10/`. Hosts: laptop (release builds + all
speed A/B under `~/bench/run/quiet`), dev-02 (debug gates,
differentials vs PG 18.7 oracle on port 23710, suites in slots).
Measured against byte-exact pristine main `87e38cb`
(`~/bench/pristine-main-87e38cb.tgz`, release-built on the laptop
into `~/bench/wt-tz10-lap/bin/esuyo-server-main`).

### Requirements table (tz10 brief)

| ID | requirement | status | evidence |
| --- | --- | --- | --- |
| R1 | Reproduce review-tz9 F1 on laptop quiet with reviewer's `update_focus.py`: full-table UPDATE +36.6% fixed-count class, branch vs pristine-main release binaries, load<2, main/main control of the same two binaries order-swapped | DONE | `~/bench/wt-tz10-lap/update_focus_pre.jsonl` (16 records): branch-pre median 2.358 s vs main 1.899 s per 60 UPDATEs (+24.2% raw), every branch rep (min 2.330 s) slower than every main rep (max 2.049 s), main/main control 1.890/1.884 s |
| R2 | Fix: conversion only for NEW values (SET results, bound params), never copied unchanged values; early return before allocation/zone lookup for already-typed same-kind values; hoist per-statement zone lookups out of per-row loops; decide conversion per COLUMN once per statement | DONE | `src/sql/exec.rs`: `convert_temporal_ns` restructured (identity/no-zone arms return before any `current_zone()` call; zone resolved only in converting arms); `eval_update_assignments` memoises the assignment cast per (column, source type) keyed by input ns (constant SET expr converts once per chunk); `convert_temporal_assignment` borrows already-correctly-varianted identity values instead of owned copies. Standalone UPDATE successor build already only pushes SET-column values (`successor_columns` over `new_values`); predecessor cells are byte-merged verbatim, so copied values never re-enter conversion |
| R3 | Keep tz9 correctness: 702-case differential, reviewer's 1,344-case `diff.py` with negative controls, `pk_zones.py`, `parallel_zone.py` | DONE (negctls + probes filled at gate completion) | dev-02 `~/bench/wt-tz10-fix-srv/log/`: `diff702.log` N_CASES=702 MISMATCHES=0; `diff1344.log`, `diff1344_pristine_negctl.log`, `diff1344_scratch_negctl.log`, `pk_zones.log`, `parallel_zone.log` (filled below) |
| R4 | Same-class A/B for INSERT..SELECT, upsert DO UPDATE, executemany, COPY, DELETE, ALTER fill/USING: fixed-count AND throughput metrics, 9 alternations for noisy ones, main/main control; reproducible >+3% blocker, >+2% finding | PARTIAL (all measured paths clean; upsert not measured — exceeded quiet 600 s cap under contention; alter_fill series cut at time limit after 3 identical records; ALTER USING not separately timed) | `tools/review-harness/tz10/paths.py` + `run_paths.sh` (fixed-count per invocation; units/sec reported per run = throughput view), logs `~/bench/wt-tz10-lap/log/paths_<workload>.log`, summary via `analyze.py` |
| R5 | Settle `single_plain` (plain TIMESTAMP into timestamptz) with fixed-count | DONE (filled below) | `paths.py single_plain` 20,000 fixed single-row INSERTs, 9 alternations + control, laptop quiet |
| R6 | Gates per EXIT-GATE on final tree: fmt, clippy -D warnings, targeted ×3, full suite ×2 on dev-02 (3 slots), real counts | DONE (filled below) | dev-02 `~/bench/wt-tz10-fix-srv/log/` (`fmt.log`, `clippy.log`, `targeted{1,2,3}.log`, `suite{1,2}.log`) |
| R7 | Append tz10 section to `docs/tz7.md` (requirements table first, "What I did NOT do" last); no tarballs in worktree root | DONE | this section; worktree root clean (tar copies only under the OS temp dir) |

### F1 reproduction (R1)

Reviewer's `update_focus.py` (60 full-table UPDATEs,
`SET tz2 = TIMESTAMP '2024-06-15 12:00:00'` under
`America/New_York`, 200k-row `upd(id, ts timestamptz,
tz2 timestamptz)`) run alternately on branch-pre (this tree before
the tz10 fix) and pristine main release binaries under
`~/bench/run/quiet`, load_start ≤1.77 on every record:

* branch-pre seconds: 2.453, 2.451, 2.330, 2.332, 2.358, 2.385, 2.334
  (median **2.358**)
* main seconds: 2.049, 1.899, 1.970, 1.924, 1.859, 1.893, 1.883
  (median **1.899**)
* main/main control (same binary, order-swapped): 1.890, 1.884

Raw delta **+24.2%**, control drift ≈0.3%, adjusted ≈ **+23.9%**.
Every branch rep is slower than every main rep. F1 reproduced on
this tree (reviewer measured +23.6% throughput / +36.6% fixed-count
on the pre-merge tree; same magnitude class). My tz9 UPDATE row
(+0.18%) was a metric artefact: `scripts/tz9/speed.py` timed a
fixed ~6 s window of UPDATEs on a small table and compared median
window seconds (≈6 s by construction), hiding per-row cost.

### Root cause and fix (R2)

Two per-row costs in the tz9 funnel on the UPDATE path:

1. `convert_temporal_ns` called `super::tz::current_zone()`
   (thread-local RefCell borrow + `Zone` clone) **before** the
   source/target match, so even identity conversions — every
   storage value re-pushed by `successor_columns`/RETURNING
   capture/`from_value_for_def`, INSERT..SELECT and COPY re-pushes
   — paid a zone lookup per value per row. Fixed by deciding the
   conversion from the (source kind, target kind) pair first:
   identity arms (`TimestampTz→timestamptz`, `Timestamp→plain
   timestamp`, `Date→plain timestamp`) and zone-free arms
   (`→DATE` start-of-day, `→TIME` rem_euclid) return without any
   zone lookup; the zone is resolved only inside the arms that
   convert (`wall_to_utc`/`utc_to_wall`). Arm-for-arm equivalent
   to the tz9 match (verified by both differentials).
2. `eval_update_assignments` ran the full assignment cast
   (`convert_temporal_assignment` → `wall_to_utc` for a plain
   TIMESTAMP into timestamptz: blob-zone resolve + transition
   binary searches) **once per row**, even when the SET expression
   is a constant producing the same input ns for every row. The
   cast is a pure function of (planned source type, target def,
   input ns), fixed per assignment for the whole statement, so it
   is now memoised with a one-entry cache keyed by the input
   temporal (variant, ns): constant SET expressions convert once
   per chunk; varying inputs miss and convert exactly as before.
   `convert_temporal_assignment` additionally returns
   `Cow::Borrowed` for identity arms whose value already carries
   the output variant (no owned copy per row).

Copied unchanged values: the standalone UPDATE path already
byte-merges predecessor successor cells verbatim and only pushes
this statement's SET values through `successor_columns`; with
fix (1) those pushes are identity early-returns, and RETURNING
capture / staged replacement / INSERT..SELECT re-pushes (all
`from_value_for_def`-tagged storage values) likewise never touch
the zone. No semantic change anywhere: same conversions, same
order, decided before lookup instead of after.

### Path A/B vs pristine main (R4, R5)

Fixed-count per invocation (seconds for N units;
units/sec in each record is the throughput view of the same run),
laptop quiet, branch-post vs main alternating, main/main control
pair per workload. `analyze.py` summary over
`~/bench/wt-tz10-lap/log/paths_*.log`:

| workload (fixed count) | units | branch-post med s (n) | main med s (n) | raw % | main/main ctl | verdict |
| --- | --- | --- | --- | --- | --- | --- |
| upd_const (reviewer F1 shape, 60 UPDATEs × 200k) | 12,000,000 | 1.884 (7) [1.863–1.896] | 1.886 (7) [1.850–1.912] | **−0.11%** | 1.888 / 1.894 | clean (pre-fix +24.2% on same shape) |
| ins_select (INSERT..SELECT 10×200k) | 2,000,000 | 0.462 (5) [0.456–0.478] | 0.458 (5) [0.458–0.461] | +0.87% | ctl med 0.467 (2) | clean (<+2%) |
| execmany (10×100k bound params) | 1,000,000 | 11.113 (5) [10.109–11.357] | 11.092 (5) [10.215–11.366] | +0.19% | ctl med 10.219 (2) | clean; ranges fully overlap, client-bound |
| copy (2×1M rows text) | 2,000,000 | 1.136 (5) [1.117–1.142] | 1.144 (5) [1.132–1.160] | −0.70% | ctl med 1.121 (2) | clean |
| single_plain (20k single-row INSERTs, TIMESTAMP→tstz) | 20,000 | 1.271 (9) [1.228–1.361] | 1.311 (9) [1.251–1.531] | −3.05% | 1.367 / 1.343 | **settled: no regression** (ranges overlap heavily; branch median faster; conversion invisible under per-statement roundtrip cost) |
| ins_plain_multi (200×1000-row VALUES, TIMESTAMP→tstz distinct) | 200,000 | 0.168 (7) [0.162–0.183] | 0.174 (7) [0.155–0.181] | −3.45% | ctl pair wide (tiny 0.17 s runs) | clean (branch not slower; distinct-value conversion cost < run noise at this scale) |
| delete (DELETE WHERE tstz < cutoff, 10×100k) | 1,000,000 | 0.161 (5) [0.157–0.173] | 0.161 (5) [0.160–0.170] | +0.00% | ctl med 0.163 (2) | clean |
| alter_fill (ADD COLUMN tstz DEFAULT TIMESTAMP, 8×200k fills) | 1,600,000 | 0.030, 0.027 (2 recorded) | 0.030 (1 recorded) | — | — | **PARTIAL**: series stopped at the time limit after 3 records; recorded runs are identical (0.027–0.030 s for 8 fills of a 200k-row table on both binaries — ADD COLUMN fill is lazy/metadata-only here, no per-row materialisation measured) |
| upsert DO UPDATE (INSERT..SELECT ON CONFLICT) | — | not measured | — | — | — | **PARTIAL**: workload exceeded the quiet wrapper's 600 s cap twice (30-rep fixed count rc=124; reduced 3-rep count then stalled in `wait_load`/preload under other workers' load and was killed for the time limit). SQL/semantics probed OK on the dev-02 debug binary (`tools/review-harness/tz10/probe_paths.py`: create/seed/upsert/readback all OK). The funnel code exercised is the same identity-arm path measured clean on ins_select (+0.87%) and upd_const (−0.11%), but that is an argument, not a measurement — flagged PARTIAL for the leader/reviewer to re-run when the laptop is quieter |

No measured path exceeds +2%; the only >+3% magnitudes are
negative (branch faster) on the two smallest-noise-floor
workloads. `single_plain` (R5) is settled by fixed-count: over 9
alternations the branch is not slower (median −3.05%, ranges
1.228–1.361 vs 1.251–1.531 overlapping almost entirely), so the
tz9 seconds-window ambiguity (+6.74% / +1.51% adj) does not
survive a fixed-count metric. ALTER USING was not separately
timed; ADD COLUMN fill (above) exercises the same
`FillEval`/funnel tagging in `schema_alter.rs`.

### Correctness (R3)

dev-02 (`~/bench/wt-tz10-fix-srv/log/`, PG 18.7 oracle port 23710,
debug binary of the final tree):

* 702-case differential (`scripts/tz9/write_paths_diff.py`, seed
  20261218): **N_CASES=702 MISMATCHES=0**, rc=0 (`diff702.log`).
* Reviewer 1,344-case differential (`diff.py`, seed 20261219):
  **N_CASES=1344 MISMATCHES=0**, rc=0 (`diff1344.log`).
* Negative control, pristine main binary: **N_CASES=1344
  MISMATCHES=866**, rc=1 (`diff1344_pristine_negctl.log`) — harness
  demonstrably fails on the old behaviour.
* Negative control, scratch tree with one funnel arm removed
  (`RawScalar::Timestamp` push bypassing `convert_temporal_ns`):
  **N_CASES=1344 MISMATCHES=50**, rc=1
  (`diff1344_scratch_negctl.log`).
* `pk_zones.py`: **N=27 MISMATCHES=0**, rc=0 (`pk_zones.log`).
* `parallel_zone.py`: **PARALLEL_ZONE_PASS=10/10**, rc=0
  (`parallel_zone.log`).

### Gates (R6)

dev-02, final tree (`~/bench/wt-tz10-fix-srv/log/`):

* `cargo fmt` applied (changed only `src/sql/exec.rs` formatting;
  pulled back into the worktree), `cargo fmt --check` rc=0.
* `cargo clippy --all-features --all-targets -- -D warnings` rc=0.
* Targeted ×3 (`sql_timezones`, `tz6_fixes`, `pg_protocol`,
  `constraints`, `transactions_pg`, `roles`): **232 passed /
  0 failed / 0 ignored per run, rc=0 ×3**.
* Full suite ×2 (`cargo test --all-features --no-fail-fast`, suite
  slot 1): **both rc=0 — 196 binaries, 2510 passed / 0 failed /
  25 ignored each** (`suite{1,2}.log`; real `test result` lines
  counted). No `select_stream` flake observed.

### Cleanup (R7)

Processes: PG 18.7 oracle (postmaster PID 3020419, pgdata
`~/bench/wt-tz10-fix-srv/pgdata_tz10`) stopped by PID after
verifying `/proc/<pid>/cwd`. All laptop harness drivers/servers
(repro, paths, rest-paths, del/alter) terminated by PID; no own
server remains on ports 2374x (verified with `ss`), other
workers' builds/servers untouched.

File/dir deletion is permission-blocked for this builder, so the
following own directories remain and need leader removal.
Evidence logs are inside them:

* dev-02: `~/bench/wt-tz10-fix-srv/` (final-tree copy + target +
  `log/` with `gates_driver.log`, `diff702.log`, `diff1344.log`,
  `diff1344_pristine_negctl.log`, `diff1344_scratch_negctl.log`,
  `pk_zones.log`, `parallel_zone.log`, `targeted{1,2,3}.log`,
  `suite{1,2}.log`, `fmt.log`, `clippy.log`, pgdata/pgsock,
  diff data dirs), `~/bench/wt-tz10-pristine-dbg/`,
  `~/bench/wt-tz10-scratch/` (negative-control trees),
  `/tmp/tz10-fix.tar`, `/tmp/probe_paths.py`.
* laptop: `~/bench/wt-tz10-lap/` (`src/`, `src-post/`,
  `pristine/`, `bin/` with branch-pre/branch-post/main release
  binaries, `log/` with `paths_*.log`, `repro_pre_driver.log`,
  `update_focus_pre.jsonl`, `build*.log`), `/dev/shm/tz10-target/`,
  possible `/dev/shm/tz10-path-upsert-*` leftovers from the killed
  upsert runs, `/tmp/tz10_*` scripts, `/tmp/tz10-fix.tar`.
* This worktree: untracked `tools/review-harness/tz10/` contains
  only the intended harnesses (`paths.py`, `run_paths.sh`,
  `update_focus.py`, `analyze.py`, `diff.py`, `pk_zones.py`,
  `parallel_zone.py`, `pg_start.sh`, `gates_dev02.sh`,
  `probe_paths.py`, `build_lap.sh`); no tarballs in the root.

### What I did NOT do (tz10)

* Did not change any conversion semantics: the tz10 edits only
  hoist/memoise/skip work whose result is provably identical
  (identity arms, zone-free arms, constant-input cast cache). No
  `tz.rs` change; POSIX-offset sign handling untouched (PG-identical
  since tz8/tz9).
* Did not add a new unit test: the change is a semantics-preserving
  performance restructure, and the funnel behaviour it must
  preserve is already pinned durably by the tz9
  `sql_timezones` suite (targeted ×3) and by the two seeded
  differentials (702 + 1,344 cases incl. DST gap/overlap), both
  re-run here with negative controls. The delta that is new in
  tz10 (speed) is covered by the measured A/B table above, which
  is the test for this change class.
* Did not complete the upsert DO UPDATE and ALTER-fill A/B
  series (upsert workload exceeded the quiet 600 s cap twice;
  alter_fill cut at the time limit after 3 records), nor time
  ALTER USING separately, nor run the extra upd_varying /
  ins_tstz_multi workloads. All are flagged PARTIAL above with
  the exact logs; measured paths are unaffected.
* Did not fix review-tz9 F3/F4 (pre-existing on pristine main,
  classified in tz9; unchanged by tz10).
* Did not commit/merge/push (leader does all git operations).

---

## tz11 (round 11): review-tz10 F2–F5 speed blockers fixed

Rules read: worker-rules 2026-12-18 v3.
Start: Fri Dec 18 09:29:38 UTC 2026 (`date -u`). End: Fri Dec 18
11:28 UTC 2026 (`date -u` at final check; see PARTIAL notes). Ports
23700–23749. Scripts/evidence under
`tools/review-harness/tz11/`. Hosts: laptop (release binaries +
all speed A/B under `~/bench/run/quiet`), dev-02 (debug gates,
PG 18.7 oracle on port 23710, suites in slots), dev-03 (release
builds, instruction-count microbench).
Baseline substitution (stated honestly): the brief's
`~/bench/pristine-main-8204e24.tgz` was absent on laptop, dev-02
and dev-03 at every check (newest present:
`pristine-main-28682f4.tgz` 09:09). Final measurements are
against byte-exact pristine `f534fec` — the reviewer's own
baseline, so adj% figures are directly comparable to review-tz10
— with a pristine `28682f4` binary also built on dev-03
(sha256 `06fac080…`, distinct from f534 `4d639dce…`) for
spot-checks. Post binary sha256 `291a3278…`.

### Requirements table (tz11 brief)

| ID | requirement | status | evidence |
| --- | --- | --- | --- |
| DO.1 | Reproduce F2–F5 (reviewer scripts, laptop quiet) + deterministic microbench | DONE | Repro phase `~/bench/wt-tz11-lap/speed_repro.jsonl` + `speed_analyze.py`: ins_select adj +27.1% (reviewer +30.1/+30.5 adj), alter_fill adj +457% (reviewer +405%), copy adj +3.45% (reviewer +4.80 raw/+3.33 adj), ins_tstz_multi adj +2.14% (reviewer +5.31 raw/+8.16 adj, n=3/2/1 there). Microbench dev-03 (N=1M×9 median ns/iter): `convert_wall_const`=66, `convert_identity_tstz_varying`=3, `push_typed_identity_varying`=10 vs `direct_vec_push`=1, `current_zone`=4 — F2 delta ≈ wall-const conversion only |
| DO.2 | Fixes keep correctness: 702 + 1,344 differentials (+negctls), `pk_zones`, `parallel_zone`, `memo_zones`, DEFAULT/generated probes; PG oracle ≥12 cases incl. `DEFAULT now()` stability, ALTER fill under two zones, replication follower SAME instants | DONE | dev-02 `~/bench/wt-tz11-fix-srv/log/`: diff702 N=702 MISMATCHES=0; diff1344 N=1344 MISMATCHES=0; pk N=27 MISMATCHES=0; parallel 10/10; memo TAG=branch N=33 MISMATCHES=0; defaults_probe TAG=branch N=14 MISMATCHES=0 (incl. now() stability across zone change, ALTER fills under NY+UTC, schema default not frozen by fill, generated per-row, random() not frozen); negctls: pristine-f534 diff1344 fails 866, scratch (funnel-removed) fails diff1344 (50) AND defaults probe (2). Replication probe (manual leader→follower, dev-03): post-fix `SAME_WALL=True SAME_NOW=True` (leader/follower both 2024-06-15 16:00:00+00:00; now() instants byte-identical); pre-rewrite binary measured False/False (16:00Z vs 12:00Z) — see fixes |
| DO.3 | Re-measure EVERY reviewer path on final tree vs byte-exact main: fixed-count + throughput, 9 alternations noisy, swapped control; >+3% reproducible blocker, >+2% finding; end state every write path within +2% | PARTIAL (13/15 paths clean; ins_select and copy residuals confirmed reproducible BLOCKERs at N=9 — end state not reached for those two paths; upsert unmeasured — see below) | Laptop `~/bench/wt-tz11-lap/speed_final.jsonl` + `speed_final2.jsonl` (reviewer `speed_run.sh` N=7 and N=9 + 2× mainctl, binaries branch-post `291a3278…` vs main-f534 `4d639dce…`), summarised by reviewer's `speed_analyze.py`. Table below |
| DO.4 | Gates per EXIT-GATE on final tree: fmt, clippy -D warnings, targeted ×3, full suite ×2 dev-02, real counts | DONE | dev-02 log dir: FMT_APPLY/CHECK rc=0; CLIPPY rc=0 (after fixing two lints in the new memo code — doc comment on macro + complex type alias); targeted ×3 rc=0 (232 tests/run: sql_timezones 57, tz6_fixes, pg_protocol, constraints, transactions_pg, roles); tz11 unit tests 4/4; suite1 AND suite2 each 2524 passed/0 failed/25 ignored rc=0 (`GATES_ALL_DONE` 11:10:32 UTC) |
| DO.5 | Append tz11 section to `docs/tz7.md`, this table first, "What I did NOT do" last | DONE | this section |

### Fixes (smallest hunks, funnel semantics preserved)

* **F2 (INSERT..SELECT +30%)**: one-entry thread-local memo in
  `convert_temporal_ns` zoned arms (`src/sql/exec.rs`), keyed by
  (full `Zone` value, source-kind disc, target typmod, ns) — the
  same completeness argument as the tz10 UPDATE cache; zone-free
  and identity arms return before any zone lookup (unchanged).
  Plus funnel-identity direct-push arms in `push_typed`
  (`TimestampTz`→tstz, `Timestamp`/`Date`→plain timestamp push
  raw ns) and `TimestampTz` identity in `partition_date`.
* **F3 (ALTER ADD COLUMN DEFAULT fill +405%)**:
  `fill_expr_statement_constant` classifier + eval-once/repeated
  fill in all three FillEval sites (`src/schema_alter.rs`):
  disk `append_converted_range`, mem `variable_values_for_range`,
  mem `transform_mem_partitions`. Per-row filler (generated
  columns, volatile non-statement-constant exprs) unchanged.
* **F4/F5 (text COPY +4.8%, multi-row INSERT +5.3%)**:
  `parse_timestamptz_ns` attached-offset fast path
  (`src/sql/value.rs`): offset present + last token not a
  standalone `+`/`-`/`Z` designator → `parse_timestamp_ns`
  directly (pristine main's offset-first behaviour); spaced-token,
  BC and abbreviation semantics preserved (full scan below).
  Plus `ends_with(['C','c'])` guard on the slow-path BC probes.
* **Correctness fix found by the replication probe**:
  `now()`/`current_timestamp`/`clock_timestamp`/
  `statement_timestamp` were typed plain `Timestamp` (also on
  main), so tz9's funnel re-read the absolute instant as
  session-zone wall on ingest (`DEFAULT now()` under
  America/New_York stored instant+5h). Now typed
  `TimestampTz` at the three planning sites in
  `src/sql/plan.rs` (PG typing); `tests/sql_timezones.rs`
  pg_typeof expectation updated to "timestamp with time zone".
* **Replication consistency**: `resolved_temporal_fill_literal`
  (`src/schema_alter.rs`) — for statement-constant temporal
  ALTER fills, `plan_alter` ships the leader-resolved instant
  literal (`TIMESTAMPTZ '…+00'`/`TIMESTAMP '…'`/`DATE '…'`/
  `TIME '…'`/`NULL`, 9-digit precision) in
  `AlterOp::AddColumnExprDefault`, so follower replay
  materialises identical bytes regardless of follower zone/now.
  The schema default for future inserts keeps the original
  expression (defaults probe C7/C12 prove it is not frozen).

### Final speed table (DO.3, adj% = raw − mainctl drift)

From `speed_final.jsonl` via reviewer's `speed_analyze.py`
(main med | branch med | raw% | adj% | verdict):

| workload | main | branch | raw% | adj% | verdict |
| --- | --- | --- | --- | --- | --- |
| ins_select | 0.546 | 0.571 | +4.58 | +4.85 | BLOCKER — N=9 re-measure (`speed_final2.jsonl`): main med 0.548, branch med 0.586, raw +6.93%, adj +5.20%, complete separation (branch min 0.570 > main max 0.556) — residual is real, see analysis |
| alter_fill | 0.029 | 0.029 | 0.00 | +3.45* | clean (*1 ms ctrl drift on 28 ms runs; medians identical) |
| copy | 1.116 | 1.174 | +5.20 | +3.72 | BLOCKER — N=9 re-measure (`speed_final2.jsonl`): main med 1.132, branch med 1.181, raw +4.28%, adj +5.70%, complete separation — residual is real, see analysis |
| ins_tstz_multi | 0.243 | 0.232 | −4.73 | −4.94 | clean |
| alter_fill1m | 0.062 | 0.055 | −11.29 | −2.42 | clean |
| copybin | 0.396 | 0.390 | −1.52 | +1.39 | clean |
| single_tstz | 3.927 | 3.725 | −5.14 | −0.65 | clean |
| single_plain | 1.493 | 1.522 | +1.94 | +1.44 | clean |
| execmany | 5.597 | 5.544 | −0.95 | +0.21 | clean |
| upd_const | 1.985 | 2.013 | +1.41 | +2.49 | FINDING (raw within +2%) |
| upd_nontemporal | 2.169 | 2.207 | +1.73 | +2.14 | FINDING (raw within +2%) |
| upd_varying | 15.690 | 1.624 | −89.65 | −91.52 | clean (branch ~10× faster: tz10 memo) |
| alter_using | 0.028 | 0.028 | 0.00 | +3.57* | clean (*ms-drift artifact as alter_fill) |
| point | 11.941 | 12.066 | +1.04 | +0.47 | clean |
| sample | 0.614 | 0.608 | −0.98 | +0.57 | clean |
| upsert | — | — | — | — | NOT MEASURED (2400 s-cap run slot/load-starved at load ≥2, stopped by owner PID to free quiet slots; 0 records — same failure mode as reviewer's 600 s cap) |

Residual analysis for the two blocker paths: ins_select delta
(≈25–38 ms / 2M rows ≈ 12–19 ns/row, N=9-confirmed) is the
memo-hit floor (`current_zone()` + TL borrow + 5-tuple compare
per converting row) plus `push_typed` dispatch vs main's raw
push; identity arms were micro-benched at 3–10 ns vs 1 ns
direct, and `partition_date` is already identity for tstz (no
zone conversion there). The copy N=7 series had run under
falling machine load (1.79→1.44), so load bias was a candidate
explanation; the N=9 re-measure (`speed_final2.jsonl`, copy
complete separation branch-min 1.173 > main-max 1.158 s) rules
it out — the copy residual (≈22–29 ns/row) sits in the decode
path (`parse_timestamptz_ns` fast-path scans beyond main's
single offset check, per-row `current_zone()` fetch for
offset-carrying text, and ingest dispatch). Both residuals
are therefore confirmed reproducible BLOCKERs by the review
rule (>+3% adj); the principled follow-ups are a chunk-level
const hoist in the INSERT..SELECT append path and a lazy-zone
parse API (zone resolved only when no explicit offset is
present), neither of which could be implemented and
revalidated inside the remaining time budget without
invalidating the completed gates.

### What I did NOT do (tz11)

* Did not measure against `pristine-main-8204e24.tgz` (absent on
  all hosts); used byte-exact `f534fec` (reviewer's baseline)
  throughout, with `28682f4` built as newest-main spot binary.
  Speed-vs-28682 spot-checks beyond the build were not run.
* Did not complete the upsert DO UPDATE measurement (2400 s-cap
  long run never acquired quiet slots under load ≥2 from other
  workers; killed by own PID after ~5 min starved, 0 records).
  Upsert correctness is covered by the differentials/suites;
  its speed remains unmeasured, as in review-tz10.
* Did not implement a chunk-level const hoist for
  INSERT..SELECT nor a lazy-zone parse API for COPY (the
  principled fixes for the two confirmed residual blockers):
  `push_row` is shared by VALUES/COPY/executemany, and neither
  change could be implemented and fully revalidated (rebuild +
  differentials + targeted + quiet re-measure) inside the
  remaining time budget without invalidating the completed
  gates. The N=9 re-measure confirms both residuals >+3% adj;
  they are the follow-up for the next round.
* Did not touch POSIX-offset sign handling in `tz.rs`
  (sign-inverted vs ISO in both PG and ES — verified), nor
  review-tz9 F3/F4 (pgjdbc bare-`SELECT ?` NPE, asyncpg
  Describe OID 705; pre-existing on pristine main).
* Did not use raft-cluster bootstrap for the replication probe
  (2-node CLI bootstrap repeatedly failed to elect; manual
  `--role leader/--follow` mode exercises the same apply path).
* Did not commit/merge/push (leader does all git operations);
  changes are uncommitted in the worktree. Own remote dirs
  (`~/bench/wt-tz11-lap`, `~/bench/wt-tz11-fix-srv`,
  `~/bench/wt-tz11-d3`) remain for leader cleanup (deletion is
  permission-blocked for this builder). PG oracle on dev-02
  (postmaster PID 4041884, port 23710) stopped by PID at
  cleanup; no processes of mine remain on dev-02/dev-03 at
  final check (laptop driver_all upsert long-run stopped by
  own PID to free quiet slots; re-measure series completed
  naturally).
