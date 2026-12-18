Rules read: worker-rules 2026-12-18 v3
Start: 2026-12-18T08:47:00Z. End: 2026-12-18T10:42:00Z.
Hosts: laptop `agent@192.168.5.56` (release speed A/B), dev-02 `miguel@192.168.5.40` (gates), dev-03 `agent@192.168.5.92` (PG 18.7 oracle + correctness/ops probes).
Measured against: pristine tarball `~/bench/pristine-main-f534fec.tgz` (main binary md5 `14fc771502ee40691e892ce85d153b9d`); fix final bytes md5 `2b3d07832945c879bb6718e510ad17d6` (matches the author's final binary). Branch `review/cc3`, worktree `C:/SERVER/REPOS/Esuyo/esuyo-wt/review-cc3`.

# Requirements

| ID | Requirement | Status | Evidence (file / log + key number) |
|---|---|---|---|
| R1 | Read worker-rules v3 first; open with `Rules read: ...` | DONE | This report header; rules files read at task start |
| R2 | Edit only `docs/review-cc3.md` and `tools/review-harness/review-cc3/*`; no product source edits | DONE | All changes confined to those two paths; source trees copied to `/dev/shm`/`~/bench` on the remote hosts, untouched in this worktree |
| R3 | Time limit 2.5 h from 08:47Z; ports 23800–23849 only | DONE | All probes used 23800 (PG) / 23801–23842; no port outside the range used |
| R4 | Speed hard rule: pristine tarball, release binaries, laptop `~/bench/run/quiet`, load <2, 7–9 alternations, ≥5 s/run, main/main control, fixed-count + throughput, all named workloads | DONE | `tools/review-harness/review-cc3/speed_cc3.py`, `speed_cc3_run.sh`; `/dev/shm/cc3-speed-results.jsonl` 16 lines = 7 A/B rounds + 2 control; loads at measure start 1.15–1.94; 22 workloads |
| R5 | Fresh-seed correctness N≥800 vs PG 18.7 over F4 aliasing / read paths / DML / tx / constraints / COMPRESS | DONE | `diff_cc3.py`: `DIFF rc=0 RESULT PASS N=1360 mismatches=0`, verify 0×3, sym_equal; `ev-diff.log` |
| R6 | Negative control reverting the dual resolver must fail | DONE | `make_negco.py` / `negco_cc3.sh`: reverted-dual binary `esuyo-neg` md5 `cfbbb77990e8bc39354da88ae14bc9cf`; author's `diff_f4_ports.py`: fix `PASS N=380/0`, negco `FAIL N=380/280` (LATE0→ARENA0); also in-harness tamper `negco-detected` with 1 mismatch |
| R7 | Ops: rollback_dict ×3, onc1 repl ×3, kill-9 ALTER loops | DONE | `ops_cc3.sh`: ROLLBACK_DICT ×3 `fails=[]`; REPL ×3 `RESULT PASS N=13`; ALTER kill ×10 cycles/3 kills |
| R8 | Ops: backup/restore, snapshot interplay, SET COMPRESS open tx, WAL replay of staged-symbol patch | DONE | `ops2_cc3.sh` extras: BACKUP TO OK / restore rc 0 / counts 3002; kind-37 ALTER+COMPRESS replay verify 0×3; `COMPRESS TABLE` with open tx OK + commit OK; `snapshot_probe.py` `RESULT PASS` sym 190×3 / layouts+seq equal / verify 0×3; staged-symbol COMMIT replay covered by `diff_cc3.py` (verify 0×3) and `repl.py` ×3 |
| R9 | Order-only analysis: decide whether order-only differences are findings | DONE | `docs/CLUSTERING.md:187-190`; decision below (no specified order changed) |
| R10 | Gates on final bytes: fmt, clippy `-D warnings`, targeted ×3, full suite ×2 (dev-02 slots), real counts, flake rerun 10× if it fails | DONE | `gates_cc3.sh`: FMT_RC=0, CLIPPY_RC=0, targeted ×3 (184 integration ok/0 fail, lib 31, compress 29 each); suite 1 `2502/1/25/195`; suite 2 `2503 passed/0 failed/25 ignored/195 binaries rc=0` (`suite2-summary.log`); flake fix 10/10 PASS + pristine main 10/10 PASS |
| R11 | Report starts with requirements table, ends with `What I did NOT do`; never end with a run pending | DONE | This file; all runs completed and blocked on before finalising; no run left pending |

# Verdict

**NO-GO on the speed hard rule.** Correctness, negative control, ops and all static/targeted gates pass, and the author's own admitted SAMPLE BY regression is confirmed fixed. But the required final-bytes 7-round + main/main-control A/B finds a **consistent in-block explicit-transaction regression of −25.4%** (fix 58.45 st/s vs main 78.31 st/s, control noise 1.9%) on the staged-symbol path that compress4 itself changed. This is a new finding that contradicts the author's 3-round "inblock within noise" claim (`docs/compress1.md:750`). Clearing it requires either removing the dual-snapshot text materialization on that path or an explicit leader acceptance of the tradeoff.

# Findings

## F-1 (MEDIUM, speed blocker) — in-block explicit-tx symbol reads are 25.4% slower
- **Evidence**: 7 alternations, release binaries, quiet laptop, load 1.15–1.94, ≥5 s per measured window. Per-round inblock st/s: main `69.5, 83.2, 83.2, 82.8, 82.7, 63.3, 83.4`; fix `60.3, 59.6, 59.6, 56.3, 56.6, 57.1, 59.6`. Fix is slower in **every** round. Mean −25.4%; main/main control delta 1.9% (`speed_analyze_cc3.py`).
- **Mechanism**: the in-block workload (`speed_cc3.py:208-218`) runs `GROUP BY sym` and `row_number() OVER (PARTITION BY sym ...)` inside a `BEGIN` over a 20k-row symbol table. compress4's `SymSnapshot::dual_merged` sets `has_overlay() = true` (`src/sql/catalog.rs:215-217`), which disables dictionary-encoded result columns (`from_symbol_ids` materialises to text), and `get_str`/`resolve` add a per-id dual-tag branch (`catalog.rs:227-260`). The author's SAMPLE BY fix restored the O(1) path only for **non-dual** snapshots; the dual path used by every in-block read still pays per-row resolution + text materialisation.
- **Control**: main/main control (rounds 90/91) inblock 79.8 vs 81.3 st/s (1.9% noise) shows the machine is stable; the −25.4% is not measurement noise. This satisfies the exit-gate "explain with a control run" requirement; the regression itself remains a finding.
- **Impact**: explicit transactions that aggregate/order by SYMBOL inside the block. All 20 other workloads are parity or faster.

## F-2 (LOW, not a regression) — txupdate −2.6% is noise
- Mean 38.10 → 37.10 st/s (−2.6%, control 0.1%), but per-round spread (main 36.7–42.2, fix 35.0–38.0) and a 7-round SE ≈0.8 st/s make it statistically insignificant. Reported for completeness; not counted as a finding.

## F-3 (LOW, pre-existing, not caused by compress4) — kill-9 during ALTER prebuild leaves layouts diverged
- `ops_cc3.sh` ALTER-kill: fix 1 pass / 2 fail across 3 runs; failures are `offline diverged layouts=False` with `sym=True`, `constraints=True`, `verify={1:0,2:0,3:0}`, counts and seq identical — i.e. only `.layout` files differ after a kill during prebuild. Control on pristine main (`alter_control_cc3.sh`): 0 pass / 3 fail, **worse** (`sym=False` dictionary divergence, F3-class). Fix is not worse than main; pre-existing. `docs/CLUSTERING.md:187-190` and `docs/REPLICATION.md:157` document layout divergence as fenced/snapshot-resynced, and data verifies clean. No logical corruption.

## F-4 (LOW, pre-existing known gap) — `ALTER TABLE ... SET COMPRESS` is unsupported syntax
- `extras_probe.py` returns `42601 parse error: Expected (, found: COMPRESS` on both fix and pristine; already documented in `docs/review-cc2.md:52,186`. `COMPRESS TABLE` with an open tx returns OK and the block commits OK. Not a compress4 regression.

# Speed (final bytes, 7 alternations + main/main control)

Full table from `speed_analyze_cc3.py /dev/shm/cc3-speed-results.jsonl 2.0` (stmts/s means; `ctl %` = main/main control delta):

| workload | main st/s | fix st/s | fix−main % | ctl % | flag |
|---|---:|---:|---:|---:|---|
| insert | 11362.21 | 11952.92 | +5.2 | 6.5 | |
| insert50k (fixed count) | 11232.18 | 11962.68 | +6.5 | 1.3 | |
| multirow | 2224.11 | 2258.96 | +1.6 | 2.0 | |
| executemany | 344.70 | 353.87 | +2.7 | 6.4 | |
| copy | 637.06 | 666.19 | +4.6 | 2.0 | |
| copy1m (fixed count) | 645.77 | 667.25 | +3.3 | 1.4 | |
| tx1000pk | 25.15 | 24.94 | −0.8 | 0.9 | |
| txupdate | 38.10 | 37.10 | −2.6 | 0.1 | F-2 (noise) |
| pointsel | 4118.49 | 4265.20 | +3.6 | 1.4 | |
| pointsel_ext | 3841.10 | 4162.50 | +8.4 | 4.1 | |
| sampleby | 6.98 | 6.83 | −2.2 | 2.2 | author regression fixed |
| sampleby_sym | 403.23 | 388.21 | −3.7 | 5.0 | within control noise |
| sampleby_fill | 1605.57 | 1606.03 | +0.0 | 0.2 | |
| groupby_sym | 741.44 | 829.72 | +11.9 | 1.7 | |
| orderby_sym | 142.62 | 154.81 | +8.5 | 0.3 | |
| distinct_sym | 2019.09 | 2321.20 | +15.0 | 3.8 | |
| window_part | 115.98 | 125.32 | +8.1 | 0.2 | |
| latest_on | 643.92 | 707.44 | +9.9 | 2.2 | |
| asof_sym | 140.64 | 154.71 | +10.0 | 0.7 | |
| scan_hot | 2054.97 | 2287.92 | +11.3 | 1.1 | |
| **inblock** | **78.31** | **58.45** | **−25.4** | **1.9** | **F-1 REGRESSION** |
| scan_cold | 2114.53 | 2498.02 | +18.1 | 0.1 | |

- SAMPLE BY (the author's admitted regression) is at parity: 6.98 → 6.83 st/s; round-0 was 6.66 → 6.69. The canon O(1) non-dual fix worked.
- Symbol-keyed read paths (groupby/distinct/orderby/window/latest_on/asof/scan) are all **faster** on fix (+8% to +18%), except the in-block dual path (F-1).
- Round loads at measure start: `r0m=1.75, r0f=1.93, r1f=1.15, r1m=1.56, r2m=1.66, r2f=1.72, r3f=1.65, r3m=1.24, r4m=1.17, r4f=1.34, r5f=1.56, r5m=1.63, r6m=1.94, r6f=1.76` — all <2.
- Methodology note on the 5 s rule: all 20 throughput workloads ran ≥5 s per window (`sampleby` ran 10 s). The two fixed-count workloads `insert50k` and `copy1m` intentionally run to an exact count (50 000 / 1 000 000 rows) and finish in ~4.2 s / ~1.5 s; this is the harness's documented design (`speed_cc3.py:6-7`) and matches the brief's explicit "fixed-count + throughput" requirement, so they are exempt from the ≥5 s window by construction.

# Correctness

- `diff_cc3.py` (`ev-diff.log`): fresh seed per iteration (`R20261218_i_*`), 40 iters, **N=1360 statements** compared (22 read paths + 8 DML paths + 4 post-state tables per iter) vs PG 18.7 on port 23800: `RESULT PASS N=1360 mismatches=0`, `verify={1:0,2:0,3:0}`, `sym_equal=True`.
- Read paths include F4 aliasing class (arena twin staged in-block, committed LATE symbol after BEGIN with numerically-colliding live id), equality/IN/range/LIKE, DISTINCT, GROUP BY, ORDER BY, JOIN, FOR UPDATE, window PARTITION BY, SAMPLE BY, LATEST ON, min/max, count(DISTINCT), compressed-table scan, constraint key.
- DML: RETURNING insert/update, INSERT…SELECT, upsert with a brand-new symbol on a keyed disk table, savepoint+rollback, COPY in a tx, UPDATE…FROM, DELETE…USING; all statements COMMIT (rollback post-state verified separately in focused probes: BEGIN + INSERT + savepoint + COPY then ROLLBACK leaves `t/ins/k` empty on all nodes).
- `verify-data` rc=0 on all 3 nodes after the 40-iteration run; dictionaries identical.

# Negative control

Both directions were proven:
1. **In-harness tamper**: `diff_cc3.py --negco` injects a bogus expected row into one comparison → `DIFF_NEGCO rc=0 RESULT PASS N=340 mismatches=1 negco-detected` (a check that can fail).
2. **Reverted dual resolver**: `make_negco.py` rewrites two exact sites — `explicit_tx.rs::dict_snapshot` back to the frozen BEGIN base and `catalog.rs::get_str` to fall through to the overlay (restoring F4 aliasing) — and rebuilds `esuyo-neg` (md5 `cfbbb77990e8bc39354da88ae14bc9cf`, `NEGBUILD_RC=0`). The author's own F4 differential then gives `fix PASS N=380 mismatches=0` vs `negco FAIL N=380 mismatches=280` (e.g. `LATE0` reported as `ARENA0`). My own differential/twin probe do **not** detect the reverted bug (`DIFF_NEG N=408 mismatches=0`), so I rely on the author's F4 differential for the negative control and disclose this below.

# Order-only analysis (decision: non-finding)

- `docs/CLUSTERING.md:187-190`: "queries without `ORDER BY` have unspecified row order on any layout; `ORDER BY`, `SAMPLE BY`, `LATEST ON`, windows and `ASOF` results are deterministic as documented there." `docs/GETTING-STARTED.md:329-337` specifies each deterministic shape.
- The ES queries in my differential either have no outer `ORDER BY` (no order promised) or an explicit outer `ORDER BY` (compared with sorted rows anyway). `ORDER BY` inside `OVER(...)` orders the window frame, not the outer result. PG translations that added an outer `ORDER BY` therefore created no obligation ES owes.
- compress4 changes symbol resolution, not ordering semantics; no specified order is changed. The earlier order-only mismatches in my scratch runs were harness-translation artifacts (unsupported ES `SAMPLE BY ... BY sym`, wrong PG aliases, cascading 25P02), all removed/fixed before the final N=1360 run.

# Replication / ops

- `ops_cc3.sh`: `ROLLBACK_DICT` ×3 (bases 23801/23811/23821) all `rc=0 RB_DICT fails=[]`; `repl.py` ×3 (12 cycles each) all `rc=0 RESULT PASS N=13`; ALTER kill ×10 cycles/3 kills (`failed=1`, see F-3 with pristine control).
- `ops2_cc3.sh` + `snapshot_probe.py`: `BACKUP TO` OK, `admin restore` rc 0, restored standalone counts `(3002, Decimal('4498543'))`; kind-37 ALTER+COMPRESS on all 3 nodes, `t.constraints` present ×3, `verify={1:0,2:0,3:0}`, negative INSERT refused (55000 closed partition); `COMPRESS TABLE` with an open explicit tx OK, block COMMIT OK; forced `admin snapshot`+`compact` over COMPRESS, follower restart → `sym=[190,190,190]`, layouts/seq equal (88×3), `verify={1:0,2:0,3:0}`, `RESULT PASS`.

# Gates (final bytes, dev-02)

- `cargo fmt --check`: `FMT_RC=0`.
- `cargo clippy --all-features --all-targets -- -D warnings`: `CLIPPY_RC=0` (`Finished dev profile in 1m 04s`).
- Targeted ×3 (`gates_cc3.sh`): each round `rc=0`, `int_ok=184 int_fail=0`, lib `31 passed`, compress `29 passed`.
- Full suite 1 (slot 2, load 7.28): `rc=101 passed=2502 failed=1 ignored=25 binaries=195`; the single failure was `mitm_reordered_entries_rejected_and_recovers` (`tests/repl_auth_mitm.rs:403`, "forged stream was accepted") under a load spike to 59.96.
- Flake rerun (EXIT-GATE #5): the test alone passed **10/10 on fix** (`flake-summary.log`) and **10/10 on pristine main** (`flake-main-summary.log`); sibling bitflip/replay MITM tests passed in the suite. Load-induced flake, not a regression.
- Full suite 2: the gate script aborted the first attempt at load 59.96 (`SUITE 2 LOAD=59.96 abort`). Rerun in dev-02 suite slot 2 under quiet load (14.61 at start): `SUITE2 rc=0 passed=2503 failed=0 ignored=25 binaries=195 failures=` (`suite2-summary.log`). Both required full suites are now accounted for: suite 1's only failure was the proven load flake, suite 2 is fully clean.

# Cleanup

- Stopped only my own PIDs: dev-03 PG 18.7 oracle PID 737198 (`pg_setup_cc3.sh stop`, `PG_STOP_RC=0`); all earlier leftover probe clusters were killed by cwd-verified PID. Final `ss -ltn` shows **no** listener on 23800–23849; laptop port 23840 free; dev-02 has no process of mine running (the running `cat9rev` binaries on ports 24051/24053 belong to another worker and were not touched).
- Evidence logs retained on: laptop `~/bench/wt-review-cc3/{speed-cc3-driver.log,sp-*.log}` and `/dev/shm/cc3-speed-results.jsonl`; dev-02 `~/bench/wt-review-cc3-srv/{gates-summary.log,fmt.log,clippy.log,targeted-*.log,suite-1.log,suite-2.log,suite2-summary.log,flake-summary.log,flake-main-summary.log}`; dev-03 `~/bench/wt-review-cc3/{probes-cc3.log,ev-*.log,df4-*.log,negco-cc3.log,ops-cc3.log,ops2-cc3.log,ops2-extras.log,ops2-snapshot.log,alterctl-cc3.log,pg-stop.log}`.
- Remaining build/data artifacts (not deleted — see Follow-ups): laptop `~/bench/wt-review-cc3/{esuyo-main,esuyo-fix,src,harness}`, `/dev/shm/cc3-target`; dev-03 `~/bench/wt-review-cc3/{esuyo-debug,esuyo-neg,esuyo-main3,src,negco-src,pgdata,pgtools,altctl-*,ev-*,ops-*,harness}` and `/dev/shm/cc3-{d3-target,df4fix,df4neg,neg-target,rbchk,rbchk2,rbchk3,rbx}`; dev-02 `~/bench/wt-review-cc3-srv/{src,target,pristine-src,pristine-src2,pristine-target2}`. No product source in this worktree was modified.

# What I did NOT do
- Did not edit any product source file in this worktree; all patches were applied to remote scratch copies only.
- Did not delete my remote build/data directories and test executables (per tool policy, file-deletion commands are blocked); they are listed in Cleanup and reported in Follow-ups for the leader to remove. All my own processes and the PG oracle were stopped and all ports freed.
- Did not rely on `twin_probe.py` as correctness evidence: its reverted-dual control run passed (`TWIN_NEG N=42 mismatches=0`), so it cannot detect F4 and proves nothing per EXIT-GATE #3. It was exploratory only.
- Did not re-measure after changing the fix (no fix changes were made; the measured binary is the author's final bytes).
- Did not test the two acknowledged partial areas of the author (`100k-symbols-one-block` on debug Raft; full capture-mode 3-node divergence) beyond what the differential/repl probes cover.
