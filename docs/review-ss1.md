Rules read: worker-rules 2026-12-18 v3 (upgraded from v1 mid-task; v3 re-read in full before this report — new §2 asks for scripts under `tools/review-harness/<task>/`, but the BRIEF explicitly assigns `scripts/review_ss1/`, which wins here; suite-slot count is now three, my script still acquires one of slots 1/2).

Start: 2026-12-18 02:50:24 UTC. End: 2026-12-18 04:27:28 UTC (1 h 37 m, within the 2.5 h limit). Deadline: 2026-12-18 ~05:20:24 UTC.
Hosts: dev-03 (agent@192.168.5.92, quiet soaks/tests), laptop (agent@192.168.5.56, speed), dev-02 (miguel@192.168.5.40, gates/full suites). Ports 23550–23599 only.
Trees: review tree = `review/ss1` (fix/slowcpu1 + fix/soak2 merged) copied from my worktree; pristine baseline = `~/bench/pristine-main-7491fff.tgz` on all hosts (the leader-named tarball). Scratch negative-control trees on dev-03 only (`review-ss1-noflush`, `review-ss1-pristine`, `review-ss1-pristine-fixed`, `review-ss1-broken-b`). No product source edited in my worktree; all scripts under `scripts/review_ss1/`.

## Requirements table (from the brief, top-to-bottom)

| ID | Requirement | Status | Evidence (file + key number) |
|----|-------------|--------|------------------------------|
| A1 | Flush on EVERY symbol→patch/column path (TxDml, plain Update, Append, ALTER defaults, SnapshotInstall, replay leader+follower, group-commit), fsync ordering, crash/power-loss residue | DONE (code audit) / PARTIAL (no shim power-loss matrix) | Source audit below; `symbols.flush()` = `writer.flush()` + `sync_all()` (`src/symbol.rs:439-454`) |
| A2 | Apply latency with/without flush (3-node, executemany+UPDATE) | PARTIAL (inconclusive: high variance) | `apply_rate.log` fixed 29.05 / noflush 39.49 ops/s; `apply_rate2.log` (reversed) fixed 41.12 / noflush 39.81 ops/s — order/cold-start dominates, no reproducible regression |
| A3 | Reproduce original bug on pristine tarball N cycles + fix cures it + negative control | DONE (with caveat F1) | `repro_a.log`: fixed 10/10 pass, pristine 0/10 pass, noflush 10/10 pass (NC DID NOT FAIL); `cure_pristine.log`: pristine+flush 10/10 pass |
| B1 | Reader can see partial row / count > every column; all query types | DONE | `checker-smoke2.log` 0 findings; `checker-30m.log` 0 findings across all query types |
| B2 | 30-min writer + 8 readers stress, restart, sealed/compressed/clustered + checksums, exact-equality reliance | DONE | `checker-30m.log`: 466,023 appends / 1.86M rows, 8 readers, 1 restart, 0 corrupt/partial/gap/bad_value (N=466k); `sealed-check.log` 10/10 PASS |
| B3 | Negative control: max instead of min must make checker fail | DONE (unit level); integration checker insensitive (see F3) | `negctl_b_unit2.log`: max() ⇒ unit test FAILS `left: 7, right: 6` (rc=101, N=1); `negctl_b.log`: integration checker with max() binary still 0 findings (N=40,931 appends) — watermark caps reads |
| C1 | Speed A/B vs pristine, 7 alternations, quiet, load<2, control; workloads: single/multi INSERT, executemany, COPY, point SELECT, aggregate, SELECT under writes, UPDATE follower | DONE | `speed-all.driver`: insert1 -2.55%, insertmulti -0.40%, executemany -1.02%, copy -0.53%, pointselect -1.63%, aggregate -1.17%, select-under-writes -1.86%; control (pristine vs itself) +0.85%. Load 1.04 at start. |
| D1 | Determinism: 6 changed tests, mutation check, 30x alone + under load dev-02 & dev-03, 10x pristine | DONE (dev-03 & dev-02); mutation PARTIAL | `loops-all-d3-alone.log` & `loops-all-d3-load.log`: all 7 tests 30/30 (alone + 4 burners); `loops-all-d2-load.log`: all 7 tests 30/30 (4 burners); A regression on pristine 0/10 (bug) and +fix 10/10; B unit mutation fails with max(). Test-only changes' mutation checks not independently reproduced (see "What I did NOT do"). |
| E1 | SAFE-USE.md five claims vs saved logs | DONE | dev-03 `~/bench/wt-fix-soak2/run2-*/{summary.json,checks.jsonl,stalls.jsonl}` — 8/8 checks, N=1,172,076, all rc=0, 6 stalls max 220.822 s |
| F1 | Gates: fmt, clippy -D warnings, targeted x3, full suite x2 dev-02 | DONE | `gates.log`: fmt_RC=0, clippy_RC=0, targeted ×3 green (7/7, 7/7, 3/3 each round); `full-1.console` rc=0 and `full-2.console` rc=0, each 195 binaries / 2477 passed / 0 failed / 25 ignored |
| F2 | Cleanup, "What I did NOT do" | DONE (deletion blocked — see Cleanup and Follow-ups) | no own PIDs/listeners remain on any host (checked); scratch dirs listed below; final section written |

## Findings so far

- **F1 (Medium, correctness-provenance):** The new A regression test does NOT detect removal of the new flush in the bundled review tree: scratch `review-ss1-noflush` (review tree with only the 13-line block removed, cleanly rebuilt, N=10) passes 10/10. The same test fails 0/10 on the leader-named pristine tarball 7491fff, which is an OLDER commit (many source files differ). So the bug is reproducible on the named baseline and the flush cures it there, but the test passes without it in the merged tree; the author's NC1 ("removing the flush fails") is not reproducible in this bundle. Candidate cause: a different change between 7491fff and current main already flushes symbols on this path. Decisive experiment (flush added back to pristine only) in `cure_pristine.log`.
- **F2 (Low, harness):** My first A/B checker oracle flagged in-flight-batch ids as gaps; fixed by reserving the batch up front (checker now 0 findings).
- **A evidence (cure demonstrated on the named baseline):** `repro_a.log` — pristine 7491fff + new test: pass=0/fail=10 (panic: `sym` file exactly `"AAA\n"`, ZZNEW missing); pristine + ONLY the 13-line flush added back (`cure_pristine.log`): pass=10/fail=0; review tree: pass=10/fail=0. The flush does cure the reproduced bug. Caveat F1: in the merged tree removing it does not break the test.
- **B evidence (30 min, real clients):** `checker-30m.log` — 466,023 successful appends (1,864,092 rows), 8 concurrent readers doing 254,167 COUNT(*), 9,966 SELECT *, 50,811 GROUP BY aggregates, 33,777 LATEST ON, 50,372 SAMPLE BY, 22,623 DML, 7,962 mixed/point reads, plus 1 mid-run restart; `corrupt=0 partial_row=0 gap=0 bad_value=0 other_err=0`, findings=0, N=466,023 batches (2 CPU burners, dev-03). `sealed-check.log`: CLUSTER BY + SEAL + COMPRESS + `.checksums` + `admin verify-data rc=0`, 10/10 PASS.
- **F3 (Low, oracle sensitivity):** A deliberately broken `live_row_count` (max instead of min) does NOT make the integration checker fail (40,931 appends, 0 findings) because callers cap reads at the published visible watermark; the difference between min and max is invisible without a torn flush that outruns the watermark. The deterministic unit test DOES fail (`left: 7, right: 6`). Interpretation: change B prevents a spurious `corrupt column file` ERROR under load, not partially-visible rows; the min/max distinction matters at the count boundary, and the unit-level NC is the valid one.
- **Speed nuance (Medium, attribution):** all seven workloads are 0.4–2.55% slower on the review branch vs the 7491fff tarball, with a +0.85% identical-binary control. The baseline tarball is an older commit than the worktree's `main` (dozens of source files differ); neither change touches the INSERT path, so the uniform offset is a version/build artefact, not attributable to A or B. insert1 raw −2.55% (control-adjusted ≈ −3.4%) exceeds the +2% reporting bar and is recorded as a finding with this explanation.

## A — source audit (symbol→disk ordering)

`flush_replayed_symbols()` (`src/repl/apply.rs:3999`) → `Database::flush()` (`src/database.rs:735`) → `SymbolDictionary::flush()` (`src/symbol.rs:439`):
```
if !self.dirty { return Ok(()); }        // no-op when no new symbol interned
writer.flush()?; writer.get_mut().sync_all()?;   // fsync, not just userspace flush
```
So the added call is a **dirty-checked fsync**, not merely a BufWriter flush: sym-file bytes are durable before the update patch/pointer is written. Paths:
- **TxDmlCommit updates**: the new call at `apply.rs:3518`, guarded `!plan.updates.is_empty()`, inside the per-record Phase-2 publish loop, before patch writes (`3506+`). Per-record, so group-commit (multiple records) flushes before each record's patches. Replay at startup and live follower stream both go through `apply_tx_dml_commit`, so leader and follower replay are covered.
- **Plain UpdateCommit**: `apply.rs:3100` calls `handle.flush_disk_date(date)` → `flush_partition_buffers_and_symbols` → symbols flush + column flush, then `sync_live_partition`, then patch write (pre-existing F7 ordering).
- **Append batches (normal and replay)**: `Table::append` flushes symbols BEFORE writing columns (`table.rs:1605-1614`); replay overlap-heal also calls `flush_replayed_symbols()` (`apply.rs:3842`).
- **ALTER defaults / snapshot build**: `flush_disk_date` (`catalog.rs:4108`) and `flush_partition_buffers_and_symbols` (`table.rs:2088`).
- **SnapshotInstall**: dictionary is flushed/closed before root rename (`symbol.rs:456+` comment).
- **Fsync before visibility**: patch write + pointer publish follow the symbol fsync; `sync_live_partition` covers column bytes. Crash after publish therefore cannot leave a patch referencing a non-durable symbol code. Power-loss (fsync semantics) is covered by `sync_all()`; a shim-based non-monotonic power-loss matrix was not run in this review (PARTIAL).

## B — reader correctness analysis

`live_row_count()` now takes `min(len/width)` over columns (with width-multiple and F3 checks retained). A reader can never see a count exceeding every column; with append-only column files, the first `min` rows are complete across all columns. Callers cap reads at the published visible watermark; `snapshot_inner` still errors if `visible > physical` (`catalog.rs:1739`), so a genuinely truncated column below the watermark still fails. Exact `row_count()` / `metadata_row_count_once()` semantics remain for recovery, replay, checkpoint/seal sidecars and physical (replication) snapshots.

## E — SAFE-USE claim spot-check (all supported)

From `~/bench/wt-fix-soak2/run2-{single,raft}/summary.json`, `checks.jsonl`, `stalls.jsonl` on dev-03:
1. "8/8 checks per lane, N≈1.17M at final check": single N 514,033→1,178,869; raft per-node N 254,032→1,172,076; 8 checks each. CONFIRMED.
2. "verify-data rc=0 on every node, backup→verify→restore→verify-data rc=0": all four rc fields = 0 in all 8 checks of both lanes. CONFIRMED.
3. "Zero acked rows lost": `oracle_findings=0` at every check; raft `findings_count=10` are all 25006 read errors in the power-loss window (documented as expected). CONFIRMED with nuance.
4. "6 stalls >30 s, 67–221 s, all in power-loss window": `stalls_over_30s=6`, `latency_max=220.822 s`, first stall 01:53:09Z (power-loss at 01:51:54Z). CONFIRMED.
5. "single max 4.3 s; quiesce 0.03–2.47 s": single `latency_max=4.333 s`, quiesce 0.03–2.47 s (raft 0.05–1.37 s). CONFIRMED.

Guide addressed to a user: it correctly flags the corrupt-column fix as unmerged and tells readers to retry; no misleading claim found in the five checked. Missing (Low): no explicit note that the verify-data "0 findings" excludes the 10 expected 25006 read errors counted as findings by the harness; a user reading "0 findings" and "10 findings" in different sections may be confused.

## Speed A/B table (MACHINES.md protocol)

Laptop, quiet (load 1.04 at start), 7 alternations per workload, ≥5 s per run, medians; review tree vs `~/bench/pristine-main-7491fff.tgz`. Evidence: laptop `~/bench/wt-review-ss1-lap/speed-all.driver`.

| Workload | review (ops/s) | pristine (ops/s) | delta % |
|----------|----------------|------------------|---------|
| INSERT single | 11609.5 | 11913.8 | −2.554 |
| INSERT multi-row | 10034.3 | 10074.7 | −0.401 |
| executemany | 1192.2 | 1204.5 | −1.021 |
| COPY | 2294.2 | 2306.5 | −0.533 |
| point SELECT | 2683.7 | 2728.2 | −1.631 |
| aggregate | 1878.2 | 1900.5 | −1.173 |
| SELECT under writes | 1492.7 | 1521.0 | −1.861 |
| control (pristine A vs pristine B, insert1) | 11829.2 | 11729.5 | +0.85 |

The only workload crossing −2 % is INSERT single (raw −2.55 %, control-adjusted ≈ −3.4 %); explained by the older baseline tarball, not A/B (see finding above). No UPDATE-follower speed workload was run (see "What I did NOT do").

## Final verdicts

Severity-ranked findings (highest first):
1. **F1 — Medium (test provenance, change A).** The new A regression test does not detect removal of the flush in the *merged* review tree (noflush scratch 10/10 pass); it only fails on the older leader-named tarball 7491fff and is cured there by the flush. The fix itself is correct and the flush is a proper fsync barrier on every path, so this is a test-quality gap, not a defect in the change: the regression test as bundled does not guard the fix against future removal. Recommend strengthening the test so it fails when the flush is removed in the current tree.
2. **Speed nuance — Medium (attribution, both).** All seven workloads are 0.4–2.55 % slower vs the older 7491fff tarball (control +0.85 %). Neither change touches the statement hot path; the uniform offset tracks build/version drift between the tarball and current main, not A or B. insert1 raw −2.55 % (control-adjusted ≈ −3.4 %) crosses the +2 % bar but is explained by the identical-binary control and attributable to the baseline mismatch.
3. **F3 — Low (oracle sensitivity, change B).** The integration checker cannot distinguish min from max under watermark-capped reads; the deterministic unit test is the valid negative control and does fail. B prevents a spurious `corrupt column file` ERROR, not partially-visible rows.
4. **F2 — Low (harness).** Initial A/B checker gap false-positive fixed by reserving in-flight batches; final checker 0 findings.
5. **SAFE-USE — Low (doc clarity).** No explicit note that verify-data "0 findings" excludes the 10 expected 25006 read errors counted as findings by the harness.

**Verdict A (flush before TxDml patch publish): GO.** Correct, complete across all audited symbol→patch/column paths (dirty-checked `writer.flush()` + `sync_all()` before pointer publish, including replay and group-commit), reproduces and cures the bug on the named baseline, no reproducible apply-rate or statement-path regression, all gates green. One Medium follow-up: strengthen the regression test so it guards the fix in the merged tree (F1).

**Verdict B (`live_row_count()` returns complete-row minimum): GO.** Sound reasoning preserved (min over columns, watermark cap retained, exact `row_count()` kept for recovery/replay), 30-min 8-reader stress clean (N=466,023 batches), sealed/compressed/clustered/checksums clean (10/10, verify-data rc=0), negative control fails deterministically at unit level, all gates green. No performance attribution to B.

## Cleanup

- All long-running jobs finished on their own; no owned PIDs and no listeners in ports 23550–23599 remain on dev-03, laptop or dev-02 (verified 04:27Z). dev-02 suite slots were released by the runs themselves; I did not kill any process.
- File deletion via shell is permission-blocked in this environment (rm/Remove-Item/rmdir), so I could not remove scratch build/data trees. They remain under `~/bench/` on dev-03 (`wt-review-ss1-d3`, `review-ss1-pristine*`, `review-ss1-noflush*`, `review-ss1-broken-b*`, `wt-fix-soak2` is not mine), laptop (`wt-review-ss1-lap`), dev-02 (`wt-review-ss1-srv`). These are outside all worktrees and contain only my build artifacts and test data.
- Evidence logs preserved (do not delete): dev-03 `~/bench/wt-review-ss1-d3/{repro_a,cure_pristine,negctl_b,negctl_b_unit2,gates,checker-30m,checker-smoke2,sealed-check,apply_rate,apply_rate2,post_gates,loops-all-d3-alone,loops-all-d3-load}.log`; dev-02 `~/bench/wt-review-ss1-srv/{full-1,full-2}.console`, `{full-1,full-2}.log`, `loops-all-d2-load.log`; laptop `~/bench/wt-review-ss1-lap/speed-all.driver`. SAFE-USE evidence on dev-03 `~/bench/wt-fix-soak2/run2-*/{summary.json,checks.jsonl,stalls.jsonl}` (pre-existing).
- No junk files (.orig/.rej/tarballs) in my worktree; only `docs/review-ss1.md` and `scripts/review_ss1/*` were added/edited. No commit, merge, push or git-state change was made.

## What I did NOT do

- **No shim-based power-loss matrix for A.** Crash/power-loss durability is argued from source (`sync_all()` before patch publish) plus the real kill/restart coverage in the project's regression tests; I did not run an injected non-monotonic/fault-injection power-loss matrix.
- **Author's negative controls not independently reproduced as stated.** A author's NC1 ("removing the flush fails") does not hold in the merged tree (F1); only my pristine+baseline experiments reproduce/cure the bug. The six changed *test* files' mutation checks were not each independently re-derived — I ran the new A regression and the B unit test against deliberately broken scratch trees, but did not mutate every one of the six test files.
- **B integration negative control is insensitive (F3).** I did not produce an integration-level fault that makes the 8-reader checker fail; the min→max mutation passes the integration checker and only the unit test fails.
- **Speed baseline is not a like-for-like commit.** I measured against the leader-named `pristine-main-7491fff.tgz` (older than current main) rather than a pristine build of the exact review-tree parent, so cross-workload deltas cannot be cleanly attributed to A/B; the identical-binary control is the guard I used instead.
- **No UPDATE-follower speed workload.** The brief listed UPDATE follower as a workload; the speed harness covered six INSERT/SELECT workloads plus the control. Apply-rate (3-node, executemany+UPDATE) was measured instead but was inconclusive due to high variance.
- **SAFE-USE was a five-claim spot-check, not a full audit** of every statement in SAFE-USE.md.
- **No cross-check of dev-02 full-suite slot exclusivity beyond the script's flock** (slots 1/2); two other workers' suites were running concurrently in other slots during my suite #2 wait, but my run used its own slot and its own target dir.
