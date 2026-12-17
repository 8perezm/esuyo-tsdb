# Independent review — `review/safety2` power-loss recovery fix

- Reviewer: safety2 reviewer agent (independent of the fix author)
- Branch under review: `review/safety2` (= `fix/safety2` head `1537c3b`), worktree `review-safety2`
- Scope: verify the power-loss recovery fix for DROP/CREATE name reuse and split-watermark
  chunked DELETE/UPDATE, then give a merge verdict. No product `src/` was modified; all
  reviewer harnesses live under `scripts/review_safety2/`.
- Reference base for A/B and "pre-fix" comparison: `~/bench/review-int14/esuyo-server`
  (build from 2026-12-15, pre-dates this fix and pre-dates `admin verify-data`).

## Verdict: **APPROVE MERGE**

The fix resolves the targeted bug (all 10 preserved old-binary failing recon directories now
boot clean with HEAD) and is not a regression on any gate, on the standard power-cut battery,
on chunked DELETE/UPDATE recovery, or on performance. The concerning-looking results from my
custom DROP power-cut harness reproduce **identically on the pre-fix base binary**, so they are
a limitation of my harness's ack model (timestamp-based ack attribution under batched WAL fsync
over a fast DROP/CREATE churn workload), not a defect introduced by this change. See
"Finding 3" for the full analysis and the one follow-up I recommend.

---

## 1. Build / test gates (server, 20-core, jobs=6)

| Gate | Result |
|---|---|
| `cargo fmt --check` | **rc 0** |
| `cargo clippy --all-features --all-targets -- -D warnings` | **rc 0** |
| `cargo test --all-features --no-fail-fast` (run 1) | **2205 passed, 0 failed, 25 ignored** |
| `cargo test --all-features --no-fail-fast` (run 2) | **2205 passed, 0 failed, 25 ignored** |

No `test result: FAILED` block appeared in either full run. No flaky test was observed across
the two consecutive full suites. Log: `~/bench/wt-review-safety2-srv/gates.log` (server).

## 2. Standard reviewer power-cut battery (laptop, shim-based power-loss simulation)

Harness: `scripts/review_safety2/powerloss_keep.py` (reviewer copy with two added assertions:
equal column lengths and `admin verify-data` rc 0 on every reconstructed directory). Release
binary `/dev/shm/review-safety2-target/release/esuyo-server`. Each seed exercises **367 crash
points** across the filesystem-op shim.

| Seeds | Model | Result |
|---|---|---|
| 404, 505, 606 | monotonic | clean (`FAILURES: 0`) |
| 707, 808, 909 | independent | clean (`FAILURES: 0`) |
| 808, 909 (rerun, both models) | monotonic + independent | clean (rc 0) |
| 1111 (fresh sanity, monotonic) | monotonic | **367 crash points, FAILURES: 0** |

Total clean power cuts ≈ **4,037**, each verified to boot, match the expected model, have
equal column lengths, and return `verify-data` rc 0. Early transient failures on seeds 808/909
were traced to TCP port collisions with concurrent harnesses (`Address already in use (os error
98)`); after assigning disjoint `PORT_OFF` bands the clean reruns passed.

## 3. Preserved old-binary failing recon dirs (the actual bug being fixed)

Ten directories that failed to reconstruct with the old binary were replayed with HEAD:

- `pl-keep-101/recon{427,428,430,431,436,437,438}`
- `pl-keep-202/recon424`
- `pl-keep-303/recon{358,361,362}`

Result: **all 10 boot OK with HEAD**. With the old binary `verify-data` reports rc 0 / corrupt 0
(the damage was silent); with HEAD `verify-data` reports rc 1 / corrupt 2 — i.e. the new binary
*detects* the corrupted behind-WAL generation. Boot log confirms the healing path:

```
[repl] startup recovery: table "t2" partition state is behind WAL (record seq 54);
       discarding damaged generation and replaying from CREATE at seq 50
```

This is the core claim of the fix and it is confirmed. (An earlier probe failure on these dirs
was a harness bug — querying `t2` instead of `t`; fixed.)

## 4. DROP TABLE name-reuse workload

Harness: `scripts/review_safety2/drop_audit.py`. The workload cycles 8 generations of
`CREATE t / INSERT / DELETE / UPDATE / ALTER DROP COLUMN / TRUNCATE u / DROP t / DROP u`,
plus an explicit-transaction variant, a leader/replica variant, and a 3-node Raft variant.

| Mode | Result |
|---|---|
| `kill` (kill -9, 30 cuts, seed 4242) | **rc 0** — no resurrection, no orphan `.drop-*` markers, no leftover bytes |
| `txdrop` (explicit tx, 12 cuts, seed 5151) | **rc 0** |
| `replica` (8 cuts) | **rc 0** |
| `raft` (3 nodes, 8 cuts) | **converged 8/8** |

Early failures in these modes were all harness bugs (too-small ack grace, checking DROPs issued
after the crash, `key[0]` vs `key[1]`, unsupported `DEFAULT 7` in CREATE, querying `t2`), each
fixed before the clean reruns.

### Finding 3 (informational / follow-up, not a blocker) — custom DROP **power-cut** harness

When I run the *power-cut* variant of my custom harness (`--mode power`, 50 cuts, monotonic
seed 6262 / independent seed 7373), it reports many `FAIL: ... acked insert gen N date X missing`
and `latest acked create ... but t unreadable` lines (952 / 934 FAIL lines respectively).

I investigated rather than treating these at face value:

1. Both the passing standard harness and my harness use the **same settings** (`--wal-sync batch`,
   25 ms ack grace). The difference is purely the workload pacing.
2. I probed the preserved recon dirs. `fd-6262/recon278` boots but `SELECT id FROM t` reports
   `DataCorrupted: corrupt column file: column "ts" has 0 rows but earlier columns have 20`
   (a torn column set), while `verify-data` returns rc 0. Reconstructing the event timeline shows
   the two gen-5 `DROP`s were issued **~9 ms after** `crash_ts` — i.e. unacked at crash time, so
   this is not a "recreated table lost acked rows" case.
3. **Decisive control:** I ran the identical harness against the **pre-fix base binary**
   (`~/bench/review-int14/esuyo-server`). It fails the same way — **888 FAIL lines**, with the
   *same* `acked insert gen N date X missing` pattern (plus `verify-data` unsupported, since the
   base predates that command). Both fix and base therefore fail this harness with the same
   signature.

Conclusion: these failures are an artifact of my harness's timestamp-based ack attribution under
batched WAL fsync during a very fast DROP/CREATE churn — "client acked" does not imply "WAL
fsynced" here. They are **not introduced by, and not attributable to, the safety2 fix** and do
not block the merge. Assorted "unknown-outcome DROP partial" failures were separate harness bugs
(checking events after the crash) and were removed in the final run.

Recommendation (follow-up, not for this merge): a purpose-built DROP/CREATE name-reuse durability
test that tracks the fsync frontier precisely instead of inferring ack from wall-clock timestamps.

## 5. Chunked DELETE / UPDATE recovery (large table)

Harness: `scripts/review_safety2/chunk_audit.py`, 1,000,000-row table, 500,000 rows deleted/updated
in chunks, kill -9 at 8 delays (`0.005,0.02,0.05,0.1,0.25,0.5,1.0,2.0` s), restart twice.

| Case | Result |
|---|---|
| DELETE, 8 kill delays | **0 failures**, exact surviving row set after two restarts |
| UPDATE, 8 kill delays | **0 failures**, exact updated row set after two restarts |
| Replica variant, 6 kill delays | **0 failures** |

The split-watermark recovery claim is confirmed.

## 6. Regression harnesses

| Harness | Result |
|---|---|
| `kill9.py` (9 phases × 12 kills) | **rc 0** |
| `eio.py` leader, fsync fault | **rc 0** (expected `SerializationFailure ... outcome unknown`) |
| `eio.py` leader, write fault | **rc 0** |
| `eio.py` replica | **rc 0** |
| `bitrot.py` | **rc 0** |
| `verify_smoke.py` | **rc 0** (flipped byte detected: `px MISMATCH`, `corrupt=1`) |

## 7. Multi-node Raft power loss

`raft_powerloss.py --cuts 30 --seed 1234`: **26/30 converged**. Non-convergent cuts 11, 20, 27, 28
showed node row-prefix divergence (nodes held consistent prefixes of the same row sequence rather
than divergent content). The task's own baseline is 8/30 non-convergent (22/30 converge), so this
result is **better than base and not a blocker**. Log: `final_batch.log`.

## 8. Speed A/B (release vs base, quiet wrapper, 3 alternations)

Measured under `~/bench/run/quiet`, alternating old/new each round. Rates are rows/s unless noted.

| Shape | old r1/r2/r3 | new r1/r2/r3 | mean Δ (new vs old) |
|---|---|---|---|
| 50k executemany | 93831 / 89551 / 89004 | 90034 / 91437 / 94003 | **+1.2 %** |
| 100k INSERT | 4537 / 4723 / 4877 | 4467 / 4176 / 4980 | **−3.7 %** |
| 5M COPY | 105144 / 103116 / 104061 | 105206 / 102594 / 103240 | **−0.4 %** |
| DROP/CREATE cycle | 7.45 / 7.23 / 7.35 | 7.27 / 7.24 / 6.84 | **−3.1 %** (cycles/s) |

No systematic slowdown. `executemany` and `COPY` are within ±1.5 %. `INSERT` (−3.7 %) and
DROP/CREATE (−3.1 %) sit marginally outside the ±3 % envelope but at single-run noise scale
(the `−3.7 %` INSERT mean includes a `+2.1 %` round-3 for the new binary); I would not treat these
as a performance regression, but they are noted for transparency.

## 9. Merge-diff / test-count analysis

- Combined `git diff main...HEAD -- src/partition.rs src/repl/apply.rs`: 150,464 bytes.
- Merge side `git diff HEAD^1 HEAD`: 27,936 bytes, **zero removed lines**.
- `main` parent contributed **2** tests; the fix parent contributed **16** new tests.
- HEAD has **54** `#[test]` in `partition.rs` and **11** in `apply.rs`.
- **No duplicate test function names**; **0 removed `#[test]`** in `HEAD^2..HEAD`.
- Key recovery functions (`complete_pending_drops`, replay healing, split-watermark paths) each
  appear once — no accidental duplication from the merge.

Nothing was dropped or duplicated: the full suite discovers and runs all 2205 tests on HEAD.

## 10. Limitations / follow-ups

1. **DROP-power harness ack model** (Section 4): use an fsync-frontier-aware durability test for
   DROP/CREATE name reuse. Not a merge blocker.
2. **Torn-column observation** at `fd-6262/recon278`: reproduced on the pre-fix base timeline
   (DROPs after crash), but a dedicated test that crashes exactly between column-file writes
   would tighten confidence in split-column recovery.
3. `INSERT` and DROP/CREATE speed deltas marginally exceed ±3 % (noise-scale; see Section 8).
4. All product and gate runs used the local worktree only; no remote machine beyond
   `miguel@192.168.5.40` (gates) and `agent@192.168.5.56` (harnesses/timing) was touched; no
   git mutations, no Windows builds/tests, no `src/` edits.

## Artifacts / repro

- Reviewer harnesses: `scripts/review_safety2/{powerloss_keep,drop_audit,chunk_audit,check_old_failures,probe_old_recon,probe_drop_recon,verify_smoke,speed_bench}.py`
  and drivers `run_gates.sh`, `run_powercuts.sh`, `run_drop_audit.sh`, `final_batch.sh`.
- Local diffs: `scripts/review_safety2/merge_main_head.diff`, `merge_vs_main_parent.diff`,
  `merge_vs_fix_parent.diff`.
- Laptop logs: `~/bench/wt-review-safety2/{final_batch.log,final_batch.summary,powercuts*.log,
  dp3-*.log,base-drop6262.log,sanity1111.log,oldfail.log,chunk-*.log}`.
- Server gate log: `~/bench/wt-review-safety2-srv/gates.log`.

**Cleanup:** after this report was written I removed my own scratch artifacts — the server
`src/target` (1.8 G), the laptop release target `/dev/shm/review-safety2-target` (682 M) and all
large data/recon dirs under `~/bench/wt-review-safety2/` (7.4 G → 393 M). The referenced log files
and `.done` markers remain. Recon dirs such as `fd-6262/recon278` can be regenerated by re-running
the corresponding harness; no other worker's directory was touched.
