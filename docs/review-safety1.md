# Independent review — durability + finance merge (`review/safety1`)

Reviewer: Hy4 (independent, findings only; no product source edited).
Window: 2026-12-16 12:36:50 UTC start (3 h budget). Branch under review:
`8e2c026` (`Merge fix/finance1 into fix/durability`), worktree
`review-safety1`. Author: Ember. All commands ran on the two permitted
Linux bench machines under `~/bench`; build/test on the server
(`miguel@192.168.5.40`), timing and crash harnesses on the laptop
(`agent@192.168.5.56`). Ports used: 19500–19649 and the harnesses' own
19100–19149 range. No sudo, no `/mnt`, no stray servers left running.

## What was reviewed and why

The merge joins the F1–F7 durability fixes (bounded tree sync,
shrink-guarded CRC sidecars, async periodic checkpoint with
sampled-prefix certification) with the finance changes (float8
`FILL(LINEAR)` counts, empty-group weighted aggregates, i128 decimal
fast paths, numeric group keys, vectorised `extract`, first-for-date
reconcile gating). The load-bearing claim is that `synced_seq` can never
certify records whose column bytes are not on disk, and that a crash
always leaves a bootable, idempotently recoverable directory.

Review-owned files added (no `src/` edits):
`scripts/review_safety1/{verify_smoke_review.py,run_hr_chain.sh,
finance_probe.py,powerloss_keep.py,speed_bench.py,run_speed.sh,
diskfull_probe.py,sidecar_gap_probe.py}` plus the compiled
`shim_errno.so`/`shim_path.so` (patch copies of the author's `shim.c`).

## Findings

### F-R1 — HIGH — power-loss recovery refuses to boot (F4 not fixed; 11/800 cuts)

**Symptom (minimal repro).** On the laptop, with the branch's release
binary, reconstruct a data dir at a crash point from the standard
`powerloss.py` workload and start the server:

```
cd ~/bench/wt-review-safety1
PYTHONPATH="$HOME/bench/pyclient:$HOME/bench/run/hr" \
ESUYO_BIN=/dev/shm/review-safety1-target/release/esuyo-server \
python3 src/scripts/review_safety1/powerloss_keep.py \
  --shim ~/bench/run/hr/shim.so --work ~/bench/wt-review-safety1/hr-work/pl-keep-101 \
  --cuts 300 --seed 101 --monotonic
# cut 427 reconstructs .../pl-keep-101/recon427; boot that dir:
/dev/shm/review-safety1-target/release/esuyo-server \
  --data-dir .../pl-keep-101/recon427 --listen 127.0.0.1:19646 \
  --auth trust --wal-sync batch --wal-segment-bytes 1048576
esuyo-server: cannot open data dir ...: replication log gap:
  Append to "t2" partition 1970.01.01 start_row=3 ahead of current rows=0
```

Boot exits rc=1; the server is unavailable until an operator intervenes.

**Evidence.** 800 cuts with seeds disjoint from the author's default 7:
seed 101 monotonic 300 cuts → 7 failures (cuts 427,428,430,431,436,437,438);
seed 202 monotonic 300 cuts → 1 failure (cut 424);
seed 303 *independent* 200 cuts → 3 failures (358,361,362).
The author's own command (`--seed 7 --cuts 204 --monotonic`) was also
re-run on this release build and produced **4 failures** (cuts
352,356,357,358) — the claimed 204/204 is not reproducible on the
branch as built. All failures share the same signature
(`Append to "t2" partition 1970.01.01 start_row=3 ahead of current
rows=0`). The preserved recon dir shows a
durable 1 MiB WAL segment, `.repl_state` with
`applied_seq=53, synced_seq=53`, a `.checksums` sidecar recording
**length 0** for `1970.01.01/t`, and zero-length column files. So the
persisted watermark/sidecar certify an empty prefix while WAL records
above that floor carry appends at `start_row=3`; recovery refuses
instead of truncating-and-replaying. This is the exact property
`docs/merge-safety1.md` says cannot happen (sample → sidecar → sync →
mark, `mark_synced_to` capping at the sampled prefix).

**Regression context.** The pre-merge binary
`~/bench/review-int14/esuyo-server` on the same seed 101/monotonic run
failed 1/300 cuts (with the older tombstone-signature refusal). The
branch fails 7/300 with the shifted `replication log gap` signature:
the F7 "defer tombstone validation to replay" change converts one
refusal into another but does not heal the torn tail. The round-2
report (`docs/durability-perf.md` §4) already root-caused this shape for
Raft and explicitly did **not** fix it; the single-node F4 audit judged
it model-dependent after 0/204 monotonic cuts — new seeds show it is
reachable under the monotonic ("realistic") model too.

**Additional blind spot.** `esuyo-server admin verify-data <that dir>`
returns rc=0 (`corrupt=0`) because the sidecar's recorded length 0
matches the 0-byte files. A4's post-failure `verify-data` check cannot
detect a directory that will not boot.

**Impact.** An acknowledged write is still in the WAL (not silently
lost), but the database is unavailable after an ordinary power cut at
these points, and the advertised idempotent recovery guarantee fails.

### F-R2 — LOW/MEDIUM — executemany throughput ~4–5% below the old release

Under `~/bench/run/quiet`, release vs release, 50k `executemany`
INSERTs: old 97276 / 98619 / 99602 rows/s vs branch 95420 / 92251 /
93809 rows/s across three alternations (−1.9%, −6.5%, −5.8%; mean
−4.4%). Two of three pairs exceed the task's 3% tolerance. Absolute
times are ~0.5 s, so a small systematic cost (e.g. the detached
checkpoint thread competing for a core) is indistinguishable from
noise at this scale; treat as a probable mild regression, not a
data-safety issue. Standalone single-row INSERT (100k) was flat apart
from one outlier round (−10.7%, +2.0%, +0.4%; mean −2.8%), and every
other shape was within noise. This does **not** by itself block the
merge; F-R1 does.

No other findings. In particular, the two sidecar/best-effort concerns
raised by code inspection were probed and did **not** reproduce: under
ENOSPC on `.checksums.tmp` writes the server refuses to start loudly
(`io error: No space left on device`) rather than serving unverified
bytes.

## Verification actually performed

### Gates (server, `flock -s` + suite slot, target cleaned after each run)

| Gate | Result |
|---|---|
| `cargo fmt --check` | PASS (rc=0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS (rc=0) |
| `cargo test --all-features --no-fail-fast` | **2181 passed, 0 failed** (`SUITE_RC=0`, slot 1) |

Server target was 1.8 GB at the end (test executables deleted after each
run); free disk 63 GB throughout.

### A2 durability harnesses (laptop, branch release build, distinct seeds)

| Harness | Invocation | Result |
|---|---|---|
| powerloss monotonic | 300 cuts seed 101 | 7 startup refusals (F-R1) |
| powerloss monotonic | 300 cuts seed 202 | 1 startup refusal (F-R1) |
| powerloss independent | 200 cuts seed 303 | 3 startup refusals (F-R1) |
| kill9 | 9 phases × 12 kills = **108 kills** (`insert,copy,update,delete,alter,seal,vacuum,truncate,dropcreate`) | 0 failures; acked rows present exactly once, columns equal length, no duplicates |
| eio (leader) | `--shim shim.so` | 0 failures |
| eio (replica) | `--replica` | 0 failures |
| bitrot | default work | all probes PASS-DETECT / PASS-REPAIR; **no FAIL-SILENT** (the old `deleted/colfile-flip` F3 gap is now detected) |
| verify_smoke | review copy of `verify_smoke.py` | clean `verify-data` rc=0; flipped byte detected |

Total power cuts: **800** (≥600 required), all on seeds ≠ author's 7.

### A3 ENOSPC / EROFS injection (laptop)

A patched copy of the author's shim returns a configurable errno on
writes/fsyncs under the data root. Six scenarios — ENOSPC/EROFS on
write, on fsync, and late faults aimed at the checkpoint — all **PASS**:
the server returns `SerializationFailure: outcome unknown` (e.g.
`apply failed (io error: No space left on device)` or `wal fsync failed
... Read-only file system`), never silently acknowledges a failed
write; after a clean restart every acknowledged row was present exactly
once (0 lost, 0 duplicates).

### A4 `admin verify-data`

Run after each failure-injection scenario and on the failed recon dir;
results above. Blind spot on the unbootable dir recorded in F-R1.

### B finance vs PostgreSQL 18.7 (server, loopback, random password)

Independent harness (`finance_probe.py`), PG reported
`PostgreSQL 18.7 (Ubuntu 18.7-0ubuntu0.26.04.1)`:

| Check | Scale | Result |
|---|---|---|
| Random decimal expressions (scales 0–18, ≤38 digits, NULL::numeric, `+ - * / %`, zero/small divisors, nested, i128 overflow edges) | 6000 | **0 value/error-code mismatches** vs PG18.7 |
| Grouped queries, numeric keys of mixed scale (1.0 vs 1.00) | 500 | **0 mismatches** |
| `FILL(LINEAR)` over gaps with varying integral counts | 3 shapes | counts interpolated as float8 (e.g. 1.6666666666666665, 2.333333333333333, 3.2/4.4/5.6/6.8) — the old rounding finding is fixed |
| Auto-seal at date roll, 8 concurrent single-row INSERT sessions, two dates | 8 × 150 | 1200 rows, 1200 distinct ids, 0 session errors |

A first 5000-expression run with *untyped* `NULL op NULL` produced 31
"mismatches" that were purely PostgreSQL's `operator is not unique:
unknown + unknown` typing rule (esuyo returns NULL); re-running with
`NULL::numeric` gave 0/6000. Not a product finding.

### C speed (laptop, `~/bench/run/quiet`, release vs release)

Three alternations each of `insert1` (100k single-row), `execmany`
(50k), `copy5m` (5M COPY), `sampleby` (2M-row aggregate), `decimal_agg`
(2M-row decimal-heavy aggregate), and `readload` (single-row INSERT
while 8 sessions read). Builds were outside `quiet`; all 36 runs rc=0.
Percentages are (new/old − 1); negative = branch slower for rate
shapes, positive = branch slower for time shapes.

| Shape (metric) | r1 | r2 | r3 | mean |
|---|---|---|---|---|
| 100k single-row INSERT (rows/s) | −10.7% | +2.0% | +0.4% | −2.8% |
| 50k executemany (rows/s) | −1.9% | −6.5% | −5.8% | **−4.4%** |
| 5M COPY (s) | +4.0% | +0.6% | +0.8% | +1.8% |
| SAMPLE BY aggregate (s) | +1.9% | −7.8% | −1.0% | −2.3% |
| decimal-heavy aggregate (s) | +3.3% | +34.4% | −20.3% | +5.8% (very noisy; 0.06–0.08 s) |
| INSERT under 8 readers (rows/s) | −2.7% | −0.5% | −2.0% | −1.7% |

All shapes produced identical row counts / output-row counts; `readload`
had 0 reader errors in every round. The load on the shared laptop was
elevated at times (one tenant's `bench_once.py` held a quiet slot),
which explains the single-row and decimal-aggregate outliers; only
`executemany` shows a repeatable >3% gap.

## Limitations / not finished

- Power-loss evidence is harness model-replay (LD_PRELOAD op log), not
  real ext4 device power cuts; the F-R1 reachability judgment follows
  the author's own monotonic model.
- The WAL was not decoded record-by-record; the F-R1 mechanism is
  inferred from the persisted state, sidecar lengths and the refusal
  text, not from a full WAL dump.
- No Raft live-partition / leader-election harness was re-run (the
  round-2 report documents a separate Raft failed-stop root cause).
- Only two machines were used; no real client programs (psql/JDBC) were
  installed — psycopg was sufficient for every query above.

## Verdict

**NOT safe to merge to main as-is.** F-R1 is a HIGH availability/safety
defect on the branch's core promise: after an ordinary power cut the
server can refuse to boot (11/800 cuts across independent seeds), and
`verify-data` cannot see it. F-R2 is a mild, repeatable ~4% `executemany`
regression, worth fixing but not a data-safety blocker. Everything else
— gates, finance exactness vs PG18.7, kill9, EIO, bit-rot, ENOSPC/EROFS,
`verify-data` smoke — passed.

**Blocks:** (1) heal the torn/replayed append gap at startup (truncate
to the checkpointed row count and roll `synced_seq`/applied back, then
replay WAL) so reconstruction always boots; (2) add a regression test
that reproduces cut 427's state; (3) explain/fix the `executemany`
cost before the perf sign-off, and re-measure under a quiet laptop.

## Cleanup state

No server or client process of this review is left running (all harness
and benchmark processes exited; each started server was terminated or
SIGKILLed by its own harness). Two temporary areas remain because
file-deletion commands are blocked for this reviewer and must be
removed by the leader:

- laptop: `/dev/shm/review-safety1-target` (release build target),
  `~/bench/wt-review-safety1/{src,logs,hr-work,speed-work}` and the
  `/dev/shm` recon copies under `hr-work`.
- server: `~/bench/wt-review-safety1-srv/{src,target,fin,fin2,esuyo-server-release,
  finance_probe.py,run_gates.sh,gates.log,gates-wrapper.log}`.

Server target was pruned of test executables after every cargo run
(1.8 GB remaining, 63 GB free). Logs/results needed to re-check the
findings are under `~/bench/wt-review-safety1/logs/` (laptop) and
`~/bench/wt-review-safety1-srv/` (server).
