# Independent review of SQL fuzz fix round 3 (`review/fuzz-sql3`)

Date: 2026-12-16 (UTC). Reviewer model: Hy4. Review-only: no `src/` was edited in
the worktree. Harness scripts added under `scripts/review_fuzz_sql3/`.

Machines: builds/gates/full suites/campaigns on `miguel@192.168.5.40` (server,
`~/bench/wt-review-fuzz-sql3-srv/src`); timing on `agent@192.168.5.56` (laptop,
`~/bench/wt-review-fuzz-sql3/src`, `CARGO_TARGET_DIR=/dev/shm/wt-review-fuzz-sql3-target`).
PostgreSQL 18.7 oracle user-space on the server, loopback port **19810**; esuyo
probes on 19812–19816; timing on 19820–19822. All builds/tests used the leader's
`flock` + suite-slot rules; timing used `~/bench/run/quiet`.

## 1. Gates

| Gate | Result |
|---|---|
| `cargo fmt --check` | **clean** (rc 0) |
| `cargo clippy --all-features --all-targets -- -D warnings` | **clean** (rc 0) |
| Full `cargo test --all-features --no-fail-fast`, run 1 (server, slot 1) | rc 101: **2207 passed / 1 failed / 25 ignored** (188 result lines) |
| Full `cargo test --all-features --no-fail-fast`, run 2 (server, slot 1) | rc 101: **2207 passed / 1 failed / 25 ignored** (188 result lines) |

Every failing test, by name, with PG irrelevant (these are Rust unit/integration tests):

- Run 1: `replay_end_checkpoint_does_not_synced_past_queued_seal_record`
  (`tests/repl_apply.rs:722`, panic `tb seal must still be unpublished at the pause`).
- Run 2: `server_tests::snapshot_carries_index_definitions`
  (`tests/indexes.rs:1551`, panic `create snapshot: Io(Os { code: 2, kind: NotFound, ... })`).

**Flaky vs deterministic:** both failures are **flaky**. The run-1 test passed in
run 2; run 2 failed on a different test. Isolated re-runs of
`replay_end_checkpoint_does_not_synced_past_queued_seal_record` (5×, `--exact`)
gave **3 pass / 2 fail**, ~30 s each — a timing race, not a deterministic
regression from this fix. Neither failure touches the float/window/NaN code.
Nevertheless the required gate ("full suite green in one run") is **not met** in
either run, matching the author's own report.

Test executables under `<target>/debug/build/esuyo-tsdb/*/out/` were deleted after
each run. The first laptop TEST2 attempt was aborted when the leader reported
`/dev/shm` at 96%; my target was trimmed from 15 GB to 2.9 GB and the run was moved
to a server suite slot.

## 2. Speed (blocking item)

Laptop, `~/bench/run/quiet`, **5 alternations** new/old (10 runs, 120 timed
shapes). A = this tree
`/dev/shm/wt-review-fuzz-sql3-target/release/esuyo-server`; B = old release
`~/bench/review-int14/esuyo-server`. Fresh `:memory:` tables per run (1M / 5M /
50M rows, bulk COPY). Values are seconds, median of 5; `pct = (A/B-1)*100`.

| Shape | old median | new median | pct | >3%? |
|---|---:|---:|---:|---|
| LIKE scan (1M) | 0.5414 | 0.5416 | +0.0% | no |
| 100k single-row INSERT | 4.9516 | 4.9739 | +0.5% | no |
| `agg5m` count/sum/avg (5M) | 0.0070 | 0.0065 | −7.1% | no |
| 5M-row COPY | 1.2760 | 1.3215 | **+3.6%** | **yes** (small abs; likely noise) |
| **window** `avg(v) OVER (ORDER BY id ROWS 10 PRECEDING…)`, 1M, fetch 200k | 0.0709 | 0.0811 | **+14.4%** | **yes (blocking)** |
| window2 `sum(v) OVER (ROWS 2 PRECEDING..2 FOLLOWING)` | 0.1000 | 0.1143 | **+14.3%** | **yes** |
| `agg50m` sum/avg/min/max (50M floats) | 0.0585 | 0.0610 | **+4.3%** | **yes** (small abs) |
| GROUP BY float keys (1M, 1000 keys) | 0.0098 | 0.0106 | **+8.2%** | **yes** (small abs) |
| SAMPLE BY 1h (1M) | 0.0108 | 0.0107 | −0.9% | no |
| ASOF JOIN (1M × 100k) | 0.0736 | 0.0697 | −5.3% | no |
| LATEST ON (1M) | 0.0684 | 0.0692 | +1.2% | no |
| ORDER BY float (1M, LIMIT 10) | 0.0149 | 0.0151 | +1.3% | no |

**The window regression is real and worse than the author's claimed 11%: +14.4%
(fetch 200k) and +14.3% (frame 2..2), far above the 3% limit.** The other
>3% shapes have sub-10 ms absolute times or ~1 s COPY and are within run-to-run
noise; the window shape is the blocker.

### Cause (manual timing probe in a scratch copy — no worktree source edited)

`perf` is unusable in user space here (`No supported events found`) and valgrind
is absent, so I compiled `src/sql/compensated.rs` standalone into
`~/bench/scratch3/micro` (`rustc -O --edition 2021`, 5M finite f64 elements) and
timed the exact operations the window kernel performs:

```
plain_add      1.401 ns/elem
push_finite    5.600 ns/elem     (CompensatedSum::push_finite)
push_masked    5.554 ns/elem     (CompensatedSum::push, single exponent mask)
slide_comp     9.199 ns/elem     (push + remove + total per row)
slide_plain    2.697 ns/elem
nan_mask_test  1.188 ns/elem     (the escaped-NaN bit test alone)
```

The NaN-sentinel bit test is cheap (~1.2 ns); the cost is the three-tier
Neumaier compensation: `two_sum` (`src/sql/compensated.rs:60`), `carry`
(`:80`), and `push_finite` (`:139-155`, two `two_sum`s + `corr2 += f` per value),
called per element by the sliding ROWS kernel in `src/sql/exec.rs:29119`
(`acc.push`), `:29125` (`acc.remove`) and `:29130` (`acc.total`) — and by the
generic kernel at `exec.rs:28730/28738/28746`. Sliding is 9.2 ns/elem vs 2.7 ns
plain (3.4×); with ~20 compensated ops per output row over 200k rows this is
~11 ms extra, matching the ~10 ms measured window regression.

**Concrete fix:** add a plain-f64 fast lane for finite-only frames — keep raw
`sum`/`cnt` locals plus a single `non_finite` flag set only when the exponent
mask test (`compensated.rs:123`) or overflow fires, and run the compensated path
only for those rare frames. That restores ~2.7 ns/elem sliding while keeping PG
NaN/Inf semantics. The `from_parts` hook (`compensated.rs:244`) is already the
intended re-entry point, but `push_finite` still pays two `two_sum`s per element.

## 3. Correctness vs PostgreSQL 18.7

### Seeded campaigns (same generator/seeds as round 2)

| Run | Queries | A | B | C | D | CRASH | OK | KNOWN | raw-only | binary-only |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| seeds 0–449 | 44,775 | **737** | **203** | 0 | 11 | 0 | 35,225 | 8,910 | 11 | 0 |
| seeds 450–749 (fresh) | 29,829 | **480** | **144** | 0 | 6 | 0 | 23,472 | 5,933 | 6 | 0 |

**These counts are essentially identical to round 2** (round 2: 737/203/0/17
and 481/144/0/5). None of the round-3 correctness work reduced the differential
mismatch count: the mavg/window NaN→NULL buckets are unchanged (525 and 100 on
0–449; 349 and 61 on 450–749).

### Status of round-2 findings F1–F5 (hand-written probes, `probes3.py` / `probes3b.py`)

- **F1 `EXCLUDE NO OTHERS` — FIXED.** Inline ROWS/RANGE/GROUPS with all four
  EXCLUDE options and named windows parse and match PG (no 42601).
- **F2 stddev/var over NaN input — FIXED.** `stddev_samp/pop`, `var_samp/pop`,
  `variance` over NaN, ±Inf, 1e200, mixed signs and n=0/1/2 all matched PG.
- **F3 variance overflow — FIXED.** `stddev_samp(1e308,-1e308,0.1)` → 22003 on
  both.
- **F4 `SAMPLE BY timestamptz` — FIXED.** OID 1184 with correct instant;
  timestamp and `FILL(NULL)` variants match PG's `date_bin` translation.
  (`SAMPLE BY` on a DATE column is unsupported by esuyo — no designated
  timestamp — reported as a difference, not a regression.)
- **F5 signed zero — FIXED.** `0.1::float8 * -0.0` raw text matches.

### Every distinct mismatch class, with minimal repro and PG result

| Fam | Class | Occurrences (0–449 / 450–749) | Minimal repro | PG → esuyo |
|---|---|---:|---|---|
| A | `extension/mavg` NaN→NULL | 525 / 349 | `SELECT id, mavg(f8,2) OVER w FROM t WINDOW w AS (ORDER BY id) ORDER BY id` on ±Inf column | PG `nan` at the mixed frame; ES `NULL` |
| A | `window` win0/win1 NaN→NULL | 100 / 61 | see F-1 below | PG `nan`; ES `NULL` |
| A | `expr` real widening | 67 / 27 | `SELECT coalesce(f4,1.5) FROM t` where `f4=0.1::real` | PG `0.1`; ES `0.10000000149011612` |
| A | `func/str` Unicode | 45 / 43 | `SELECT upper('CAFé ☃')` | PG `CAFé ☃`; ES `CAFÉ ☃` (documented) |
| B | `error/dateoverflow` | 197 / 136 | `SELECT date '2262-04-11' + interval '10 days'` | PG `2262-04-21`; ES `22003` |
| B | `case/where` eager overflow | ~6 / ~9 | CASE dead arm with `INT_MIN-1` | PG skips row; ES `22003` |
| C | — | 0 / 0 | — | — |
| D | last-ulp float text | 11 / 6 | `avg(f8)` text `…73336` vs `…73333` | formatting only |

### New finding F-1 — HIGH, wrong answer: computed NaN from a table window is still NULL (residual 1 NOT fixed)

```sql
CREATE TABLE t(id int, b int, ts timestamp, f8 DOUBLE PRECISION);
INSERT INTO t VALUES (1,1,'2024-01-01','Infinity'),(2,1,'2024-01-02','-Infinity'),
                     (3,1,'2024-01-03',1.0),(4,1,'2024-01-04',2.0);
SELECT id, avg(f8) OVER (ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) a
FROM t ORDER BY id;
-- PG: (1,nan) (2,-inf) (3,1.5) (4,2.0)
-- ES: (1,NULL) (2,-inf) (3,1.5) (4,2.0)
```

`GROUPS` frames and `PARTITION BY b ORDER BY ts,id` show the same. The NaN is
*computed by the aggregate* from ±Inf (no NaN is stored — `gen.py` deliberately
omits stored NaN), so this is the round-2 residual 1 that round 3 claims to fix.
Key observations: the same query over a `VALUES`-derived relation returns `nan`
correctly, and wrapping the table window in a subquery
(`SELECT id,d FROM (SELECT id, avg(f8) OVER (...) d FROM t) q`) also returns
`nan`. Source reason: the identity-order fast path in `exec.rs:28925-29199`
writes output with `rel_float_store` (escaping) and is used for single-key,
already-ordered inputs; it **declines** for two-key `ORDER BY` (`exec.rs:28815`),
GROUPS and EXCLUDE (`:28864`). The generic path loses the escape before final
materialisation. Fix: route every window output through `rel_float_store` in the
generic `run_parallel` sink path and re-verify `WVal::F` NaN payloads
(`exec.rs:27905`, `:29438` already call it — the loss is in the path between the
kernel `emit` and these sinks for multi-key/GROUPS frames).

### New finding F-2 — MED/LOW, wrong answer: NaN ordering in a relation CASE

```sql
SELECT CASE WHEN x > 0 THEN 'pos' ELSE 'other' END
FROM (VALUES ('NaN'::float8),(1.0::float8)) v(x);
-- PG: pos, pos      ES: other, pos
```
Same with `x = 'Infinity'::float8*0.0`. Direct `SELECT 'NaN'::float8 > 0.0`
matches (both true), so the divergence is in the relation/vector comparison
path, which uses IEEE `NaN > 0 = false` whereas PG sorts NaN greatest. Also
visible in `ORDER BY x DESC` comparisons. Not in round 2's residual list.

### Other verified semantics

- Sliding frame recovery after a computed NaN leaves the frame: PASS.
- `NaN` vs `NULL` in `IS NULL`, `COALESCE`, `min/max`, `GROUP BY`, `DISTINCT`,
  `ORDER BY`, joins on float keys, and `sum` inside a frame: PASS for
  literal/computed NaN; stored NaN follows the accepted NULL rule (below).
- `mavg` is an esuyo extension absent from PG; counted as wrong answer by the
  harness's PG translation because of F-1, not because of its own definition.

## 4. Stored NaN / crash safety

`crash3.py`: created a disk table, INSERTed `'NaN'::float8` and COPYed `NaN`,
SELECTed (`id, v, v IS NULL`), `kill -9`'d the server, restarted on the same data
dir (WAL replay), and re-SELECTed. Result:

```
BEFORE == AFTER : CONSISTENT True
STORED_NAN_IS_NULL [True]     (INSERT and COPY paths)
CRASH3_RC=0
```

Both ±Inf survived as infinities. The escaped sentinel never reaches storage,
so crash/recovery is consistent for the tested paths. **Replica propagation was
not tested** (see limitations).

## 5. Verdict

**Do not merge to `main`.** Blocking:

1. **Speed (MED):** window aggregates are **+14.4%** vs the old release (limit
   3%), reproducible over 5 alternations; cause located in the per-element
   compensated sum (function/line and fix in §2).
2. **F-1 (HIGH, wrong answer):** computed NaN in table-sourced window aggregates
   still becomes NULL — the single largest round-2 wrong-answer surface
   (~625 campaign cases) is unchanged; the campaign counts are byte-for-byte
   the same as round 2.
3. **Gates:** neither full-suite run was green (one flaky failure each, different
   test names). The flakiness is not caused by this fix, but the gate as stated
   is not satisfied.

F1–F5 from round 2 are genuinely fixed on my probes; C=0 and no crashes in
74,604 query pairs remain true. Once the window kernel is sped up and F-1 is
actually fixed (with a campaign count showing the A bucket drop), the residual
date-overflow / Unicode / real-widening items can be accepted in writing as
before.

## 6. Cleanup, limitations, what was not done

- PostgreSQL oracle and all esuyo probe/timing servers were stopped; only my own
  PIDs were signalled. Ports 19810–19822 are free. Cleanup complete: server
  `src/target`, `pgdata`, `pgsock`, `campdata`, `crashdata` and `~/bench/scratch3`
  were deleted (server workdir now 30 MB, 70 GB free); the laptop
  `/dev/shm/wt-review-fuzz-sql3-target` was deleted (tmpfs now 16 GB free). Test
  executables under `*/out/*` were deleted after every test run; the laptop
  target was trimmed from 15 GB to 2.9 GB before the final removal. Remaining
  files are the harness scripts under `scripts/review_fuzz_sql3/` and the logs
  in the two bench workdirs.
- **Not done:** replica/WAL-shipped copy of stored NaN (no cluster harness was
  available in the time budget); the 2,000-statement random-SQL diff and the
  188-probe wire harness (explicitly not needed per the task); `FILL(PREV/LINEAR)`
  and `WINDOW JOIN` (no PG translation, cannot be certified).
- `perf` (paranoid restriction) and valgrind were unavailable; the speed cause
  was localised with a standalone `std::time` microbenchmark of the real kernel
  code instead. No scratch copy of the full product source was modified.
- The first laptop full-suite attempt was aborted to respect the leader's
  `/dev/shm` rule and was rerun on the server; that attempt produced no result
  and is not counted among the two full runs above.
