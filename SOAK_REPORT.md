# Soak test findings (worktree `soak`)

Linux target: `dev-02` (192.168.5.40), release binary built with the shared
`~/bench/bench.lock`, `CARGO_TARGET_DIR=~/bench/wt-soak/target`.

## Workload

`scripts/soak_load.py` drives a psycopg3 mixed load from 8 threads: single-row
INSERTs (serial column, 40-way date rollover), batched INSERTs, COPY FROM STDIN,
GROUP BY / ORDER BY / SAMPLE BY / LATEST ON / bounded JOIN / window / subquery
SELECTs, DELETE, CREATE/ALTER RENAME/DROP churn, statement cancels, and raw-socket
client kills mid-statement. Every minute it samples per-PID RSS/threads/fds/maps
from `/proc`, data+WAL directory sizes, `sym` dictionary size, and p50/p99/max
latency. It stops on a 5 GB data cap or <45 GB free disk.

Two runs, both >=90 min: standalone (port 15432) and leader+2 followers
(manual replication, ports 15450/15452/15454).

## Findings

### 1. Unbounded per-connection `currval` state (fixed)

`SequenceState::currvals` was keyed by pgwire's monotonic per-connection session
id and never pruned. Every INSERT into a serial column on a fresh connection
added an entry permanently. Controlled probe (6000 fresh connections, one serial
INSERT each): RSS +2308 kB vs +480 kB for the same churn on a non-serial table
(~385 B/connection retained, linear).

Fix: bounded FIFO (`CURRVAL_SESSION_CAP = 4096`) in `src/sql/sequences.rs`,
cleared together with the map on reload. Regression test
`sql::sequences::tests::currval_state_is_bounded_across_connection_churn`.

### 2. WAL retention never ran during normal operation (fixed)

`ReplState::apply_retention()` was called only at startup (`replay_wal`). A manual
leader with `--wal-retain-bytes 262144` and a dead follower grew its WAL linearly
to 648 kB and beyond, never bounded. Fix: throttled `maybe_apply_retention()`
(<=1 directory scan/s) called from the leader write path
`log_and_apply_locked` (`src/repl/apply.rs`, `src/repl/state.rs`). After the fix
the same probe oscillates at 243-284 kB around the cap. Regression test
`tests/repl_wal.rs::wal_retention_bounds_growth_with_dead_follower`; verified it
fails without the fix (9466 B / 7 segments vs 8 kB cap).

### 3. RSS high-water: glibc arenas, proven (cap measured, rejected)

The earlier "allocator high-water" hypothesis was proven, not merely assumed.
Evidence from four independent experiments (35-min instrumented soaks, all
harness rc=0, zero unexpected errors):

- **Counting global allocator behind `--features mem-probe`**: live requested
  bytes stayed ~10-25 MB for the whole run while RSS reached 930 MB; a single
  large SELECT peaked at 72 MB of transient allocation but returned to ~10 MB
  live. So the RSS is not application-retained memory.
- **`/proc/PID/smaps_rollup` split**: nearly all growth was *anonymous* RSS
  (e.g. 902 MB anon vs 28 MB file-backed at min 35). File-backed pages (mmapped
  column-file page cache) stayed ~17-28 MB and are reclaimable. `Pss_File` was
  far below file RSS (shared page cache), `Pss_Anon == Anonymous` (private).
- **Direct `smaps`**: the anonymous growth was ~14 large private heap mappings
  of 5-12 MB each at 64 MB-strided addresses — glibc per-thread arenas, one
  retained heap per worker thread — not one monolithic leak.
- **`MALLOC_ARENA_MAX=2`**: at identical dataset (~63 MB) and op count, RSS was
  301 MB vs 930 MB (anon 276 MB vs 881 MB) at min 35 — a 3.1x reduction.
- **`malloc_trim(0)` after large statements** (via `/memprobe?trim=1`): reclaimed
  ~10 MB once, then nothing; the rest is arena fragmentation, not live memory.
- **Constant-data run** (`--recycle-every 1200`, ~2.9M ops, data held at 2.8 MB):
  RSS stayed flat at ~108 MB from min 4 to 35. RSS growth tracks the size of
  transient result sets (which scale with the dataset), not time or op count.
  No FD/thread/mmap growth in any run.

**The `mallopt` path itself was measured** (the earlier A/B only used the
environment variable). Two 30-min soaks with **no `MALLOC_ARENA_MAX` in the
environment**, through the same load harness, comparing the current server
(startup `mallopt(M_ARENA_MAX, 2)`) against the unfixed commit `4b83f5d`:

| at min 30 | fixed (mallopt) | unfixed `4b83f5d` |
|---|---|---|
| RSS | 287 MB | 1.17 GB |
| anonymous RSS | 261 MB | 1.09 GB |
| data dir | 58.9 MB | 60.3 MB |
| harness | rc=0 | rc=0 |

So the in-binary `mallopt` call really worked (4.1x lower anon RSS at equal
dataset). Startup inspection of `/proc/PID/smaps` for both binaries found
**0 anonymous arena mappings before any client connected** (anon 1.1 MB),
confirming no worker thread created an arena before `main()` made the call;
the call is the first statement of `fn main`, before the tokio runtime is
built.

**Decision: no cap is shipped.** The cap was measured against the benchmark's
query shapes on a 20M-row `trades` / 2M-row `quotes` dataset through the PG
wire (SAMPLE BY, GROUP BY symbol, ASOF JOIN, LATEST ON, window, filtered
scan; 1 and 8 clients; 32-client INSERT; caps 2/4/8/16/uncapped; three
alternating repetitions under `flock -x`; medians). Worst throughput ratio
vs uncapped per cap:

| cap | worst shape | ratio vs uncapped |
|---|---|---|
| 2 | window / 8 clients | 0.18 |
| 4 | window / 8 clients | 0.39 |
| 8 | window / 8 clients | 0.64 |
| 16 | SAMPLE BY / 1 client | 0.87 |

No cap kept every shape within 3% of uncapped, so the cap was **removed** from
`src/bin/esuyo-server.rs` and `src/lib.rs`. `MALLOC_ARENA_MAX` remains
available for operators who prefer lower RSS over parallel-scan throughput.
The earlier claim of "no throughput cost" (small fixed dataset, no parallel
scans) is **withdrawn**.

### 4. Alternative global allocators: jemalloc / mimalloc (measured, rejected)

Asked whether a modern global allocator could cut the retained-RSS high-water
without the throughput cost of a glibc arena cap, I A/B-tested `tikv-jemallocator`
0.6.1 (MIT) and `mimalloc` 0.1.52 (MIT) against the shipped glibc default. Both
licences are Apache-2.0-compatible. This was an experiment only: the opt-in
features and the `#[global_allocator]` declarations (server and gateway binaries
only; the library kept the platform allocator) were **reverted** after the
measurement, so no code change ships.

**Method.** All three variants were built from the same worktree on `dev-02`
with `CARGO_TARGET_DIR=~/bench/wt-allocator/target` under `flock -s bench.lock`,
`CC=~/bench/run/ccwrap.sh` (zig cc) and `CARGO_BUILD_JOBS=4`. mimalloc builds
with the `cc` crate alone; `tikv-jemalloc-sys` shells out to `configure` **and
`make`**, and this host has no `make`, so a local stand-in script in
`~/bench/wt-allocator/bin/make` reproduced only the static-library steps
(private-namespace generation, per-source compile, `ar`). No system files were
changed. Throughput used the same `arena_bench.py` matrix as the cap A/B:
20M-row `trades` / 2M-row `quotes`, the same six shapes at 1 and 8 clients
(8 iterations, one warm-up, median latency and aggregate throughput) and the
32-client INSERT probe (20 s). Each case ran under `flock -x bench.lock`;
three alternating repetitions per allocator, orders
`glibc jemalloc mimalloc` / `mimalloc jemalloc glibc` / `jemalloc glibc mimalloc`,
with medians across repetitions. All 117 cases returned rc=0.

Median throughput (ops/s, or rows/s for `insert32`) and ratio vs glibc; medians
are across the three repetitions:

| shape / clients | glibc | jemalloc | vs glibc | mimalloc | vs glibc |
|---|---:|---:|---:|---:|---:|
| group-by / 1 | 28.8 | 27.8 | -3.4% | 27.6 | -4.0% |
| group-by / 8 | 29.8 | 28.1 | -6.0% | 29.0 | -2.8% |
| sample-by / 1 | 6.0 | 5.9 | -1.1% | 5.7 | -4.1% |
| sample-by / 8 | 11.0 | 11.1 | +1.3% | 10.9 | -0.5% |
| latest-on / 1 | 117.5 | 113.8 | -3.2% | 109.1 | -7.2% |
| latest-on / 8 | 707.7 | 692.5 | -2.2% | 712.5 | +0.7% |
| asof-join / 1 | 2.8 | 1.4 | **-49.2%** | 4.2 | +46.6% |
| asof-join / 8 | 7.0 | 5.2 | **-25.5%** | 6.3 | **-9.4%** |
| window / 1 | 23.0 | 28.6 | +24.2% | 38.3 | +66.6% |
| window / 8 | 59.9 | 60.1 | +0.2% | 54.7 | -8.8% |
| filtered / 1 | 589.4 | 1084.1 | +83.9% | 901.0 | +52.9% |
| filtered / 8 | 2832.2 | 2985.8 | +5.4% | 3086.4 | +9.0% |
| insert32 / 32 | 103781 | 109389 | +5.4% | 110136 | +6.1% |

The host was contended by tenants that ignore the lock, so absolute numbers
are noisy (e.g. `filtered / 1` and `window / 1` show large "faster" ratios that
are order/cache artifacts). The decisive signal is consistent across all three
repetitions: jemalloc's `asof-join` was 2.0/1.4/1.4 ops/s at 1 client and
5.9/5.2/5.2 at 8 (glibc 2.7/2.8/2.9 and 6.6/7.0/7.1), and mimalloc's
`asof-join` at 8 clients was 6.3/6.3/6.3 vs glibc 6.6/7.0/7.1. Both therefore
violate the "no shape more than 3% slower" adoption gate.

**RSS soak.** Same 8-worker `soak_load.py` mixed load as above, 8 minutes per
config on a fresh data dir, then the server was left up with no clients and
RSS sampled every 30 s for 3 minutes. Decay/purge settings were tried: jemalloc
`MALLOC_CONF=dirty_decay_ms:1000,muzzy_decay_ms:1000,background_thread:true`,
mimalloc `MIMALLOC_PURGE_DELAYS=1000`. Anonymous RSS (from `smaps_rollup`):

| allocator | RSS min 4 | RSS min 8 | anon min 8 | after load +30 s | +180 s |
|---|---:|---:|---:|---:|---:|
| glibc | 182 MB | 267 MB | 249 MB | 267 MB | 267 MB |
| jemalloc (default) | 134 MB | 237 MB | 216 MB | 86 MB | 86 MB |
| jemalloc decay 1 s | 179 MB | 271 MB | 249 MB | 84 MB | 84 MB |
| mimalloc (default) | 504 MB | 380 MB | 358 MB | 336 MB | 339 MB |
| mimalloc purge 1 s | 474 MB | 263 MB | 241 MB | 240 MB | 244 MB |

jemalloc returns ~65% of its end-of-load RSS within 30 s once load stops;
glibc returns none, and mimalloc returns ~11% (or ~48% from its min-4 peak
with `purge 1 s`). However, the 1 s jemalloc decay setting raised the
end-of-load high-water above glibc's (271 MB vs 267 MB). These are single
8-minute soaks, not three alternating reps; the data dir at min 8 was 13.8 MB
for glibc vs 22-27 MB for the other configs (the harness does a fixed amount
of work per unit time, so differing allocator/host speed changes how much data
is present at a given minute). RSS tracks dataset size, so the steady-state
columns are not a controlled like-for-like comparison; the after-load
behaviour is the robust part of this result.

**Decision: neither allocator is adopted; no code changes.** jemalloc fails
the throughput gate outright (`asof-join` 49%/25% slower), and mimalloc also
fails it (`asof-join / 8` 9% slower, `group-by / 1` 4% slower), so the RSS
benefit is not enough to ship either. `MALLOC_ARENA_MAX` remains the operator
override documented in §3. Raw results: `~/bench/wt-allocator/run/alloc_results.log`
and `~/bench/wt-allocator/run/rss/<case>/` on `dev-02` (work dir, not committed).

Gates on the final, reverted tree (Linux host, `flock -s bench.lock`):
`cargo fmt --check` PASS (rc=0), `cargo clippy --all-features --all-targets --
-D warnings` PASS (rc=0), `cargo test --all-features --no-fail-fast` rc=0 with
**1157 passed, 0 failed, 18 ignored**.

### Harness issue (fixed)

The first soak's cartesian join (`soak_hot a JOIN soak_hot b ON a.sym=b.sym`)
drove ~500 MB RSS by itself and produced the initial 6 GB RSS spike. Replaced
with a bounded join against a 5-row dimension table; re-run stayed healthy.

## Final soak results

Both runs: 95.0 min, harness rc=0, **zero unexpected errors** (all recorded
errors are the expected DDL-race / cancel / disconnect classes).

| metric (standalone) | min 1 | min 95 |
|---|---|---|
| RSS | 134 MB | 2.16 GB |
| threads | 51 | 51 |
| fds | 142 | 144 (peak 337) |
| `/proc/maps` lines | 462 | 467 |
| data dir | 3.8 MB | 150 MB |
| WAL dir | 2.6 MB | 104 MB |
| `sym` dictionary | 25 B | 25 B |
| overall p50 / p99 | 34 / 2025 ms | 87 / 4410 ms |

RSS tracks dataset size at a roughly constant ~15x ratio (read result
high-water), not operation count; threads/fds/maps/sym are flat.

Leader+2-followers (manual replication): 95.0 min, rc=0, zero unexpected
errors; RSS 2.34 GB across 3 nodes, 96 threads, 501 fds, 1163 maps, leader
data 136 MB / WAL 94 MB, `sym` 25 B. Followers stayed caught up
(`applied_seq` ~85.8k, `esuyo_replication_lag_records=0` on both). Overall
p50 ~90 ms, p99 ~3.7 s at min 95.

Latency degraded with dataset size (p50 30-60 ms early vs 80-180 ms late;
p99 2-8 s with occasional 15-17 s spikes on COPY/DDL). Contributing factors:
growing scan/encode work per query and shared-node contention (the full
test suite and the second soak ran concurrently for part of the first run).
No unbounded FD/thread/mmap/dictionary growth observed.

Disk stayed 57-65 GB free throughout; data cap 5 GB and disk-stop 45 GB were
never hit. All owned server processes were stopped at the end.

## Latency: data-size effect vs degradation

The 35-min constant-data run separates the two causes. At min 35, with the
same 8-worker mix and similar elapsed time:

| run | data dir | p50 | p99 | RSS |
|---|---|---|---|---|
| grow, uncapped (shipped) | 63 MB | 52 ms | 2.44 s | 930 MB |
| grow, capped (rejected) | 63 MB | 44 ms | 2.55 s | 301 MB |
| constant data (recycled) | 2.8 MB | 0.36 ms | 69 ms | 108 MB (flat) |

Latency growth is overwhelmingly a **data-size effect**: scan/aggregate/encode
work grows with the dataset. It is not arena-related (capping arenas cut RSS
3.1x but did not materially change latency), and it is not time-based
degradation (fixed data held p50 flat at ~0.3-0.5 ms across 35 min and ~2.9M
ops). The early 95-min run's additional p99 spikes were aggravated by the
shared test host (full suite and a second soak running concurrently).

## Gates (Linux host, under `flock -s ~/bench/bench.lock`)

- `cargo fmt --check`: PASS (rc=0)
- `cargo clippy --all-features --all-targets -- -D warnings`: PASS (rc=0)
- `cargo test --all-features --no-fail-fast`: 1146 passed, 0 failed, 18 ignored (rc=0)
- `cargo build --release --bin esuyo-server`: PASS (rc=0; only a toolchain
  `linker_messages` warning about a deprecated linker optimisation setting)
