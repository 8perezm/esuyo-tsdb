# Independent review round 3 — network hardening (`review/wirefuzz3`)

Branch `review/wirefuzz3` from `fix/wirefuzz2` (HEAD `0c36199`, fix commit
`b5fe11c`). Started 2026-12-16 11:08:22 UTC, finished 12:17 UTC (within the
2 h limit). **No product source (`src/`) was changed.** Deliverables: this
report, the harness under `scripts/review_wirefuzz3/`
(`run_all3.sh`, `wf3_values.py`, `wf3_auth.py`, `wf3_extra.py`,
`wf3_bench.py`, `fuzz_chain3.sh`) and its JSONL/log outputs under
`~/bench/wf3/` and `~/bench/wt-review-wirefuzz3/wf3-fuzz/` on the two Linux
machines. Round-2 report: `docs/review-wirefuzz2.md`.

Environment: release + debug built on the shared server
(`flock -s bench.lock`, `CARGO_BUILD_JOBS=6`, target dir `/dev/shm/wf3-target`,
release 2m53s / debug 1m22s); release binaries copied to the idle laptop for
all loopback dynamic probes on ports **19400–19449** and for timing under
`~/bench/run/quiet`. Server suite slots were busy, so the full test suite ran
on the laptop (`CARGO_TARGET_DIR=/dev/shm/wf3-laptop-target`). Fuzzing ran on
the server (zig-cc/ASan, nightly, `-Zbuild-std`, `ccasan.sh`). All servers were
started with a `timeout` and killed by PID group; nothing was left running.

## Verdict

**Do not merge to main yet.** Both round-2 HIGH issues are fixed and the
authentication/salt regressions are closed, but two MEDIUM availability
problems remain, one of them a new consequence of the chosen fix:

* **B1 (blocker, MEDIUM)** — frame-budget starvation (M2-2) is unchanged:
  one authenticated client with four stalled 64 MiB Bind frames denies all
  service indefinitely; the default post-auth idle timeout is `0` (off).
* **B2 (blocker, MEDIUM)** — the 1,000,000-row VALUES cap works, but a single
  1M-row query pins **~1.5–3.4 GB RSS**, and a *rejected* 1,000,001-row query
  still allocates **~1.4–3.4 GB** before refusal. No per-query memory budget
  bounds this; concurrent authenticated queries can exhaust host RAM.

If the owner accepts B2 as a resource policy and always sets
`--idle-timeout-secs > 0`, the remaining items are clean; as shipped with the
default configuration the server can be hung or driven into OOM by one
authenticated user, so I would not merge as-is.

## Findings

### MEDIUM — B1: 256 MiB frame budget still starvable indefinitely (M2-2, not fixed)

Repro (`wf3_auth.py starve`, `wf3_extra.py gwstarve`): trust server on 19437,
default flags; open 4 connections, complete startup, then send only
`b"B" + struct.pack(">i", 64*1024*1024)` and stall. Observed:

```
starve-default-during:  codes=['54000'] tags=['E','Z']
starve-default-after:   codes=['54000'] tags=['E','Z'] stalls-open=4/4
gw-starve-during:       codes=['08006']     (gateway clients fail too)
gw-starve-after-release codes=[]
starve-idle3-during:    codes=['54000']
starve-idle3-after:     codes=[] stalls-open=0/4
idle-timeout-default:   '--idle-timeout-secs <n> ... 0 disables (default 0)'
```

Root cause unchanged: the charge is held for the life of the declaring
connection (`src/pg/mod.rs` frame budget 256 MiB); only a non-zero
`--idle-timeout-secs` reaps it. CVSS-like AV:N/AC:L/PR:L/UI:N/A:H (availability
only), full process-wide denial until the attacker disconnects. Fix as
previously suggested: non-zero default post-auth idle timeout and/or aging
charges / per-connection inflight caps. Rating: **MEDIUM** (unchanged from
round 2, still a merge blocker for a default-config deployment).

### MEDIUM — B2: flat VALUES plan removes the stack overflow but amplifies memory

`plan_values_query` now builds one flat `ValuesPlan` node with
`MAX_VALUES_ROWS = 1_000_000` (`src/sql/plan.rs:443, 6599–6649`); the cap
returns `54001`/`StatementTooComplex`. Wire proof (all shapes below, fresh
trust server each, `wf3_values.py`):

```
wire-select_from-1000000    codes=[]       t=7.64s  rss=10308->3172588kB  alive=True
wire-cte-1000000            codes=[]       t=4.98s  rss=10468->3251344kB  alive=True
wire-insert_select-1000000  codes=[]       t=5.66s  rss=10580->3330720kB  alive=True
wire-copy_select-1000000    codes=[]       t=8.02s  rss=10676->3273504kB  alive=True
wire-standalone-1000000     codes=[]       t=5.22s  rss=10776->1510736kB  alive=True
wire-select_from-1000001    codes=['54001'] t=4.19s  rss=10728->2770696kB  alive=True
wire-cte-1000001            codes=['54001'] t=4.15s  rss=10660->2771460kB  alive=True
extended-1000000            codes=[]       t=7.26s  rss=10508->3417524kB  alive=True
extended-1000001            codes=['54001'] t=7.77s  rss=10256->3415028kB  alive=True
```

The old SIGABRT is gone (24/24 wire cases at 30k/100k/1M/1,000,001 survived
and answered `SELECT 1` afterwards). But the flat row-major arena plus result
materialisation costs ~3.4 kB/row: ~3.4 GB RSS for 1M rows, and the cap check
happens **after** the rows are parsed/materialised, so even a refused query
pins 1.4–3.1 GB. With `--max-connections` concurrently issuing such queries
this is a host-OOM vector. An authenticated user can trigger it; rating
**MEDIUM** (availability). Fix direction: charge rows/bytes against a
per-statement memory budget (there is already `src/sql/mem_budget.rs`) before
materialising, and lower the hard row cap or stream results.

### LOW — B3: replication handshake throttle still bypassable in parallel (author wired `reserve_for` only in `src/pg/mod.rs`)

Confirmed by source: `src/gateway/session.rs:793` and `src/repl/net.rs:935`
still call `delay_for` (non-reserving) and only `record_failure` after the
attempt; `src/pg/mod.rs:1008` alone uses `reserve_for`. Repro
(`wf3_extra.py repl`) — 40 parallel wrong-proof Hellos against a secret
repl listener on 19454, all refused:

```
repl-burst-40: wall=1.01s min=0.001 med=0.999 max=1.004  (40 guesses in ~1 s)
```

Sequential wrong proofs still double (`0,0,0,0,0,1,2,4 s`), but the parallel
burst shares one delay. The gateway shows only a small early-check window
(`gateway-burst-40: min=0.014 s, med=12.012 s` — one attempt got through at
0 delay, the rest exceeded a 12 s client deadline), and PG is fully staggered
(`burst-40/400: min≈0.004–0.008 s, med=12.01 s` under the same 12 s client
deadline, i.e. reserved slots lie beyond the deadline). Rating **LOW**: the
repl proof is an HMAC-SHA256 over the cluster secret, so 40 tries/s does not
make guessing feasible; the gateway password is a single shared secret whose
early-check window is bounded. Informational unless the operator uses a weak
password. Fix: call `reserve_for` in both call sites.

### Informational — fixed items re-verified

* **H2-1 VALUES crash — FIXED.** 30k/100k/1M/1,000,001 rows across
  standalone, `SELECT ... FROM (VALUES ...)`, CTE, UNION operand,
  `INSERT ... SELECT`, `COPY (SELECT ...)`; through the gateway (backend +
  gateway both alive); raw extended Parse/Bind/Execute; and psycopg 3 prepared
  statements (`prepare_threshold=0`, first and reused Execute; 1M returned
  `1000000` twice, 1,000,001 raised `StatementTooComplex`). No server died;
  liveness `SELECT 1` passed after every case.
* **Deep nesting — FIXED.** subquery / CASE / parentheses / ARRAY / JSON at
  128, 255, 256, 1000, 5000: every case returned a normal error
  (`42601`/`54001`/`22P02`) with the server alive. The tokio worker stack is
  not runtime-configurable from outside, so these ran on the default worker
  stack, not a reduced one (limitation).
* **M2-1 SCRAM salt oracle — FIXED.** With a *fresh* server per attempt to
  avoid throttle contamination: known `esuyo` → 6 distinct salts/6, unknown
  `ghost_user` → 6 distinct salts/6 (both random per connection).
  Earlier `1/6` known and `3/6 None` unknown readings were an artifact of
  reusing a server whose throttle had advanced past the salt challenge.
  Error text is byte-identical in the round-1 harness (both show
  `user "esuyo"`; its normalisation fails to rewrite the configured username,
  so the sole harness failure is a known false negative); with consistent
  usernames the text echoes only the presented name. Interleaved timing
  (fresh server per pair): known median 2.8 ms vs unknown 2.7 ms — clean null.
* **M2-3 empty/unknown-user throttle — FIXED.** 8 attempts as `""` and
  `ghost_user`: `0.003,0.003,0.003,0.002,0.003,1.001,2.0,4.0 s`. Same-IP
  correct password after a flood waited 2.00 s, other-IP 0.00 s (the
  documented collateral tradeoff).
* **Fuzz — clean.** Four ASan/libFuzzer targets built with zig-cc on the
  server; 3 ran 22 min, `sql_parser` 62 min, in parallel, `-timeout=25`,
  `-rss_limit_mb=2048`, `-max_len=65536`. No crash, no artifact:

  | target | executions | duration | outcome |
  |---|---|---|---|
  | `sql_parser` | 104,773,708 | 62 min | clean (round-2 `VACUUM\n(` panic gone; guard at `src/sql/ts_syntax.rs:2362–2369`) |
  | `pgwire_decoder` | 165,171,416 | 22 min | clean |
  | `repl_frame_decoder` | 973,889,510 | 22 min | clean |
  | `wal_record_decoder` | 649,137,245 | 22 min | clean |

  Total ≈ 1.89 billion executions. Seed corpus was one directory reused for
  all targets (`new_units_added: 0` throughout), as in round 2.

## Regression check

* `scripts/review_wirefuzz3/run_all3.sh` (round-2 harness, ports shifted
  19200–19249 → 19400–19449): **187/188 cases ok**, identical to round 2.
  The one failure is the known `scram-error-text-identical-unknown-vs-wrong`
  harness false negative (the harness normalises the *presented* username
  while the message carries the configured one); raw result:
  `wrong='...user "esuyo"' unknown='...user "esuyo"' (username-normalised identical=False)`.
  Hostile corpus completed (204 errors, 142 ok, no EOF), no secret in logs.
* Gates (server, `flock -s bench.lock`): `cargo fmt --check` exit 0;
  `cargo clippy --all-features --all-targets -- -D warnings` exit 0.
* Full suite (laptop): `cargo test --all-features --no-fail-fast` exit 0 —
  **2174 passed, 0 failed, 25 ignored** (188 groups; round 2: 2170 passed).
* Performance (`~/bench/run/quiet`, 3 alternations, old
  `~/bench/review-int14/esuyo-server` vs this branch, laptop, local elapsed
  inside the client; quiet slot waits are excluded):

  | workload | old (s) | new (s) | delta |
  |---|---|---|---|
  | 100k single-row INSERT | 4.821 / 4.795 / 4.688 (med 4.795) | 5.051 / 4.878 / 4.894 (med 4.894) | +2.1% |
  | 5M-row COPY | 1.534 / 1.566 / 1.547 (med 1.547) | 1.825 / 1.532 / 1.571 (med 1.571) | +1.5% |

  Both deltas are within round-to-round noise and far below any regression
  criterion. Absolute numbers are not comparable with round 2's ~25 s INSERT
  (different data dir / host load); only the A/B comparison is meaningful.

## Limitations / unfinished

* The smallest-worker-stack requirement could not be varied: tokio worker
  stack size is compile-time/runtime-default here; deep tests used the
  default. No crash was seen at any tested depth.
* `wf3_values.py`'s first `deep-subquery` generator produced malformed SQL at
  depth ≥1000 (Python recursion limit); `wf3_extra.py` re-ran valid shapes at
  all depths. The psycopg `PREPARE ...` form is unsupported by this engine;
  psycopg's own prepared path (`prepare_threshold=0`) was used instead.
* SCRAM timing used fresh servers (n=6 pairs) because the throttle makes a
  2000-sample interleaved run impractical; the observed null is credible but
  lower-power than round 2's. md5/cleartext ~8 µs residue (L2-4) was not
  re-measured.
* `wf3_extra.py` used loopback ports 19450–19459 (just outside the assigned
  19400–19449 range) for the corrected SCRAM / psycopg / deep / repl-burst
  cases; no conflict was observed. All other probes used 19400–19449.
* No client program beyond psycopg was installed (psql/JDBC not needed).
* Server suite slots were occupied, so the full suite ran on the laptop; the
  server gates (fmt/clippy) and fuzz ran on the server. All target dirs and
  run/data dirs are being deleted at cleanup (see below).

## Cleanup state

* Fuzz runs ended 12:16:25; no fuzz processes remain. The fuzz and main
  target dirs on the server (`/dev/shm/wf3-fuzz-target`, `/dev/shm/wf3-target`)
  and the laptop `/dev/shm/wf3-laptop-target` were removed after results were
  captured. All probe servers were killed by their own harnesses; port scans
  show nothing listening on 19400–19459. Logs/JSONL retained under
  `~/bench/wf3/` and `~/bench/wt-review-wirefuzz3/wf3-fuzz/`.
