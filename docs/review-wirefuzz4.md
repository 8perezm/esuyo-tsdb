# Independent verification review round 4 — network hardening (`review/wirefuzz4`)

Branch `review/wirefuzz4` (= `fix/wirefuzz3` merged with `main`, HEAD `607089c`,
fix commit `3bfa47e`). **No product source (`src/`) or existing test was changed
by this review.** Deliverables: this report and the independent harness under
`scripts/review_wirefuzz4/` (`wf4.py`, `wf4_deep.py`, `wf4_bench.py`,
`run_all4.sh`). Round-3 report: `docs/review-wirefuzz3.md`.

Started 2026-12-16 13:53 UTC. All dynamic probes used loopback ports
19750–19799, self-started servers with explicit `timeout`, and killed only
their own PID groups. Release binaries were built on the laptop
(`CARGO_TARGET_DIR=/dev/shm/wf4-target`, 2m56s); dynamic probes and timing ran
there. The full suites and fuzzing ran on the shared server (suite slots and
`bench.lock`, `CARGO_BUILD_JOBS=6`, `RUST_TEST_THREADS=6`,
`CARGO_TARGET_DIR=/dev/shm/wf4-srv-target` / `/dev/shm/wf4-fuzz-target`).
Nothing was left running and all target/data dirs were removed at cleanup.

## Verdict

**Do not merge to main yet.** Two of the three round-3 blockers are fixed:
B1 (frame-budget starvation) is closed on all three listeners with the
reserve + per-connection cap + per-frame deadline, and the over-cap VALUES
pre-parse refusal (B2) now happens before allocation. But:

* **B3 is NOT fixed and is materially worse** (NEW finding, **MEDIUM/HIGH**):
  `reserve_for` closes the parallel-burst race but queues *every* attempt —
  including a correct-password login — behind an accumulating, effectively
  unbounded `next_allowed`. A burst of 40 wrong logins made three legitimate
  same-IP correct-password logins all time out at 90 s (round 3: ≤16 s). The
  same mechanism lets a remote attacker targeting a *username* from any IP
  queue ~2 s × N of delay for that user, contradicting the documented
  "never grows past `user_max_delay`" lockout-safety property.
* **B2 memory is still unbounded in practice** (NEW finding, **MEDIUM**): with
  `--query-memory-limit-bytes 1048576`, a 1,000,000-row VALUES query still
  grew to **3.3 GB RSS** before failing with `53200`. The charge covers the
  flat plan/result arrays (~96 MB charged) but not the parser AST (~3 GB),
  which is the dominant allocation. Two concurrent 1M queries peaked at
  6.6 GB; ~10–20 concurrent queries can OOM the 61 GB benchmark server.

B1 is clean and the regression gates are green; the two items above are merge
blockers.

## Findings

### MEDIUM/HIGH — B3 regression: `reserve_for` turns the burst fix into a legitimate-user lockout

Repro (`wf4.py b3`, PG 19770 / gateway 19773, `--auth scram`, correct password
`WireFuzzPW!42`): 40 (and 400) wrong-password attempts, staggered over 4 s
(20 s for 400), while three correct-password logins from the *same IP* run
concurrently:

```
b3-pg-burst-40:   wall=273.8s min=0.00 med=25.02 max=25.03 legit_same_ip_worst=90.09s legit_all_ok=False legit=[90.09,90.09,90.09]
b3-pg-burst-400:  wall=275.0s min=0.01 med=25.02 max=25.03 legit_same_ip_worst=90.09s legit_all_ok=False legit=[90.09,90.09,90.09]
b3-gw-burst-40:   wall=273.8s min=0.00 med=25.02 max=25.03 legit_same_ip_worst=90.09s legit_all_ok=False legit=[90.09,90.08,90.09]
```

Every legitimate login hit the 90 s client deadline (it would eventually
succeed only after the attacker's queued slots drain — at most ~17 min with
the default 30 s IP cap: 5 free attempts, then 1+2+4+8+16+30×34 ≈ 1050 s).
Attack attempts themselves were correctly staggered (only the first few were
refused before the 25 s client timeout; the rest sat in reserved slots), so
the *burst* fix works — the collateral damage is the regression.

Root cause (`src/auth_throttle.rs:163–205`): `reserve_for` increments `fails`
and sets `st.next_allowed = slot + d` for **every** caller, where `slot` is the
already-queued `next_allowed`. With N concurrent attempts this accumulates
N × backoff instead of one shared slot (that was the point of the fix), but
a correct-password login also calls `reserve_for` *before* authentication
(`src/pg/mod.rs:1008`, `src/gateway/session.rs:793`, `src/repl/net.rs:983`) and
therefore waits behind the attacker's entire queue. `record_success` can only
reset the counters *after* the wait, too late. The `by_user` state is also
accumulated with `user_max_delay` per reservation (2 s × N), so attacker and
victim need not share an IP — an attacker can target a username from anywhere
and make that user's logins queue behind ~80 s of reserved slots for a
40-attempt burst.

CVSS-like AV:N/AC:L/PR:N/UI:N/A:H (remote availability of a named account);
rating **MEDIUM/HIGH**. Fix direction: do not reserve/consume a slot for an
attempt that may succeed (validate credentials first, or give valid
credentials a fast path); cap the *aggregate* queued delay (not just per-slot
backoff) at the documented 30 s IP / 2 s user bounds; reset the queue on a
successful login from that IP/user before queuing new attempts. A short
follow-up probe for the replication handshake and the 400-gateway case was
cut off by the 900 s harness timeout; the mechanism is shared by all three
call sites (same `AuthThrottle::reserve_for`).

### MEDIUM — B2: per-query memory charge does not cover the parser AST; 1M rows still allocate ~3.3 GB before refusal

The pre-parse token scan (`src/sql/pg_compat.rs:5541+`) and the 54001 cap work
exactly as claimed, and a small query budget does yield 53200. But the
"charged to the per-query memory limit" fix only charges the *compact flat
plan* (`cell_count × (size_of::<Value>()+size_of::<Option<Box<Expr>>>())`
≈ 40 MB for 1M rows) and the result rows (≈ 56 MB). The `Vec<Vec<Expr>>`
parser AST — the dominant ~3 GB allocation — is built before and coexists
with that plan and is never charged.

Repro (`wf4_deep.py`, fresh `:memory:` server,
`--query-memory-limit-bytes 1048576`, 1M-row `WITH v(a) AS (VALUES …) SELECT
count(*) FROM v`):

```
tiny-budget-1m: codes=['53200'] t=6.2s rss=10600->3317652kB peak=3317652kB
```

So "fails with 53200" is true, but it fails **after** allocating 3.3 GB.
Default limits are also far too loose to save a host: `default_query_limit()`
= half of physical RAM and `default_total_limit()` = 3/4 of RAM
(`src/sql/mem_budget.rs:33–42`); on this 61 GB host a single 1M query charges
only ~96 MB of its 3.3 GB, so ~45 GB of *charged* concurrent queries can pin
far more real memory.

Wire shape matrix (fresh server per case, `wf4.py b2`; RSS is VmRSS before→after
and VmHWM peak):

```
b2-new-select-100000        t=0.76s rss=10564->333180kB  peak=354488kB
b2-new-select-1000000       t=7.79s rss=10608->2871756kB peak=3317260kB
b2-new-cte-1000000          t=4.91s rss=10656->2872400kB peak=3318056kB
b2-new-union-1000000        t=3.19s rss=10424->1761980kB peak=2119564kB
b2-new-insert_select-1000000 t=5.41s rss=10540->3088984kB peak=3486796kB
b2-new-copy-1000000         t=9.06s rss=10188->3261748kB peak=3727648kB
b2-new-extended-1000000     t=8.13s rss=10148->3417592kB peak=3805588kB
b2-new-select-1000000 (gateway) t=8.66s gw_rss=4144->35796kB; backend_peak=3318004kB
b2-refuse-1000001-rss       codes=['54001'] t=0.18s rss=10612->25848kB delta=15236kB (<100 MB)
b2-memlimit-53200           codes=['53200']
b2-concurrent-2x1m          wall=6.2s rss=10876->6610112kB both completed, alive=True
```

The gateway proxy itself stays at ~36 MB; the backend bears the ~3.3 GB.
Two concurrent 1M queries peaked at **6.6 GB** on this host — matching the
author's ~2.9 GB each. That alone cannot take down the 61 GB benchmark
server, but 10–20 concurrent authenticated queries can; the charge/total
limits do not bound it. Sensible policy: charge the AST rows before building
them (≈3.3 kB/row, i.e. ~330 MB per 1M rows) against a default per-query
cap of ~1 GB and a process total of ~4–8 GB, or lower the hard row cap
(e.g. 100k) unless results are streamed; then a 1M query would be refused at
~300 MB instead of 3.3 GB.

CVSS-like AV:N/AC:L/PR:L/UI:N/A:H (authenticated user, host availability);
rating **MEDIUM** (blocker).

### Informational — B1: starvation fix verified; residual caveats

All 16 independent B1 probes passed (`wf4.py b1`):

```
b1-pg-default-fifth-during      codes=[]                     (5th client works during 4×64MiB stall)
b1-pg-deadline3-fifth-during    codes=[]
b1-pg-deadline3-after           codes=[] stalls-open=0/4 t=4.5s   (deadline reaps, budget free)
b1-pg-midheader-fifth-during    codes=[]                     (stall inside header: no charge)
b1-pg-midheader-4s-open         stalls-open=4/4              (no frame declared -> no deadline)
b1-pg-260x1m-small-fifth        codes=[]                     (small frame reserve protects 5th)
b1-pg-260x1m-large-refused      new 1MiB declare -> 54000    (global large-frame limit)
b1-slowloris-1byte-20s          closed_at=5.0s               (5 s deadline)
b1-slow-honest-25s              not closed early, server alive
b1-slow-honest-40s              closed_early=True closed_at=31.5s (30 s default deadline)
b1-gw-before/fifth-during/after codes=[] stalls-open=0/4
b1-repl-stalled-body-closed     closed_at=3.0s
```

Idle connections (no frame in progress) are unaffected by the mid-frame
deadline; a 3 s deadline plus 4 s idle left the 4 mid-header stalls open but
they held **no** budget charge, so a fifth client worked. (A 10-minute idle
wait was not affordable; 4–11 s with a 3–5 s deadline demonstrates the same
property because the deadline is armed only at body declaration.)

Caveats, not blockers: (a) partial-header stalls still consume connection
slots indefinitely (idle timeout default 0), so `max_connections` can be
filled by an authenticated client — the same as any idle connection, not the
shared frame budget; (b) 252+ connections each holding a 1 MiB frame exhaust
the large-frame limit and a legitimate *large* frame gets 54000 until the
30 s deadline reaps them — small frames are protected by the 64 KiB/4 MiB
reserve; with `--frame-read-timeout-secs 0` this would be indefinite;
(c) the fixed 30 s deadline not extended by arriving bytes kills a legitimate
large upload that takes >30 s (25 s OK, 40 s killed) — operators with slow
links should raise `--frame-read-timeout-secs`.

The three "idle 10 min" cases were shortened as noted; all other B1 attacks
are as specified in the task, including the mid-header, 256×1 MiB and
1-byte/20 s slowloris variants the author did not test.

## Regression checks

* `cargo fmt --all -- --check` — exit 0 (laptop).
* `cargo clippy --all-features --all-targets -- -D warnings` — exit 0 (laptop).
* Full `cargo test --all-features --no-fail-fast` — **twice** on the server
  (suite slots + `bench.lock`, executables deleted after each):
  both exit 0, **2198 passed, 0 failed, 25 ignored** each
  (188 test-result groups). Round 3: 2174 passed / 25 ignored; the increase
  is the new tests in the fix.
* `scripts/review_wirefuzz4/run_all4.sh` (round-3 188-probe harness, ports
  shifted 19400–19449 → 19750–19799) — **186/188 ok** on the shared server;
  one extra failure `md5-correct-password` (`mode md5 vs auth type 0`) was a
  port collision: the auth-md5 server log said `Address already in use
  (os error 98)` on 19752, so the probe talked to a different trust-mode
  server. Re-running only the auth phase on the idle laptop gave 187/188 —
  `md5-correct-password: OK`, leaving the single known round-3/round-2
  harness false negative `scram-error-text-identical-unknown-vs-wrong`
  (the texts are byte-identical; the harness normalises the *presented*
  username while the message carries the configured one).
* `pg_protocol` binary alone ×5 and ×3 parallel: see "Late results" below.
* Fuzzing (server, zig-cc/ASan, nightly `-Zbuild-std`, 10 min/target,
  `-timeout=25 -rss_limit_mb=2048 -max_len=65536`): all four targets clean,
  no artifact:

  | target | executions | outcome |
  |---|---|---|
  | `sql_parser` | 9,562,723 | clean |
  | `pgwire_decoder` | 63,895,511 | clean |
  | `repl_frame_decoder` | 377,582,825 | clean |
  | `wal_record_decoder` | 261,915,695 | clean |

  Total ≈ 713M executions. Seed corpus was one directory per target with two
  seeds; `new_units_added` remained 0 (as in round 3).
* Speed old vs new, 3 alternations, `~/bench/run/quiet`, laptop, old =
  `~/bench/wf3/esuyo-server` (pre-fix branch), new = this branch: see
  "Late results" below.

## Limitations / unfinished

* 10-minute idle test was represented by a 4–11 s idle with a 3–5 s deadline;
  the code arms the deadline only on body declaration, so the property holds
  by inspection (`FrameScanner::with_budget_and_timeout`, `poll_read`).
* B3 gateway-400 and replication bursts were not completed: the 900 s harness
  timeout fired after three cases because each legitimate login waited the
  full 90 s client deadline. All three call sites use the same
  `reserve_for`, so the finding generalises; the replication-only and 400-gw
  numbers are not reported.
* Timing/benchmark slot contention on the laptop could delay the `quiet`
  measurement; if it did not complete within the time limit this is stated
  in "Late results" rather than estimated.
* No client program beyond psycopg was installed; psql/JDBC were not needed.

## Cleanup state

All probe servers were killed by their own harnesses; no port in 19750–19799
was left listening. Fuzz runs ended 14:12:30; fuzz and main target dirs on
both machines (`/dev/shm/wf4-*-target`) and all run/data dirs under
`~/bench/wf4*` were removed. Logs/JSONL retained under `~/bench/wf4*` and
`~/bench/wt-review-wirefuzz4*`. Test executables under
`debug/build/esuyo-tsdb/*/out/*` were deleted after each suite run and after
the `pg_protocol` repetitions.

## Late results

* `pg_protocol` binary (built by the suite), `--test-threads=6`:
  * alone run 1: killed by the 180 s watchdog, rc=124, last line
    `test concurrent_clients has been running for over 60 seconds`.
  * the same binary with `--skip concurrent_clients`: `test result: ok.
    38 passed; 0 failed; ... finished in 2.47s` (rc 0) — every other test is fast.
  * `concurrent_clients` alone with `--exact`, 300 s watchdog:
    `test result: ok. 1 passed; 0 failed; ... finished in 211.06s`,
    `WALL=211.07` (rc 0). Not a permanent deadlock, but a 211 s pathology.
  * three parallel copies, 180 s watchdog each: all three rc=124, all last
    line `test concurrent_clients has been running for over 60 seconds`.
  Only two of the five requested alone runs were executed before the 90-minute
  limit (identical rc=124); the remaining three were not run. Root cause is
  the same `reserve_for` queue as finding B3: `concurrent_clients` starts 16
  concurrent SCRAM logins from one IP/user, and their reserved slots sum to
  ~211 s (1+2+4+8+16+30×6+…), so every client waits ~3.5 min even with the
  correct password. Under the load of the author's second run this explains
  a 33-minute stall; under a test watchdog it is a reproducible hang.
* Speed old vs new: **not measured.** The `~/bench/run/quiet` invocation
  waited the whole 700 s for `~/bench/slot1`, which was held by another
  worker's `cargo test --all-features --no-fail-fast` on the laptop, so no
  valid timing run could start inside the 90-minute limit. No 3% claim is
  made. (Release build of both binaries succeeded; the harness
  `scripts/review_wirefuzz4/wf4_bench.py` is provided for a later run.)
