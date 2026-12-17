# Independent verification review round 5 — network hardening (`review/wirefuzz5`)

Branch `review/wirefuzz5` (`fix/wirefuzz4` head `3d3d859`). Reviewed 2026-12-16
16:40–18:30 UTC (within the 2 h limit). **No product source (`src/`) or existing test was changed.**
My own files: this report plus `scripts/review_wirefuzz5/`
(`wf5.py`, `wf5_probe.py`, `bench5.py`, `run_all5.sh`). Dynamic probes used
loopback ports **20100–20149**; every server was started under `timeout` and
killed by its own process group. Release build on the laptop
(`/dev/shm/wf5-target`, 4m04s); suite on the laptop
(`/dev/shm/wf5-test-target`); gates fmt/clippy on the laptop.

## Verdict

**Do not merge to main yet — one MEDIUM finding (F1, distributed brute-force)
plus unverified gates block it.** The round-4 blockers are genuinely fixed:
correct logins on PG (cleartext and SCRAM), gateway and replication complete in
0–4 ms during bursts of 40, 400 and 4,000 wrong attempts; the VALUES pre-parse
refusal works (1 MiB budget: 53200 in 0.7 s at 134 MB peak RSS instead of
3.3 GB); B1 is unchanged (16/16 probes pass). The remaining issue is the
*accepted* threat-model change in `AUTH-THROTTLE.md`: with no global
per-username key, guesses spread over many source addresses are no longer
slowed at all. Measured 120 wrong guesses/s from one address versus ~4,400/s
from 100 addresses (accelerated backoff knobs), while the previous
`fix/wirefuzz3` binary allowed ~18/s even from 100 addresses. This is a real
regression in password-guessing resistance, even though it buys immunity to
victim lockout.

## Findings

### MEDIUM — F1: removing the global per-username key removes all distributed brute-force resistance

Repro (`/dev/shm/wf5/brute5.py`, 120 wrong-password cleartext attempts against
one user `victim`, source-bound loopback addresses 127.0.0.2+, concurrency 32,
accelerated knobs `BASE_MS=10 MAX_MS=100 USER_MAX_MS=60` so the measurement
fits in seconds; the per-IP/per-pair shape is unchanged):

```
new (this branch)   1 IP: 120.2 guesses/s (15 normal 28P01, 105 immediate 53300)
new                10 IPs: 579.3 guesses/s (120 normal)
new               100 IPs: 4377.4 guesses/s (120 normal)
fix/wirefuzz3 bin   1 IP:  10.7 guesses/s; 10 IPs: 17.7/s; 100 IPs: 17.7/s
old baseline       1 IP: ~5390/s; 10 IPs: ~5277/s; 100 IPs: ~4308/s (no throttle)
```

So the new design throttles only a *single* address; an attacker with 100
addresses gets essentially unthrottled throughput, ~36x the one-address rate.
The `53300` refusals after the 8-outstanding cap are meaningless as a defence
here: the attacker simply changes source address and every new IP starts with
5 free guesses. This is by design (`AUTH-THROTTLE.md` §b "accepted trade"), but
it should be an explicit owner decision, not a silent merge.

A sound fix that does not lock a victim out: keep a **global per-username
failure counter**, but apply its backoff **only to the failure response** (as
the per-IP delay already does) and never to a credential check that succeeds.
A correct password must still take the fast path and must reset the counters;
the global soft delay then slows an attacker spreading attempts across IPs
without ever delaying or refusing the legitimate user. A bounded global
counter (TTL + hard cap on distinct user keys) is needed to avoid reintroducing
the 1 MB-username memory vector (see F2).

### LOW / INFORMATIONAL — F2: failure table is TTL-bounded, not hard-bounded; 1 MB usernames are rejected by the frame limit

`AuthThrottle::prune_locked` only prunes when a map reaches 10,000 entries, and
keeps every entry whose last failure is under one hour old. So 100,000 distinct
`(IP,user)` keys measured 42 MB RSS (peak 42.6 MB) and stayed bounded by the
1-hour TTL, not by a hard cap; an attacker sustaining 100k new keys/hour keeps
100k live entries (tens of MB), which is acceptable on the 61 GB host.
1 MB usernames never reach the map: the startup connection was reset by peer
with no RSS growth (13.8 -> 14.2 MB). 10,000 parallel failures from 10 source
IPs completed in 1.8 s with 10,000 normal 28P01 replies, 11 server threads and
18 MB RSS — no meaningful mutex contention.

### LOW — F3: a valid low-privilege account resets the shared per-IP counter

`record_success(ip,user)` zeroes the whole per-IP `fails` counter (not only the
pair). With accelerated knobs (`BASE=20ms MAX=200 USER_MAX=100`), 12 failures
against `victim` from one IP produced delays
`0,0,0,0,0,21,41,82,162,201,202,202 ms`; one successful login as the configured
`esuyo` from the same IP; the next 8 failures against `victim` all cost ~101 ms
(the surviving `(IP,victim)` pair component) instead of 202 ms. With defaults
that is a reduction from 30 s to 2 s per wrong guess. In the old `reserve_for`
design this reset could unblock a whole queued lockout, so the impact here is
smaller, but an attacker who controls any valid account on the victim's NAT/IP
can still halve the backoff against a second account.

### INFORMATIONAL — F4: no username enumeration or SCRAM round-trip difference

PG SCRAM: existing user/wrong password 0.0022 s, unknown user/wrong password
0.0020 s, error text byte-identical (`S=FATAL C=28P01 M=Password authentication
failed for user "esuyo"`); both run the full R10->R11->final exchange. Gateway
SCRAM: 0.0021/0.0018 s and the same message shape. PG cleartext and the
replication handshake likewise returned only the standard failure (timings
0.0001–0.0003 s). No timing or message oracle found.

### INFORMATIONAL — F5: delayed failures are cheap and survive the frame deadline

40 delayed failures (8 per IP x 5 source addresses) with default knobs held no
extra OS threads (11 throughout), no extra RSS (16 MB), all 40 were answered
after 38 s and none was refused; the 30 s frame deadline did not reap them.
`FailurePermit` is a lightweight RAII handle, so the "8 per IP" cap bounds
queued tasks, not sockets in a harmful way.

## What was verified (positive)

* **Correct login (a)**: bursts of 40/400/4000 wrong attempts from the same IP,
  other user names, other source IPs, on PG cleartext, PG SCRAM, gateway SCRAM
  and replication; three concurrent correct logins in each burst completed in
  0.000–0.004 s and all authenticated. Two correct logins from 127.0.0.2 during
  the 40-attempt burst also succeeded in 0.000–0.001 s. (One 400-case run saw
  `ConnectionRefusedError` for the legit clients; the same case passed on
  rerun in the 40/4000 runs; attributed to the probe's server/start timing,
  not reproduced as a product failure.)
* **VALUES (B2)**: 100k, 1M and 1,000,001 rows in SELECT/CTE/UNION
  operand/INSERT..SELECT/COPY (SELECT)/extended protocol, all with low RSS at
  defaults except the expected ~3.3 GB for 1M; 1,000,001 rows refused 54001
  before allocation (0.1–0.2 s). 1 MiB budget: 53200 in 0.71 s, peak 137,744 kB
  (<200 MB). Two concurrent 1M queries at defaults: one OK, one 53200, peak
  3,357,924 kB (~3.36 GB); four concurrent: one OK, three 53200, peak
  ~3.36 GB. Gateway 1M query went through the proxy; backend bears the memory.
* **B1 regression**: all 16 round-4 B1 probes passed with the round-5 binary
  (frame budget, 3 s/5 s/30 s deadlines, mid-header, 260x1 MiB, slowloris,
  25 s/40 s honest upload, gateway, replication). No change makes these races
  more likely: the auth redesign only moves a sleep to *after* credential
  verification and adds no pre-auth reservation or frame-buffer work.
* **188-probe harness** (`scripts/review_wirefuzz5/run_all5.sh`, port-shifted
  copy of `run_all3.sh`, 20100–20149): **187/188 ok**. The only failure is the
  known harness false negative `scram-error-text-identical-unknown-vs-wrong`
  (the texts are byte-identical; the harness normalises the presented username
  while the message carries the configured one).
* **VALUES cost model**: on the 61 GB laptop `available_memory()` yields the
  4 GiB cap, so 1M rows (estimate 3,585,000,000 B) is *allowed* at defaults:
  legitimate 1M-row VALUES lists still work on a large host. On a 16 GiB host
  the per-query default would be 2 GiB and the same query would now be refused
  with 53200 — a behaviour change to document, though the pre-parse estimate
  is deliberately conservative.

## Gates

* `cargo fmt --all -- --check` — exit 0 (laptop).
* `cargo clippy --all-features --all-targets -- -D warnings` — exit 0 (laptop).
* Full `cargo test --all-features --no-fail-fast` #1: exit 0, **2205 passed,
  0 failed, 25 ignored** (189 test-result lines) on the laptop — the same total
  the author reported. No flaky failure appeared in this run, including
  `indexes::snapshot_carries_index_definitions`,
  `repl_apply::replay_end_checkpoint_does_not_synced_past_queued_seal_record`
  or the `pg_protocol` garbage-connection tests. Full suite #2: exit 0, again
  **2205 passed, 0 failed, 25 ignored** (189 result lines). Both suites were
  run on the laptop with the cargo-slot/bench-lock wrappers, and test
  executables were deleted after each. No flaky failure appeared in either
  run.
* `pg_protocol` alone x5 / x3 parallel: **not run** (see limitations). The
  `pg_protocol::concurrent_clients` pathology described in round 4 cannot be
  re-timed from this round's suite log without a dedicated run; given that the
  pre-auth reservation is gone from all three call sites and the suite as a
  whole passed in ~25 min including that test, the 211 s pathology appears
  resolved, but I do not claim the 0.23 s figure without measuring it.

## Limitations / not done

* Speed old vs new (`~/bench/run/quiet`, 3 alternations vs
  `~/bench/review-int14/esuyo-server`): a driver was started but the timing
  runs blocked behind another worker's `quiet` slot and the full-suite build;
  only one number was obtained (old 100k INSERT 5.017 s). No 3% claim is made.
* The three heaviest repo benchmarks were not run under the new defaults.
* 100M-row GROUP BY / 50M-row ORDER BY over a 20 GB table was not loaded:
  `generate_series` has a pre-existing hard cap of 100,000 rows in this tree,
  so those SQL shapes cannot be used as a proxy and are *not* evidence of a
  new 53200 regression.
* Fuzzers (zig-cc/ASan) were not run in this round.
* Real SQL clients beyond psycopg/the raw wire harness were not installed.

## Cleanup state

All probe servers were killed by their harnesses; no port in 20100–20149 was
left listening. Release/test target directories on both machines
(`/dev/shm/wf5-target`, `/dev/shm/wf5-test-target`, `/dev/shm/wf5-srv-target`)
and all run/data directories under `/dev/shm/wf5*` were removed at the end;
the laptop `/dev/shm` went from 4.1 GB used back to 0.97 GB and the server had
70 GB free. Test executables under `debug/build/esuyo-tsdb/*/out/*` were
deleted after each suite run. Only this report and
`scripts/review_wirefuzz5/*` remain in the worktree.
