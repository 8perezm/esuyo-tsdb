# Review-wirefuzz7 — round-7 auth throttle (`fix/wirefuzz6` + current main)

**Reviewer verdict: GO for merge, conditional on the owner explicitly accepting
the early-disconnect oracle (section 1).** No new merge-blocking correctness
defect was found; both round-6 blockers are fixed and all gates pass. The one
open item is the owner's policy decision, and this report supplies the numbers
that were missing: the real verified-wrong-guess rate is **~3,000/s on loopback
with 64 workers**, not the ~160/s stated in the design doc, and the design
doc's "20 verified guesses/s" figure bounds *answers*, not *guesses*.

Review window: 2026-12-16 22:10 – 23:15 UTC (time budget 2 h). No product source
was authored or modified by the reviewer. Artefacts:
`scripts/review_wirefuzz7/` (`oracle7.py`, `revert_testfix.py`, `speed7.sh`,
`wf7_reverify.sh`, and the captured `*.jsonl` results).

Merge artefact (not an author defect): the leader added `allow_insecure_loopback`
to `NodeConfig` on main; four test initialisers in `tests/indexes.rs` lacked it.
The leader patched my worktree, but two initialisers got the field twice
(E0062); I removed the two duplicates. Net diff in `tests/indexes.rs` is the
leader's merge fix (+2 lines), nothing else. Do not count this against the
branch.

---

## (a) Findings that block merge regardless of the owner's decision

**None.** Specifically, the two HIGH round-6 blockers are closed:

- The immediate verified-guess `53300` leak is gone. Every wrong password on
  PG cleartext / SCRAM, gateway SCRAM and replication is either an immediate
  `28P01` (free allowance) or a parked/timeout attempt; no `53300_auth_verified`
  class was observed anywhere (`oracle7-results.jsonl`, `wf6-reverify-results.jsonl`).
- Default-`max_connections=100` lockout is gone. `conn-exhaust-default100`
  (20 IPs × 8 workers looping wrong passwords, default knobs): 180 flood
  attempts, all 28P01, and **36/36** correct logins succeeded at 0.2–1.3 ms
  across the 9.6 s window (round 6: 0/36, all refused 53300). Gateway: **30/30**
  correct logins, 0.1–1.1 ms (round 6: 0/30). `fds=170`, 11/9 threads.

Gates: fmt 0, clippy 0 (after the leader merge fix), `cargo test --lib
auth_throttle` 13/13, full suite 2262 passed / 0 failed / 25 ignored,
pg_protocol alone ×3 = 39/39 each. Speed within 3% (section 5).

---

## (b) Owner decision, with the numbers

### 1. Early-disconnect oracle — measured

Method (`oracle7.py`): send a complete guess, read for **N ms looking only for
an immediate success** (PG `AuthenticationOk` R/0, replication `WELCOME`), then
disconnect at once. Every guess used a wrong password, so every attempt the
server reaches is a verified-wrong guess. A control verified a correct password
succeeds in 0.4–5.3 ms on every door (so "no success within N ms" is a reliable
wrong signal on loopback). Fresh server per case (isolated state); default
throttle knobs; N = 20 ms; 2 s per case, capped at 6,000 attempts. Machine:
laptop `agent@192.168.5.56`, release binaries, source-bound loopback addresses.

**Burst verified-wrong guesses/s per username** (N = 20 ms; 8/64/512 workers):

| Door | 8 w | 64 w | 512 w |
|---|---|---|---|
| PG cleartext | ~385/s | 2,923–3,009/s | 2,681–3,700/s |
| PG SCRAM | 235–306/s | 296–535/s | 335–965/s |
| Gateway SCRAM | 311–340/s | 548–964/s | 1,278–1,403/s |
| Replication (per source-IP bucket) | 389–1,912/s | 2,541–4,907/s | 1,246–7,938/s |

Source addresses 1 / 10 / 100 / 1,000 made **no material difference** on
PG/gateway (the GCRA key is the presented username); on replication the counts
of *immediate* wrong answers scale with source IP (5 free per IP: 5 / 50 / 500
/ 3,217), because the global key is `repl-src:<ip>` by design.

N sweep (PG cleartext, 64 w, 1 IP): N=1 → 1,206/s, N=5 → 1,034/s, N=10 →
1,357/s, N=20 → 2,918/s. Below ~20 ms the Python client's 64-thread socket
churn is the bottleneck, so these are **lower bounds** on what a native
attacker could do. The author's ~160/s is just `64 / 0.35 s` from their own
client timeout, not a server limit.

**Sustained** (PG cleartext, 64 w, 1 IP, N=20 ms, 45 s): 81,606 connection
attempts (~1,807/s); of these 20,437 were actually verified wrong answers/`timeout`
(~**454/s verified**) while 40,515 got `eof-startup` and 19,067 `exc-OSError`
— i.e. once the accept-loop socket ceiling (~13,412 = 100 + 3·4096 + 1024) and
the 30 s `DropAfter` hold fill, new connections are refused before auth. Server
ended at **13,722 fds, 212 MB RSS, 11 threads** (bounded, no thread growth).
So the steady-state verified-guess rate is ≈ 13,412 sockets / 30 s ≈ **447/s**,
matching measurement. The parked budgets (64/IP, 600/user, 4,096 total) and the
20 answers/s GCRA bound *answered* failures and permits, but a `DropAfter`
socket still verifies the guess before holding it — they do not bound guesses.

**RTT** (`tc netem` needs root, unavailable; used a user-space sleep proxy that
delays each direction by RTT/2, after raising the proxy's own RLIMIT_NOFILE):
RTT 1 ms → 2,243/s (correct login 5 ms), 10 ms → 1,836/s (21 ms), 50 ms →
890/s (70 ms). At 50 ms a 20 ms read window produces false negatives (correct
password took 70 ms), so a real attacker simply sets N ≳ 2·RTT (≈75 ms), giving
≈64/0.075 ≈ 850/s — consistent with the measured rate. RTT lowers the rate but
does not remove the oracle.

**What limits the rate:** on short bursts, client concurrency and N (workers/N);
SCRAM's two extra round trips; and in steady state the accept-loop socket
ceiling plus the 30 s `DropAfter` hold. Not the GCRA answer rate, not the parked
per-user/total budgets, not `max_connections` (permits are released before
park), not kernel fds once RLIMIT is raised.

**Brute-force cost (state plainly):**

| Password | 3,000/s (loopback burst) | 890/s (50 ms RTT) | 450/s (sustained) | 160/s (author's figure) |
|---|---|---|---|---|
| 8 lowercase (2.09·10¹¹) | **806 days (2.2 y)** | 2,716 days (7.4 y) | 5,371 days (14.7 y) | 15,106 days (41 y) |
| 12 random alnum (3.23·10²¹) | **3.4·10¹⁰ years** | 1.1·10¹¹ years | 2.3·10¹¹ years | 7.6·10¹¹ years |

(Even 12 lowercase-only = 9.5·10¹⁶ takes ~1·10⁶ years at 3,000/s.) Conclusion:
a low-entropy 8-character password is brute-forceable in a few years at the
measured loopback rate; a 12-character random password is not, at any of these
rates. Merge decision hinges on whether the deployment relies on password
entropy or on the throttle to stop guessing. **The design doc's claim of
"~20 verified guesses/s" is not a brute-force bound and should be corrected
regardless of the decision.**

### 2. Design B on paper (no product change)

Count *every* attempt per presented username before verification on the same
GCRA (10 free, then 20/s, 30 s horizon, 600/user / 4,096 total parked), and
exempt `(user, source address)` pairs with a successful login in the last 24 h
and administrator logins. All non-exempt attempts, including correct ones, are
parked, so an early-disconnect attacker no longer gets an immediate success
signal — the oracle is closed for those pairs. Trade-off, honestly:

- **Victim lockout from a new address.** A victim whose current `(user, IP)` is
  not in the 24 h exemption table (travel, new device, VPN, first login) and
  who is being flooded is parked like an attacker: correct login delayed up to
  the 30 s horizon, or `DropAfter` → socket silently closed after 30 s. While
  the flood continues the lockout is **indefinite**; after it stops, the GCRA
  debt is clamped to the horizon, so the tail is ≤ 30 s. This directly
  reintroduces the round-3/4 "correct logins queued behind attacker failures"
  bug for exactly the users the exemption misses.
- **Exemption is a new guessing channel.** Anyone sharing an exempt `(user, IP)`
  — NAT, stolen session, malicious insider who logged in once — can guess that
  user's password at full verification speed (≈3k/s cleartext) for 24 h. This
  is *worse* than today for that pair.
- **Admin exemption keeps the oracle** for admin usernames, and any account
  whose address is whitelisted keeps it for 24 h.
- Counting/parking before verification does not reduce CPU spent on PBKDF2 etc.;
  the answer is delayed but the verification still runs immediately.
- State for the 24 h exemption table must itself be bounded/evicted.

Net: Design B trades a hard-to-quantify Brute-force improvement (already large
for strong passwords) for an indefinite, remotely inducible lockout of
legitimate users on new addresses plus a NAT/insider bypass. My recommendation
is to **accept the disclosed oracle** and document it honestly rather than
adopt B as specified; if the threat model requires limiting low-entropy
passwords, prefer a separate control (mandatory password entropy/MFA, or a
per-source attempt budget that never touches the success path) over B.

### 3. Round-6 checks re-verified on this build

All from `wf6-reverify-results.jsonl` (default knobs unless noted):

- **Remote lockout / correct logins**: correct-login 3/3 on PG cleartext
  (0.4–0.5 ms), PG SCRAM (5.6 ms), gateway SCRAM (4.8 ms), replication
  (0.5 ms), and full global queue (1.2 ms) while floods fill their budgets.
  Connection-exhaust 36/36 and 30/30 as above. No TLS listener exists
  (SSLRequest → `N`), so no TLS door to test.
- **Bypass / keying**: username variants (`ESUYO`, trailing/leading space,
  Cyrillic `е`, fullwidth `ｅ`, zero-width space) all 28P01; only exact `esuyo`
  authenticates. `User=` param case fails with `user ""`. PG SCRAM accepts
  mismatched `n=` (`other`, empty, trailing space) — known informational;
  gateway rejects mismatches but accepts empty `n=`. Protocol 3.2 accepted;
  gateway ignores `options=-c x-forwarded-for=...`. Gateway keeps source IPs
  separate. Replication fixed vs rotating `node_id`: both 21.6/s with
  accelerated knobs, confirming the round-6 source-IP key fix.
- **Parked budget exhaustion / resources**: 50 users × 8 sleepers = 400
  sleepers, 410 fds, 21 MB RSS, 11 threads, 100k accepts OK at 15,323/s; cap
  fill 12,000 keys in 1.95 s, RSS 13→21 MB, p99 17.5 ms; 20/20 correct logins
  under a 4,032-attempt flood, max 12 ms.
- **Accept-loop ceiling / RLIMIT**: total ceiling is `max_connections +
  3·4096 + 1024` (13,412 defaults). Raising the soft NOFILE limit toward the
  hard limit (131,072) is acceptable here because the process is bounded to
  ~13.7k sockets; if the hard limit is lower than the ceiling, connections
  simply fail earlier (fail-safe, not a bypass). Reached 13,722 fds in the
  steady oracle run without fd exhaustion.
- **Clock / overflow / env**: `Instant::now()` used throughout (monotonic; no
  wall-clock-jump test). `div_ceil` halving verified by unit tests; doubling is
  `checked_shl`/`checked_mul` capped at 16 shifts / cap. All absurd env cases
  (`0`, `u64::MAX`, `2^32`, `MAX_TRACKED=1`, malformed strings) leave the server
  alive with fast correct logins; after the LOW fix `2^32` no longer truncates
  to 0 (wrong2 0.000 s instead of 1.001 s).
- **Eviction at cap**: 12,000-key run above; 50k cap was covered in review 6 and
  the code path is unchanged.
- **Enumeration oracle**: known vs unknown users get the same 28P01 shape;
  delays are driven by failure count, not existence. No text/timing oracle
  found on any door (the early-disconnect oracle is about *success*, not user
  existence).
- **`DropAfter` silent close**: with budgets exhausted, psycopg (real client)
  waited the 3 s horizon and returned `OperationalError: server closed the
  connection unexpectedly` — no hang past the horizon, no automatic retry
  storm. With the default 30 s horizon the same would take 30 s (poor UX, not
  a hang); a correct password still succeeds immediately.
- `pawn` round-up halving: 1 failure survives an interleaved valid login
  (unit test), but a success keeps the IP counter low enough that one-wrong +
  one-success cycles against distinct victims stay immediate (informational,
  as designed).

### 4. pg_protocol hang test-bug claim

Reverted **only** the test fix on a temporary laptop copy (`revert_testfix.py`
unwraps the two `let fields = { ... }` blocks so the exhausted `CopyOutStream`s
stay pinned), rebuilt, and ran:

- Single test `--exact pgwire_binary_copy_date_and_interval`: **212/212 passed,
  0 hangs** (12 serial at N=20 ms equivalent + 4×50 parallel).
- Full `pg_protocol` binary (as in the original hang), reverted source:
  **10/12 passed, 2 exited 101 (test failure), 0 hangs** in 12 runs.
- Fixed source: single test **200/200 passed**; server gates `pg_protocol`
  alone ×3 = **39/39, 39/39, 39/39**.

The specific 900 s hang from review 6 did **not** reproduce. The pre-fix test is
flaky (2/12 failures) and the fix removes that flakiness in my runs, but the
author's causal explanation is not proven by reproduction — I could not trigger
the hang. Treat the claim as "plausible, unverified", not as root-caused.

Same-pattern audit: the only other `copy_out` sites are `tests/pg_protocol.rs:2578`
(stream dropped at each loop-iteration end), `tests/uuid_types.rs:537` (no
subsequent command on that connection), and `tests/pubsub_{wire,replay,stress,
throughput,cluster}.rs` / `tests/transactions_pg.rs` (separate writer/subscriber
connections or `timeout(...)` guards). None keep an *exhausted* stream alive on
a connection that then issues another command; no other occurrence of this exact
pattern found.

### 5. Gates and speed

All gates on the server (`miguel@192.168.5.40`, `~/bench/wt-review-wirefuzz7-srv`),
one cargo at a time, suite slot held for the full suite, executables deleted
after each run:

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | 0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | 0 (after leader merge fix; see header) |
| `cargo test --all-features --lib auth_throttle` | 13 passed, 0 failed |
| `cargo test --all-features --no-fail-fast` (full suite) | 0; 190 result lines, **2,262 passed, 0 failed, 25 ignored** |
| `cargo test --all-features --test pg_protocol` ×3 | 39/39, 39/39, 39/39 |

(An earlier full-suite start was killed externally, RC=143, before completing;
the table is the clean re-run.)

Speed: 3 alternations `main new new main` (reversed on alternate rounds), fresh
`:memory:` server, loopback :20549, all timings under `~/bench/run/quiet`,
`psycopg`; `NEW=~/bench/wf7-esuyo-server`, `MAIN=~/bench/wt-review-perf8/
esuyo-server-main-rel` (built 19:47 UTC, reused from the perf8 snapshot as in
review 6 — not rebuilt from today's main):

| Workload | main mean (6 runs) | branch mean (6 runs) | delta |
|---|---|---|---|
| INSERT 100k | 4.7418 s (4.477–4.892) | 4.7143 s (4.642–4.807) | **−0.58 %** (branch faster) |
| COPY 5M | 2.2094 s (2.162–2.329) | 2.2685 s (2.201–2.393) | **+2.67 %** (branch slower) |

Both within the 3 % requirement (COPY close to the boundary). Raw log:
`~/bench/wf7-speed.log` on the laptop.

---

## Severities

- **HIGH (owner decision, not a code defect):** early-disconnect oracle allows
  ~3,000 verified wrong guesses/s per username on loopback; design doc's
  "~20 verified guesses/s / answer rate" is not a guessing bound.
- **MEDIUM (documentation):** design doc should be corrected whether or not
  Design B is adopted.
- **LOW / informational:** PG SCRAM accepts mismatched/empty `n=`; round-up
  halving keeps one failure but an interleaved success prevents per-IP backoff
  accumulation across distinct victims; `DropAfter` silent close costs the
  horizon (30 s default) before the client reports a generic close.
- **Informational:** the round-6 `pg_protocol` hang was not reproducible; the
  test fix removes a 2/12 flake in my runs but causality is unproven.
- **None blocking:** all prior HIGH/MEDIUM round-6 findings are fixed.

## What I did not do

- No product/test source authored; `tests/indexes.rs` contains only the leader's
  merge fix (duplicates removed by me).
- No real internet RTT (used a sleep proxy; `tc netem` needs root); no IPv6 or
  IPv4-mapped-IPv6 listener test (code inspected only); no TLS listener exists.
- No 50,000-key cap test on this build (covered in review 6; code unchanged);
  12,000-key cap test run here.
- No wall-clock-jump test (`Instant` monotonicity by inspection); no 4,096
  *simultaneously parked* + 10,000-attempt test exactly as stated (the 45 s
  steady run reached 13,722 fds / 212 MB with ~6k in-flight sockets instead).
- No full replication data-stream test; no re-run of the fuzzers.
- The main speed binary was reused from the perf8 snapshot, not rebuilt today.

## Cleanup

- Server: no leftover `wf7_*`/worktree cargo or test processes; test executables
  deleted after every run; target directory deleted at the end (1.8 GB freed);
  final free disk 25 GB (above the 22 GB floor); no other worker's directory
  touched.
- Laptop: all harness servers stopped by `stopall()`; no listeners on ports
  20500–20549 / 20850–20899; no own Python/test processes; `/dev/shm/wf7-target`
  and the `wf7probe6`/`wf7probe7` data directories deleted (final `/dev/shm`
  37 % used, 20 GB free); small logs and the copied `*.jsonl` results kept.
- Worktree: only `docs/review-wirefuzz7.md`, `scripts/review_wirefuzz7/*`, and
  the leader's `tests/indexes.rs` merge fix. Leader to commit.
