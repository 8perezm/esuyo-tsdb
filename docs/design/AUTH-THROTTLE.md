# Authentication throttling (rounds 4-6)

Status: implemented in `src/auth_throttle.rs`, wired into the
PostgreSQL-wire door (`src/pg/mod.rs`), the gateway
(`src/gateway/mod.rs`, `src/gateway/session.rs`) and the replication
handshake (`src/repl/net.rs`). Supersedes the round-3 `reserve_for`
design. Round 4 established "verify first, only failures pay" and the
round-5 global per-username layer; round 6 (review-wirefuzz6) replaces
immediate refusals with parked sockets, fixes GCRA slot bunching, keys
replication by source address, rounds success halving up and bounds
every environment knob.

## The round-3/4 bug

Round 3 reserved (counted + claimed the next backoff slot) *before*
authentication on every attempt. That queued **every** login -
including a correct-password one - behind an accumulating
`next_allowed`: legitimate logins stalled past 90 s (up to ~17 min at
the 30 s cap), and the accumulated per-username queue locked out a
named user. `pg_protocol::concurrent_clients` (16 parallel correct
SCRAM logins) took 211 s.

## Core rule: verify first, only failures pay

The credential check always runs immediately. Only a verified failure
calls `AuthThrottle::claim_failure` (or `claim_failure_scoped` for
replication); it pays the returned delay *before sending the failure
response*. A correct login never calls `claim_failure`, so correctly
authenticated logins are never delayed by any counter, parked socket
or queue, regardless of the source IP or presented username.

On success, `record_success` removes the `(IP, username)` pair counter
and **halves, rounding up (`div_ceil(2)`)** - never zeroes - the
per-IP failure count and the global per-username failure count and
GCRA debt. Zeroing would let anyone who can trigger one legitimate
login reset a deep attack; rounding up keeps one failure from
disappearing (1 -> 1). Already-parked failures keep their permits until
answered or dropped and are not re-counted.

## Delay layers (failure side only)

1. **Per-IP exponential backoff**: free for the first `threshold`
   (default 5) failures, then base (1 s) doubling, capped at
   `max_delay` (default 30 s).
2. **Per-`(IP, username)` exponential backoff**, capped at
   `user_max_delay` (default 2 s).
3. **Global per-presented-username layer** (round 5 F1):
   - Exponential backoff starting after `global_threshold`
     (default 10) failures, capped at `user_max_delay` (2 s).
   - GCRA failure-*answer* rate of `global_rate_per_sec` (default 20
     answers/s per username) with burst allowance `global_threshold`
     (10). Slots are spaced `1/rate` (50 ms default) apart.
   - Idle decay: after `global_window` (default 600 s) with no failure
     for that username, the next failure resets its counter and clears
     its GCRA debt.
   - The key is the *presented* username string with no existence
     lookup, so known and unknown users accumulate identical state and
     timing (no enumeration oracle).
   - **Round 6 slot fix**: a parked answer is scheduled at
     `max(now + backoff_floor, previous_slot + interval)`, clamped to
     the park horizon, and that time becomes the new `next_slot`.
     Previously the slot was based on `now` while the wait took the max
     with the 2 s backoff cap, so a concurrent burst could bunch dozens
     of answers together at ~2 s (measured 49 answers in one second
     under the default knobs). The slot now stays monotonic across the
     backoff floor (`1.0 s, 2.0 s, 2.05 s, 2.10 s, ...`).
   - The replication door cannot trust an unauthenticated `node_id`;
     its global key is the **source address** (`repl-src:<ip>`) and
     `node_id` is only the pair dimension, so rotating node IDs from
     one IP no longer bypasses the rate limit.

## Round 6: parked sockets, separate budgets, no refusal leak

Every delayed failure is a parked socket. On all three doors the
connection's normal `max_connections` semaphore permit is stored in the
connection session (`PermitSlot`) and **released before the failure
park sleep**. Parked failures therefore cannot exhaust
`max_connections` and cannot delay correct logins (tested: 36/36
correct logins during 20-IP lockouts on PG and gateway; correct logins
under a 4000-attempt flood stayed under 10 ms in 19/20 cases, max
17 ms).

A delayed failure can wait at most `park_horizon` (default 30 s) and
is additionally bounded by three parked budgets:

| Budget | Default | Env knob |
| --- | --- | --- |
| parked per source IP | 64 | `ESUYO_AUTH_THROTTLE_PARKED_PER_IP` |
| parked per username (global) | 600 (= 20/s x 30 s) | `ESUYO_AUTH_THROTTLE_PARKED_PER_USER` |
| parked total across server | 4096 | `ESUYO_AUTH_THROTTLE_PARKED_TOTAL` |
| horizon clamp | 30 s | `ESUYO_AUTH_THROTTLE_PARK_HORIZON_MS` |

**No immediate refusal leak.** A failure beyond the old round-5 queue
cap used to receive an immediate `53300`, which told an attacker the
guess was wrong. Round 6 never answers immediately on a verified
failure. If any parked budget is full, `claim_failure` returns
`FailureDecision::DropAfter(park_horizon)`: the caller releases the
normal connection permit, holds the socket until the horizon, then
closes it **without sending any authentication answer**. The accept
loops bound total accepted sockets at
`max(1, max_connections) + 3 * parked_total + 1024` (default 13412
with `max_connections=100`), and `AuthThrottle::from_env` raises the
soft `RLIMIT_NOFILE` to `min(hard, 131072)` once per process so the
parked budget does not hit a 1024-fd shell default.

Parked permits are released on answer, drop or task cancellation; the
per-IP, per-username and total counters are decremented together (unit
tests assert zero after completion).

## Memory and input bounds

- Each tracking map (`by_ip`, `by_pair`, `by_user`) is hard-capped at
  `max_tracked` (default 50,000). Inserting a new key at the cap evicts
  a batch of the oldest idle entries down to 90% of the cap; the 1 h
  TTL prune remains. Flooding 50k distinct usernames can evict an idle
  victim counter while the flood continues; correct logins are
  unaffected.
- Round 6 LOW fix: every environment knob is parsed with explicit
  bounds and rejected with a log line (compiled default kept) when
  malformed or out of range - no `u64 as u32` truncation. Millisecond
  knobs allow `0..=24h` (`PARK_HORIZON_MS` and windows are `>= 1`),
  count knobs `1..=1,000,000`, `GLOBAL_WINDOW_SECS` up to 365 days,
  `MAX_TRACKED` up to 10,000,000. `ESUYO_AUTH_THROTTLE=off` (also
  `0`/`false`/`no`) disables throttling entirely; with it off,
  `claim_failure` returns a zero delay.

## Honest guarantees and limitations

- **Answer rate**: with defaults, failure *answers* for one presented
  username are at most a burst of 10 plus 20/s, from any number of
  source IPs (measured across PG cleartext, PG SCRAM, gateway SCRAM and
  replication with 1/10/100/1000 IPs: 35 attempts always yielded 35
  answers, first 10 <=6 ms, remaining answers on 50 ms slots,
  `max_answers_in_1s = 30`). Lowering `global_rate_per_sec` to 0
  deliberately disables only this rate layer (backoff remains).
- **Replication is keyed per source IP**, not per `node_id` and not
  per cluster: guesses from the same IP (even rotating node IDs) are
  rate-limited to 20 answers/s + burst; guesses spread over many source
  IPs are bounded per source IP and by the per-IP parked budget, not by
  one shared cluster-wide bucket (a shared bucket would let anyone
  block every legitimate replica). This is what review-wirefuzz6 asked
  for ("replication source-IP key").
- **Early-disconnect oracle (inherent trade-off, accepted by the owner
  2026-12-16)**: correct logins must succeed immediately while wrong
  logins are parked, so an attacker who sends a guess and disconnects
  at once learns "correct" from an immediate `AuthenticationOk` and
  "wrong" from its absence. **The 20 answers/s limit is therefore a
  bound on failure *answers*, not on password *guesses*.** Measured by
  the independent review (docs/review-wirefuzz7.md, default settings,
  loopback, one username): PG cleartext 385 guesses/s with 8
  connections, 2,900 to 3,000/s with 64 and up to 3,700/s with 512; SCRAM
  300 to 965/s; gateway SCRAM 548 to 1,400/s; replication 2,500 to
  7,900/s; the number of source addresses (1 to 1,000) made no material
  difference; about 447/s sustained once the accepted-socket ceiling
  (`max_connections + 3*parked_total + 1024` = 13,412) fills; adding
  1, 10 or 50 ms of round trip time gives 2,243, 1,836 and 890/s. An
  earlier figure of about 160/s was a client time-out artefact. What
  that means for a password at about 3,000 guesses/s: a random
  12-character alphanumeric password cannot be found (order of 10^10
  years); 8 lowercase letters take about 806 days to exhaust; a
  dictionary of 10 million common passwords takes about an hour. The
  defence is therefore the password itself: roles must have at least 12
  characters with letters, at least one digit and at least one symbol
  (to be enforced when a role is created or its password changed; the
  roles branch is not merged yet, so the enforcement is tracked as a
  roadmap job, see docs/ROADMAP-V1.md job 7 and docs/SECURITY.md). Removing the oracle would require delaying
  successful logins too, or counting every attempt before verification
  (which lets anyone slow a victim's logins from a new address); the
  owner chose to accept the oracle instead (decision recorded in
  docs/ROADMAP-V1.md).
- **Wrong guesses against many different usernames** are bounded per
  IP/pair and per-name (each username has its own counter and rate);
  there is no single global username-independent failure pool (it would
  let one attacker create backoff for unrelated victims).
- **Disk/fd ceiling**: total accepted sockets are bounded only when the
  process can open that many fds; `raise_nofile_limit` raises the soft
  limit up to 131072 but cannot exceed the hard limit or the OS-wide
  fd budget.
- **No password lockout**: parked sockets and delays never reject a
  correct password; "lockout" of a legitimate user cannot be induced by
  failures.
- Correct logins while 4000+ failures are in flight remain fast
  (measured: 36/36 success during 20-IP lockout bursts; under 4000
  flood 20/20 succeeded, max 17 ms, 19/20 <13 ms), and 10,000 parked
  attempts kept OS threads at 11 and RSS around 30 MB (with
  `max_connections` raised above the burst; with the default 100,
  excess simultaneous pre-auth connections are rejected by the normal
  connection limit).

## Tests

Unit tests in `src/auth_throttle.rs` inject explicit `Instant` times
and cover: GCRA slots/horizon, backoff-floor slot spacing under the new
round-6 scheduling, budget-full `DropAfter` (never immediate refusal),
global parked total, round-up halving on per-IP/global success and GCRA
debt halving, replication source-IP scoped key, idle decay, per-IP/pair
backoff never under a GCRA slot, hard map caps, disabled throttle, and
environment bounds. Integration coverage: `tests/auth_hardening.rs`
(PG threshold timing) and the round-6 reviewer harness probes
(pawn/conn/correct/bypass/time/env/resource/cap/brute) plus the custom
answer-rate/oracle probe.

## Companion change: VALUES AST charging (round 4, B2)

`docs/MEMORY.md` documents the memory budgets; the round-4 change
relevant here is that the dominant VALUES allocation - the sqlparser
`Vec<Vec<Expr>>` AST (~3.3 GB for 1M narrow rows, measured) - is now
charged. The pre-parse token scan estimates AST bytes (`rows*512 +
atoms*3072 + atom bytes`, in `pg_compat::check_values_row_cap`) and
refuses with `53200` before `Parser::parse_sql` builds it when the
estimate exceeds the effective per-query limit; the estimate is also
reserved against the process-wide total for the duration of the parse
so a second concurrent oversized parse is refused pre-AST.
`plan_values_query` charges the same cost model (plus the flat plan)
against the statement budget. Default budgets are `min(RAM/8, 4 GiB)`
per query and `min(RAM/4, 4 GiB)` total (previously RAM/2 and 3·RAM/4).
