# Authentication throttling (round-4 redesign, round-5 global layer)

Status: implemented in `src/auth_throttle.rs`, wired into the
PostgreSQL-wire door (`src/pg/mod.rs`), the gateway
(`src/gateway/session.rs`) and the replication handshake
(`src/repl/net.rs`). Supersedes the round-3 `reserve_for` design.
Round 5 (review-wirefuzz5 F1/F2/F3) adds the global per-username
layer described in the round-5 section below; the round-4
"verify first, only failures pay" rule is unchanged throughout.

## The round-3/4 bug

Round 3 fixed the parallel-burst race by reserving (counting +
claiming the next backoff slot) *before* authentication on every
attempt. That closed the race but queued **every** login -
including a correct-password one - behind an accumulating
`next_allowed`: 40 wrong same-IP attempts pushed three legitimate
logins past a 90 s client deadline (up to ~17 min at the 30 s cap),
and the accumulated per-username queue let an attacker anywhere
lock out a named user (~2 s × N). The same queue made
`pg_protocol::concurrent_clients` (16 parallel correct SCRAM
logins) take 211 s. The round-3 code also contradicted its own
documented "never grows past `user_max_delay`" property.

## Design: verify first, only failures pay

One rule replaces the mechanism: **the credential check always
runs immediately; only a verified failure claims a delay, and it
pays that delay before its failure response is sent.**

1. No pre-auth reservation, no sleep before the check, on any of
   the three doors.
2. On success, `record_success` resets the failure counters for
   the source IP and the `(IP, username)` pair. Delayed failures
   already in flight are not themselves reset: their permits keep
   their outstanding slots until they wake and are answered, and
   completing one never re-counts it.
3. On failure, the caller invokes `claim_failure(ip, user)`,
   which atomically (one mutex over both maps):
   - refuses with `TooMany` if `max_outstanding` (default **8**)
     delayed failures from this IP are already sleeping - the
     caller sends the too-many-attempts error immediately
     (SQLSTATE `53300` on the PG/gateway doors, the handshake
     error text on replication) and holds no task;
   - otherwise increments the per-IP and per-`(IP, username)`
     failure counters and returns the wait charged to *this*
     failure: 0 up to `threshold` (default 5) consecutive
     failures, then base (1 s) doubling per failure, capped at
     `max_delay` (30 s, per IP) and `user_max_delay` (2 s,
     per pair) respectively. The caller sleeps that long holding
     the returned permit, then sends the ordinary failure
     response; dropping the permit frees the outstanding slot.

Properties by construction:

- **(a) Correct logins are never delayed.** They never call
  `claim_failure`. Same-IP or same-username wrong attempts in
  flight or queued cannot touch a correct login's latency
  (measured: three sequential correct logins during 40- and
  400-attempt bursts complete in milliseconds on all three doors).
- **(b) Bounded, per-key backoff.** A failure pays at most the
  `max_delay` cap (30 s), measured from its own claim instant -
  there is no shared accumulating queue, so the aggregate queued
  delay that caused the lockout cannot form. The username
  component is keyed by `(IP, username)`, not globally by
  username: the pair wait can never exceed `user_max_delay`, and
  an attacker on another address cannot delay a victim's attempts
  (correct or wrong) from the victim's own address at all. (As
  originally shipped in round 4 this also meant credential
  stuffing spread over many IPs was bounded only per-IP; round 5
  closes that - see below - with a global per-username layer
  that is still failure-only.)
- **(c) Parallelism buys nothing.** The claim is atomic: in a
  burst, failures claim successive backoff steps (1 s, 2 s, 4 s,
  ...) in claim order instead of sharing one short slot, so at
  most the first `threshold` guesses are answered instantly and
  the rest are staggered. Only failing attempts consume slots,
  and at most 8 delayed failures per IP may be sleeping at once;
  beyond that, attempts are refused immediately. (Those refusals
  necessarily happen after the credential check - that is the
  price of (a): the server cannot know a password is correct
  without checking it. What the cap bounds is held tasks and
  queued delay, which is what made the old design exhaust
  connections and lock out legitimate users.)
- **(d) Success resets (round 5: partially).** `record_success`
  removes the `(IP, username)` pair counter at once, but only
  *halves* the per-IP counter (F3: a valid low-privilege account
  on the same IP must not zero the backoff against another
  account - 30 s halving to a ~2 s-class component instead of
  restarting) and halves the global per-username counter and its
  rate debt (F1 trade-off below). In-flight delayed failures
  keep only their (already-claimed) outstanding slot until
  answered.
- **(e) Uniform doors.** PG wire (multi-round SCRAM/MD5/cleartext:
  the claim happens on the final, failing round, before the error
  response is returned to pgwire), gateway (claim inside
  `write_auth_failure` on the cleartext/MD5/SCRAM 28P01 paths),
  replication (HMAC verified first; a correct shared secret is
  admitted immediately, a mismatch claims/refuses as above).

Sequential wrong attempts observe the familiar shape
`0,0,0,0,0,1s,2s,4s,8s,16s,30s,30s...`; previously this appeared
as a delay *before* the next attempt, now the same wall-clock is
paid *after* the failed attempt, before its error. Existing
timing-sensitive behaviour (e.g. `pg_auth_failures_are_throttled_after_threshold`)
is preserved.

Configuration: `ESUYO_AUTH_THROTTLE=off`,
`ESUYO_AUTH_THROTTLE_THRESHOLD`, `ESUYO_AUTH_THROTTLE_BASE_MS`,
`ESUYO_AUTH_THROTTLE_MAX_MS`, `ESUYO_AUTH_THROTTLE_USER_MAX_MS`,
`ESUYO_AUTH_THROTTLE_MAX_OUTSTANDING`,
`ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD`,
`ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS`,
`ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC`,
`ESUYO_AUTH_THROTTLE_GLOBAL_MAX_OUTSTANDING` and
`ESUYO_AUTH_THROTTLE_MAX_TRACKED` (see `ThrottleConfig`).
With throttling off, `claim_failure` always returns a zero delay.

## Round 5: global per-username layer (F1), hard caps (F2), success halving (F3)

Review-wirefuzz5 measured the round-4 trade directly: with the
global per-username key gone, 120 wrong guesses against one user
ran at ~120/s from one address but ~4,377/s from 100 addresses
(accelerated knobs), versus ~18/s even from 100 addresses for the
previous round-3 design. Per-IP throttling alone gives a
distributed attacker a fresh free threshold per address. The fix
keeps the round-4 invariant - **a correct password is never
delayed, by anything, ever** - and re-adds global resistance
entirely on the failure side:

1. **Global exponential backoff.** One counter per *presented*
   username (all source IPs together). After
   `global_threshold` (default **10**) failures, a failure pays
   base (1 s) doubling per failure, capped at `user_max_delay`
   (**2 s**, the owner's documented soft cap). The counter
   resets after `global_window` (default **600 s**) with no
   failure for that username (idle decay, applied on the next
   failure and virtually in `delay_for`).
2. **Global failure-response rate (GCRA).** At most
   `global_rate_per_sec` (default **20**) failure responses per
   second per username across all addresses, with a burst
   allowance of `global_threshold`. A failure beyond the burst
   is assigned the next slot `1/rate` after the previous slot
   (theoretical-arrival-time accounting), so 100 addresses
   cannot complete more than ~20 guesses/s against one username
   no matter how parallel they are - the exponential cap alone
   would still allow `concurrency / cap` guesses/s. At most
   `global_max_outstanding` (default **64**) delayed failures
   per username may sleep at once across all addresses; beyond
   that the failure is refused immediately with `53300`
   (counting neither a slot nor a failure, exactly like the
   per-IP cap). With the defaults the worst added wait is the
   queue horizon `64 x 50 ms + 2 s`, bounded and charged only to
   wrong attempts.
3. **`record_success` halves, never zeroes, the shared
   counters.** The pair counter is removed. The per-IP counter
   is halved (F3). The global counter and its GCRA debt are
   halved toward now. Rationale for not zeroing the global
   counter on a victim success: zeroing would hand anyone who
   can trigger one legitimate login a completely fresh guess
   allowance, so a deep attack (40 failures) would drop to zero
   instead of merely to 20 (still in backoff) - and an attacker
   who actually knows the password needs no guesses regardless.
   Halving is the documented trade: repeated legitimate logins
   do drain a counter, but each success only halves it.
4. **Hard memory caps (F2).** Each map - by-IP, by-(IP,user),
   by-user - is capped at `max_tracked` (default **50,000**
   entries). Inserting a new key at the cap evicts a batch of
   the oldest *idle* entries (nothing sleeping) down to 90% of
   the cap, one scan per batch. The 1 h TTL prune remains, but
   the maps are now hard-bounded even with nothing expired:
   100,000 distinct usernames cannot grow them past ~50,000
   entries each. Documented cost: an attacker flooding 50k
   distinct usernames can evict a victim's global counter
   (oldest idle first); that only degrades guessing resistance
   while the flood runs, and correct logins are unaffected.
5. **No enumeration oracle.** The global key is the presented
   username string. A nonexistent user and a real user with the
   same failure history get byte-identical counters, slots,
   delays and error text - existence is never consulted. (The
   presented string is the only input; an attacker probing two
   different names sees two independent, identically-shaped
   counters.) Re-probed in round 6: unknown vs known timing and
   text remain identical.

Threat model, honestly: a distributed attacker against one
username is now limited to ~20 verified guesses/s (plus the
2 s-class backoff for low-concurrency sequential attackers,
~0.5/s) at default knobs, from any number of addresses; a
single-address attacker is limited further by the per-IP
backoff/caps as before. What this does *not* do: password
guessing against *many different usernames* is still bounded
only per-IP/per-pair (each name has its own global counter,
by design - a single global pool would let an attacker exhaust
it and delay failures for unrelated users, and the memory caps
bound the per-name state instead). Correct logins remain
immune to all of it, including a full global queue: they never
claim a slot.

## Companion change: VALUES AST charging (round 4, B2)

`docs/MEMORY.md` documents the memory budgets; the round-4 change
relevant here is that the dominant VALUES allocation - the
sqlparser `Vec<Vec<Expr>>` AST (~3.3 GB for 1M narrow rows,
measured) - is now charged. The pre-parse token scan estimates
AST bytes (`rows*512 + atoms*3072 + atom bytes`, in
`pg_compat::check_values_row_cap`) and refuses with `53200`
before `Parser::parse_sql` builds it when the estimate exceeds
the effective per-query limit; the estimate is also reserved
against the process-wide total for the duration of the parse so
a second concurrent oversized parse is refused pre-AST.
`plan_values_query` charges the same cost model (plus the flat
plan) against the statement budget. Default budgets are now
`min(RAM/8, 4 GiB)` per query and `min(RAM/4, 4 GiB)` total
(previously RAM/2 and 3·RAM/4).
