# Authentication throttling (round-4 redesign)

Status: implemented in `src/auth_throttle.rs`, wired into the
PostgreSQL-wire door (`src/pg/mod.rs`), the gateway
(`src/gateway/session.rs`) and the replication handshake
(`src/repl/net.rs`). Supersedes the round-3 `reserve_for` design.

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
  (correct or wrong) from the victim's own address at all. The
  cost of dropping the old global soft key is that credential
  stuffing spread over many IPs is bounded per-IP (each address
  gets its own threshold/backoff) rather than per-account; that is
  the accepted trade for removing the account-lockout vector.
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
- **(d) Success resets.** `record_success` clears the IP/pair
  failure counters at once; in-flight delayed failures keep only
  their (already-claimed) outstanding slot until answered.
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
`ESUYO_AUTH_THROTTLE_MAX_OUTSTANDING` (see `ThrottleConfig`).
With throttling off, `claim_failure` always returns a zero delay.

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
