# Review-wirefuzz6 — round-6 auth throttle (`fix/wirefuzz5`)

**Verdict: NO-GO for merge to `main`.**

Two independent merge-blocking problems remain. (1) The per-IP / global
`53300` "too many attempts" refusal is issued *after* the password / HMAC
secret has been verified, and the refusal itself is returned immediately, so
an attacker gets unlimited **verified** guesses at hundreds-to-thousands per
second against a single username (measured up to 5.4k/s cleartext and 4.6k/s
on the replication door; the design doc claims "~20 verified guesses/s").
(2) Default `max_connections = 100` combined with sleeping failures (up to
30 s, per-IP cap 8) lets ~13–20 unauthenticated source addresses hold every
connection permit, so **all new logins — including valid credentials — are
refused `53300 too many connections`** for as long as the attacker keeps
looping.

The round-6 work does fix several things: correct logins are never delayed
by the throttle counters/queues (verified under full global queue and all
protocol doors), per-IP/global integer-overflow and memory-growth vectors are
bounded (50k-map cap measured at ~39 MB peak), and there is no username
enumeration oracle. Those do not outweigh the two blockers.

Review window: 2026-12-16 19:39 UTC – 20:xx UTC. No product source was
modified. Review artefacts: `scripts/review_wirefuzz6/` (`wf6.py`,
`bench6.py`, `speed6.sh`, `run_gates_srv.sh`, `run_fullsuite_srv.sh`,
`run_build_lap.sh`).

## Deciding evidence

### HIGH — `53300` queue refusal is sent after credential verification → throttle does not limit verified guesses

Code path (`src/pg/mod.rs:1023-1064`):

```rust
let result = match &self.inner.startup {
    StartupKind::Scram(h) => h.on_startup(client, message).await,
    ...
};
if throttled {
    match &result {
        Ok(()) => { ... throttle.record_success(ip, &presented_user); }
        Err(_) => {
            match throttle.claim_failure(ip, &presented_user) {
                Delayed(wait, permit) => { tokio::time::sleep(wait).await; ... }
                TooMany => return Err(PgWireError::UserError(Box::new(err_info(
                    "53300", TOO_MANY_ATTEMPTS_MESSAGE)))),
            }
        }
    }
}
```

The startup handler (`on_startup`) performs the full password / SCRAM
verification and returns `Err` only when the credential is wrong. The
throttle is consulted *after* that. Once the per-IP queue (8) or global
per-username queue (64) is full, every subsequent wrong guess is verified at
full speed and answered immediately with `53300`, while a right guess gets
`AuthenticationOk` (handler returns `Ok(())`). The attacker learns the
answer to each guess and pays no delay. Same shape in
`src/gateway/session.rs:1107-1139` (`write_auth_failure` is called after
`constant_time_eq` already failed) and `src/repl/net.rs:1002` (after HMAC
verification).

Round 5's `docs/review-wirefuzz5.md:47` had already noted that `53300`
refusals are "meaningless as a defence"; round 6's design doc
(`docs/design/AUTH-THROTTLE.md:186-190`) nevertheless claims "~20 verified
guesses/s" — that figure treats `53300` answers as non-guesses. Measured with
the branch release binary on the laptop (`~/bench/wf6-esuyo-server`,
`~/bench/wf6-esuyo-gateway`; default knobs, fresh `:memory:` server,
loopback-bound source addresses 127.0.0.2+, `max_connections=400` so the
connection limit does not mix in):

```
brute-pg-cleartext-1ips    n=400 workers=64 elapsed=0.36s  classes={28P01: 5, timeout_delayed: 8, 53300_auth_verified: 387}  verified_rate=1117.5/s
brute-pg-cleartext-10ips   n=400 workers=64 elapsed=0.37s  classes={53300_auth_verified: 344, timeout_delayed: 56}          verified_rate=1086.7/s
brute-pg-cleartext-100ips  n=400 workers=64 elapsed=0.08s  classes={53300_auth_verified: 400}                              verified_rate=5187.1/s
brute-pg-cleartext-1000ips n=400 workers=64 elapsed=0.07s  classes={53300_auth_verified: 400}                              verified_rate=5441.8/s
brute-pg-cleartext-1ips-9workers n=200 workers=9 elapsed=0.35s classes={28P01: 5, timeout_delayed: 8, 53300_auth_verified: 187} verified_rate=565.0/s
brute-pg-scram-1ips        n=200 workers=64 elapsed=0.37s  verified_rate=539.5/s
brute-pg-scram-10ips       n=200 workers=64 elapsed=0.41s  verified_rate=483.3/s
brute-pg-scram-100ips      n=200 workers=64 elapsed=0.20s  verified_rate=1009.0/s
brute-gw-scram-1ips        n=200 workers=64 elapsed=0.37s  verified_rate=547.7/s
brute-gw-scram-10ips       n=200 workers=64 elapsed=0.41s  verified_rate=484.6/s
brute-gw-scram-100ips      n=200 workers=64 elapsed=0.21s  verified_rate=953.8/s
brute-repl-1ips            n=300 elapsed=0.36s classes={wrong_verified: 5, timeout_delayed: 8, too_many_auth_verified: 287} verified_rate=833.1/s
brute-repl-10ips           n=300 elapsed=0.37s verified_rate=810.0/s
brute-repl-100ips          n=300 elapsed=0.07s verified_rate=4597.0/s
spray-1ips   n=200 usernames=1000 elapsed=0.36s verified_rate=561.9/s
spray-10ips  n=300 usernames=1000 elapsed=0.71s verified_rate=419.6/s
spray-100ips n=800 usernames=1000 elapsed=1.85s verified_rate=432.1/s
spray-1000ips n=1500 usernames=1000 elapsed=0.24s verified_rate=6167.3/s  (all 1500 were 28P01)
```

`timeout_delayed` entries are guesses the server verified and is sleeping
on; their outcome is still wrong (`28P01` would follow), and the client moves
on. The count of guesses the server verified in each row is essentially
`n/elapsed`. This is not a measurement artefact: even with 9 workers on one
IP (only 8 can sleep), 187 of 200 answers were immediate `53300` after
verification — 565 guesses/s against a single username from a single source
IP, versus the ~20/s claimed and the old branch's 10.7/s (round 5
measurement). `scripts/review_wirefuzz5/wf5_probe.py:412` computed
`normal = codes not in ("53300","")`, which is why round 5's design change
believed the queue cap bounded guesses; the cap does not delay the
verification at all.

A correct credential still works during the flood (`correct-*`, below), which
is exactly why the attacker can keep probing: the only signal they need is
success vs refusal.

### HIGH — unauthenticated connection-exhaustion DoS: sleeping failures hold all `max_connections` permits

Defaults are `max_connections = 100` in both `src/bin/esuyo-server.rs`
(~line 233) and `src/bin/esuyo-gateway.rs` (~line 121). A failed login
enters `tokio::time::sleep(wait).await` inside the connection task *while
holding the connection permit*, with per-IP cap 8 sleeping failures and
backoff up to 30 s. 13 source IPs × 8 = 104 sleeping connections fill the
permit pool. `max_connections=100` servers, 20 source IPs × 8 workers
looping wrong attempts (`scripts/review_wirefuzz6/wf6.py conn`):

```
conn-exhaust-default100 (PG):
  baseline_ok=True  flood_attempts=101643  flood_codes={28P01: 179, 53300: 101464}
  proc={rss_kb: 18564, threads: 11, fds: 152}
  correct_login_timeline: 12 samples (0.8s..9.6s) x 3 correct logins each
    -> 0/36 succeeded, every reply 53300; latencies 0.002-0.012 s
conn-exhaust-gateway-default100:
  baseline_ok=True  flood_attempts=92631  flood_codes={28P01: 173, 53300: 92458}
  proc={rss_kb: 6900, threads: 9, fds: 110}
  correct_login_timeline: 10 samples (0.8s..8.0s) x 3 correct logins each
    -> 0/30 succeeded, every reply 53300
```

Valid logins are refused with the connection-limit `53300 too many
connections` (not the auth-queue one) for the whole observation window, on
both the server and the gateway, with no credential needed and only
~150 TCP connections. The throttle's global per-username cap (64 sleeping)
does not help because it is per username: 50 distinct usernames × 8 =
400 sleepers were accepted with `max_connections=400`
(`resource-sleepers`: 410 FDs, 22 MB RSS, 11 threads), and during that flood
100,000 new connect/auth attempts succeeded at 7k–26k/s (`resource-100k-conn-attempts`:
`ok=100000 err=0`, 3.9 s in the latest run, 14.3 s earlier). The failure is
that failure-sleeping tasks are charged to the same scarce `max_connections`
pool as real sessions with no separate cap/queue.

### MEDIUM — F3 still incomplete: `record_success` halves `fails` with truncating integer division (`1 / 2 == 0`)

`src/auth_throttle.rs:720-745` does `s.fails /= 2` for both `by_ip` and the
global `by_user` entry. When a source IP has exactly one failure (the normal
state for password spraying one guess per username), any successful login
from that IP zeroes the per-IP counter and removes the entry. Measured
(`pawn` mode, laptop binary, defaults):

```
pawn-valid-account-interleave: 10 cycles of [one wrong guess against
  victim-k from 127.0.0.1, then a valid login as `esuyo` from 127.0.0.1]:
  wrong delays 0.0001-0.0003 s, success ~0.0002 s, all wrong replies 28P01
pawn-control-same-victim: 8 consecutive failures against one user,
  base 50ms knob: [0, 0, 0, 0, 0, 51, 101, 202] ms
```

So with any valid low-privilege account (or simply the victim's own ordinary
logins on the same NAT/IP) interleaved with one guess per distinct username,
the per-IP backoff/counters never accumulate and guessing stays at local
verification speed. The design comment says a valid account "must not zero
the backoff against another account"; for a single failure it does exactly
that.

### MEDIUM — replication global layer keyed on unauthenticated, attacker-chosen `node_id`

`src/repl/net.rs:1002` calls `claim_failure(peer_ip, &node_id)`, where
`node_id` comes from the unauthenticated HELLO. Rotating `node_id` gives each
attempt a fresh global per-username counter/queue. Measured with accelerated
knobs (`bypass-repl-fixed-node-id` vs `-rotating-node-id`, 120 wrong HMAC
attempts): fixed 0.20 s (592/s), rotating 0.12 s (970/s); both are fast
because of the `53300`-equivalent leak above, and the global layer never
engages for a rotating id. Only the per-IP layer still applies; a distributed
attacker who rotates both IP and `node_id` gets no global per-secret
resistance from the round-6 layer. (The cluster secret is normally high
entropy, which limits practical impact, hence MEDIUM.)

### LOW — environment parsing can truncate `u64` to `u32`

`config_from_env` (`src/auth_throttle.rs:197-241`) parses `u64`, then casts
`n.max(1) as u32` for thresholds/outstanding caps. `4294967296` (2^32)
`max(1)` → still `4294967296`, cast to `u32` → `0`; threshold 0 makes the
*first* failure delayed. Measured (`env-huge_rate_thresh`,
`ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD=4294967296`): wrong1 1.001 s, wrong2
2.001 s, correct `esuyo` login 0.000 s, server alive. Absurd values
(`BASE_MS=MAX_MS=u64::MAX`, threshold 1) make the second wrong attempt sleep
longer than the client's 3 s timeout (`wrong2=3.003 TIMEOUT`); the server and
correct logins stayed healthy (11 threads, 11 FDs, 15.9 MB). Not remotely
triggerable (operator config), hence LOW, but the saturating clamp should be
done before the cast (`n.max(1).min(u32::MAX as u64) as u32`).

### INFORMATIONAL — PG SCRAM accepts mismatched `n=` in client-first

`bypass-scram-n-vs-startup-pg`: startup user `esuyo` with `n=other`, `n=""`,
or `n="esuyo "` all authenticate; the throttle key remains the startup user,
so there is no throttle bypass (gateway rejects `n=` mismatches with 28P01;
empty `n=` accepted there too). Interop/robustness nit only.

## What passed / verified good

- **Correct logins immune to throttle queues/backoff**: under continuous
  wrong-credential floods, 3/3 correct logins succeeded on each door
  (`correct-*`): PG cleartext 0.3–0.4 ms, PG SCRAM 2.6–2.7 ms, gateway SCRAM
  2.1–2.3 ms, replication 0.2–0.3 ms; full global queue (64 global sleepers,
  flood codes `{28P01: 74, 53300: 54}`): 0.4–1.0 ms, 3/3 ok. This is the
  non-lockout property the design intended, and it holds apart from the
  connection-limit exhaustion above.
- **No username enumeration oracle observed**: username variants
  (`ESUYO`, `Esuyo`, trailing/leading spaces, Cyrillic `е`, fullwidth `ｅ`,
  zero-width space) all fail 28P01 with same-shaped errors; only exact
  `esuyo` authenticates; startup param key case `User` fails with `user ""`.
  Wrong attempts against unknown vs known users produce same 28P01 shape
  (delays are driven only by failure count).
- **Time/backoff semantics**: idle-window decay works (`time-idle-window-decay`:
  10 fast failures then 11th delayed 50 ms; after 2.5 s idle next failure
  0.000 s). Global halving on success works as documented
  (`time-global-halving`: 14 cross-IP failures against `esuyo` gave 41/82/101
  ms; valid login; next wrong failure 0.000 s because 14→7 is below the
  global threshold 10). Code uses `Instant::now()` throughout, so wall-clock
  jumps do not affect counters (verified by inspection; no clock-jump test).
- **Memory caps / eviction at the real 50k cap**: `WF6_CAP_N=50000`
  (`cap` mode, `BASE_MS=MAX_MS=0`): 50,000 distinct username pairs in 23.95 s,
  RSS 14.4 → 32.5 MB (peak 39.4 MB), 11 threads, 10 FDs, latency p50 12 ms,
  p99 43.9 ms, max 282 ms; sequential requests at full size 0.8 ms (first
  25 ms after flood); correct logins during continuing flood 20/20 ok,
  max 35 ms. Eviction to 45k on cap works and memory stays bounded.
  At N=12000: 2.2 s, RSS 21.5 MB, p99 12.3 ms, sequential 0.2–0.4 ms.
- **Env robustness (no panic/crash)**: zero values, `u64::MAX`, malformed
  strings, `MAX_TRACKED=1`, `GLOBAL_THRESHOLD=2^32`: server alive and correct
  logins fast in all cases (see LOW above for the delay quirks).
- **No crashes/leaks from flood**: threads stayed 11 (server) / 9 (gateway),
  FDs bounded by connection count, RSS 14–24 MB across all flood probes.
- **Connection limit itself works** (53300 too many connections), and
  gateway does not trust XFF-like options (`gateway-xff-option` delayed as
  same IP), and source IPs are independent between connections; SSLRequest
  gets `N`; protocol 3.2 accepted; replication node_id rotation exists (see
  MEDIUM).

## Gates

All run on the server (`miguel@192.168.5.40`, `~/bench/wt-review-wirefuzz6-srv`)
under one process at a time; build/test executables were deleted after runs.

| Gate | Result |
| --- | --- |
| `cargo fmt --all -- --check` | exit 0 (`~/bench/wf6-fmt.log`) |
| `cargo clippy --all-features --all-targets -- -D warnings` | exit 0, 40.9 s (`~/bench/wf6-clippy.log`) |
| `cargo test --all-features --lib auth_throttle` | 13 passed, 0 failed, 601 filtered, exit 0 (`~/bench/wf6-libtest.log`) |
| `cargo test --all-features --no-fail-fast` (full suite, suite slots) | exit 0; 189 result lines; **2239 passed, 0 failed, 25 ignored** (`~/bench/wf6-fullsuite.log`) |
| `cargo test --all-features --test pg_protocol` ×3 | run 1: **39 passed, 0 failed**, 2.65 s, exit 0 (`~/bench/wf6-pgproto-1.log`); run 2: **hung** >15 min in `pgwire_binary_copy_date_and_interval` (`tests/pg_protocol.rs:2764`), script `timeout 900` killed it (RC=124) (`~/bench/wf6-pgproto-2.log`); run 3: **39 passed, 0 failed**, 4.49 s, exit 0 (`~/bench/wf6-pgproto-3.log`) |

`pg_protocol` hang note: 2 of 3 runs passed (39/39), 1 of 3 hung in
`pgwire_binary_copy_date_and_interval` (test at `tests/pg_protocol.rs:2764`)
and required the 900 s timeout; the identical test also passed in the full
suite (line 1850 of `wf6-fullsuite.log`). No orphan test process remained
after the timeout (checked with `ps`). It was not root-caused within the
window; the gate "pg_protocol alone ×3" is therefore **not clean** and this
flake/hang needs owner attention before merge.

## Speed comparison (section 3 requirement)

3 alternations, each alternation `main new new main` (12 timed runs total),
fresh `:memory:` server per binary, loopback port 20549, all timing commands
wrapped in `~/bench/run/quiet`, 100k single-row INSERTs and 5M-row COPY,
`psycopg` client, `scripts/review_wirefuzz6/bench6.py`. Binaries:
`NEW=~/bench/wf6-esuyo-server` (branch release build),
`MAIN=~/bench/wt-review-perf8/esuyo-server-main-rel` (main snapshot built
19:32 UTC). Laptop load during run was 1.3–2.3 (quiet slot held for every
timing invocation). All runs `codes=[]`.

| Workload | main mean (6 runs) | branch mean (6 runs) | delta |
| --- | --- | --- | --- |
| INSERT 100k | 4.7047 s (range 4.5223–4.8563) | 4.7480 s (range 4.6355–4.8715) | **+0.92 %** (branch slower) |
| COPY 5M | 2.2086 s (range 2.1611–2.3196) | 2.1355 s (range 2.0903–2.2276) | **−3.31 %** (branch faster) |

Both workloads are within the 3 % requirement (INSERT +0.9 %, COPY −3.3 %).
Raw log: `~/bench/wf6-speed.log` on the laptop. (Not a rigorous
microbenchmark environment: shared laptop, other workers' processes were
present; ordering was alternated to reduce drift.)

## Not done / limitations

- No real network RTT or TLS listener test; all probes ran on loopback
  (IPv4) with loopback-bound source addresses emulating distinct IPs.
- No IPv6 listener probe (IPv6 parse path inspected only).
- No system-clock-jump test (`Instant` monotonicity verified by code
  inspection).
- Replication probes use the raw HMAC handshake from
  `scripts/review_wirefuzz/wirefuzz.py`; no full replication data stream
  test. No 10,000-pair × 64-sleepers-at-once test (connection limit caps at
  100/400); the 50k cap eviction was measured with `BASE_MS=MAX_MS=0` (no
  sleepers), not with 50k live sleepers (impossible under default
  `max_connections`).
- Fuzzers were not rerun; gates relied on the existing unit/integration tests
  plus the full suite.
- Round-6 `pg_protocol` run 2 hang was not root-caused within the window.
- The main comparison binary was reused from the perf8 worktree snapshot
  rather than rebuilt ad hoc (source snapshot verified to be current main at
  the time the perf8 worker built it).

## Cleanup

- Server: `~/bench/wt-review-wirefuzz6-srv/target` deleted (8.7 GB freed;
  `du` of remaining source tree 34 MB), test executables deleted after every
  run, source archive removed; small gate logs (`~/bench/wf6-*.log`,
  `wf6-fullsuite.done`) kept for reference. Free disk on server 71 GB; no
  other worker's directories touched, no leftover `pg_protocol`/cargo
  process.
- Laptop: `~/bench/wt-review-wirefuzz6/src` copied source, `~/bench/wf6-*`
  binaries and logs kept for reference (43 MB total), all `:memory:` servers
  stopped via harness `stopall()`; our `/dev/shm/wf6-target` and
  `/dev/shm/wf6probe` deleted; no own processes and no listener on ports
  20500–20549 (`ss`/`pgrep` checked). Remaining `/dev/shm` usage (16 GB) is
  other workers' directories, untouched.
- Worktree: only `docs/review-wirefuzz6.md` and
  `scripts/review_wirefuzz6/*` added; leader to commit. No product files
  modified.
