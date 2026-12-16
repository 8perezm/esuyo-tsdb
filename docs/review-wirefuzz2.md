# Security re-review (round 2) of the wirefuzz network-surface fixes

Branch `fix/wirefuzz` merged with `main` at `7207e77`
("Merge branch 'main' into fix/wirefuzz"). **No product source was
changed by this review.** Deliverables: this report, the probe
harness under `scripts/review_wirefuzz2/` (`probe2.py`,
`values_probe.py`, `gwstall_probe.py`, `extra_probe.py`,
`authcodes_probe.py`, `run_all2.sh`), raw JSONL results in
`scripts/review_wirefuzz2/results/`, and coverage-guided fuzz
targets under `fuzz/`.

Scope: re-verify round-1 fixes H-1 and M-1..M-5
(`docs/review-wirefuzz.md`), try to break each fix, and fuzz the
new decoders. The round-1 report in-tree is truncated at LOW L-1
(also in commit `c932867`), so LOW items were re-derived from the
round-1 raw results (`scripts/review_wirefuzz/results-run-all.jsonl`).

Environment: release binaries built on the shared Linux server
(`flock -s ~/bench/bench.lock`, `CC=ccwrap`, 5m29s) and copied to
the bench laptop; all dynamic probing on loopback-only servers
started by the harness (own PIDs, killed at exit), ports
19200–19249. Gates were run on the server copy of this tree.

## Verdict per round-1 item

| Item | Verdict |
|---|---|
| H-1 stack-overflow abort (query shape) | **Original shapes fixed; bypass remains** — VALUES-fold crash, new HIGH H2-1 below |
| M-1 no-secret replication | **Fixed** (refusals + mutating admin gated; read-only status by design) |
| M-2 repl frame pre-allocation | **Fixed** (chunked incremental MAC, per-type caps; RSS-flat under declared-huge stall) |
| M-3 user-existence oracle | **Text/timing fixed; salt oracle remains** — MEDIUM M2-1, LOW L2-2 |
| M-4 no brute-force throttle | **Works sequentially; two bypasses** — MEDIUM M2-3 |
| M-5 frame memory exhaustion | **Memory bounded; budget starvation remains** — MEDIUM M2-2 |

## 1. Findings

### HIGH

**H2-1 — Residual stack-overflow abort via query-shape `VALUES`
with ≥ ~30k rows (bypass of the H-1 fix).**
`SELECT * FROM (VALUES (1),(1),…(30000 rows)) AS v(a)` aborts the
whole server (`thread 'tokio-rt-worker' has overflowed its stack /
fatal runtime error: stack overflow, aborting`, rc −6/SIGABRT).
Minimal repro: `scripts/review_wirefuzz2/values_probe.py`
(standalone shape: 20000 rows OK, 30000 rows crash; FROM/CTE/
UNION-operand shapes crash at 50000; `INSERT … VALUES` is fine to
100000 because it uses a different path). Also confirmed:
`INSERT INTO t SELECT … FROM (VALUES …50000…)` crashes, and
through the gateway the backend dies (client gets `08006`,
gateway stays up — one authenticated query kills the backend for
every gateway client). Prerequisites: any authenticated PG user
(trust used in repros only for minimalism; the path is post-auth
planning, reachable under SCRAM/MD5/cleartext identically).

Root cause: `plan_values_query` (`src/sql/plan.rs:6565`) folds
VALUES rows into a left-deep `Box<QueryPlan::Union>` chain with no
row cap; both planning/evaluation and `Box` drop recurse over that
chain. The H-1 token scanner (`MAX_SET_LEGS=128`,
`src/sql/pg_compat.rs:4406`) counts UNION/EXCEPT/INTERSECT
*keywords* — a VALUES list contains none, so the fix never sees
this shape. Suggested fix (best first): plan query-shape VALUES as
a flat rows node (like the INSERT path) executed iteratively, so
arbitrarily many rows work; short-term mitigation: cap query-shape
VALUES rows (e.g. 4096) with `54001`. A regression test at
100k rows belongs with either variant.

### MEDIUM

**M2-1 — SCRAM salt oracle remains (M-3 partially fixed).**
Error text, SQLSTATE and timing are now identical (§2), but the
server-first salt still distinguishes known from unknown users in
two connections: known user `esuyo` → random salt per connection
(6 distinct/6 sampled); unknown `ghost_user` → deterministic salt
(1/6) derived by HMAC from the username (`mock_scram_credentials`,
`src/pg/mod.rs:764`), stable across server restarts
(`MVY3I/JixA38lGT6P6bZfQ==` before and after). An attacker who
connects twice as `victim` learns existence from salt equality —
no password attempt needed. Fix is small: use a fresh random salt
per connection for unknown users too (the mock stored-key can stay
deterministic; nothing requires the salt to be deterministic).

**M2-2 — 256 MiB frame budget can be exhausted indefinitely by
four stalled frames (M-5 availability residual).**
Memory is bounded (§2), but the *charge* is held for as long as
the declaring connection stalls: four authenticated connections
each declaring a 64 MiB Bind frame and sending nothing exhaust
the budget (`src/pg/mod.rs:8152`, default 256 MiB). While held,
every legitimate PG query fails `54000` and gateway clients fail
`08006` (new) / `57P03 no eligible node` (existing) — full
service denial by one authenticated user with four sockets, until
they disconnect. Gateway equivalent confirmed
(`gwstall_probe.py`: 4/6 stalls held). The `--idle-timeout-secs`
mitigation works when set (with `3`, stalls were dropped and
service recovered; `extra_probe.py` idle3 cases), but the default
is `0` (disabled) on both binaries. Suggested fixes: a non-zero
default post-auth idle timeout, and/or per-connection inflight
caps plus aging of charges, so no single tenant can hold the
whole process budget indefinitely.

**M2-3 — Auth throttle: parallel-burst and empty-user bypasses
(M-4 partial).**
Sequential behaviour works (delays 1, 2, 4, 8 s doubling; §2).
Two gaps:

1. *Check-then-record race.* `delay_for`
   (`src/pg/mod.rs:949`) reads `next_allowed`, the caller sleeps,
   and `record_failure` runs only after the attempt completes
   (line 971). Forty concurrent attempts after the threshold
   finished in 2.01 s wall (min 0.001 s, median 2.001 s): the
   sleeps overlap, so throughput scales with connection count
   (up to `--max-connections`) instead of serialising per
   user/IP. Fix: increment/reserve at check time.
2. *Empty-username attempts are never delayed.* The delay gate
   requires a non-empty presented user (`src/pg/mod.rs:945`);
   an 8-attempt empty-user flood measured all 0.0 s. The per-IP
   counters still increment (line 971) but are never consulted
   for such attempts. Fix: apply the per-IP delay regardless of
   username emptiness.

Collateral-damage note (design tradeoff, not a bypass): the
per-IP hard delay means a legitimate user sharing an IP with an
attacker waited 16.0 s (PG) / 30.0 s (gateway, after a ghost-user
flood) for a correct password; from a different IP the per-user
soft cap kept it at ≤ 2.0 s.

### LOW

**L2-1 — Legitimate-query limits far below PostgreSQL.**
First refusal at 130 UNION legs (129 OK); JOIN chains refused
somewhere above 257 tables (≤ 256 joins by `MAX_JOIN_CHAIN`,
`src/sql/plan.rs:8224`). Generated/ORM queries with a few hundred
UNION legs get `54001` where PG accepts orders of magnitude more.
Recommend raising the leg cap (e.g. 1024) only together with
iterative set-operation planning/evaluation/drop — raising the
scanner cap alone would re-expose recursion at higher depth.

**L2-2 — SCRAM unknown-user error leaks the configured username.**
Unknown-user and wrong-password SCRAM errors are now
byte-identical — including `user "esuyo"` for a presented
`no_such_user_xyz`. That is perfect indistinguishability at the
cost of telling any unauthenticated caller the operator-chosen
username (md5/cleartext echo the *presented* name, PG-style).
Usernames are not secrets in the PG model, but an operator who
chose an obscure `--user` presumably did not intend it as a
beacon. (This also makes the round-1 harness's
username-normalisation comparison report a false negative; the
texts are in fact identical.)

**L2-3 — `SET <anything>` is silently accepted.**
`SET esuyo_repl_insecure_loopback = on` (and variants) return
`CommandComplete` with no error and no effect (replication config
is startup-only). PG would reject unknown GUCs (`42704`).
Harmless for security, but an operator could believe a setting
took effect. Suggest rejecting unknown parameters as PG does.

**L2-4 — md5/cleartext timing: ~8 µs statistical residue.**
n=2000 interleaved pairs each mode, throttle off: SCRAM
unknown-vs-wrong is a clean null (medians 5.343 vs 5.344 ms,
z = 0.85, P(a>b) = 0.508). md5 (0.337 vs 0.329 ms, z = 3.3,
P = 0.530) and cleartext (0.341 vs 0.334 ms, z = 6.8, P = 0.562)
show a statistically detectable ~8 µs / ~2% effect that needs
thousands of pristine-loopback samples per guess and is far below
real-network jitter. Error codes are identical (`28P01`;
`authcodes_probe.py`). Informational.

**L2-5 — Cosmetic:** `esuyo-server admin` usage advertises a
`snapshot` operation that the parser rejects ("unknown admin
operation \"snapshot\""). Either implement or drop from usage.

**L2-6 — Fuzz-found panic on malformed `VACUUM (` (contained).**
The `sql_parser` fuzz target died after 994,517 executions on the
8-byte input `VACUUM\n(`: `slice index starts at 2 but ends at 1`
at `src/sql/ts_syntax.rs:2361` — `skip_balanced` on the
unterminated option group returns `toks.len()`, the guard only
rejects `> toks.len()`, and the slice `toks[j+1..end-1]` inverts.
On the wire the panic is contained per-connection (client gets
`XX000 internal engine error`, server survives; verified live for
`VACUUM\n(`, `VACUUM (`, `VACUUM (FULL`), so this is a robustness/
log-noise bug, not an availability one. (`VACUUM (FULL` is even
accepted as a successful no-table vacuum — unbalanced parens
should error.) Artifact:
`scripts/review_wirefuzz2/results/fuzz-crashes/sql_parser-crash-f6ea2f77`;
replay: `sql_parser <artifact>` → panic, rc 77.

Residual-by-design note: in `--repl-insecure-loopback` mode the
read-only `status` admin op (and replication reads) remain open
to any local process — documented in the startup WARNING and CLI
help; the fix correctly keeps it opt-in. Operators should treat
the flag as "any local user gets read access", which the refusal
messages now state plainly.

## 2. Fix verification (what was attacked, what held)

**H-1 shapes** (`probe2.py --phase depth`, results in
`results/depth3.jsonl`): flat UNION 129 legs OK, 200/1000/10000/
100000 → `54001`; parenthesised/AND/OR/plus/concat/CASE/function/
cast (255 OK, 256 `54001`)/NOT/subscript/JSON-operator/array/row/
subquery/EXISTS/IN nesting → `54001` or `42601`; JOIN 257 tables
OK, 1000/10000/comma-join-1000 → `54001`; CTE chain 100000 OK;
window/coalesce nests → `54001`; IN-list 1M OK; extended-protocol
Parse/Bind/Execute, EXPLAIN, COPY(SELECT), PREPARE on the
100k-union shape → `54001`; deep CHECK/generated-column CREATE →
`54001`; view self-reference → `42P01`; view chain refused at
depth 17 with `42804` (planner cap 16). The single failure is
H2-1 above.

**M-1** (`--phase config`, `results/config.jsonl`; `--phase repl`):
no-secret loopback without flag → exit 1 with explanatory refusal;
non-loopback even *with* the flag → exit 1; `--follow` without
secret/flag → exit 1; loopback with flag starts (WARNING printed).
On an insecure-loopback server, `status` works; promote/demote/
compact/add-node/remove-node refused over the protocol *and* via
the `admin` CLI (exit 1, "requires a cluster secret"). Forged
valid-MAC frames (unknown type 99, empty admin, huge manifest
count, garbage/deep-JSON Raft payloads, max-seq subscribe, wrong
seq, bad MAC) left the server healthy; a 10 MiB heartbeat was
closed by its per-type cap.

**M-2** (`results/repl.jsonl`): an Entries frame declaring 256 MiB
with 1 MiB sent then stalled — VmSize flat, RSS +~1 MiB (the bytes
actually sent), i.e. chunked incremental-MAC reads hold. Repl
handshake throttling engages after 5 wrong proofs
(times 0,0,0,0,0,1.0,2.0,2.0 s; correct proof then waits 2.0 s
same-IP, 0.0 s immediately after success resets).

**M-3** (`--phase salt`, `--phase timing`, `authcodes_probe.py`):
error SQLSTATE/text identical across unknown/wrong for SCRAM
(byte-identical incl. configured username, L2-2), md5 and
cleartext (presented-username echo); 2000-sample interleaved
timing null for SCRAM (L2-4). Residual: salt oracle M2-1.

**M-4** (`--phase throttle`): sequential doubling verified
(1/2/4/8 s; attacker next attempt 28 s; correct-password same-IP
honoured after 16 s; other-IP correct ≤ 2.0 s during floods;
gateway same). Round-1 harness auth phase: 30 sequential wrong
attempts now take 99 s (0.3/s) in every mode instead of being
unthrottled. Residuals: M2-3.

**M-5** (`--phase memory`, `gwstall_probe.py`): 200 connections
declaring stalled 64 MiB Bind frames — RSS 12948 → 14288 kB,
exactly 4 charges held (budget works, no pre-allocation);
1000 half-open logins — RSS 31564 kB, 1013 fds, legitimate work
unaffected; gateway RSS flat (~4.8 MB) under 60 stalls. Residual:
charges held indefinitely starve service (M2-2); with
`--idle-timeout-secs 3` they are reaped and service recovers.

## 3. Round-1 regression harness

`run_all2.sh` (round-1 `run_all.sh` pointed at round-2 binaries)
re-ran all phases on the laptop: **187/188 cases ok** (round 1:
183/188). Diffs, all improvements or harness artifacts:

- hostile corpus now *completes* (346 queries: 204 error, 142 ok,
  no EOF) where round 1 died at query #60 (`union-chain`);
- `repl-withsecret` correct-proof admin status works (round 1:
  handshake refused);
- `repl-nosecret forged-admin-status` now answers read-only
  status on the insecure-loopback test server — by design (§2);
- the single `ok=false` is
  `scram-error-text-identical-unknown-vs-wrong`: texts are
  byte-identical, but the harness normalises the *presented*
  username while the server message carries the configured one
  (L2-2) — harness false negative.

## 4. Coverage-guided fuzzing

Fuzz targets (`fuzz/`): `sql_parser` (full Engine path),
`pgwire_decoder` (gateway `read_frame` + payload parsers +
SCRAM client-first), `repl_frame_decoder` (frame header bounds +
WAL payload decode), `wal_record_decoder` (decode→encode→decode
round-trip). Build notes for this server (zig-cc only, no gcc):
global `RUSTFLAGS="-Zsanitizer=address"` plus `--target` (so
proc-macros build for host), `-Zbuild-std`, and a cc/c++ wrapper
(`scripts/review_wirefuzz2/ccasan.sh`) that translates the Rust
target triple for zig and unpacks rustc's
`-Wl,--whole-archive <asan.a>` (zig rejects it).

Results (20 min/target, parallel, `-timeout=25`,
`-rss_limit_mb=2048`; `new_units_added: 0` throughout because the
seed corpus was a single directory reused across attempts —
mutation still explored via in-memory corpus):

| target | executions | outcome |
|---|---|---|
| `pgwire_decoder` | 104,827,736 (87k/s) | clean, no artifacts |
| `repl_frame_decoder` | 595,808,620 (496k/s) | clean, no artifacts |
| `wal_record_decoder` | 386,586,310 (322k/s) | clean, no artifacts |
| `sql_parser` | 994,517 (~1 min, 15.8k/s) | **crash → L2-6** (`VACUUM\n(` slice panic, wire-contained) |

`sql_parser` was continued with `-ignore_crashes=1`: it ran
5,402,669 further executions (~6 min) and then aborted on the
same `ts_syntax.rs:2361` panic with a second minimized input
(`\nVACUUM(`, artifact `crash-7ec13397…`) — with panic=abort in
the fuzz profile `-ignore_crashes` cannot keep the process alive
past a panic, so total `sql_parser` coverage before abort is
~6.4M executions, all terminating on the one L2-6 bug. The other
three targets (497M executions combined) found nothing.

## 5. Gates

On the server copy of this tree (`7207e77` + review additions,
which touch no product source):

- `cargo fmt --check` — exit 0
- `cargo clippy --all-features --all-targets -- -D warnings` — exit 0
- `cargo test --all-features --no-fail-fast` ×2 — **2170 passed,
  0 failed, 25 ignored** each run (188 test-result groups)

## 6. Performance spot-check (inconclusive)

100k single-row INSERTs, standalone, baseline binary
(`~/bench/review-int14/esuyo-server`) vs this branch, alternating
rounds on the shared laptop (load ~3, other workers' builds
running; `quiet` slots were occupied, so this is indicative only):
baseline 24.96/24.73/23.63 s, branch 29.91/28.70/21.69 s.
Medians differ by ~16% but round-to-round variance (±20%) swamps
it and the branch produced the single fastest round. **No
conclusion drawn**; a `quiet` A/B/A/B ×3 run is still owed before
claiming the 2% criterion either way. Nothing in the fixes
touches the INSERT hot path beyond a token scan of the statement.

## 7. Limitations / unfinished

- Fuzz runs are 20 min/target on a loaded shared server (see §4);
  corpus minimisation of any finds is future work.
- Perf A/B under `quiet` not completed (§6).
- md5/cleartext timing was measured without the `quiet` wrapper
  (slots jammed by other workers' builds); interleaved pairing
  keeps the SCRAM null credible, absolute numbers are load-tainted.
- Gateway idle-timeout recovery was verified on PG only;
  gateway code path is analogous (`session.rs` read_batch).
- VALUES crash threshold bracketed (20k OK / 30k crash,
  standalone shape) but not bisected to the exact row.
- Server test executables under `target/debug/build/esuyo-tsdb/*/out/*`
  were deleted after each test run per bench rules; fuzz/main
  target dirs removed at cleanup.

## 8. Files changed by this review

- `docs/review-wirefuzz2.md` (this report)
- `scripts/review_wirefuzz2/` — `probe2.py`, `values_probe.py`,
  `gwstall_probe.py`, `extra_probe.py`, `authcodes_probe.py`,
  `run_all2.sh`, `server_chain.sh`, `fuzz_chain.sh`,
  `fuzz_chain3.sh`, `ccasan.sh`, `results/*.jsonl`
- `fuzz/Cargo.toml`, `fuzz/fuzz_targets/{sql_parser,pgwire_decoder,repl_frame_decoder,wal_record_decoder}.rs`

No product source (`src/`, `tests/`) was modified. Left
uncommitted in the tree for the leader.
