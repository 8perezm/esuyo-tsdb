# Security audit & fuzzing of the network surface — review/wirefuzz

Branch `review/wirefuzz` at `10efce0`. **No product source was
changed.** Deliverables: this report plus the harness under
`scripts/review_wirefuzz/` (`wirefuzz.py`, `hostile_sql.py`,
`repro_union_crash.py`, `run_all.sh`, `build_bench.sh`, generated
`corpus/hostile.sql` (346 statements, ~10 MB), raw results in
`results-run-all.jsonl` / `results-repl-fixed.jsonl`).

Scope: PostgreSQL wire listener (startup, SSL/GSS/Cancel, SCRAM/MD5/
cleartext/trust, simple + extended protocol, COPY, binary params,
huge/negative lengths); gateway listener + backend connections;
replication/Raft ports (handshake, frames, forged peer); HTTP
health/metrics; `esuyo-server admin`; file inputs (server-side COPY,
backup manifests, data-dir files); SQL parser/planner/executor as an
untrusted-input surface. Prior `docs/SECURITY.md` (13 Dec pass, its
M1–M4) was cross-checked, not repeated, except where dynamic evidence
below extends it.

Environment: Linux bench laptop, loopback ports 19200–19249 only,
release build from an exact copy of this tree (`Finished release in
4m53s` after ~50 min slot queue — see §7), `SELECT 1` liveness probe
after every fuzz case, `/proc/<pid>` RSS/VmSize/fd sampling. All
dynamic claims below are from the 10efce0 release binary unless
labelled "smoke" (stale 15 Dec binary, harness validation only).

## 1. Findings

### HIGH

**H-1 — Authenticated stack-overflow abort (whole-process crash) on a
1000-term `UNION ALL` chain.** Sending
`SELECT 1 UNION ALL SELECT 1 …` (1000 terms) as a simple Query
overflows a `tokio-rt-worker` stack during parse/plan and aborts the
entire server process (`fatal runtime error: stack overflow,
aborting`, SIGABRT) — not a per-connection panic. Reproduced
deterministically 2/2 at N=1000 with the minimal script
`scripts/review_wirefuzz/repro_union_crash.py`; N=100/300/500/800/2000
survived in the same runs (the dangerous shape recurses over the
set-operation tree; where exactly the guard trips is stack/environment
dependent, and at 2000 the parser's raw-depth limit appears to error
first). It also killed the hostile-corpus run at query #60
(`union-chain`, idx 60) mid-audit: server log shows the overflow, the
listener died, and every other session with it. Prerequisites: any
authenticated PG user (trust mode used in the repro only for
minimalism; the path is post-auth SQL processing, reachable under
SCRAM/MD5/cleartext identically — the gateway forwards simple queries
to backends too). CVSS-like: AV:N/AC:L/PR:L/UI:N/S:U/C:N/I:N/A:H.
This is the "panic in a connection task takes down the server" case
the task asked to verify: ordinary panics are contained (§3), but a
stack overflow is a process abort by runtime design and is not.

### MEDIUM

**M-1 — No-secret replication mode: any loopback process gets full
replication read + cluster admin, no credential needed.** With
`secret=None` the server never checks the Hello proof (only
`peer_is_loopback`, `src/repl/net.rs:851-857`) and derives session
keys as `SHA256(label‖transcript)` over public nonces (lines
265–279; the code comment concedes "anyone who sees the handshake can
recompute it"). Verified live against the release binary: a forged
peer completed the handshake with a zero proof, `Subscribe` was
accepted and answered with protocol frames (heartbeat type 6 on the
empty-WAL test node; Entries/snapshots follow once the leader has
records), and `AdminRequest(op="status")` returned the full status
text; `promote/demote/compact/snapshot/add-node/remove-node` go
through the same unauthenticated door (`execute_admin`, lines
1257+). Who can reach it: any local process/user, a compromised
sidecar, or anything that can speak to loopback (e.g. an SSRF in a
co-located service). Remote unauthenticated peers cannot: binds
without a secret are refused off-loopback (verified in §5). Treat
"no secret" as "trusted host" mode; the binary cannot express that
distinction in warnings today. CVSS-like: AV:L/AC:L/PR:N/UI:N →
C:H/I:H (local).

**M-2 — Replication secure frames allocate up to 256 MiB before MAC
verification.** `read_secure_frame` (`src/repl/net.rs:405-429`)
checks `len ≤ 256 MiB`, reads the 9-byte head, checks sequence, then
allocates `payload_len + 32` and only verifies the MAC after the
claimed body arrives. Measured live: declaring a 256 MiB frame and
withholding the body grew the no-secret server's VmSize by ~262 MiB
(845432 kB → 1107580 kB) for the connection's lifetime (RSS stayed
flat — calloc pages are lazy — and VmSize returned to baseline on
close). Reachable post-handshake: any loopback process in no-secret
mode (M-1), or a compromised/malicious replica peer with the secret,
× the 256-connection cap. Fix direction (not applied): stream or
cap pre-MAC buffering, or verify incrementally.

**M-3 — Authentication oracles.**
(a) *PG SCRAM*: error **text** is PostgreSQL-identical for unknown
user vs wrong password (`28P01 … for user "X"`, username normalised)
in all three password modes — good. But for SCRAM an unknown user is
refused *before* the salt challenge (no `r=…,s=…,i=4096` message) and
~8× faster (1 ms vs 6 ms in-run), because
`EsuyoAuthSource::get_password` (`src/pg/mod.rs:752-777`) errors
immediately for unknown users while the real user triggers salt +
PBKDF2. MD5/cleartext timing was indistinguishable at socket
resolution (0–1 ms).
(b) *Gateway*: unknown user gets a different code and text up front —
`28000 role "ghost_user" does not exist` — vs `28P01 password
authentication failed for user "esuyo"` for a wrong password
(`src/gateway/session.rs:732-743`). Trivial enumeration oracle; the
single accepted username is a public default, which bounds but does
not remove the issue (same pattern leaks a *configured* non-default
user).

**M-4 — No authentication throttling anywhere.** Measured with zero
lockout/backoff: SCRAM 177 wrong-password attempts/s, MD5 2695/s,
cleartext 2732/s (30-attempt probes, loopback, no delays inserted by
the server). PG and gateway share this exposure (single shared
password, online guessing unbounded); the repl handshake proof is
equally unthrottled but HMAC-guessing is infeasible with a strong
secret. The 30 s auth deadlines bound *duration*, not rate.

**M-5 — Post-auth declared-length allocations remain large.**
Pre-auth this class is fixed (prior M1/M2, verified §3). Post-auth: PG
`Bind`/`CopyData` frames are never limited below 64 MiB
(`MIN_DATA_FRAME_LIMIT`, `src/pg/mod.rs:8030-8101`; pgwire buffers
before handler checks) and the gateway does `vec![0u8; len-4]` up to
64 MiB per frame (`src/gateway/proto.rs:64-97`). An authenticated
client can pin large buffers × `max_connections` by declaring and
stalling; probes (`frame-len-2gb-short-body`,
`bind-param-len-huge-declared-short-body`) were refused without
large RSS growth in-run because the PG transport scanner rejects
oversized *statement* frames at header time — the residual risk is
the by-design 64 MiB data-frame floor, hence MEDIUM not HIGH.

### LOW / informational

**L-1 —**

(output truncated by tool) 
