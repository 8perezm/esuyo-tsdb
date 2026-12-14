# Security review — esuyo-tsdb

Defensive review of the code in this worktree, concentrating on what was
merged after the earlier `fix/security` pass (13 December 2026): streaming
`SELECT`, streaming `COPY TO`, variable-length numeric storage, sealing
through the log, sequence functions, gateway routing, the replication
protocol-version bump (v3) and backup/snapshot. The earlier pass and its
`tests/repl_auth_mitm.rs` (mutual authentication, per-frame MAC, replay /
reorder / downgrade protection) were read and are **not** repeated here.

Scope: v1 is Linux-only and the Linux server is the only test target. All
tests below were run against servers started on loopback addresses only.
**TLS is explicitly out of scope for v1**: both the PostgreSQL server and
the gateway answer `SSLRequest`/`GSSENCRequest` with `N` (no encryption);
password modes other than `trust` therefore travel in the clear unless an
operator supplies encryption outside this project. This is a known,
accepted limitation, not a finding to be fixed in v1.

## Findings by severity

### High

None found in the reviewed surface that is remotely exploitable by an
unauthenticated peer with the shipped defaults. In particular, every
listener that is enabled by default binds to loopback, password
authentication is the default on the PostgreSQL and gateway ports, and
replication requires a shared secret on any non-loopback bind.

### Medium

**M1 — Pre-authentication `Bind`/`CopyData` frames could force a large
allocation (PostgreSQL server).** `FrameScanner` allowed `B`/`d` frames up
to `max(MIN_DATA_FRAME_LIMIT, max_message_bytes)` (64 MiB by default) as
soon as the startup packet had been read, i.e. while SCRAM/MD5/cleartext
authentication was still in progress. pgwire's codec decodes and buffers
those frame types regardless of connection state, so an unauthenticated
client could announce a 64 MiB frame per connection before proving who it
was (up to `--max-connections` of them). *Fixed*: the scanner now applies
`SMALL_PACKET_LIMIT` (10,000 bytes) to **every** message type until the
connection state leaves `AwaitingStartup`/`AuthenticationInProgress`; the
bulk-data allowance is restored only after authentication. Tests:
`frame_scanner_limits_statements_but_not_bulk_data` (unit) and
`oversized_bulk_frame_before_auth_is_rejected` (raw TCP, SCRAM server).

**M2 — Pre-authentication password/SCRAM frames used the 64 MiB
post-auth limit (gateway).** All four auth-phase reads (`read_password`
for cleartext and MD5, `read_frame_payload` for the SASL initial and final
messages) passed `cfg.max_frame_bytes` (64 MiB default) as their frame
bound. An unauthenticated client could announce a huge `p` frame and
force that allocation before authenticating. *Fixed*: auth-phase reads use
a dedicated `AUTH_FRAME_BYTES` (64 KiB) bound; the startup packet was
already capped at 1 MiB. Test: `auth_frame_reads_use_the_small_auth_bound`.

**M3 — Admin operations are authorised only by the cluster secret (or by
being on loopback with no secret configured).** The signed admin protocol
on the replication listener accepts `status`, `promote`, `demote`,
`compact`, `snapshot`, `add-node` and `remove-node` from any peer that
completed the HMAC handshake. That secret is shared with every replica,
so any replica (or any process that can read the secret file) can change
cluster membership or force a snapshot. This is a design boundary, not a
bug: there is no separate admin credential and no role model in v1.
*Left as-is* — fixing it needs a second secret/role and a protocol change,
which is out of scope for this pass. Operators should treat the cluster
secret as an admin credential and restrict read access to its file.

**M4 — `--result-memory-limit-bytes` rejects oversized results *after*
they are built.** The flag is explicitly documented (CLI help and
`PgConfig`) as a guard that does not bound memory for query shapes that
must materialise. An authenticated client able to run arbitrary SQL can
still drive the server OOM with such a query. Streaming `SELECT` shapes
stay bounded regardless. *Left as-is* — turning this into a real memory
bound requires execution-engine backpressure that does not exist yet; the
documented semantics are honest about the limitation.

### Low / informational (verified, no change needed)

- **Default bind addresses.** PostgreSQL `127.0.0.1:5432`; replication
  listener `127.0.0.1:5433` for leader/replica; Raft RPC reuses the
  replication listener (default `127.0.0.1:5433`); gateway
  `127.0.0.1:5432`; metrics `off`. A replication listener without a
  cluster secret is refused on a non-loopback bind. A non-loopback
  metrics bind requires the explicit `--metrics-allow-non-loopback`
  opt-in. `trust` authentication is refused on a non-loopback listen by
  both the server and the gateway.
- **What an unauthenticated peer can do.** PostgreSQL: only the startup /
  cancel exchange and authentication frames (now small-bounded); no SQL.
  Replication/Raft: only the Challenge/Hello handshake; no frames are
  parsed until the mutual proof succeeds (or, in no-secret mode, until the
  peer is confirmed loopback). Gateway: only startup, cancel and auth
  frames; no statement is relayed. Metrics: read-only `GET`/`HEAD` on
  `/health`, `/ready`, `/metrics`, with bounded request size/time and a
  scrape-concurrency cap; no secrets or query text in the output.
- **Pre-auth handshake limits (existing, not repeated).** Frame headers
  are bounded before bodies are buffered; replication handshake frames
  are capped at 64 KiB with 10 s read/write deadlines and a 30 s deadline
  for the first authenticated frame; the replication listener caps
  concurrent connections at 256; the gateway expires unauthenticated
  sessions after 30 s; PostgreSQL/neither metrics port has an overall
  accept-loop backlog that grows without bound.
- **Path safety.** Table/column names are validated (`validate_name`)
  before becoming path components; quoted identifiers with separators or
  traversal are rejected. WAL record names are re-validated on decode.
  `COPY` is STDIN/STDOUT only — server-side file arguments are refused.
  Backup/restore manifest paths are lexically validated
  (`rel_path_from_slash`) and the tree walk refuses symlinks and special
  files; source/destination overlap is checked with symlink resolution.
  Snapshot manifest paths are validated on both receive and verify.
- **Peer/file-controlled sizes and offsets (existing).** Snapshot
  manifest counts are checked against the frame before allocation;
  WAL column/count decoders bound counts against remaining payload;
  numeric-var blobs validate limb counts before allocating; `.parted`
  indexes compare header-derived byte lengths to the file before
  reserving. No new unbounded allocation was found in the reviewed code.
- **Secrets.** Password/cluster-secret values are read from files or the
  environment, never from process arguments. `Debug` for `PgConfig` and
  `GatewayConfig` redacts them. No secret appears in the checked log,
  error or metrics strings. There is no file-permission check on the
  secret/password files — an operator concern, documented here rather
  than enforced cross-platform.
- **Protocol v3 bump.** Peers advertising any other version are refused
  by name with no downgrade path; the v3-only record kinds (DELETE,
  sequence allocation, numeric-var tags) are decoded with count/length
  bounds as above.
- **Sequence functions.** `nextval`/`setval`/`currval` are leader-bound on
  the server (a follower is refused) and classified as writes by the
  gateway, so they are not spread to replicas.

## Fixes in this pass

| Area | Change | Test |
| --- | --- | --- |
| `src/pg/mod.rs` | `FrameScanner` enforces `SMALL_PACKET_LIMIT` for all frame types until auth completes | `frame_scanner_limits_statements_but_not_bulk_data`, `oversized_bulk_frame_before_auth_is_rejected` |
| `src/gateway/session.rs` | Auth-phase frame reads use `AUTH_FRAME_BYTES` (64 KiB) instead of the 64 MiB post-auth limit | `auth_frame_reads_use_the_small_auth_bound` |

## Residual risks / not finished

1. Admin authorisation is shared-secret-only (M3).
2. The result-memory limit does not bound materialised result memory (M4).
3. No TLS in v1 (explicitly out of scope).
4. Secret/password file permissions are not checked.
5. A client that pipelines an authentication-final message and a bulk
   frame in a single TCP segment may have that bulk frame rejected by the
   conservative pre-auth scanner; standard clients wait for
   `AuthenticationOk` and are unaffected.
