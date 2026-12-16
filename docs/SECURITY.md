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

## Roles and privileges: threat model and boundaries

Multi-user roles (`docs/USER-GUIDE.md`, "Users, roles and
privileges") add SQL-level identities on top of the above. Reviewed
with this pass:

- **Who is checked.** Every wire session is registered under its
  authenticated role; enforcement applies to those sessions once the
  catalog is non-empty, at plan level before execution (all statement
  shapes, `COPY`, views checked via their own ACL with the defining
  query evaluated as the view owner, SQL UDFs invoked with caller
  rights) on leaders and replicas alike. The bootstrap `--user` remains a virtual superuser,
  and unregistered embedded `Engine::execute` callers run as that
  superuser — library embedding is trusted code, not a boundary.
  Denials are `42501` with PostgreSQL wording; superusers bypass.
- **Passwords.** Only SCRAM-SHA-256 verifiers (plus the MD5 inner
  hash MD5 login needs) are ever stored — in `<data-dir>/.roles`,
  in WAL kind 31 records, snapshots and backups. Plaintext is never
  persisted, and the `--log-queries` preview now truncates at the
  `PASSWORD` keyword so role DDL cannot log it. Treat the data
  directory and its backups as secret material: a captured verifier
  permits offline dictionary attacks, and the stored MD5 inner hash
  is directly usable for MD5 login (pass-the-hash, as in PostgreSQL).
  Superuser sessions can read verifiers via `pg_authid` /
  `esuyo_role_verifier`; non-superusers see `NULL`s and are refused
  (`pg_shadow` is superuser-only with `42501`; `pg_roles.rolpassword`
  shows `********` to non-superusers). Newly written `.roles`,
  `.roles.tmp`, `.repl_state` and Raft state files are created mode
  `0600`, and directories created by the roles/replication writers are
  `0700`; operators upgrading an existing data directory should
  restrict any pre-existing `.roles`/data directory themselves
  (`chmod 600 .roles`, `chmod 700 <data-dir>`). Backups/snapshots copy
  those files and must be protected like the data directory.
- **Role/grant hardening (round 2).** `ALTER TABLE ... OWNER TO` also
  requires membership in the new owner (`42501 must be able to SET
  ROLE`); `GRANTED BY` accepts only the current user (`0A000`);
  `SELECT ... FOR UPDATE/SHARE` requires UPDATE; a user table is never
  treated as a system catalog just because its name starts with `pg_`
  (only the exact virtual catalog names are exempt, and a real table or
  view with such a name shadows/gets normal privilege checks);
  column-level INSERT grants are honoured for explicit target column
  lists; and `GRANT/REVOKE EXECUTE ON FUNCTION` is supported (functions
  default to PUBLIC EXECUTE until their ACL is first managed).
- **Live subscriptions and password normalisation (round 3).**
  Long-lived `COPY ... WITH (SUBSCRIBE)` streams revalidate their
  session's `SELECT`/`COPY` privilege whenever the role catalog changes
  and before every flushed batch; a `REVOKE` terminates the feed with
  `42501` instead of delivering further rows. Passwords use RFC 4013
  SASLprep (NFC normalisation) for SCRAM verifiers, cleartext wire /
  gateway / bootstrap verification and gateway SCRAM, matching
  PostgreSQL; MD5 wire compatibility still hashes the raw password
  bytes as PostgreSQL does. Authentication failures keep SQLSTATE
  `28P01` with PostgreSQL's lowercase message naming the startup-packet
  user (no empty username).
- **No existence leak.** Unknown role, `NOLOGIN` role, expired
  `VALID UNTIL` and wrong password all fail with the same `28P01`
  message, against dummy verifier material where no real verifier
  exists, with constant-time comparisons throughout. (In `--auth
  trust` mode there is no password to fail, so unknown roles get the
  explicit `28000` does-not-exist instead.) `CONNECTION LIMIT` is
  checked against live sessions at login (`53300`).
- **Gateway.** Role authentication is terminated at the gateway
  against verifiers fetched from the leader over a short-lived
  backend-user (bootstrap superuser) connection using the internal
  superuser-only `esuyo_role_verifier` query; unknown roles authenticate
  against dummy material. The backend connection then runs as the
  client role (`SET SESSION AUTHORIZATION`) and re-enforces every
  grant at the engine, so gateway compromise of the read-only
  shortcut cannot widen a role's rights — but the gateway's backend
  credential can read all verifiers, so protect it like a superuser
  password. Read-only roles (no write privilege anywhere, including
  via `PUBLIC`/defaults) are refused writes at the gateway (`42501`)
  before routing.
- **Lifecycle.** Dropping a role terminates its live sessions
  (their next statement is refused); password changes do not kill
  existing sessions. A role that owns objects or holds privileges
  cannot be dropped (`2BP01`), and the last superuser cannot be
  dropped or demoted.

**Not protected / accepted limitations:**

- No TLS (above): session traffic is plaintext; `--auth cleartext`
  and `--auth md5` expose password-equivalent material on the wire.
  Use SCRAM and/or an encrypted transport outside this project.
- No row-level security, column masking or per-schema `CREATE`
  privilege: any authenticated login role may create objects (and
  consume disk) as their owner. Authenticated users are trusted not
  to abuse storage; there are no quotas.
- Views run with the view owner's rights (PostgreSQL-style): the
  caller needs `SELECT` on the view itself, while the defining query is
  checked as the owner, so a privileged view owner can expose data to
  roles granted the view; do not grant `SELECT` on a view unless the
  owner's base-table access is intended. Nested views apply the rule
  per level. Materialized views and `security_invoker` are not
  supported (refused). SQL functions are invoked with caller rights.
- Column-level grants are enforced best-effort from plan-referenced
  columns, tracked per privilege, and DML predicates require `SELECT`
  on the columns they read; derived-table/CTE attribution can degrade.
  Use table-level grants for hard guarantees.
- Replication admin operations remain shared-secret authorised
  (M3): SQL roles do not govern the replication/admin protocol, and
  the cluster secret — which can also read the role catalog via
  WAL/snapshots — stays an admin credential.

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
bug: there is no separate admin credential, and the SQL role model
(see "Roles and privileges" above) does not govern this protocol.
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
| `src/pg/mod.rs` | `--log-queries` preview truncates at the `PASSWORD` keyword so role DDL passwords cannot reach the log | `sql_preview_for_log_redacts_password_literals` |

## Residual risks / not finished

1. Admin authorisation is shared-secret-only (M3).
2. The result-memory limit does not bound materialised result memory (M4).
3. No TLS in v1 (explicitly out of scope).
4. Secret/password file permissions are not checked.
5. A client that pipelines an authentication-final message and a bulk
   frame in a single TCP segment may have that bulk frame rejected by the
   conservative pre-auth scanner; standard clients wait for
   `AuthenticationOk` and are unaffected.
