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
- **Passwords.** Role passwords must be at least 12 characters with
  at least one letter, one digit and one symbol (enforced on
  `CREATE ROLE`/`ALTER ROLE ... PASSWORD` with `22023` stating the
  rule; `PASSWORD NULL` = no password login; a pre-supplied
  `SCRAM-SHA-256$...` verifier is accepted unchanged, without an MD5
  inner hash). A weak *configured* server/gateway/backend password
  only logs a startup warning — startup never refuses over it. Only
  SCRAM-SHA-256 verifiers (plus the MD5 inner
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
- **Role DDL inside an explicit transaction (round 10).** The role
  catalog commits immediately, so `CREATE`/`ALTER`/`DROP ROLE`,
  `CREATE`/`DROP SEQUENCE`, `ALTER DEFAULT PRIVILEGES`, `GRANT`,
  `REVOKE` and `ALTER … OWNER TO` inside `BEGIN … COMMIT` run at once
  after publishing any staged rows, queue a WARNING that they are not
  covered by the block, and are listed in the `ROLLBACK` recap — never
  silently rolled back and never refused (`docs/design/TRANSACTIONS.md`
  §1.5, `docs/roles10.md`). Only superusers/object owners can issue
  these statements, so this is a loud compatibility divergence from
  PostgreSQL (which rolls them back), not a privilege escalation.
  `SET`/`RESET ROLE` remain session-local and transactional as before.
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

**M3 — Admin operations are authorised only by the cluster secret.**
(The loopback/no-secret carve-out was removed by the wire-fuzz pass
below: without a secret the mutating admin operations are refused
even on loopback.) The signed admin protocol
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

## Wire-fuzz audit fixes (2026-12-16, `docs/review-wirefuzz.md`)

| Finding | Fix | Regression test |
| --- | --- | --- |
| H-1 stack-overflow abort on deeply nested/chained SQL | `Error::StackDepthExceeded` → SQLSTATE `54001` "stack depth limit exceeded" from the shape validator (`MAX_SET_LEGS` unified at 128 in all profiles), JOIN-chain planner errors, and depth checks; server and gateway worker stacks raised to 64 MiB as defence in depth | `tests/depth_safety.rs` (100k-deep UNION/AND/OR/arithmetic/CASE/function/subquery/cast/JSON/subscript forms and 1000 JOINs on a 2 MiB stack error cleanly; positive controls still pass) |
| M-1 replication/Raft without a secret accepted any loopback peer | `start_node` refuses listen/follow without a secret unless `NodeConfig::allow_insecure_loopback` (CLI `--repl-insecure-loopback`) is set; non-loopback bind without a secret always refused; startup WARNING; mutating admin ops (`promote`, `demote`, `compact`, `add-node`, `remove-node`) require a secret even then (`status` stays available) | `start_node_refuses_no_secret_without_opt_in` in `src/repl/net.rs` |
| M-2 256 MiB pre-MAC allocation on a declared frame length | Per-type frame caps checked from the header before the body (1 MiB control frames, 16 MiB snapshot manifest, 256 MiB only for bulk types); body streamed in 8 KiB chunks with incremental HMAC, growing only as bytes arrive | `secure_frame_small_type_cap_rejected_from_header`, `secure_frame_declared_huge_body_is_not_preallocated` |
| M-3 auth oracles (unknown user vs wrong password) | PG: unknown user gets deterministic mock SCRAM credentials (HMAC under the server secret) / fake MD5 / fake cleartext password — same message sequence and `28P01` text as a wrong password. Gateway: unknown role runs the full exchange against an HMAC-derived mock password and fails with the same `28P01` | `tests/auth_hardening.rs` (`scram_unknown_user_runs_full_mock_challenge`, `gateway_unknown_role_gets_wrong_password_error`) |
| M-4 no auth throttling | Shared `src/auth_throttle.rs`: verify-first throttling: only verified failures pay a delay - per-IP hard backoff (doubling, 30 s cap) + per-(IP, username) soft backoff (2 s cap) after 5 failures (round 6 replaces the round-4 8-per-IP immediate refusal with parked budgets / `DropAfter`, see next row); success removes the pair counter and *halves* the per-IP counter (F3: a valid low-privilege account on the same IP cannot zero the backoff against another account); correct logins never wait (docs/design/AUTH-THROTTLE.md); wired into PG, gateway and replication handshakes. Tunable via `ESUYO_AUTH_THROTTLE=off`, `ESUYO_AUTH_THROTTLE_THRESHOLD`, `ESUYO_AUTH_THROTTLE_BASE_MS`, `ESUYO_AUTH_THROTTLE_MAX_MS`, `ESUYO_AUTH_THROTTLE_USER_MAX_MS` | `tests/auth_hardening.rs` (`pg_auth_failures_are_throttled_after_threshold`), unit tests in `src/auth_throttle.rs` |
| M-4b early-disconnect guessing (accepted residual risk) | Because a correct password is never delayed, a wrong guess is recognised by the absence of an immediate success and the attacker can drop the connection at once: about 3,000 verified guesses per second per username on PG cleartext with 64 connections (SCRAM 300 to 965/s, gateway 548 to 1,400/s), independent of the number of source addresses; the 20 answers/s limit bounds answers, not guesses. Accepted by the owner (2026-12-16). Mitigation: password policy for roles (at least 12 characters, letters, at least one digit and one symbol; enforced on CREATE/ALTER ROLE PASSWORD since roles round 7, `22023` on violation; configured gateway/server passwords only warn at startup); a random 12-character password is out of reach, a short or common one is not | accepted | docs/review-wirefuzz7.md, docs/design/AUTH-THROTTLE.md |
| Round-5 F1/F2: distributed brute force + unbounded tracking maps | Global per-username layer on the failure side only: exponential backoff (2 s cap) after 10 failures within a 10 min idle window, plus a GCRA rate of 20 failure responses/s per username across all source IPs (burst 10), so guesses spread over many addresses gain nothing; keyed by the *presented* username, so unknown and known users behave identically (no enumeration oracle). Success halves (does not zero) the global counter and rate debt. Each tracking map hard-capped at 50,000 entries, evicting oldest idle in batches (TTL prune retained). (The 64-sleeping-failure immediate-`53300` refusal was superseded in round 6 by parked sockets / `DropAfter`, see next row.) | Unit tests in `src/auth_throttle.rs` (`global_backoff_starts_after_threshold_across_ips`, `global_counter_decays_after_idle_window`, `success_halves_with_rounding_up_not_truncation`, `success_halves_gcra_debt_toward_now`, `hard_caps_bound_all_maps_and_evict_oldest_idle`); reviewer probes in round 6 |
| Round-6 F2 (parked failure sockets, no refusal leak, GCRA/backoff bunching, replication key, env bounds) | Delayed failures release the normal `max_connections` permit before sleeping (`PermitSlot`) and use separate parked budgets: 64 per IP, 600 per username, 4096 total, horizon 30 s (`ESUYO_AUTH_THROTTLE_PARKED_PER_IP/_PARKED_PER_USER/_PARKED_TOTAL/_PARK_HORIZON_MS`). A full parked budget returns `DropAfter(horizon)` (hold socket, close with **no answer**) - never an immediate `53300` after the credential check. Accept loops cap total sockets at `max_connections + 3*parked_total + 1024`; `from_env` raises soft `RLIMIT_NOFILE` toward `min(hard, 131072)`. GCRA answer slots now schedule at `max(now + backoff_floor, prev_slot + interval)` so backoff > interval cannot bunch answers at the 2 s cap. Success halves (rounds up, `div_ceil(2)`) per-IP/global counters and GCRA debt. Replication global key is the source address (`repl-src:<ip>`), `node_id` only the pair dimension, so rotating node IDs cannot bypass. Every env knob is range-checked before conversion (malformed/out-of-range logged, default kept). Accept loop still rejects excess pre-auth sockets at `max_connections` with `53300` (connection-capacity response, not a post-check guess oracle). | New/updated unit tests in `src/auth_throttle.rs` (`gcra_slots_space_answers_and_clamp_to_horizon`, `gcra_slots_stay_spaced_when_backoff_exceeds_interval`, `budget_full_never_answers_immediately`, `global_parked_total_budget_drops_after_horizon`, `success_halves_with_rounding_up_not_truncation`, `success_halves_gcra_debt_toward_now`, `replication_scoped_key_is_source_address_not_node_id`, `env_values_are_bounded_before_cast`, `disabled_throttle_never_delays`, `per_ip_and_pair_backoff_adds_never_under_slot`, `global_counter_decays_after_idle_window`, `hard_caps_bound_all_maps_and_evict_oldest_idle`); reviewer `wf6.py` probes + custom `measure.py` (answer rate with 1/10/100/1000 IPs on PG cleartext/SCRAM, gateway SCRAM, replication; idle decay; no oracle; 10k parked sockets; 20-IP lockout correct logins; 4000 flood correct-login latency) |
| M-5 post-auth declared-length pre-allocation | Gateway and PG frame readers never reserve more than 64 KiB up front and grow as bytes arrive; PG charges declared frame sizes against a per-connection/global in-flight budget (`ESUYO_FRAME_MEMORY_BUDGET_BYTES`, default 256 MiB total, `0` = off); gateway frames are charged against the same process-wide budget | `declared_huge_frame_stalls_without_preallocating` (`src/gateway/proto.rs`), `frame_memory_budget_bounds_declared_inflight_frames` (`src/pg/mod.rs`) |

| Limits-batch (2026-12-17): SCRAM salt oracle (M2-1), parser panic (L2-6), `SET` names (L2-3), memory-limit `0` semantics, VALUES/INSERT charging | Known and unknown SCRAM users both get a per-username stable salt (HMAC under a per-server random secret, domain-separated; `stable_scram_salt` in `src/pg/mod.rs`) and the same iteration count, so salt equality across two connections reveals nothing — PostgreSQL's mock-salt approach. Unterminated `VACUUM (` options are a clean `42601`, not a panic. `SET`/`SET LOCAL` of an unrecognised parameter is `42704`; accepted are custom dotted names, exactly the three settable `esuyo_*` knobs (`esuyo_query_memory_limit`, `esuyo_result_memory_limit`, `esuyo_timestamp_precision` — other `esuyo_*` names such as the startup-only `esuyo_repl_insecure_loopback` are refused), every PostgreSQL 18.7 user/superuser-settable GUC (generated from `pg_settings`, `PG_USER_SETTABLE_NAMES` in `src/pg/mod.rs`; accepted-but-unimplemented ones are stored for `SHOW` with no effect, as on main), the special forms `SET NAMES`/`SET ROLE`/`SET SESSION AUTHORIZATION`, and the names this server reports via `SHOW`. `esuyo_query_memory_limit = 0` disables every per-query guard uniformly (SELECT, VALUES, INSERT, TVF, COPY staging); the VALUES estimate now covers the full AST + plan peak so a 1M-row list is refused pre-AST at default budgets on every host size (see `docs/MEMORY.md` for the 16 GiB behaviour) | `stable_scram_salt_is_per_user_stable_and_domain_separated`, `scram_unknown_user_runs_full_mock_challenge` (extended: known-user salt stability), `unterminated_vacuum_options_error_cleanly`, `tests/set_validation.rs` (incl. round-2 `pg_user_settable_and_special_syntaxes_are_not_42704` over all 201 PG user-settable GUCs), `pg_user_settable_names_are_all_accepted_and_sorted`, `tests/memlimit.rs` limits-batch tests (incl. round-2 `bound_parameter_payload_is_charged_to_memory_limit`); evidence in `docs/limits-batch.md` |

Notes: PG-valid UNION/AND chains beyond the caps now fail cleanly
with `54001` instead of aborting the process (accepted trade-off).
`snapshot` admin stays available without a secret in insecure-loopback
mode (read-only data transfer over the already-unauthenticated
listener); the mutating operations listed above do not.
