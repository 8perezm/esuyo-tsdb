# PostgreSQL read gateway (`esuyo-gateway`)

`esuyo-gateway` is a message-level PostgreSQL proxy in front of an
esuyo-tsdb cluster (1 leader + N replicas). Clients connect to the
gateway exactly as they would to `esuyo-server` — psycopg 3 and pgjdbc
pass their real-client checks unchanged against it (see
`scripts/real_client_gateway_check.py`). The gateway terminates client
authentication, discovers the current leader dynamically, routes each
statement batch by class and per-session consistency mode, preserves
extended-protocol prepared statements and portal suspension across
backends, and pins transactions to one backend connection.

Placeholder convention for this guide: `<name>` marks a value you
substitute before running a command. Blocks fitted with the `template`
fence label need a running cluster behind them; every other command
block runs as-is with the values shown.

After `cargo build --release --bin esuyo-gateway`, create the three
password/secret files first (two `esuyo-server` nodes must already be
running on the `--node` addresses below):

```sh
printf '%s\n' 'change-me' > client-pw.txt
printf '%s\n' 'change-me' > backend-pw.txt
printf '%s\n' 'cluster-secret' > secret.txt
chmod 600 client-pw.txt backend-pw.txt secret.txt
```

Then start the gateway (a template: it needs those running nodes):

```sh template
./target/release/esuyo-gateway --listen 127.0.0.1:6543 \
  --node 127.0.0.1:5432@127.0.0.1:5433 \
  --node 127.0.0.1:5442@127.0.0.1:5443 \
  --cluster-secret-file secret.txt \
  --auth scram --password-file client-pw.txt \
  --backend-auth scram --backend-password-file backend-pw.txt
```

All options accept `--flag value` and `--flag=value`; `esuyo-gateway
--help` lists them. Key flags: `--listen`, `--node <pg@repl>`
(repeatable, required), `--user`, `--password-file` (else
`$ESUYO_PASSWORD`), `--auth`, `--backend-user`, `--backend-password-file`
(else `$ESUYO_BACKEND_PASSWORD`), `--backend-auth`, `--cluster-secret-file`,
`--max-lag-records` (default 1000), `--max-lag-ms`, `--poll-interval-ms`
(default 250), `--wait-for-seq-timeout-ms` (default 2000),
`--max-connections` (default 100), `--idle-timeout-secs`,
`--max-frame-bytes`, `--log-routing`, `--metrics-listen` (default
off; see `docs/OPERATIONS.md`), `--metrics-allow-non-loopback`.
Ctrl-C shuts down gracefully.

## Authentication

Client side is terminated at the gateway (one accepted user name,
`--user`, default `esuyo`): SCRAM-SHA-256, MD5, cleartext, or `trust`
(loopback only). An empty SCRAM username in the client-first message
means "use the startup-packet user" (tokio-postgres does this).

Backend side, the gateway connects to each `esuyo-server` as
`--backend-user` with a hand-rolled SCRAM-SHA-256 client
(`sha2`/`hmac`/`pbkdf2`); MD5, cleartext and trust backends are also
supported (`--backend-auth`). The cluster secret authenticates the
replication-admin status polling described below.

## Leader discovery

Every `--poll-interval-ms` the gateway polls each node's replication
admin `status` (HMAC-authenticated with the cluster secret when
configured). The leader is the **healthy node reporting role `Leader`
with the highest term**; fenced nodes and stale-term former leaders
are never chosen. After an operator promotes a replica
(`esuyo-server admin … promote`), the gateway switches writes to the
new leader within ~2 poll intervals, with no restart and no client
reconnect. Unhealthy/no-status nodes are excluded from routing.
Against a Raft cluster (`--raft-id` nodes) the same polling
works unchanged: the Raft watcher mirrors Leader→`role=Leader`
(everything else `Replica`) plus `raft_state`/`term` into admin
status, so after an automatic election the gateway likewise switches
within ~2 polls — no operator promote involved. (If a node stops
answering status polls altogether — frozen or partitioned, rather
than dead — its poll can take up to 3 seconds to time out; healthy
nodes' answers are used as soon as they arrive, but a leader elected
mid-round can still wait for the next round to start, adding a few
seconds in that case.) See
[`docs/RAFT.md`](RAFT.md); verified unchanged by
`scripts/real_client_gateway_check.py --raft` (psycopg + pgjdbc
through the gateway against a 3-node Raft cluster).

Failover fast-path: a leader-bound batch that fails
*before any of its bytes were sent to a backend* (backend
connection refused, prelude failure) or is definitively refused
with `25006` (read-only replica / not leader — the error is
intercepted before any reply bytes reach the client, so the batch
provably did not execute) triggers **immediate on-demand
re-discovery** instead of waiting for the next poll tick: the
gateway polls node status right away (serialized across sessions
through a poll lock, so concurrent sessions share one in-flight
poll) with bounded backoff, within a 3 s per-batch budget (soft by
one poll cycle, since a poll snapshots state at issue and can
straddle the election), and retries the batch on the new leader.
Batches pinned to a node (open transaction or suspended portal)
never move, and a batch whose outcome is unknown is never
auto-retried (below). Covered by
`gateway_write_across_leader_kill_no_client_retry`.

## Routing

A *batch* is everything up to and including a simple `Query` or the
extended-protocol `Sync`. The gateway classifies the batch (statement
classes of `Parse` messages are remembered per statement name; `Bind`/
`Describe`/`Execute` inherit them) and routes:

| batch content | destination |
|---|---|
| writes, DDL, admin (`esuyo_*`) calls, transaction control | leader |
| reads/selects (incl. `SHOW`, catalog queries) | eligible replica per consistency mode (below), else leader |
| `SELECT`/CTE containing `nextval`, `setval` or `currval` | leader (see below) |
| unknown/unclassifiable | leader (safe default) |
| close-only batches (`Close`+`Sync`, as tokio-postgres sends after each execute) | leader, uncounted |

`nextval`/`setval` mutate the durable sequence allocator and are
WAL-logged with the statement (design §10.6/§18); a replica refuses
them with `25006` and must never hand out an unallocated value.
`currval` reads allocator state local to the backend that served the
`nextval`, so read-spreading it would report "currval undefined".
All three are therefore leader-bound even when spelled as ordinary
`SELECT` expressions (including inside CTEs, comments-prefixed, mixed
case, and via Parse/Bind/Execute). Classification is deliberately
conservative: a false positive only costs an extra visit to the leader. DELETE
(including on in-memory and symbol-clustered tables), ALTER, SEAL,
COPY and multi-statement batches are likewise leader-bound regardless
of case or leading comments.

Eligible replicas are healthy and within `--max-lag-records` (and
`--max-lag-ms`) of the leader's last seq. Reads rotate over
eligible replicas in turn. A suspended portal or an open transaction pin
overrides classification (below). Relayed output is buffered and
flushed in 64 KiB chunks / at portal suspension / at `ReadyForQuery`,
so streamed fetches cost ~1.1× direct. Backend
`ParameterStatus` chatter is stripped except `esuyo_last_write_seq`,
which is forwarded and tracked per session.

Failures mid-batch: a backend dying mid-batch surfaces to the client
as SQLSTATE **`08006`** (connection failure). Exactly **one**
transparent retry is attempted, only for read-class, unpinned batches
where nothing was forwarded to the client yet. Writes follow the
provably-not-executed rule: an unpinned leader-bound
batch is retried on the newly discovered leader only when **none
of its bytes were sent to a backend** (connection/prelude
failure), or when the backend's `25006` refusal was intercepted
before any reply reached the client; a batch whose bytes may have
reached a backend (outcome unknown — including a leader that
applied it and died before replying) is **never** auto-retried — it
surfaces `08006` and the client decides. The client must treat the
outcome as unknown: the batch may have been applied, and re-executing
it creates a new record that can duplicate rows (positional
idempotence only covers the cluster replaying the *same* record).
Only the client knows whether to re-read the effect and retry what
is absent — see *Client retry rules* below. Pinned batches (transaction / suspended portal)
never move nodes. With no leader available, writes fail with
**`57P03`** ("no leader available"); writes sent to a replica anyway
would return `25006` from the backend. Client `CancelRequest`s are translated to the
pooled backend connection's pid/secret and forwarded, so a cancelled
statement aborts on the backend with `57014`. (Note the cancel packet
carries its 4-byte length prefix — omitting it silently loses cancels.)

#### DELETE outcome semantics (task 13)

A `DELETE` is write-class and leader-bound like other writes. Its
command tag is `DELETE n` (always a count, including `DELETE 0`), so a
client can tell a no-match delete from a failed one. Cancellation is
meaningful at two points separated by the WAL commit marker (DELETE
design §6.3/§15):

- **Cancel / disconnect during the scan, before the marker:** the
  statement aborts with `57014`, no bitmap is published, and zero rows
  are deleted. The client may safely retry.
- **Cancel / disconnect after the marker but before the reply:** the
  delete **commits in full**; the marker is the point of no return. The
  client may see a connection error or an unspecified outcome — treat
  it as `OutcomeUnknown`, re-query `COUNT(*)`, and only retry if the
  target rows are still live. The gateway never auto-retries a batch
  whose bytes may have reached a backend, for DELETE as for any write.
- Concurrent `INSERT`s keep flowing throughout; their rows are beyond
  the DELETE's captured snapshot and survive (design §11).

A schema change (`40001`) or an explicit seal racing an open DELETE
makes the DELETE retryable with zero rows removed; replicated mode
fences a follower whose layout diverged until it installs a leader
snapshot (see [`docs/REPLICATION.md`](REPLICATION.md)).

### COPY pass-through

`COPY … FROM STDIN` / `TO STDOUT` are write-class and therefore
leader-bound. A COPY batch terminates at `Flush` rather than `Sync`
(clients flush to start the copy phase), so classification looks at
the buffered frames (Parse statement class or a simple-query COPY)
and ends the batch there. The gateway then flushes its buffered
frames to the backend and pumps both directions
(`BackendConn::read_message_pumping_client`): client
CopyData/CopyDone/CopyFail/Flush/Sync frames are forwarded to the
backend while backend output is relayed back, with relay flushes at
CopyDone/CopyFail boundaries so chunked COPY responses stream
instead of buffering to end-of-copy. A transaction pin or suspended
portal overrides as usual (COPY inside a transaction stays on the
pinned backend). Covered by
`tests/gateway.rs::copy_in_out_through_gateway` and the real-client
gateway checks (manual and Raft) in `scripts/check_psycopg.py` /
`scripts/JdbcCheck.java`.

**Live `COPY … WITH (SUBSCRIBE)`:** already covered by the write class (a
COPY-out is leader-bound), so no new routing class is needed. For a query
containing `subscribe`, the gateway flushes each relayed `b'd'` CopyData
frame immediately (`src/gateway/session.rs`) instead of batching to a
CopyDone/CopyFail boundary — a live stream has no such boundary until the
client disconnects or is cut off for lag. The subscriber's durable
`(esuyo_seq, esuyo_ordinal)` cursor is supplied by the client via
`FROM_SEQ`/`FROM_ORDINAL`; on backend death it reconnects to the new leader
with that cursor (a node whose applied seq is behind the cursor must not be
used). The cluster/failover tests for
this path are still a v1 follow-up.

**COPY failover:** once a COPY stream has started — the backend sent
`CopyInResponse` or any CopyData has flowed — a leader disconnect
mid-stream ends the client session with an error (`08006` or a closed
connection). The gateway never retries a started COPY stream against
a new leader: partial streams are not resumable, and a retry could
duplicate rows if the old leader had committed. (Failures *before*
the stream starts, where no CopyData was consumed, may still be
retried on another node.) The COPY itself is all-or-nothing on every
node, so followers show either zero of its rows or all of them.
Covered by `tests/gateway.rs::gateway_copy_leader_kill_midstream_no_retry`.

## Consistency modes

Per session, default **`read_your_writes`**. Set via
`SET esuyo.consistency = 'eventual'|'read_your_writes'|'leader'|'seq:<n>'`
(or `TO`), `SHOW esuyo.consistency`, `RESET esuyo.consistency`
(back to `read_your_writes`), a startup-packet `options` entry
(`options=-c esuyo.consistency=eventual` style filtering applies), or
a per-statement comment hint `/*+ leader */` / `/*+ eventual */` /
`/*+ seq:<n> */`, which overrides the session mode for that statement.

- `eventual` — any eligible replica, no seq check (stale reads possible).
- `read_your_writes` — the session's last write seq (from backend
  `ParameterStatus`) must be applied by the chosen replica; verified
  with `SELECT esuyo_wait_for_seq(seq, …)` on that replica within
  `--wait-for-seq-timeout-ms`. On timeout the read **falls back to the
  leader** (logged/counted).
- `leader` — always the leader.
- `seq:<n>` — like read-your-writes against an explicit seq `n`.

## Prepared statements, portals, transactions

Extended-protocol state is gateway-managed: `Parse` definitions are
recorded per client session and **replayed** (`Parse`+`Flush`, with
`ParseComplete` swallowed) onto any backend that lacks them, so named
statements survive routing changes, replica spread and failover.
Client session `SET`/`RESET` statements are likewise kept in sync on
**every** backend connection the session uses: a fresh connection
replays the recorded sets, and an already-connected backend receives
the missing tail, in order, before the next client batch runs on it
(previously only fresh connections were synced, so a
`SHOW` read-routed to a pre-existing backend could return that
backend's startup default instead of the client's `SET` value).
`Describe`-before-`Bind` and error-at-`Sync` recovery behave as a
direct connection. A portal suspended by `Execute` with `max_rows`
stays pinned to the backend executing it until it completes.

Transactions pin the session: `BEGIN` (read-write) pins to the leader;
`BEGIN READ ONLY` pins to one eligible replica (or the leader if none).
While pinned — including the aborted (`E`) state after an error —
every batch goes to that backend until `ROLLBACK`/`COMMIT`, and the
session recovers normally afterwards. Two engine behaviours are
inherited, not gateway semantics: the engine has no MVCC undo, so a
write before an error stays visible after `ROLLBACK`; and
`BEGIN READ ONLY` is not enforced by the engine, so a write inside a
read-only transaction may still apply on whichever backend received
it. JSON/shaped caveats aside, psycopg/pgjdbc transaction flows pass.

`LISTEN` pins the session to the leader backend that registered the
subscription (until `UNLISTEN *`). The gateway polls node roles and
invalidates the pin when its node stops being a healthy
leader/standalone node (including a resumed former leader that is now
a Raft follower), or when that backend fails/refuses as not leader.
After the subscription is lost, every batch on that client connection
returns SQLSTATE `08006` until the client issues `UNLISTEN` (any
channel or `*`), which acknowledges the loss and lets the session
continue; notifications are node-local and relayed at the next client
sync point.

## Gateway-answered queries

These never reach a backend (both simple and extended protocols):

- `SHOW esuyo_gateway` / `SELECT * FROM esuyo_gateway` — one-line
  cluster summary (leader, per-node role/health/seq/lag/read/write counts).
- `SELECT * FROM esuyo_gateway_nodes` — columns `node, role, healthy,
  applied_seq, lag_records, reads, writes`.
- `SET`/`SHOW`/`RESET esuyo.consistency` (above).

## Limits and robustness

Per-message frame limit (`--max-frame-bytes`, default 64 MiB) on both
sides, `--max-connections` cap (overflow connections refused),
optional idle timeout. Garbage/short/huge frames close only that
session — the gateway never panics on network or disk input and
leaves no tasks behind when a session ends (backends are closed in
the session cleanup path). Covered by `tests/gateway.rs` (fuzz
robustness, auth matrix, read spread, consistency/hints, lag
exclusion, prepared/portal replay, transaction pinning, cancel
forwarding, COPY pass-through, failover with fenced old leader) and
`tests/gateway_write_routing.rs` (every write form including
`nextval`/`setval`/`currval`, in-memory/clustered DELETE, SEAL, COPY,
CTE/multi-statement/comment/case/extended-protocol variants, sequence
writes and named statements across promotion, mid-transaction backend
death, 10k-row streamed results without loss, many concurrent clients,
malformed frames).

`currval` is leader-routed for the same reason; a fresh session that
never called `nextval` still gets the engine's usual "not yet defined"
error.

## Client retry rules

These are the rules a real client should follow when it talks to the gateway
during failover. They are the contract exercised by
`scripts/gateway_failover_load.py` (psycopg, manual + Raft, with node and
gateway kills/pauses/restarts); the harness records each write as `acked`,
`rejected` or `unknown` and verifies the converged table against that history.

1. **Reads are always safe to retry.** A `SELECT` that fails mid-flight
   (`08006` from the gateway, or a dropped connection your driver reports
   without a SQLSTATE) may be replayed
   immediately on a fresh connection. Honour the chosen consistency mode:
   - `leader` and `read_your_writes` (the default) must never return a stale
     image; `read_your_writes` verifies the session's last write seq and falls
     back to the leader on timeout.
   - `eventual` may return a stale image from any eligible replica; it must
     never invent a row that was never committed.
   - `seq:<n>` is an explicit read-your-writes barrier at seq `n`.
   A per-statement `/*+ leader */` / `/*+ eventual */` / `/*+ seq:<n> */`
   hint overrides the session mode.

2. **Classify every write error before retrying.** The following mean "the
   outcome is unknown — it may have committed"; they are retryable only after
   the client has ruled out a committed effect:
   - `08006` — connection failure (including a backend dying *after*
     applying a write but before replying); your driver may instead report
     the same drop as a local connection error with no SQLSTATE;
   - `25006` — read-only / "not leader" refusal (route changed mid-batch);
   - `40001` — serialization / schema-change retry, and Raft
     outcome-unknown write timeouts (`outcome unknown: write timed
     out after …; outcome unknown — it may or may not have
     committed`): still settle by re-reading the effect before any
     write retry (rule 3);
   - an `XX000` whose message is `ack-mode replicas=… timeout …
     waiting for seq …` (manual ack-mode timeout; the record is
     logged and applied locally) — same settle-first rule;
   - any `OperationalError` / `InterfaceError` from the driver, and any
     timeout or cancellation (`57014`) whose WAL marker may have passed.
   Everything else (constraint/type/syntax errors) is a genuine `rejected`
   outcome: the write did not apply and must **not** be retried unchanged.

3. **Never blindly replay a write with an unknown outcome.** Inserts and COPY
   rows carry client-chosen unique ids; before retrying, query `SELECT … WHERE
   id = …` on a fresh connection and only apply the rows that are absent.
   `UPDATE` markers and `DELETE … RETURNING` are naturally idempotent: re-run
   the `UPDATE` (absolute value) or re-issue the `DELETE` and treat `DELETE 0`
   as "already applied". The gateway itself auto-retries at most once, and
   only when it can prove nothing reached a backend; a batch whose bytes may
   have been sent is surfaced as `08006` for the client to decide.

4. **`57P03` ("no leader available") is retryable.** Wait for a leader to be
   elected/promoted, then retry on a fresh connection. `25006` on a write
   means the client was pointed at a replica; reconnect and retry (the gateway
   normally rediscovers the leader for you).

5. **Never retry a started COPY stream.** Once `CopyInResponse`/`CopyData` has
   flowed, a leader disconnect ends the session with `08006`; the gateway does
   not resume it because a partial stream could duplicate committed rows.
   Retry the whole COPY from the start (it is all-or-nothing) after checking
   whether its rows are already present. Failures *before* the stream starts
   are safe to retry.

6. **Reconnect in place; do not restart the process.** On any connection
   error, drop the connection and open a fresh one to the same gateway address
   (with a short backoff). The gateway re-discovers the leader; server-side
   prepared statements and `SET esuyo.consistency` are replayed onto every
   backend the session uses, so a named statement or a consistency setting
   survives failover and gateway restarts. In-flight work at disconnect time
   must be classified per rule 2, not discarded silently.

7. **Live subscriptions resume from a durable cursor.** For
   `COPY … WITH (SUBSCRIBE)`, persist `(esuyo_seq, esuyo_ordinal)` and restart
   with `FROM_SEQ / FROM_ORDINAL` after a disconnect. A node whose applied seq
   is behind the cursor must not be used. A control row of kind `X` (or a
   "compacted"/"fell out of WAL" error) is a documented terminal condition:
   the client must fall back to a table scan rather than retry the stream.

Run the end-to-end check on Linux with a Python client library
(psycopg) on `PYTHONPATH`, holding a shared lock file of your
choice so checks do not run concurrently:

```sh
flock -s -w 1800 ./checks.lock timeout 300 \
  python3 scripts/gateway_failover_load.py --mode raft --duration 60 --clients 4
# use --mode manual for the leader/replica pair
```

## Operational notes

- Followers capture their leader's address at startup; admin
  `demote` on a *running* follower does not retarget it. After
  promoting a new leader, restart each surviving replica with
  `--follow <new-leader-repl>` (the chaos harness does exactly this),
  and re-add the old leader with `--role replica --follow …` — the
  CLI `--role` explicitly re-sets the persisted role.
- Run leaders that must not lose acknowledged writes on leader kill
  with `--ack-mode replicas=1` on `esuyo-server`; the default
  `--ack-mode local` acknowledges before replication, so the tail a
  replica never received is lost with the leader (by design). In Raft
  mode (`--raft-id`) this is moot: writes are acked only after
  majority commit + apply, `--ack-mode` is refused unless `local`,
  leader/follower changes need no `--follow` retargeting or restart,
  and the "restart followers after promote" note above does not
  apply.
- The gateway binary and library live in `src/bin/esuyo-gateway.rs`
  and `src/gateway/` (`proto`, `classify`, `backend`, `session`,
  `mod`); tests in `tests/gateway.rs`; end-to-end chaos in
  `scripts/chaos_cluster.py` (≥3 seeds).
