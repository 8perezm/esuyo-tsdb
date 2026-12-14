# Live publish / subscribe (replacement for the kdb+ tickerplant)

Status: **IMPLEMENTED (v1)** on `feat/pubsub` — live `COPY … WITH (SUBSCRIBE)`
streams over WAL seq cursors, with exactly-once replay across disconnect and
listener restart, a lagging-subscriber cut-off with an in-band control row,
DELETE/tombstone control events, in-memory live-only mode, and leader-bound
gateway routing. Closes item 3 of `docs/KDB-PARITY.md` (live feed / pub-sub).

Wire tests: `tests/pubsub_wire.rs` (commit order, symbol filter, binary
envelope, permit release, lag cut-off + reconnect, LISTEN/NOTIFY regression);
`tests/pubsub_replay.rs` (reconnect / restart replay, DELETE control,
in-memory live-only); `tests/pubsub_throughput.rs` (stalled subscriber does
not slow writers). See **§17 Implementation deviations** for the places where
the shipped code had to differ from this document.

**The one-sentence design:** a subscriber issues a long-lived
`COPY (SELECT …) TO STDOUT WITH (SUBSCRIBE, FROM_SEQ <n>)`; the server turns
the existing bounded-memory COPY-out stream into a *commit-following* stream
that walks the WAL from a durable seq cursor, emits each committed row exactly
once with `(esuyo_seq, esuyo_ordinal)` envelope columns, blocks on a Wakeup when
caught up, and cuts off any subscriber whose lag or buffered bytes exceed a
bound. The WAL is the tickerplant log; the publish gate supplies the atomic
`(rows, cursor)` handoff; nothing on the write path ever waits for a subscriber.

**The load-bearing decisions (stated up front):**

1. **Delivery protocol = streaming COPY TO STDOUT, not LISTEN/NOTIFY**
   (§3). NOTIFY's 8,000-byte payload cap and lack of durable replay make it a
   wakeup hint at best; pgwire 0.43 has no notification `Response` variant, so
   unsolicited delivery would also need a new writer task. COPY-out already
   has bounded memory, backpressure, cancel handling and stock-client support.
2. **Position = WAL commit `seq`, plus an intra-commit ordinal** (§4.2). It is
   durable, monotonic, replicated and already exposed to clients as
   `esuyo_last_write_seq` / awaited by `esuyo_wait_for_seq`. Physical row
   positions are *not* a position: seal/vacuum/failover permute them (DELETE
   design §1.7).
3. **A new `publish_seq` watermark, advanced *inside* the publish-gate write
   hold** (§5.1), is what makes "rows visible" and "cursor reachable" the same
   instant. `applied_seq` is advanced *after* the gate is released
   (`apply.rs:193` then `:197`), so using it as the subscription cursor would
   duplicate rows across a baseline/replay boundary.
4. **Slow subscribers are cut off, never allowed to stall writers** (§7). A
   bounded ring + per-subscriber channel; a lagged subscriber is handed a
   Notice and a clean end-of-COPY, then reconnects `FROM_SEQ` (or rebaselines
   if WAL compaction passed it).

---

## 1. Grounding: what the code does today

All references are to this worktree (`feat/pubsub`) unless marked. Line numbers
are anchors for implementers; function names are the contract.

### 1.1 There is no live feed today

- `LISTEN` / `UNLISTEN` / `NOTIFY` are classified `SessionCmd::Unsupported`
  (`src/pg/mod.rs:1101`) and answered `0A000` (`src/pg/mod.rs:3307-3312`). The
  gateway classifies the same three as `Class::Write` (leader-bound) in
  `src/gateway/classify.rs:275-278`, but has no feed relay.
- The engine's internal "publish" (`publish_visible_batch`,
  `publish_deleted_batch`) is a commit-visibility flip, not pub/sub.
- The only tailing in the tree is replication: a follower asks the leader for
  WAL records `seq > applied_seq` (`MSG_SUBSCRIBE`, `net.rs:912-916`, `:948`) and
  the leader streams frames capped at 128 records, gated on
  `seq <= applied_seq` (`net.rs:957-988`), waking on the WAL append `Notify`
  (`:990-1004`) with a 100 ms heartbeat (`:1036-1046`). This is the closest
  existing analogue and is deliberately reused (§5.4).

### 1.2 The WAL is already a durable, ordered, logical tick log

- `LogRecord { seq, term, kind }` (`src/repl/record.rs:368`); frame
  `[len u32][crc32c u32][term u64][seq u64][kind u8][payload]`. Kinds 1–19 are
  assigned (`record.rs:16-70`), including `Append` (5), `Batch` (7),
  `TxCommit` (12), `DeleteCommit` (17), `SeqAlloc` (18), `SeqSetVal` (19).
- **Append records carry full logical column data**, with symbol columns as
  *strings*, never dictionary ids (`record.rs:1-7`, `TAG_SYMBOL_STR` at `:214`,
  `encode_columns` at `:521`). That matters three ways: a subscription can
  decode rows without touching mmap'd partitions; its symbol filter is
  dictionary-independent; and the bytes are identical on every node, so a
  subscriber on a follower sees the same feed as one on the leader.
- `Batch{entries}` is one statement (e.g. a multi-partition INSERT) in one
  CRC-framed record (`record.rs:22-26`), applied atomically (`apply.rs:178-180`).
  One seq ⇒ one commit unit ⇒ the natural ordinal boundary for a subscription.
- `TxChunk`/`TxCommit` split a COPY across records: chunk bytes are invisible
  until the commit marker (`record.rs:287-308`; ATOMIC design §3.1). A
  subscription that follows commits must therefore buffer chunk payloads and
  release them at `TxCommit`, or re-read the committed range from disk (§5.5).
- WAL retention is real: `Wal::compact_before` deletes whole segments whose
  `last_seq < before_seq` (`log.rs:1145-1192`) and updates `first_seq`.
  Replication already handles a cursor older than retention by forcing a
  snapshot (`net.rs:948-956`). The subscription does the same (§6.3).
- Group commit is in the WAL flusher (`log.rs:464-547`, `wait_synced` at
  `:708`); `Wal::append_no_wait` (`:693`) lets submitters share one fsync wave.
  `GROUP-COMMIT-DESIGN.md` §6 measures the result (~5× at 8 clients); the
  subscription must add **zero** work to that wave (§7).

### 1.3 The apply path has one atomic publish point per commit

`apply_log_record_inner` (`apply.rs:122-230`) applies bytes without publishing,
then publishes all touched partitions under one `publish_gate` write hold
(`publish_visible_batch`, `catalog.rs:2128-2135`), then advances `applied_seq`
(`:195-202`) and wakes the replication streamer (`:206-208`). DELETE's bitmap
publish is the sibling `publish_deleted_batch` (`catalog.rs:2196-2203`).
Readers acquire *all* partition snapshots under one gate read
(`disk_snapshots_grouped`, `catalog.rs:2265`), so a snapshot is a coherent
point-in-time view. The publish gate is therefore the exact place to bind
"new rows are visible" to "subscription cursor advances" (§5.1).

### 1.4 Streaming COPY TO STDOUT is the delivery substrate

- `COPY t TO STDOUT` / `COPY (SELECT …) TO STDOUT` is parsed into `CopySpec`
  (`src/pg/copy.rs:54-72, 340-409`), classified `SessionCmd::CopyOut`
  (`pg/mod.rs:1102-1107`) and served by `copy_out_response` (`pg/mod.rs:3740`)
  as `Response::CopyOut(CopyResponse)`.
- `start_copy_out_stream` (`src/pg/copy_out.rs:86-146`) runs `CopyOutScanner`
  on a `spawn_blocking` thread, encodes at most `ENCODE_BATCH_ROWS = 4096`
  rows per channel send, and uses a bounded `STREAM_QUEUE = 8` channel. A slow
  client applies backpressure **to the stream only** — the producer holds no
  catalog/publish lock while waiting (module doc `copy_out.rs:1-11`). Dropping
  the response disarms the cancel token and ends the producer.
- `CopyOutScanner` (`src/sql/exec.rs:25536-25624`) supports only a single-table
  projection + WHERE (`:25554-25568`): exactly the shape a subscription needs
  for `WHERE sym IN (…)`. It acquires up-front immutable `DiskSnapshot`s via
  `disk_snapshots_grouped`, so concurrent INSERT/DELETE/SEAL/ALTER publish
  freely while it streams. `select_out.rs` is the sibling with
  `STREAM_MAX_PRODUCERS = 8` (`:47`) and a non-blocking `try_send` loop with a
  2 ms sleep and cancel check (`:137-156`) — that is the pattern to generalise,
  because a *never-ending* stream must never park a blocking-pool thread on a
  full channel forever.

### 1.5 DELETE, layout and tombstones

DELETE is implemented (`KIND_DELETE_COMMIT = 17`, `RecordKind::DeleteCommit`
with `DeletePartitionCommit { date, layout, snapshot_end, deleted_count,
bitmap }` at `record.rs:166-181, 341-351`); `DeletedState` is published through
the gate (§1.3) and read from `DiskSnapshot.deleted` (`catalog.rs:1161`).
Physical positions are **node-local** and layouts diverge (DELETE design
§1.7), which is why the subscription cursor must be the WAL seq, not a
partition row offset, and why a delete is delivered as a *rebaseline hint*, not
as node-local row coordinates (§4.5).

### 1.6 pgwire's response model

`pgwire::api::results::Response` (0.43, `api/results.rs:848-858`) has
`EmptyQuery | Query | Execution | TransactionStart/End | Error | CopyIn |
CopyOut | CopyBoth` — **no notification variant**. `PgWireBackendMessage::
NotificationResponse` exists (`messages/mod.rs:397`) but can only be pushed
out-of-band from a writer task; pgwire's handler is request/response and ends
each query with `ReadyForQuery`. `CopyBoth` exists but is a bidirectional mode
whose stock-client support is weaker (libpq replication-style).

### 1.7 Gateway surface

The gateway terminates auth, discovers the leader by polling admin status, and
routes batches by class and consistency (`docs/GATEWAY.md` §§Leader discovery,
Routing, Consistency modes). It classifies unknown statements as `Class::Write`
(default leader) (`classify.rs:279`), relays COPY in both directions at
CopyDone/CopyFail boundaries (`gateway.rs`/`backend.rs`, GATEWAY.md §COPY
pass-through), tracks `esuyo_last_write_seq` per session (`session.rs:1940`)
and verifies reads with `esuyo_wait_for_seq` (`backend.rs:478`, `session.rs:401`).
A subscription must slot into this without buffering the whole feed
(§9, §10).

---

## 2. Scope and non-goals

In v1: per-table live subscription with an optional symbol filter, WAL-seq
cursor, replay across reconnect/restart/failover, bounded memory, cut-off of
slow subscribers, delivery on stock PostgreSQL clients through COPY-out.

Out of scope for v1 (listed so they are not mistaken for gaps):

- **Per-row delete events.** Tombstones are positional and node-local (§1.5);
  v1 delivers a `DeleteCommit` as a rebaseline control event (§4.5). Durable
  row identity would be a prerequisite (related to the GUID item, KDB-PARITY
  #5).
- Continuous-query/aggregate subscriptions (`SELECT sum(px) GROUP BY sym`
  streaming). The scanner supports projection + WHERE only; aggregates can be
  built in the client or as a follow-up RDB tier (KDB-PARITY #4).
- Multiple tables per subscription, joins, `ORDER BY`, window functions.
- TLS, per-table privileges, q/IPC — all previously deferred by the owner.
- Server-side cursor (`DECLARE`) style subscription; use COPY-out.

---

## 3. Delivery-protocol decision

### 3.1 Candidate A — native `LISTEN`/`NOTIFY`

Attractive because libpq (`PQnotifies`), psycopg 3 (`Connection.notifies()`)
and pgjdbc (`PGNotificationListener`) all support it, and the server already
recognises the keywords (only to reject them, §1.1).

Rejected as the row-delivery plane, for four concrete reasons:

1. **8,000-byte payload cap.** A `ts/sym/px/qty` row is ~28–60 bytes on the
   wire, so one row per NOTIFY is ~150–250 notifications/s per 1,000 rows/s —
   per-message framing (pid + channel + payload + length) dominates and the
   feed becomes a NOTIFY flood. Batching rows hits 8,000 bytes after ~130–280
   rows, so a 100k-row/s feed needs ~400–800 NOTIFY/s *at maximum batch size*,
   with a hard ceiling on any wider row or a long symbol.
2. **No durable replay.** NOTIFY is fire-and-forget to sessions *currently*
   listening. A reconnect, restart or failover silently loses every
   notification sent while disconnected — the exact opposite of the
   requirement. It cannot be a position-carrying feed without a second
   protocol for the data anyway.
3. **No wire hook.** pgwire 0.43 has no `Response::Notification`; pushing
   `NotificationResponse` requires a dedicated socket-writer task interleaved
   with the request loop (§1.6) — new concurrency, new failure modes, no
   reuse of the existing stream/backpressure machinery.
4. **No ordering/backpressure contract**, so a slow client can be dropped by
   the server's notification queue with no defined resume point.

**Possible narrow follow-up (not v1):** a NOTIFY used purely as a wakeup
carrying `seq` ("new commits at seq ≥ N"), with the client then reading rows
from its COPY stream or with `esuyo_wait_for_seq`. It inherits problem (3) and
buys nothing while the COPY stream is already blocked-and-woken on the WAL
`Notify` (§5.4).

### 3.2 Candidate B — long-lived streaming `COPY … TO STDOUT` **(chosen)**

`Response::CopyOut` already streams `CopyData` messages only as fast as the
socket drains, with bounded memory, a cancel token, and stock client APIs
(psycopg 3 `cursor.copy()`, pgjdbc `CopyOutReader`/`copyOut`, libpq
`PQgetCopyData`) (§1.4). A subscription is a COPY that does not end at EOF:
when caught up it waits on the WAL `Notify`; when new commits publish it emits
their rows in seq order; it ends on cancel, disconnect, cut-off or invalidation.

Why it wins: data and position travel in-band in commit order (exactly-once is
then a cursor property, §4.3); replay is just "start the COPY at a different
seq"; no new backend message; no 8,000-byte ceiling (CopyData frames are
length-prefixed and the engine already streams 100M-row COPYs); backpressure
is already off the write path.

**Client cost:** the client reads binary/text COPY frames as usual and echoes
the first two envelope columns as its opaque position. No client-side protocol
library is needed.

### 3.3 Other candidates (recorded, rejected)

- **Poll `SELECT` + `esuyo_wait_for_seq`.** Already implemented
  (`sql/mod.rs:790-908`, `repl/state.rs:932-950`); good as a fallback and for
  "wait until seq n" assertions, but pull-based, poll-latency-bound and it
  cannot stream a feed. Keep as the re-baseline primitive (§6.3).
- **`CopyBoth` with client acks.** Expression of ack/position in-band is tidy,
  but stock support and gateway relay are weaker than plain CopyOut, and the
  position is already carried by the data rows (§4.2). Revisit only if acks
  must be server-persisted (they are not — the client owns its cursor).
- **Separate binary tickerplant port/process.** Breaks "stock PostgreSQL
  clients" and duplicates WAL, replication and auth; explicitly rejected.

---

## 4. Semantics contract (normative)

### 4.1 Syntax v1

```sql
COPY (SELECT <cols> FROM <table> [WHERE <sym-filter>])
  TO STDOUT WITH (FORMAT binary, SUBSCRIBE [, FROM_SEQ <n>] [, FROM_ORDINAL <m>])
```

- `CopySpec` (`src/pg/copy.rs:54-72`) gains
  `subscribe: Option<SubscribeSpec> { from_seq: u64, from_ordinal: u64 }`
  plus a flag that the COPY is live. Parsing extends the existing `WITH (…)`
  option loop (`:486-540`); unknown options remain `42601`/`0A000`.
- The inner query is the existing `COPY (SELECT …)` shape: one table,
  projection + WHERE, validated by `CopyOutScanner::supports`
  (`exec.rs:25554`). `WHERE sym IN ('A','B',...)` is the symbol filter; it uses
  the same `prune_from_where` / `PartedIndex::slices_for` path a SELECT uses
  and, on the WAL path, is applied to the symbol *strings* in the record.
- Rejected (`Error::Unsupported`, `0A000`): aggregates, joins, `ORDER BY`,
  `LIMIT`, windows, multiple tables, `FROM STDIN` with `SUBSCRIBE`, missing
  table, malformed/negative `FROM_SEQ` or `FROM_ORDINAL`, unknown `WITH`
  options.
- `FORMAT binary` is recommended and is the only format in which the envelope
  is fixed-width; text/CSV are accepted with the same columns and a documented
  delimiter rule. v1 implements binary first; text/CSV follow if a client
  needs them.
- A plain `COPY t TO STDOUT WITH (SUBSCRIBE)` is the shorthand for all columns
  of `t` with no filter.

### 4.2 Position (the cursor)

A position is the pair `P = (seq, ordinal)`:

- `seq` — the WAL sequence of the commit record that made the rows visible
  (`Append`, `Batch`, `TxCommit`, `DeleteCommit`). Standalone/disk-WAL and
  replicated modes all have one; `:memory:` mode has a process-local counter
  only (§4.6).
- `ordinal` — the 0-based index of the row within that commit, after filtering
  and after partition ordering (§4.4). `ordinal = 0` for control events.
- A client's resume token is literally the pair of the last row it processed;
  it sends them back as `FROM_SEQ <seq>, FROM_ORDINAL <ordinal+1>`.
- The client owns the cursor; the server persists none. This is what makes a
  subscription stateless across server restart/failover and lets the gateway
  reconnect it to a different node.

`esuyo_last_write_seq` (ParameterStatus, `pg/mod.rs:390-397, 3626`) is the
client's "how far has the leader written" hint; `esuyo_wait_for_seq`
(§1.3/§3.3) lets it wait for a specific seq before/while reconnecting.

### 4.3 Delivery order and exactly-once

- Commits are emitted in **WAL seq order**; within a `Batch`, entries and rows
  in the order they were applied (partition order then physical row order,
  deterministic on every node because apply is WAL-ordered and
  `GROUP-COMMIT-DESIGN.md` §4 pins dictionary/determinism rules).
- A commit is emitted **only after it is durable and published**: the WAL sync
  and `apply_log_record_inner` publish happen before the hub is fed (§5.2), and
  the replication streamer uses the same `seq <= applied_seq` cap (`net.rs:963`).
- Exactly-once is a property of the cursor, not of the transport: the stream
  emits rows with `seq > P.seq` (or `seq == P.seq && ordinal >= P.ordinal`),
  and a client replays from its last processed position. A duplicated CopyData
  at the socket layer is harmless because the client de-duplicates by
  position; the server never re-sends a seq it already delivered to a given
  subscription.
- Snapshot isolation for the *producer*: a batch is an immutable `Arc` built
  once; a slow subscriber holding an old batch cannot pin a partition mmap
  (the WAL-decoded rows are owned values) or a publish lock.

### 4.4 Envelope (what the client sees)

The subscription relation has columns, in this fixed order:

| Column | Type | Meaning |
|---|---|---|
| `esuyo_seq` | `BIGINT` | WAL seq of the commit |
| `esuyo_ordinal` | `BIGINT` | 0-based row index within the commit (0 for control) |
| `esuyo_kind` | `TEXT` | `I` = inserted row, `D` = delete/rebaseline control |
| `esuyo_payload` | `TEXT` | `NULL` for `I`; for `D`, the reason + resume seq (§4.5) |
| `<target columns>` | as declared | the committed row's values; `NULL` for `D` |

`FORMAT binary` means these are ordinary typed COPY fields; the client reads
the first four to obtain the position and kind, and treats the rest as the row.
The envelope is part of the v1 wire contract, so `SELECT` projection columns
cannot be renamed away — a subscription is not a normal SELECT.

### 4.5 Delete and other control events

- On `DeleteCommit`, the scanner emits one control row
  `(seq, 0, 'D', "rebase:<table>:<seq>", NULL…)`. Reason: the bitmap's positions
  are node-local (§1.5), so shipping them would make a follower's feed differ
  from the leader's and could name different rows after a seal. A client
  maintaining a local view must re-baseline that table (§6.3) before trusting
  it. This is honest and layout-independent.
- `CreateTable`/`DropTable`/`AlterTable`/`RenameTable`/`SealPartition`/
  `ClosePartition` are **not** data commits; they are handled as metadata
  invalidations: the subscription's virtual relation is pinned to a schema
  version, and on a schema/table change the stream ends with a Notice and a
  defined `CommandComplete`, after which the client re-issues `SUBSCRIBE`
  (§6.5). Seal/vacuum do **not** invalidate — that is the point of a
  WAL-driven feed.

### 4.6 In-memory and standalone modes

- Disk WAL modes (standalone with a data dir, manual replication, Raft): full
  semantics, including replay.
- `:memory:` engine has no WAL/ReplState: subscription is **live-only**, with a
  process-local `commit_seq` counter; there is no replay after restart, and
  `FROM_SEQ` from a previous process is answered with a rebaseline-required
  Notice. State this in the wire docs.

---

## 5. Mechanism

### 5.1 `publish_seq` — the missing atomic handoff

Add a per-`Engine` (or per-table, implementer's choice) `publish_seq:
AtomicU64`, advanced **inside the same `publish_gate` write hold** as
`publish_visible_batch` / `publish_deleted_batch` (`catalog.rs:2128, 2196`):

```
publish(record.seq):
  gate.write()
    advance visible / deleted watermarks as today
    publish_seq.store(max(publish_seq, record.seq))   // NEW, in the hold
  drop(gate)
  hub.broadcast(batch)                                // after the hold
```

Why inside the hold: the baseline procedure (§6.3) takes the gate read,
snapshots all partitions and reads `publish_seq` under that one hold. Because
publish and cursor advance are the same critical section, the snapshot's rows
are exactly the commits with `seq <= publish_seq`. Reading `applied_seq`
instead would be wrong: `apply.rs:193` publishes before `:197` advances
`applied_seq`, so a baseline caught between them would see a row that a replay
from `applied_seq+1` would emit again. `publish_seq` is the subscription's
authority; `applied_seq` keeps its replication meaning unchanged.

For a `Batch`, one `publish_seq` covers the whole statement (one commit unit);
for `TxCommit`, the publish point is the commit marker, not any `TxChunk`.

### 5.2 `SubscriptionHub` — the in-memory live ring

A new `src/sql/subscription.rs` (engine-side, no server dependency) holds:

```rust
struct SubscriptionHub {
    /// Ring of committed batches, newest last. Bounded by both counts and bytes.
    ring: Mutex<VecDeque<Arc<TickBatch>>>,       // gate-independent
    ring_bytes: AtomicUsize,
    subscribers: Mutex<Vec<SubscriberHandle>>,    // weak refs / ids
}
struct TickBatch {
    seq: u64,
    table: String,
    schema_version: u64,
    /// Decoded, owned rows (symbol strings resolved), in delivery order.
    rows: Arc<Vec<TickRow>>,
    kind: TickKind,                               // Rows | Delete | Invalidated
}
```

- **Fed after publish**, from `apply_log_record_inner` (`apply.rs:192-209`) for
  replicated modes and from the standalone commit site for disk-WAL standalone
  mode. Feeding is one `Arc` enqueue and a `notify_waiters`; it takes no write
  lock, no `publish_gate`, no WAL lock. A failing/closed ring never blocks the
  committer (best-effort; a subscriber that missed a batch catches up from
  WAL).
- **Decoding**: `Append`/`Batch` rows come straight from the record's
  `ColumnData` (symbols are strings, §1.2), converted to `Value`s via the
  existing column codecs. `TxCommit` rows are read from the committed range
  `[start_row, start_row+row_count)` in the partition at publish time using
  the commit's `start_row` and the filter (§5.5).
- The ring is **not durable and not replicated**; it is a latency optimisation.
  Durability is the WAL; a follower has its own ring fed by its own apply, so
  a subscriber attached to either node sees the same seq-ordered feed.

### 5.3 `SubscriptionScanner` — follow / replay / wake

A new `src/pg/subscription.rs` implements the producer (mirroring
`copy_out.rs`):

```
start SUBSCRIBE (inner SELECT, filter, cursor P, handle)
  resolve table + schema version; validate inner SELECT via CopyOutScanner::supports
  if P == LIVE (no FROM_SEQ): seq = hub.publish_seq now
  else if P.seq < wal.first_seq(): rebaseline (§6.3) -> cursor = baseline_seq
  else: cursor = P
  (re)validate filter against current schema; capture table handle (Arc)

producer loop (spawn_blocking, one permit from a subscription semaphore):
  for batch in scan_from(cursor):       // ring first, then WAL read_from
      for row in batch.rows matching filter and (seq,ordinal) > cursor:
          encode -> bounded channel (try_send + short sleep + cancel check)
          cursor = (batch.seq, row.ordinal)
      if batch.kind == Delete/Invalidated: emit control row; end or rebaseline
  when caught up: register on WAL append Notify + hub Notify, wait with timeout
  on wake: recheck ring/WAL from cursor (register-before-recheck, net.rs:990)
```

- **Ring first, WAL second**: if `cursor.seq` is within the ring, read the
  batches directly (no disk IO). Otherwise `Wal::read_from(cursor.seq-1, 128)`
  (`log.rs:961`), decode/filter, cap at `applied_seq`/`publish_seq`.
- **Wakeup** reuses the WAL `append_notify()` (`log.rs:577`) and the hub's
  own `Notify`; both are notified after publish, so a caught-up producer
  sleeps with no polling cost and no 100 ms latency (the replication loop's
  heartbeat at `net.rs:1036` is retained only for liveness).
- **Never hold a lock across a socket send**: as in `select_out.rs:137-156`,
  `try_send` with a 2 ms sleep, cancel check each iteration, and a hard lag
  bound (§7) that terminates the stream.

### 5.4 Symbol filtering on both paths

- Ring path: apply `WHERE sym IN (…)` to `TickRow`'s symbol values (strings).
- WAL path: decode symbol strings from `ColumnData` and apply the same filter
  before emitting; `ts`/other predicate conjuncts use the same expression
  evaluator as SELECT where cheap, but v1 promises only the symbol list and
  column projection (§2).
- Because both paths filter the same logical values, a subscriber moving from
  ring to WAL mid-stream sees no change in semantics.

### 5.5 COPY commits (`TxCommit`)

`TxChunk` records carry row bytes but are invisible until `TxCommit`. Two
implementations are acceptable and must produce identical output:

- **(a) stitch**: buffer decoded chunk rows per `txid` in the hub producer,
  release at `TxCommit` under the commit's seq; memory is bounded by
  `TX_CHUNK_MAX_PAYLOAD` (`record.rs:83`) × in-flight txs (bounded by the number
  of live COPY clients, `TxPurpose::Copy`, `record.rs:120-140`).
- **(b) re-read**: at `TxCommit`, read `[start_row, start_row+row_count)` from
  the partition via the commit's `start_row`, then filter. Requires the
  partition not to have been sealed/vacuumed past that position since commit —
  which is exactly the layout fence DELETE applies (`apply.rs:865`) and a
  subscriber can detect (§6.5).

Recommended: **(a)** for v1 — it keeps the feed layout-independent and uses
bytes already in the log; (b) is the fallback when a subscriber starts inside
an already-committed tx whose chunks predate its cursor, then it rebaselines.

### 5.6 No new on-disk format

The hub and per-subscriber cursors are in-memory. The durable log is the WAL
that already exists. Subscription commits add **no** new WAL record kind and
**no** new file; the only on-disk change is the `publish_seq` value, which is
*derived* at open from the WAL's `last_seq`/replay floor (like `applied_seq`),
never persisted per write.

---

## 6. Failure and recovery cases

### 6.1 Reconnect

Client sends `FROM_SEQ last.seq, FROM_ORDINAL last.ordinal+1`. If the seq is in
the ring/WAL, streaming resumes exactly after that row; nothing lost or
duplicated. If a clone of the old connection is still alive, both streams are
independent and both receive the feed — the server does not deduplicate across
subscribers (the client's cursor is the identity).

### 6.2 Server restart

`publish_seq` is re-derived from the WAL at open; the ring starts empty; the
client's cursor is a WAL seq, so `Wal::read_from` replays every commit after it.
A client that was mid-commit re-sends `FROM_ORDINAL` and skips the delivered
prefix. No server-side subscription state to restore.

### 6.3 WAL compaction / cursor older than retention

If `FROM_SEQ < wal.first_seq()` (or the ring/WAL gap is detected mid-stream),
the producer performs a **rebaseline**:

1. Expose a combined catalog helper (task 6) that takes **one**
   `publish_gate.read()` hold, reads `publish_seq` and acquires the grouped
   disk snapshots (`disk_snapshots_grouped`, §1.3) inside it. This yields a
   coherent `(rows, cursor)` pair; callers must not take two separate holds,
   which would reopen the straddle window. The gate is a writer-preferring
   counter gate (`catalog.rs:1662-1731`), so a nested read is technically safe,
   but a single helper is the contract.
2. Scan the visible rows of the table (single-table projection + filter) in
   bounded chunks (`CopyOutScanner`-style) and emit them tagged with
   `(baseline_seq, ordinal)`.
3. Resume WAL streaming at `baseline_seq + 1`.

This is the same shape as replication's `force_snapshot` (`net.rs:948-956`) —
a full scan is the price of retention, bounded by the WAL retention window,
and is never on the write path.

### 6.4 Leader failover

- **Raft**: the new leader has the quorum-committed WAL prefix; seq ordering
  and content are identical. The gateway's leader discovery reconnects the
  subscription to the new leader (within ~2 polls, GATEWAY.md §Leader
  discovery) and the client presents the same cursor. A commit seq that the
  new leader has not applied is simply not yet emitted; the producer waits on
  its WAL notify.
- **Manual replication**: `ack=replicas=1` guarantees a replica has a seq; the
  gateway must route subscriptions to the leader (or wait for seq with
  `esuyo_wait_for_seq`) unless the target node is known to have applied past
  the cursor (§10). A replica whose seq is behind yields a wait, never a gap.
- A former leader fenced/stale-term is never chosen (GATEWAY.md §Leader
  discovery), so the client never sees a diverged feed from an old leader.

### 6.5 Schema change / drop / seal

- On `AlterTable`/`RenameTable`/`DropTable`, the feed is invalidated: emit a
  control row and end the COPY cleanly with a Notice ("subscription invalidated
  by schema change at seq n; resubscribe"). The client re-issues `SUBSCRIBE`
  against the new schema. This mirrors `Error::SchemaChanged` → `40001` retry
  discipline elsewhere; a subscription is a long-lived statement, so a Notice
  + clean end is more useful than an error.
- `SealPartition`/`ClosePartition` do not invalidate; WAL-seq cursors and
  string-valued symbols are layout-independent. Tombstone rebaseline (§4.5)
  handles DELETE.

### 6.6 Slow subscriber, disconnect, cancel, timeout

- Slow: §7 cut-off. Client gets a Notice with the resume seq and a clean
  `COPY n`; it reconnects `FROM_SEQ` (or rebaselines if it fell out of WAL).
- Disconnect: dropping the response drops the channel receiver; the producer's
  `try_send` sees `Closed` and exits, releasing its permit and cancel watcher
  (`copy_out.rs:73-81`, `select_out.rs:118-129`). No server-side cursor is
  left behind.
- `CancelRequest` / `statement_timeout`: the same `CancelToken` machinery as
  SELECT/COPY-out (`QueryCancel`, `pg/mod.rs:3015-3032`); the producer checks
  it between chunks and while waiting, and surfaces `57014` on resumption.

### 6.7 Crash mid-publish

- Pre-publish (WAL synced, apply not done): replay applies the record on open
  and feeds the ring; the subscriber sees it from WAL regardless.
- Post-publish (ring fed but no subscriber read it): the ring is in-memory and
  lost; the WAL still has the record, so replay from the client's cursor
  recovers it. Exactly-once is preserved.

---

## 7. Write-path non-interference and backpressure

**Invariant: no INSERT, COPY, DELETE, seal or WAL fsync ever waits on a
subscriber.** Concretely:

- The subscription producer and hub never take `repl_write_lock`,
  `commit_lock`, `publish_gate.write`, `snapshot_gate`, a partition writer, or
  the WAL append/flush lock. It reads WAL frames with `Wal::read_from`
  (`log.rs:961`) — a read path — and receives batches via `Arc` after publish.
- Feeding the hub is O(1) per commit and after the gate is released; a full or
  closed ring is dropped on the floor (the subscriber catches up from WAL).
- Group commit is untouched: no new fsync, no extra WAL byte, no barrier
  acquisition on the statement path. The only new hot-path work is one
  `publish_seq.store` and one `Arc` enqueue per commit.
- Backpressure is on the client socket only, via the bounded channel and
  `try_send` loop (§5.3). A slow client cannot stall the producer thread
  forever because of the lag bound and cancel checks.

**Cut-off policy (recommended defaults, owner decision D3):**

| Limit | Default | On breach |
|---|---|---|
| per-subscriber queued batches | 8 (reuse `STREAM_QUEUE`) | `try_send` blocks ≤2 ms per retry, cancel-checked |
| lag behind `publish_seq` | 100,000 seq *or* 30 s | emit Notice `SUBSCRIBE lagged at seq N`, end COPY with `COPY n` |
| buffered bytes per subscriber | 64 MiB | same |
| ring batches / bytes | 256 / 64 MiB | oldest batches evicted; lagged subscribers re-read WAL |
| concurrent subscription producers | 16 (separate semaphore) | `0A000` "too many subscriptions" rather than starving the blocking pool |

The cut-off is a **clean end-of-stream**, not an error: a stock client's COPY
loop terminates normally, reads the Notice, and reconnects from its last
position. If its cursor is older than `wal.first_seq()`, §6.3 rebaselines.

---

## 8. Memory bounds

| Structure | Bound | Source / rationale |
|---|---|---|
| per-subscriber channel | 8 batches × ≤4,096 rows | `copy_out.rs:31-34` constants reused |
| encode batch | 4,096 CopyData payloads | `ENCODE_BATCH_ROWS`, `copy_out.rs:34` |
| live ring | 256 batches / 64 MiB | §7 defaults; `VecDeque` of `Arc`s |
| one decoded WAL frame | `TX_CHUNK_MAX_PAYLOAD` = 4 MiB | `record.rs:83`, enforced encode + decode |
| WAL read per scan step | ≤128 records | `net.rs:965` precedent |
| in-flight COPY stitch buffer | ≤4 MiB × live COPY clients | §5.5(a) |
| blocking threads | ≤16 subscription producers | §7 semaphore; leaves pool for writes |
| baseline scan | one bounded chunk at a time | `CopyOutScanner`, `exec.rs:25536` |

A 1M-row/s feed at ~28 B/row produces ~28 MB/s: the ring holds ~2 s at the
defaults; anything slower reconnects from WAL. The WAL, not RAM, absorbs the
backlog. No subscriber can grow a buffer without bound.

---

## 9. Consistency with existing subsystems (requirement-by-requirement)

| Subsystem | How the design stays consistent |
|---|---|
| **WAL** | Seq is the only position; rows are decoded from Append/Batch/TxCommit records; `seq <= applied_seq/publish_seq` gate; compaction triggers rebaseline exactly as replication's snapshot fallback. No new record kind. |
| **Group commit** | Subscription adds no fsync, no WAL byte, no lock held across `wait_synced`; the WAL flusher and `submit_lock` wave are unchanged. `publish_seq` is advanced in the publish gate, not the submit path. |
| **DELETE** | Tombstones published via `publish_deleted_batch` bump `publish_seq` in the same hold; the feed emits a layout-independent rebaseline control row, never node-local bitmap positions (DELETE design §1.7). |
| **COPY** | `TxChunk` bytes stay invisible until `TxCommit`; the feed emits at commit, stitching or re-reading (§5.5). COPY remains all-or-nothing on every node. |
| **Raft** | Quorum-committed WAL prefix is identical on all nodes; seq order is Raft log order (`raft.rs`: log index+1 == WAL seq). Failover reconnects with the same cursor (§6.4). No subscription writes to the Raft log. |
| **Gateway** | Subscription is leader-bound (`Class::Write` default) until a replica is provably caught up; COPY relay already streams both directions and must not buffer the feed; `esuyo_last_write_seq`/`esuyo_wait_for_seq` are reused for cursor verification (§10). |
| **Publish gate / snapshots** | The baseline captures `(publish_seq, snapshots)` under one gate read; publishes advance both under one gate write — the same grouped discipline that already prevents mixed watermark sets (`catalog.rs:2128, 2265`). |

---

## 10. Gateway behaviour

- **Classification**: add `SUBSCRIBE` (and `COPY … WITH (SUBSCRIBE …)`) as a
  distinct class in `src/gateway/classify.rs` — leader-bound by default, like
  other COPY/write batches. Under consistency `Seq(n)`/`read_your_writes`, a
  replica is eligible only after `esuyo_wait_for_seq(required_seq)` succeeds
  (`session.rs:396-404`); otherwise fall back to the leader.
- **Relay**: reuse the existing COPY pass-through pump
  (`GATEWAY.md` §COPY pass-through) but flush CopyData in smaller increments
  (e.g. 64 KiB or every N frames) so a live feed is not buffered until
  CopyDone. Do **not** apply the "buffer and relay at CopyDone" rule to a
  subscription stream.
- **Failover**: a subscription whose backend dies is reconnected on the new
  leader with the client's last cursor (same rule as write failover, but the
  client supplies the resume point, so a replay from that seq is safe). A
  subscription is *not* retried against a node whose applied seq is behind the
  cursor — wait or re-route. Effective if no leader: `57P03`.
- **Cancel**: forward `CancelRequest` to the pinned backend as today
  (`GATEWAY.md` §Failures).

---

## 11. Tests (mandatory for the implementation)

New files (source ownership: these tests belong to the subscription work):

### `tests/pubsub_wire.rs`
- `subscribe_delivers_rows_in_commit_order` — stock `tokio-postgres` client,
  `COPY … SUBSCRIBE`, insert 3 batches from multiple clients, assert envelope
  `(seq, ordinal)` strictly increasing and row values match.
- `subscribe_symbol_filter` — `WHERE sym IN ('A','C')`; insert A/B/C; only A/C
  rows arrive; compare with the equivalent SELECT filter.
- `subscribe_binary_envelope` — binary format field count/types and NULL
  control payload.
- `subscribe_disconnect_releases_permit` — client drops mid-stream; a second
  subscriber still gets the feed (no permit/lock leak).
- `subscribe_lag_cutoff_and_notice` — a client that never reads; assert Notice +
  clean end, then reconnect `FROM_SEQ` and receive only the tail.
- `listen_notify_still_unsupported` — regression: `LISTEN`/`NOTIFY` still `0A000`
  (documents the protocol decision).

### `tests/pubsub_replay.rs`
- `reconnect_no_loss_no_duplicate` — consume N, disconnect, insert M, reconnect
  with last position; assert exactly N+M rows once each.
- `restart_replay_from_wal` — restart server, same cursor, same result.
- `compaction_forces_rebaseline` — set short WAL retention, advance cursor past
  `first_seq`, assert baseline rows then resume, no dupes.
- `crash_mid_publish` — `fault-inject` hook around hub feed; restart; replay
  recovers exactly once.
- `standalone_and_memory_modes` — disk WAL standalone full semantics; `:memory:`
  live-only with process-local seq and rebaseline-required notice on stale cursor.
- `delete_control_event` — DELETE publishes a `D` control row; client
  rebaselines and converges to the table's live rows.

### `tests/pubsub_cluster.rs`
- `raft_failover_same_cursor` — 3-node Raft, kill leader mid-feed, reconnect via
  gateway with same cursor, no gap/dup; `tests/raft_cluster.rs` helpers.
- `manual_replica_wait_for_seq` — lagging replica subscription waits via seq,
  never emits a row with `seq > applied_seq`.
- `gateway_relay_streams` — feed through gateway arrives with live latency
  (not buffered until CopyDone); consistency modes leader/ryw/seq.
- `seal_and_copy_during_subscription` — SEAL and atomic COPY commit mid-feed;
  rows still emitted in seq order; tombstone rebaseline works.

### Unit tests (extend existing files)
- `src/pg/copy.rs`: parse `SUBSCRIBE`/`FROM_SEQ`/`FROM_ORDINAL`, reject bad
  options and `SUBSCRIBE` on `FROM STDIN`.
- `src/pg/mod.rs`: classify `COPY … SUBSCRIBE` as CopyOut, not Other.
- `src/sql/catalog.rs`: `publish_seq` advances under the gate and a grouped
  snapshot sees exactly rows with `seq <= publish_seq` (regression for the
  `applied_seq` race in §5.1).
- `src/repl/apply.rs`: hub feed occurs after publish and in WAL order; no feed
  for an aborted/unapplied record.
- `tests/group_commit.rs`: assert no regression in INSERT throughput with an
  active subscription (within existing A/B noise band).

Test harness conventions follow `tests/common/` and the existing streaming
tests (`tests/select_stream.rs`, `tests/copy_out_stream.rs`). Fault hooks use
the `fault-inject` feature pattern (`Wal::set_fault_fsync`, `set_seal_fault`,
`FaultControl`).

---

## 12. Implementation tasks (files each touches)

Tasks are ordered by dependency. Lanes mirror `KDB-PARITY.md` §Parallel lanes:
this is **Lane C**; coordinate `src/pg/mod.rs` and `src/sql/catalog.rs` with
other Lane C work.

| # | Task | Files touched |
|---|---|---|
| 1 | `publish_seq` watermark advanced inside publish gate; derived at open | `src/sql/catalog.rs`, `src/repl/apply.rs` (call site), unit test in `tests/pubsub_replay.rs` |
| 2 | `SubscriptionHub` ring + `TickBatch`/`TickRow` decode from WAL records | **new** `src/sql/subscription.rs`, `src/repl/apply.rs`, `src/lib.rs` (export) |
| 3 | `CopySpec` subscription fields + parser | `src/pg/copy.rs` (+ unit tests) |
| 4 | `SessionCmd::CopyOut` subscription branch + `SubscriptionBody` stream + Notice/end handling | `src/pg/mod.rs`, **new** `src/pg/subscription.rs` (mirrors `copy_out.rs`), `src/pg/select_out.rs` (shared try_send/limit helpers) |
| 5 | `SubscriptionScanner`: ring→WAL replay, wakeup, filter, lag cut-off | `src/pg/subscription.rs`, `src/sql/exec.rs` (reuse scanners/codecs), `src/repl/log.rs` (read_from already exists) |
| 6 | Rebaseline (capture seq + grouped snapshots under gate, bounded scan) | `src/pg/subscription.rs`, `src/sql/catalog.rs`, `src/sql/exec.rs` |
| 7 | Config knobs (ring/lag/bytes/producers) | `src/pg/mod.rs` (`PgConfig`), `src/bin/esuyo-server.rs`, `docs/PROTOCOL.md` |
| 8 | Gateway classify + streaming relay + failover reconnect | `src/gateway/classify.rs`, `src/gateway/session.rs`, `src/gateway/backend.rs`, `docs/GATEWAY.md` |
| 9 | Wire tests | `tests/pubsub_wire.rs`, `tests/pubsub_replay.rs` |
| 10 | Cluster/failover tests | `tests/pubsub_cluster.rs`, `tests/common/` (helpers) |
| 11 | Docs | this file (status), `docs/KDB-PARITY.md` (item 3 status), `docs/PROTOCOL.md`, `docs/GATEWAY.md`, `docs/REPLICATION.md` (seq cursor note) |

No new WAL record kind, no new on-disk file, no change to INSERT/DELETE/COPY
statement semantics.

---

## 13. Owner decisions

- **D1 — protocol**: choose streaming COPY-out (recommended) over
  wakeup-only NOTIFY. If the owner requires async NOTIFY wakeups for idle
  clients, that is a follow-up task (§3.1).
- **D2 — envelope**: v1 always emits the 4 envelope columns (§4.4). An
  alternative is an out-of-band seq Notice per commit; rejected (more messages,
  weaker ordering).
- **D3 — lag defaults**: 100k seq / 30 s / 64 MiB, ring 256 / 64 MiB, 16
  producers (§7). Tune after measurement.
- **D4 — delete events**: rebaseline control row (recommended) vs. future
  per-row delete identity. v1 takes the former (§4.5).
- **D5 — replica subscriptions**: leader-only initially, or allow caught-up
  replicas under `Seq(n)` consistency (recommended once D5 is confirmed via
  `esuyo_wait_for_seq`). Affects gateway task 8.

---

## 14. Risks

1. **Publish/apply ordering** — the `publish_seq` must be advanced under the
   gate, or baseline/replay duplicates rows (§5.1). Test 3 in §12 owns this;
   it is the highest-risk detail.
2. **WAL compaction retention** — too short a window makes subscriptions
   rebaseline constantly (a full scan per reconnect). Choose retention with
   ops input; rebaseline is correct but expensive.
3. **Slow client blocking a pool thread** — mitigated by the semaphore,
   `try_send` with short sleeps, cancel checks and the hard lag cut-off (§7);
   needs a soak test with abandoned streams.
4. **Gateway buffering** — reusing the COPY relay as-is would buffer a live
   feed until CopyDone; task 8 must flush incrementally and is test 3 in
   §11/`pubsub_cluster.rs`.
5. **`TxCommit` stitching memory** — bounded by live COPY clients; a client
   that disconnects mid-COPY leaves its tx to the existing orphan-abort path,
   never a permanent stitch buffer.
6. **Schema churn** — frequent ALTER/RENAME ends subscriptions; by design,
   with a clean Notice. Clients must resubscribe.
7. **No per-row delete identity** — a materialised consumer must rebaseline on
   `D`; this is a deliberate v1 limitation, not a silent gap.

---

## Appendix A — example session (binary COPY)

```
C: COPY (SELECT * FROM trades WHERE sym IN ('AAPL','MSFT')) TO STDOUT
   WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 4210, FROM_ORDINAL 0)
S: CopyOutResponse (1 column group, format=1)
S: CopyData [ int16 6 | (i64 4211, i64 0, text "I", text null,
                         ts, "AAPL", px, qty) | ... ]
S: CopyData [ int16 6 | (i64 4211, i64 1, text "I", text null,
                         ts, "MSFT", px, qty) | ... ]
   ... producer sleeps on WAL Notify when caught up ...
S: CopyData [ int16 6 | (i64 4230, i64 0, text "D",
                         text "rebase:trades:4230", null ...) ]
S: CopyDone, CommandComplete "COPY 3", Notice, ReadyForQuery
C: -- rebaseline, then:
C: COPY (SELECT * FROM trades WHERE sym IN ('AAPL','MSFT')) TO STDOUT
   WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 4230, FROM_ORDINAL 0)
```

The client's resume token after each `I` row is `(esuyo_seq, esuyo_ordinal+1)`;
after a `D` it is `(seq, 0)` used with a fresh baseline.

---

## 17. Implementation deviations (v1)

The shipped code differs from the idealised protocol above in four places,
forced by pgwire 0.43's API and by scope. They are intentional and covered by
tests; a client must implement against these, not the prose in §3/§6.

1. **CopyData is written directly with `send()`.** §3.2 assumes
   `Response::CopyOut` "streams CopyData only as fast as the socket drains".
   In pgwire 0.43 `send_copy_out_response` uses `SinkExt::feed` and flushes
   only at `CopyDone`; an unbounded live stream would buffer every row until
   the client disconnects. `subscription_response` (`src/pg/mod.rs`) therefore
   drives the bounded stream itself, `send`-ing each frame (header, CopyData\*,
   CopyDone), and returns `Response::Execution(Tag::new("COPY"))` so pgwire
   emits only the trailing CommandComplete + ReadyForQuery. The wire sequence
   is byte-identical to a finite CopyOut; this is why stock `tokio-postgres`,
   libpq/psycopg/pgjdbc all work unchanged.

2. **Cut-off Notice is an in-band `X` control row, not a `NoticeResponse`.**
   pgwire 0.43 has no `Response::Notification` and cannot emit a
   `NoticeResponse` from inside a CopyOut stream. `emit_cutoff` writes one
   `X` row (`esuyo_kind='X'`, payload `SUBSCRIBE lagged at seq N`) and ends
   the COPY cleanly. The start-of-stream Notice *is* out-of-band (sent before
   the header via `send_notice`). The PGCOPY header is regenerated for the
   control row if the data chunk that carried it was dropped by the cut-off.

3. **Gateway COPY is already `Class::Write`.** §10 asks for a distinct
   `SUBSCRIBE` class; `COPY … TO STDOUT` is already classified `Write` in
   `src/gateway/classify.rs`, so live subscriptions are leader-bound without
   a new class. `src/gateway/session.rs` flushes each `b'd'` CopyData frame
   when the raw query contains `subscribe`, so the relay does not buffer the
   feed until CopyDone. `SUBSCRIBE` on `COPY … FROM STDIN` is rejected by the
   parser.

4. **Stale cursor fails explicitly (no silent skip).** §6.3's in-band baseline
   row emission is not implemented. A resume cursor older than WAL retention
   is rejected with a clear SQLSTATE `0A000` error naming WAL retention and
   instructing the client to rebaseline with a fresh `COPY (SELECT …) TO
   STDOUT` before resubscribing. A producer overtaken by compaction mid-stream
   surfaces the same error on the COPY stream. A snapshot is never silently
   substituted for the missing rows; exactly-once is the contract.
   The coherent `(publish_seq, grouped snapshots)` primitive
   (`TableHandle::baseline_snapshot`) is retained for the in-band baseline
   emission follow-up.

### Remaining v1 gaps

- In-band baseline row emission (§6.3) is still a follow-up: clients must
  re-scan the table themselves when their cursor falls out of retention. The
  old silent snapshot shortcut is gone, so this is a visible error, never an
  incomplete but "successful" feed.
- Live rows-per-CopyData batching is bounded by `SUB_BATCH_ROWS` /
  `SUB_BATCH_BYTES` in `src/pg/subscription.rs`; `ENCODE_BATCH_ROWS` in
  `src/pg/copy_out.rs` bounds channel sends for finite COPY TO.
- `crash_mid_publish` reopens the engine over its WAL rather than using a
  `fault-inject` hook around hub feed; it verifies replay exactly-once but
  does not exercise that specific hook.

