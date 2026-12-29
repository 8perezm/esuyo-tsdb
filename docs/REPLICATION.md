# Replication and write-ahead log

This document describes a write-ahead log (WAL), single-leader replication over a
Tokio TCP transport, snapshots for catch-up, and manual failover. The
log/ack path works as follows: **one WAL record per statement** (a `Batch`
frame under a single CRC, so a torn tail truncates the whole statement,
never half of it), **true WAL group commit** under `--wal-sync batch`
(the first committer starts fsync immediately; appends return only once
their seq is durable), and a leader streamer that wakes on append
notification instead of polling, so replica acks reach the leader within
a few ms on loopback. It is a
Raft-*compatible ordered log* (`seq` + `term`, suffix truncation, prefix
compaction, positional idempotent apply) but deliberately does **not**
implement Raft leader election: promotion/demotion is manual (admin
commands / SQL role changes are the operator's responsibility).

## Roles and persistent state

Node roles are `Leader`, `Replica`, `Standalone`, and `Fenced`
(`src/repl/state.rs`). Role, term, node id, leader address, applied seq
and last-write seq are persisted atomically in `<root>/.repl_state`
(write temp file + rename). The state file is persisted
**tiered**: `set_applied`/`note_write` advance only in memory (the WAL
is authoritative and replay on startup is idempotent, so no per-record
state-file fsync is needed); the file is written on role/term/node/
leader changes, on snapshot install (`set_applied_persisted`), and once
at the end of WAL replay. A replica/fenced node rejects client writes
with `Error::ReadOnlyReplica`, surfaced over PostgreSQL as SQLSTATE
**`25006`** (`read_only_sql_transaction`). Applying replicated records
inside a replica is of course allowed.

**Subscription cursor (`publish_seq`).** For live `COPY … WITH (SUBSCRIBE)`,
the client's durable position is the WAL `seq` of a committed record plus an
intra-record ordinal (the `esuyo_seq`/`esuyo_ordinal` envelope columns), not a
physical row offset — seal/vacuum and failover permute offsets. Each
`TableHandle` carries a `publish_seq` watermark advanced **inside** the
publish-gate write hold, so "rows visible" and "cursor reachable" become true
at the same instant. The replication `applied_seq` is deliberately advanced
*after* the gate is released, so it must not be used as the subscription
cursor (it would duplicate rows across a baseline/replay boundary). A
subscriber that reconnects with `FROM_SEQ`/`FROM_ORDINAL` re-reads records from
the WAL and drops the already-delivered ordinal prefix, giving exactly-once
replay across disconnect and listener restart (`tests/pubsub_replay.rs`). See
the publish/subscribe description in [USER-GUIDE.md](USER-GUIDE.md).

Manual failover:

- `promote` — bump the persisted term, write a `TermStart` record and
  become `Leader` (the follower loop pauses while leader). Promotion
  always bumps the term, so records the new leader writes afterwards
  carry a term no divergent ex-leader record can share. If this
  node's own records show a known replica acked ahead of it, the
  result carries a `WARNING` (see "Manual failover durability"
  below) — promotion still proceeds, as the final call is the
  operator's.
- `demote <leader-addr>` — become `Replica`, persist the leader
  address, and start following it (the follower loop re-resolves the
  persisted leader address on every poll cycle, so this also works on a node
  restarted without `--follow`; equivalently, restart the ex-leader
  with `--role replica --follow <new-leader>`).
- A node whose log diverges force-resubscribes, installs a snapshot,
  and keeps its old data directory aside as
  `<root>.diverged-<timestamp>` for manual inspection. Detection on
  rejoin is active, not passive: the follower re-requests its last
  applied record at session start whenever that record can be
  verified locally (its WAL still holds it, or the installed
  snapshot base carries the creator's term + record-at-base CRC) —
  not only when the leader's term advanced, since independent
  promotions can bump to the same term value on divergent branches —
  and fences + snapshot-resyncs if the leader's record at that seq
  differs (term or encoded bytes); if the leader's log is shorter
  than the follower's applied seq (the ex-leader applied local writes
  the new leader never had), it forces a snapshot immediately. An
  overlapping `Append` whose rows do not match the stored rows at
  its `start_row` is likewise rejected (`CorruptLog`, never applied,
  `applied_seq` never advances past it) and fences the follower for
  snapshot resync. The diverged node therefore never silently
  applies the new leader's positions to its own rows: it either
  converges by snapshot or stays fenced/stale and refuses promotion
  until resynced. Operators rejoining an ex-leader that accepted
  writes while partitioned should expect the snapshot resync (and
  the preserved `.diverged-*` directory) and verify convergence
  (`applied_seq` equal to the leader's, fence reason cleared)
  before returning the node to service.

## Write-ahead log

Segments live in `<root>/wal/` (override with `--wal-dir`), named
`<first_seq:020>.seg` (e.g. `00000000000000000001.seg`), and rotate at
`--wal-segment-bytes` (default 64 MiB). Records have contiguous `seq`
starting at 1 and a `term`. Frame format (all little-endian):

```text
[len u32][crc32c u32][term u64][seq u64][kind u8][payload]
```

- `len` = byte count after the length field (= `4 + 8 + 8 + 1 + payload`).
- **Frame version 2**: bit 7 (`0x80`, `FRAME_VERSION_V2_FLAG`
  in `src/repl/log.rs`) of the kind byte is set on every frame written by
  this version. Readers mask it (`kind & 0x7F`), so version-1 segments
  written by older builds remain readable; the payload change in that
  revision was the new `Batch` kind (7) below. Kinds 8 (`RaftMembership`)
  and 9 (`SealPartition`) were added later in the
  same framing.
- CRC32C (Castagnoli, reflected, poly `0x82F63B78`, hand-rolled table in
  `src/repl/log.rs`) covers `term..payload` (everything after the CRC
  field).
- On open, segments are scanned into an in-memory index
  `(seq, term, segment, offset, len)`. A torn/truncated/CRC-bad tail in
  the **newest** segment is truncated (crash during append); corruption
  in a sealed segment is a hard `Error::CorruptLog`.
- Retention (`--wal-retain-bytes`, `--wal-retain-segments`) compacts
  whole sealed segments only; `compact_before(seq)`/`truncate_after(seq)`
  support snapshot bases and divergence repair. The byte budget is
  **bounded by default** (256 MiB; `--wal-retain-bytes 0` is an
  explicit unlimited opt-out), so a standalone/manual node's WAL
  stays near the budget plus the active segment instead of growing
  forever. The sweep runs on the leader write path (throttled to
  1/s) and at startup, and never deletes a record recovery still
  needs: deletion clamps below the persisted applied, data-synced
  and seal-synced watermarks (syncing the data tree first when
  that floor binds), any open transaction, any unpublished
  seal/vacuum record, and the damaged-partition fence; the purge
  itself writes the fsynced `BASE` header before unlinking any
  segment, so a crash at any point reopens consistently. While
  `--archive-wal` is configured the sweep additionally never
  purges a sealed segment before the archiver has copied it
  completely (point-in-time recovery reads the archive, never the
  live dir). Two consequences to know: a manual follower that
  falls behind the retained head resyncs from a full snapshot
  instead of streaming, and a `SUBSCRIBE` resume cursor older
  than the retained head is refused loudly rather than silently
  rebased. Raft mode does not use this budget — its purge follows
  snapshot coverage — and an in-memory engine never purges (its
  WAL is the only store and restarts replay it from seq 1).

Record kinds (`src/repl/record.rs`): `Noop` (1), `TermStart{term}` (2),
`CreateTable{name,schema,cluster_by}` (3), `DropTable{name}` (4),
`Append{table,date,start_row,columns}` (5), `ClosePartition{table,date}`
(6), `Batch{entries}` (7), `RaftMembership{bytes}` (8; an
Openraft membership log entry — `[u32 len][serde_json(Membership)
bytes]`, applying it to the column store is a no-op), and
`SealPartition{table,date,target_rows?,expected_epoch?}` (9, Phase
7a; payload shape mirrors `ClosePartition`, plus the trailing
optional seal fence below). Later kinds: `TxBegin`/`TxChunk`/`TxCommit`/
`TxAbort` (10–13, invisible COPY transaction framing), `AlterTable`
(14), `RenameTable` (15), `RepairPartitions` (16), `DeleteCommit`
(17, one record per committed DELETE), `SeqAlloc` (18, sequence
high-water advance) and `SeqSetVal` (19, explicit `setval`). Two Phase
7a payload notes:
- `CreateTable` gains a **trailing** optional `cluster_by` field
  (flag byte + name) naming the table's `CLUSTER BY` symbol column.
  Decoders tolerate absent trailing bytes and yield `None`, so
  pre-7a logs remain readable; the column is validated (exists, type
  `SYMBOL`) at both encode and decode.
- `SealPartition` asks every node to seal one daily partition of a
  clustered table (see `docs/CLUSTERING.md`). The seal permutation is
  a total order, so apply is deterministic, idempotent and
  byte-identical across nodes, and is a no-op for a missing
  table/partition. The leader validates sealability (table-level
  `CLUSTER BY`, or a disk partition's own persisted cluster line)
  **before** logging/proposing; a `SealPartition` record logged by
  older builds that is still invalid applies as a warned no-op, so
  replay can no longer wedge on it. `SEAL TABLE t` without `FOR DATE` is logged as one
  `SealPartition` entry per partition date present on the leader.
  The leader also fences the seal in the record (trailing flag byte
  + `target_rows u64` + `expected_epoch u64`; absent on legacy logs,
  which decode as an unfenced seal): after waiting for in-flight
  seals of the target partitions to settle, it records the physical
  row count and the next layout epoch (`live epoch + 1`) at log
  time. Apply then builds the body over exactly `target_rows` rows
  on every node — late rows already on disk past that count (e.g.
  a restart replaying the seal after its publish but before a
  checkpoint, with tail rows interleaved) stay post-seal tail
  instead of being sorted into the body on one node only — and
  skips the publish entirely when the live epoch already reaches
  `expected_epoch`. A live epoch that is neither `expected_epoch`
  nor its predecessor is a layout divergence: apply fences
  (`CorruptLog` + durable layout fence) for snapshot resync rather
  than guessing. Seals deferred behind an open in-place transaction
  carry the same record fence into the background build.
  Apply is synchronous: the rewrite cost, which grows with the
  partition size, is paid on each node's apply path. A `Batch` payload is
`[u32 count][kind u8][len u32][payload]*…` with raw (unflagged) sub-kind
bytes; nested batches are rejected at encode, decode and apply. Since
Every client statement is logged as **one record**: a
multi-partition `INSERT` is one `Batch` of `Append` entries,
`CREATE OR REPLACE TABLE` is one `Batch` of `DropTable`+`CreateTable`,
and multi-table `DROP` is one `Batch` of `DropTable` entries (a
single-entry batch collapses to the plain kind). One frame = one CRC =
all-or-nothing under a torn tail. Payloads are hand-rolled little-endian: strings are
`[u32 len][bytes]`, counts are `u32`, and an `Append` is table name,
date as a `YYYY.MM.DD` string, `start_row u64`, row count `u32`,
column count `u32`, then one typed vector per schema column. Data tags
are `0=bool, 1=long, 2=float, 3=symbol-str, 4=timestamp, 5=smallint,
6=integer, 7=real, 8=numeric-f8, 9=numeric-f16` (fixed numeric tiers)
and `10=numeric-var` (`[blob_len u32][blob bytes]`, zero length is
NULL; used for `p > 38` and unconstrained columns); tag 11 is the
schema-only `numeric` type marker, not column data. Symbol columns
travel as **strings**, never dictionary indexes, so each node interns
in its own order. Decoders
validate everything (column lengths equal, bool ≤ 1, symbol strings
without NUL bytes, valid names/dates, exact buffer consumption) — corrupt
or garbage bytes become `Error::CorruptLog`, never a panic.

### Sync policies (`--wal-sync`)

- `always` — fsync the segment inline before the append call returns.
- `batch` (default) — **true group commit**: the flusher
  starts an fsync *immediately* when `dirty_seq > synced_seq` and no
  fsync is in flight (no coalescing timer), fsyncs via a cloned file
  handle without holding the WAL lock, and committers that arrive while
  it runs wait on a condvar for the next group. Leader `Wal::append`
  returns only once its seq is durable (`synced_seq >= seq`); the
  replica path (`append_at`) does not wait. A generation counter guards
  against a stale fsync completing after a truncate/reset. This is
  durability-before-return at roughly one fsync per concurrent group,
  not per statement.
- `none` — write to the OS only; durability relies on the OS flush.

### Torn-write recovery beyond the WAL

`Database::open` recovers data files before any WAL replay, in all
modes — standalone disk engines included, not only replicated ones: a
torn final column append (file length not a multiple of the column
width, or indexes/`sym` inconsistent after a crash) is truncated to
the whole-row prefix, as is a torn final line of the symbol
dictionary (`<root>/sym`, when the dictionary is opened for writing).
Recovery runs under the exclusive writer lock on `<root>/.lock`: a
second process opening a locked directory gets a read-only database
and recovery is skipped (writes fail with `Error::ReadOnly`), and
`Table::open_writer` also recovers its partition.

## Log-first writes and positional apply

Under replication, DDL/DML is planned, appended to the WAL, and only
then applied locally; a single engine-wide write lock serialises
log+apply per statement so `start_row` values are stable. Since Phase
5b the whole statement is **one WAL record** (see `Batch` above): all
partition `Append`s of a multi-partition INSERT are built before
logging, so recovery can never resurrect half a statement. Caveat:
entries apply in order under the write lock, but concurrent *readers*
do not take that lock, so during the brief apply window a reader can
observe a prefix of a statement's partitions (per-partition watermarks
bound what it can see); once the apply call returns the statement is
whole everywhere.

Apply is positional and idempotent (`src/repl/apply.rs`):

- `start_row == current rows` → append.
- Fully overlapping (`start_row + rows <= current`) → skip (duplicate
  delivery).
- Partial overlap/gap (`start_row > current`, or overlapping the tail)
  → `Error::LogGap`.
- `CreateTable`/`DropTable`/`ClosePartition` replay idempotently
  (create-if-missing / drop-if-present, close seal is a no-op if sealed).

Replay on startup advances `applied_seq`; `applied_seq` is persisted in
`.repl_state` and only moves forward.

## Replication transport

Handshake frames are `[len u32 LE][type u8][payload]`; every
post-handshake frame (follower streaming, Raft RPCs, manual-mode
snapshot transfer, admin requests/responses — i.e. every path that
speaks this protocol, including the gateway's status polls, which
ride `admin_command`) is authenticated:
`[len u32 LE][seq u64 LE][type u8][payload][mac 32]`, where the MAC
is HMAC-SHA256 under a per-connection, per-direction key (below)
over `seq || len || type || payload`, compared in constant time.
`len ≤ 256 MiB` (`MAX_FRAME` in `src/repl/net.rs`) is the absolute
bound, checked from the header *before* allocating anything; the
receiver additionally caps each frame by message type (control
frames - heartbeat/ack/admin/vote/subscribe/error - at 1 MiB, the
snapshot manifest at 16 MiB; only Entries / SnapshotFile / Raft
AppendEntries / Raft InstallSnapshot may approach 256 MiB). The
body is then streamed in 8 KiB chunks with an incremental MAC and
the buffer grows only as bytes actually arrive, so a peer that
declares a huge frame and stalls cannot pin a declared-length
allocation before MAC verification. Handshake frames, read from peers that
have not authenticated yet, are capped at 64 KiB
(`MAX_HANDSHAKE_FRAME`). Sequence numbers start at 0 per direction
and increase by exactly one per frame. `PROTO_VERSION = 7`. All multi-byte integers in payloads
are LE. **Protocol v7 is a stop-all upgrade from v6** (v6 was itself a stop-all upgrade from v5, v5 was itself a stop-all upgrade from v4, v4 from v3, v3 from v2, and v2 from
v1, where only the client was authenticated and frames relied on the
WAL CRC). v6 replaces the single-frame Raft snapshot RPC (the whole
package in one frame, capped at 256 MiB) with a chunked,
file-streamed transfer (frame types 26/27, package format v2), so a
v5 peer is refused at the handshake in both directions instead of
erroring mid-transfer. v3 followers cannot decode the UUID column data tag 12 or
the UUID default schema tag 11; an old follower would silently skip
UUID WAL records and diverge while ACKing, so v4 refuses those peers
at the handshake. Likewise v2 followers silently skipped WAL record
kinds 17–19 and numeric data tags 8–10 and were refused by v3. v4
followers cannot decode the layout/overlay record kinds 20 (compress),
21 (vacuum) and 22 (update), so v5 refuses them at the handshake too.
v6 followers cannot hold multi-line symbol strings (disk format v5
length-prefixes the dictionary, issue #214), so v7 refuses them at the
handshake too.
There is no rolling compatibility and no downgrade — a node refuses
any peer advertising another protocol version with an error naming
the expected version, and a secret-holding client refuses a server
that cannot prove the secret. Upgrade every node, the gateway and
admin clients together.

| type | name | payload |
|---|---|---|
| 1 | Challenge | `proto u32, nonce_server[32], term u64, node_id str` |
| 2 | Hello | `proto u32, nonce_client[32], term u64, node_id str, proof bytes` |
| 3 | Welcome | `term u64, applied_seq u64, first_seq u64, last_seq u64, leader_id str, proof bytes` |
| 4 | Subscribe | `from_seq u64, term u64, force_snapshot u8, node_id str` |
| 5 | Entries | `count u32, then per record: [len u32][frame bytes]` |
| 6 | Heartbeat | `term u64, last_seq u64` |
| 7 | Ack | `acked_seq u64, term u64, node_id str` |
| 8 | SnapshotManifest | manifest encoding (below) |
| 9 | SnapshotFile | `path str, data` (the rest of the frame; no length field — the frame bounds it) |
| 10 | SnapshotDone | `seq u64` |
| 11 | Error | `message str` |
| 12 | AdminRequest | `op str, arg str` (arg is empty when the operation takes none) |
| 13 | AdminResponse | `message str` |
| 14 | Fetch | (empty; pull hint) |
| 20 / 21 | RaftAppendReq / RaftAppendResp | Openraft AppendEntries RPC (serde JSON) |
| 22 / 23 | RaftVoteReq / RaftVoteResp | Openraft RequestVote RPC (serde JSON) |
| 24 / 25 | RaftSnapshotReq / RaftSnapshotResp | legacy single-frame InstallSnapshot (kept assigned; stale peers fail with a dispatch error) |
| 26 / 27 | RaftSnapshotChunkReq / RaftSnapshotChunkResp | chunked InstallSnapshot transfer (protocol v6, package format v2) |

(`str` = `[u32 len][utf8]`; frame bytes are exactly the WAL frame from
the previous section.)

Handshake (mutual authentication): the **server sends Challenge
first**, carrying a fresh 32-byte server nonce from the OS RNG. The
client replies `Hello` with its own fresh 32-byte client nonce and
`proof = HMAC-SHA256(cluster_secret, "esuyo-repl-v2/client-proof"
|| transcript)`, where the transcript binds protocol version, both
nonces, both terms and both node ids (strings length-prefixed). The
server verifies that proof (constant-time) before sending Welcome;
Welcome carries `proof = HMAC-SHA256(cluster_secret,
"esuyo-repl-v2/server-proof" || transcript || welcome_fields)`,
which a secret-holding client verifies *before* sending anything
or acting on the peer's word — so a follower pointed at a rogue
"leader" (DNS/routing spoof, co-tenant) refuses it instead of
applying its records or installing its snapshot. Both sides then
derive directional keys `HMAC(secret, label_c2s/s2c || transcript)`
and MAC/sequence every subsequent frame as above: the MAC and
sequence are verified **before the payload is parsed**, and any
replayed, reordered, reflected (directional keys differ),
truncated or modified frame fails verification and closes the
connection. That covers snapshot manifests/files and Raft
AppendEntries/Vote/InstallSnapshot RPCs exactly like ordinary
Entries — there is no unauthenticated post-handshake path.

With no secret configured the server **refuses to enable the
replication/Raft listener (or a follower dial-out) at all** unless
the operator passes the explicit `--repl-insecure-loopback` flag
(`NodeConfig::allow_insecure_loopback` in-process), which starts
the listener on loopback only and logs a startup WARNING: in that
mode the handshake proof is public knowledge (session keys derive
from the transcript alone), so *any local process* can read the
replication stream - the checks detect accidental corruption,
they are *not* authentication. Even in that mode the mutating
admin operations (`promote`, `demote`, `compact`, `add-node`,
`remove-node`) are refused without a secret; only `status` stays
available for local diagnostics. A non-loopback bind without a
secret is refused regardless of the flag. A node
**with** a secret never accepts no-secret peers: its proof checks fail
for a no-secret peer on either side. Wrong secrets, wrong
protocol versions and garbage frames are rejected with an `Error`
frame (or connection close) — never a panic. The MITM attacks
(bit-flip with recomputed WAL CRC, replay, reorder, rogue-leader
impersonation, admin-response tamper) are covered end-to-end by
`tests/repl_auth_mitm.rs` (plus framing unit tests in
`src/repl/net.rs`); each was accepted on the oldest protocol and is
rejected — connection closed, genuine stream resumed after
reconnect — on the current protocol.

Performance note: the MAC adds one HMAC-SHA256 pass over each
frame's payload, which is small next to the fsync and network
costs on the commit path; the read path returns the verified
buffer as-is (minus its MAC trailer), and the write path copies
the payload exactly once into its single wire buffer. No
throughput figures are quoted here: measure against your own
workload and hardware.

The leader streams records from the follower's `from_seq` (heartbeats
when caught up), records replica acks by node id, and serves snapshots
when the requested seq is no longer retained (or the follower forces
one). Snapshot downloads are pinned/re resumable per node: a follower
that disconnects mid-snapshot can resume the same snapshot transfer.
The leader streamer is event-driven: a dedicated reader
task feeds acks through a bounded channel and `Wal::append_notify()`
(a Tokio `Notify`, `server` feature) wakes the streamer the moment a
record lands (enable-before-recheck, so no lost wakeups; a 100 ms
heartbeat remains only as the idle cadence). Followers ack immediately
after applying each `Entries` frame, so the `ack=replicas=N` path is
no longer bound by a poll-and-drain cadence.

### Ack modes (`--ack-mode`, `--ack-timeout-ms`)

- `local` (default): the leader acknowledges the client after local
  WAL append + apply.
- `replicas=N`: the leader additionally waits until at least `N`
  replicas have acked ≥ that seq, up to `--ack-timeout-ms`. On timeout
  the statement **fails for the client** but the record stays logged and
  locally applied, so it will normally replicate afterwards: the
  outcome is **unknown**, not "not applied". Over the PostgreSQL wire
  the client sees SQLSTATE `XX000` with the message `ack-mode
  replicas=<n> timeout after <ms>ms waiting for seq <seq>; the record
  is logged and applied locally but was not acknowledged by enough
  replicas`.

  Do **not** simply re-run the statement. Positional idempotence
  (above) covers the cluster re-delivering or replaying the *same*
  sequence number; it does not cover a client re-executing the
  statement, which appends a *new* record — a retried `INSERT` or
  `COPY` whose first attempt landed duplicates its rows. Treat the
  outcome as unknown instead: re-read the effect first (a row count
  or a key lookup on the leader) and retry only what is absent, or
  make the statement itself idempotent with a keyed upsert such as
  `INSERT … ON CONFLICT (id) DO NOTHING` on a `PRIMARY KEY`/`UNIQUE`
  key (name the conflict target explicitly). Worked example, on a
  table whose primary key is `id`:

  ```sql
  CREATE TABLE trades (ts TIMESTAMP, id LONG, sym SYMBOL, px DOUBLE, PRIMARY KEY (id));
  INSERT INTO trades (id, ts, sym, px) VALUES (42, '2026-12-11', 'ACME', 10.5);
  -- times out with the error above: may or may not have landed
  SELECT count(*) FROM trades WHERE id = 42;  -- 1 means it landed: do not retry
  ```

### Manual failover durability

Manual mode has no quorum election: `promote` is a purely local
operator action. What an acknowledged write guarantees depends on the
ack mode and on which nodes are alive at promotion time:

- `--ack-mode local`: acked = on the old leader only. Killing the
  leader before any replica streams the record loses it. Nothing can
  recover it.
- `--ack-mode replicas=1` on a 3-node cluster: an acked write exists
  on the leader **and at least one replica** (whichever acked first).
  It survives any *single* failure, provided the operator promotes a
  replica that actually holds it — in practice the candidate with the
  highest *settled* `applied_seq` (wait until a restarted candidate
  has finished WAL replay and answered status successfully; a node
  still replaying reports no status, never a stable seq). One trap:
  the per-replica `acked_seq` values in `admin status` are in-memory
  and reset at every promotion, so a leader's *current-term* ack
  watermark can understate the acked suffix from earlier terms
  (acks this same node gave as a follower before being promoted).
  `admin status` therefore also reports `client_acked_floor`: the
  persisted, cross-term, monotonic floor of seqs that may have been
  acked to clients. It is persisted opportunistically as it
  advances (throttled to ~100 ms, not per ack frame), so a sudden
  kill loses at most ~100 ms of acked writes from the on-disk
  floor; the live in-memory value (read over `admin status`) is
  exact. Read it from the dead leader *before* killing it — it,
  not the per-term watermark, bounds what a promotion may
  truncate. Installing a snapshot (or discarding the log
  wholesale) clamps the floor to the new base seq: acks above it
  belonged to the replaced history and must not pin the resynced
  node's floor above its applied seq.
- It does **not** survive the leader *and* the acking replica being
  unavailable at promotion time (two failures). The surviving replica
  legitimately never received those records; promoting it makes its
  shorter log authoritative and the acked suffix is truncated away
  when the other nodes rejoin (snapshot resync / divergence fences
  above). No software on the surviving nodes can prevent this — the
  records exist only on the two dead nodes, and the operator (or
  harness) chose to promote without them.

Operator rules for lossless manual failover with `replicas=1`:

1. Before promoting, bring every replica up and let each finish
   startup replay and catch up streaming; read `applied_seq` from
   `admin status` only from nodes that answer successfully.
2. Promote the candidate with the maximum settled `applied_seq`
   **among candidates synced to the dead leader's history** —
   same `term` in `admin status` and `needs_snapshot=false`. A
   candidate still holding (or resyncing from) a previous
   leader's diverged history can report a higher `applied_seq`
   than every synced peer while measuring a different log;
   promoting it truncates the dead leader's acked writes whose
   records occupy the same seqs in that history. The candidate
   must also satisfy `applied_seq >= client_acked_floor` read
   from the dead leader before it died: a replica still catching
   up freezes at its replay position when the leader dies, which
   looks "settled" but is below the acked suffix. If *no*
   candidate reaches the floor, do not promote any of them —
   restart the old leader (it still holds the full history and
   resumes) and let the laggards catch up from it. Promoting
   below the floor loses acked writes by design (see above).
3. Treat the promote-time `WARNING` (a known replica's `acked_seq`
   ahead of this node's `applied_seq`) as data-loss imminent: wait
   for that replica instead, or accept the loss explicitly.
4. After promotion, old leaders/replicas with longer logs rejoin by
   snapshot resync and lose their divergent tail (preserved under
   `<root>.diverged-<timestamp>`); verify convergence before sending
   traffic that depends on pre-failover acked writes.

For failover that survives any single-node loss without operator
timing sensitivity, use Raft mode: committed entries are on a quorum
and election picks a candidate whose log contains every committed
entry by construction.

## Snapshots

`create_snapshot` writes `snapshot.manifest` plus a copy of the data
tree (schema/column/sym files, `.closed`, `.attrs`, `.gidx`) at a point
in time. It holds the repl write lock and the snapshot gate for the
whole copy (writers are flushed and the WAL synced first), so the
seq/term in the manifest match the files exactly and CRCs are computed
over the copied bytes while those locks are held — not unlocked.
Clustered layout files (`CURRENT`, `gen-*/` column files,
`.parted`, `<table>.cluster`) are ordinary tree files and are included
verbatim; sealing holds the repl write gate, so a copy never straddles
a seal flip. Excluded from the copy are `wal/`, `.repl_state`,
`.repl_state.tmp`, `.snapshots/`, `.lock`, `snapshot.manifest` itself,
any nested `.incoming-*`/`.old-*`/`.diverged-*` paths, and
transaction/ALTER staging by the rules described with the manifest
format below.

The on-disk `snapshot.manifest` file is text (`write_manifest_file` in
`src/repl/snapshot.rs`):

```text
seq=<durable applied seq>
term=<term>
file <crc32c as 8 hex digits> <len> <slash-separated relative path>
... (one file line per entry)
visible <table> <YYYY.MM.DD date> <published rows>
... (one per disk partition)
table <name> <table_id> <schema_version> <cluster column or -> <hex of .schema text>
... (one per live disk table, including tables with no partition
files yet — file rediscovery alone cannot find those at install)
base_crc=<8 hex digits>   (optional: CRC32C of the creator's encoded
...                       record at `seq`, stored at install as the
...                       snapshot-base identity for overlap probes)
open_tx <txid> <table> <schema_version> <first_seq> <next_chunk_seq>
open_tx_part <txid> <date> <placement tag> <start_row> <rows_so_far>
... (one open_tx header per still-open transaction, its parts follow)
```

`seq` is the *durable* (blocked-clamped) applied seq: while a COPY
transaction is open it never reaches past that transaction's first
chunk, whose rows are not yet published in the copied files.
Live column files are copied truncated to the published row counts
in the `visible` section, and install seeds each handle's visible
map from it. The `open_tx` sections record every transaction open
at snapshot time (taken under the same repl write lock as the file
copy): staging files (`.seg-<txid>--*`, `.copy-tmp-<txid>`) belonging
to a listed tx are *included* in the snapshot, while `.tx/` journals,
`.seal-*` temp dirs and `.alter-tmp-*` ALTER build generations are
always excluded (a snapshot during an ALTER build therefore carries
the pre-ALTER schema; the ALTER log record replays after install).
After install the WAL sits at `seq`, so log replay re-lands any open
COPY's chunks redo-transiently and publishes (or discards) it at its
resolution record, exactly as on the leader.

The manifest sent on the wire is a different, binary encoding
(`seq u64, term u64, count u32`, then per file `crc u32, len u64,
path str`, then the `visible` and `open_tx` sections in the same
order; a v1 payload ending after the file entries parses with empty
sections). Files are verified against the manifest
(length + CRC32C) before install.

Install (`install_snapshot`) is Windows-safe directory swap:

1. close writers/mmaps and the WAL;
2. rename `<root>` aside to `<root>.old-<ts>` (or
   `<root>.diverged-<ts>` when preserving divergence), then rename the
   incoming snapshot directory into place — renames retry briefly
   because Windows may hold handles transiently;
3. reset the WAL to the snapshot seq (`reset_to`), reopen the catalog
   (tables rediscovered from `.schema`), and only then advance
   `applied_seq` — readers/waiters never see the snapshot seq against an
   empty catalog;
4. delete the old directory on success (kept when preserving divergence).

A crashed/interrupted snapshot download leaves only the
`.incoming-*` directory behind; the live root is untouched.

## Observability and admin

Over SQL (engine and PostgreSQL wire):

- `SHOW esuyo_status` / `SELECT * FROM esuyo_replication` — rows of
  `name, value, role, term, node_id, leader, applied_seq,
  last_write_seq, wal_first_seq, wal_last_seq, ack_mode, replica_count`.
  In Raft mode (`--raft-id`) extra rows appear: `raft_state`,
  `leader_id`, `commit_index`, `last_log_index`, `elections`,
  `last_election_time_ms`, `raft_read_mode`, `raft_failed` (while
  fail-stopped) and `peer:<id>:match_index` / `peer:<id>:next_index`
  (see `docs/RAFT.md`).
- `SHOW esuyo_applied_seq`.
- `SELECT esuyo_wait_for_seq(seq, timeout_ms)` — blocks until
  `applied_seq >= seq` and returns BOOLEAN `true`, or `false` on
  timeout. Only the sole-projection form is supported (optional
  alias); mixing it with other select columns is rejected rather
  than silently dropped.
- `esuyo_last_write_seq` is reported in the PG startup `ParameterStatus`
  (`esuyo_role`, `esuyo_term`, `esuyo_applied_seq` too) and sent again
  after each write; also visible via `SHOW esuyo_last_write_seq`.

Placeholder convention for this guide: `<name>` marks a value you
substitute before running a command. Blocks fitted with the `template`
fence label need a running replication listener and its cluster
secret; every other command block runs as-is with the values shown.

Admin commands run over the replication listener (mutually
HMAC-authenticated handshake plus per-frame MACs under the cluster
secret; without a secret the listener does not start unless
`--repl-insecure-loopback` is passed, and the mutating operations
below then stay refused). After
`cargo build --release --bin esuyo-server`:

```sh template
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt status
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt compact
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt promote
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt demote 127.0.0.1:5433
```

In manual mode `compact` only compacts WAL segments before the applied
seq (`wal.compact_before(applied)`); it does not take a snapshot, and
the manual dispatch has no `snapshot` operation (it is answered as an
unknown admin operation). In Raft mode `compact` instead maps to the
`snapshot` bridge operation. `promote` bumps term + writes
`TermStart`; `demote` takes an optional leader address to follow.

## CLI flags

```text
--role <leader|replica|standalone>   (default standalone; persisted)
--repl-listen <addr|off>             (default 127.0.0.1:5433 for leader/replica)
--follow <addr>                      (implies replica)
--cluster-secret-file <path>
--repl-insecure-loopback            (allow no-secret repl/Raft listener, loopback only; WARNING logged)
--node-id <id>
--wal-sync <always|batch|none>       (default batch)
--wal-dir <path>                     (default <data-dir>/wal)
--wal-segment-bytes <n>              (default 67108864)
--wal-retain-bytes <n>               (default 268435456; 0 = unlimited)
--wal-retain-segments <n>            (0 = no minimum)
--ack-mode <local|replicas=N>        (default local)
--ack-timeout-ms <n>                 (default 5000)
```

Disk-backed servers always create replication state (standalone +
WAL on by default); the repl listener binds only when the role is
leader/replica, `--follow` is present, or `--repl-listen` is given
explicitly (`off` disables it). In-memory engines enable replication
only when replication options are supplied. `--role`/`--follow` values
also accept `--flag=value`.

Library use (Rust): set `EngineOptions.replication =
Some(Arc<ReplState>)` and drive `esuyo_tsdb::repl::net::start_node`
with a `NodeConfig { secret, listen_addr, follow_addr }`.

## Raft mode (opt-in)

`--raft-id <n>` swaps manual `--role`/`--follow` operation for
automatic leader election and quorum-committed writes (Openraft;
commit-before-apply over the same WAL and snapshot machinery).
Raft mode and manual mode are never mixable on one data directory
(`mode=` in `.repl_state`; mixing is refused at startup), `--role`,
`--follow`, `--wal-sync none` and non-`local` `--ack-mode` are refused
in Raft mode, and the legacy ack modes are not consulted — a write is
acked only after majority commit + apply. Writes to a non-leader fail
SQLSTATE `25006` naming the leader; unconfirmable writes fail
`40001` and are never acked as committed.

```text
--raft-id <n>                          (enables raft mode)
--raft-peer <id>=<pg>@<raft>           (repeatable; @pg part optional; omit = 1-node cluster)
--raft-listen <addr>                   (default: own peer addr, else --repl-listen)
--raft-proxy-peer <id>=<addr>          (repeatable dial override, for scripts/raft_nemesis.py)
--raft-election-timeout-ms <min>-<max> (default 500-1000)
--raft-heartbeat-ms <n>                (default 150)
--raft-read-mode <readindex|lease|none> (default readindex)
--raft-write-timeout-ms <n>            (0 = derived from election timeouts)
```

Admin in Raft mode gains `snapshot`, `add-node <id>=<addr>` and
`remove-node <id>` (joint consensus; end-to-end coverage in
`tests/raft_membership.rs` — see the fixed membership-admin note in
[`docs/RAFT.md`](RAFT.md) §Membership: the admin path is async
end-to-end, awaiting `RaftRuntime::admin_async`);
`promote`/`demote` are refused. WAL seqs are raft index + 1 internally;
status rows report wal-seq space. Full architecture, safety notes
(including the openraft 0.9.26 no-check-quorum-step-down limitation),
failure table, exact 3-node + gateway commands and known gaps:
[`docs/RAFT.md`](RAFT.md).

## DELETE replication (WAL bitmap shipping + layout fence)

`DELETE FROM t WHERE …` is a multi-record replicated transaction
(DELETE design §8). The leader scans its own snapshot and ships the
result, so a follower never re-evaluates the predicate:

1. `DeleteBegin` carries the table, schema version and, per partition,
   the `snapshot_end` and the descriptor the row positions were
   computed under.
2. `DeleteChunk` records carry bitmap words in COPY journal framing
   (`rows_scanned / 8` bytes plus one short summary per partition;
   missing chunks are a `LogGap`, never a silent zero-fill). INSERT
   `Batch` records interleave by seq, so concurrent rows land after the
   snapshot and survive on every node.
3. `DeleteCommit` is the single durable point of no return. Apply
   fsyncs the bitmap and `.deleted` pointer **before** advancing the
   applied seq, which is what makes an online snapshot consistent
   (below). `DeleteAbort` removes nothing.

The reader's live set is `visible − deleted`; the bitmap is never used
as a row-position map without its descriptor. Each partition's
`LayoutDesc` (`epoch`, `body_rows`, `.parted` CRC, symbol-dictionary
CRC) is the identity of its physical order. A replica that receives a
DELETE whose descriptor differs from its local layout **fences** at
Begin/Commit: it deletes nothing, halts apply at that seq and asks the
leader for a snapshot (design §8.4.5). This is the mechanism that makes
wrong-row deletes impossible after an upgrade-time divergence — a
descriptor tuple alone is a heuristic, so a fenced node heals by
installing the leader's exact tree, not by comparing hashes.

Layout events (seal, close-seal, vacuum, ALTER rewrite) are therefore
leader-logged and descriptor-verified on every applier in replicated
mode (design §8.4.3). This includes auto-seal: a replicated leader
disables the local `Table::append` seal and instead logs the
`SealPartition` records a date roll would have produced — preflight
seals before the append batch, and post-append seals for partitions a
multi-date batch just created — so every node flips the generation at
the same log position. Followers never seal locally and never sweep; an
explicit seal on a follower is an operator error that will fence it.
Because layout changes are log-ordered, `DELETE` works on `CLUSTER BY`
tables in both manual and Raft mode; a node whose layout nonetheless
diverged fences as above. Auto-seal defers partitions with an in-flight
DELETE, and an explicit
`SEAL` during a DELETE aborts the DELETE with `40001` (retryable) —
seal wins because its generation flip would orphan the in-flight
bitmap's binding. Use SQL on the leader for all such operations.

Snapshot/backup integration (design §14): a committed DELETE's
`.deleted` pointer + `.del-<txid>.bm` bitmap and `.layout` file are
ordinary files, copied by both `repl::snapshot::create_snapshot` and
offline backup/restore. Staging (`.del-<txid>.bm.tmp` and bitmaps no
live pointer references) is excluded, so a snapshot never publishes a
half-written tombstone. A snapshot at `seq < DeleteCommit` installs the
pre-delete tree and the commit replays from the log; a snapshot at
`seq ≥ DeleteCommit` carries the pointer/bitmap and opens validated.
Installing a snapshot at or past a fence's seq clears the fence and
certifies the descriptors as the leader's — replay resumes against the
identical layout, and the next DELETE applies cleanly. See
[`docs/OPERATIONS.md`](OPERATIONS.md) for the runbook.

