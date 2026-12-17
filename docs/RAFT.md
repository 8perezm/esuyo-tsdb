# Raft consensus (Phase 6a)

Raft mode (`--raft-id`) replaces manual `--role leader|replica --follow`
failover with automatic leader election and quorum-committed writes.
No operator `promote` is needed — or accepted — in this mode. Manual
Phases 1–5b behaviour is unchanged, and the two modes are never mixable
on one data directory: `.repl_state` records `mode=manual|raft`, a Raft
directory opened manually (or a manual directory with data opened as
Raft) is refused at startup.

A cluster secret is required: without `--cluster-secret-file` the
Raft/replication listener refuses to start unless the explicit
`--repl-insecure-loopback` flag is passed (loopback bind only, startup
WARNING; see `docs/REPLICATION.md`). All run examples below pass a
secret file.

Library, transport, storage, safety properties, failure behaviour,
exact run commands, membership operations, observability and known
gaps are documented below. Test harnesses:
`tests/raft_cluster.rs` (in-process), `scripts/raft_chaos.py`
(real processes + adversarial network) and
`examples/raft_bench.rs` (ingest numbers, see §Benchmarks in
`BENCHMARKS.md`).

## Library decision

**`openraft` 0.9.26**, features `serde`, `storage-v2`,
`generic-snapshot-data` (plus direct `serde`/`serde_json` under the
`server` feature). Step-0 spike: crates.io was checked for `openraft`
and TiKV `raft`; the 0.9.26 sources were read in the local registry and
the first compile + single-node milestone proved it builds and runs on
Windows with cargo/rustc 1.98, over our WAL-backed log store and TCP
network, before the rest of the integration proceeded. No throwaway
spike crate was kept (file deletion is not permitted in this
environment, and a repo spike file could not have been removed
afterwards anyway); the retained proof is the committed code path
itself plus `single_node_raft_and_restart` in `tests/raft_cluster.rs`.

Rejected alternatives:

- **TiKV `raft` 0.7.0** — a raw `Ready`-driven state machine. Campaign,
  tick, transport, conf-change handling, ReadIndex and check-quorum
  would all have to be hand-driven around it, plus protobuf
  dependencies. That is effectively hand-rolling half of consensus.
- **`openraft` 0.10.2** — latest at decision time, but its V2
  network/streaming API was brand new (churn risk). 0.9.26 is the
  mature line and provides everything needed: joint-consensus
  membership changes, snapshot policy, `ensure_linearizable`
  (ReadIndex) and metrics/watch state. (Correction, Phase 7d:
  0.9.26 has **no pre-vote** and no check-quorum — verified in its
  sources; see the limitations below. An earlier version of this
  document incorrectly credited it with pre-vote.)

Hand-rolling Raft was not considered: election safety, log matching
and membership changes are exactly the parts not to improvise when a
proven library exists.

## Architecture

```
esuyo-server (--raft-id N)
├── engine (SQL, column files, catalog, symbols)
├── RaftRuntime (src/repl/raft.rs)
│   ├── openraft Raft<TypeConfig>        consensus core
│   ├── RaftLogStore                     WAL-backed (see below)
│   ├── RaftSM                           state machine → engine apply
│   ├── RaftNetwork                      RPCs over repl TCP framing
│   ├── bridge task                      ordered client_write_ff issue,
│   │                                    per-write reply tasks (Phase 7b
│   │                                    pipelining; see Leader writes)
│   ├── write gate                       std Mutex, serialises DDL
│   │                                    proposals (appends pipeline)
│   └── watcher task                     mirrors role/term/leader into ReplState
└── repl listener (existing transport, new frame types 20–25)
```

### Index mapping

Openraft log indexes start at **0** (index 0 is the initial-membership
entry); WAL seqs start at 1. Everywhere internally:

```
wal_seq = raft_index + 1
```

All conversions live in `src/repl/raft.rs`. Status reporting converts
back (+1) so `commit_index`/`last_log_index`/per-peer match agree with
`applied_seq` in wal-seq space.

### Raft log store (WAL-backed)

- `Normal(data)` entries store the existing WAL `RecordKind` encoding
  (`[kind_byte][payload]`; one statement = its collapsed kind or a
  `Batch` of kinds with absolute `start_row`, exactly as manual mode).
- `Blank` ↔ `Noop`; `Membership(m)` ↔ `RecordKind::RaftMembership`
  (WAL kind 8, column-apply no-op).
- Appends go through `Wal::append_at` + explicit `wal.sync()` and only
  return after fsync — a quorum-counted entry is durable before the
  RPC is answered. `--wal-sync none` is refused in Raft mode.
- If an append/sync fails *after* frames landed, the newly appended
  entries are truncated back to the pre-append position (best effort)
  and the error is returned as a storage error (fail-stop, below). A
  failed batch therefore cannot be committed after a restart merely
  because its bytes reached disk.

### Hard state and metadata (sibling meta file)

Vote, purged log id, committed, last-applied, membership, snapshot id
and the `term_leaders` map persist to a sibling JSON file:

```
<data-root-parent>/<data-root-name>.raft_meta.json
```

written tmp + fsync + rename. It deliberately lives **outside** the
data root: snapshots swap the data root directory, and a follower
installing a snapshot must never inherit the leader's vote/purged
state. The map is needed because openraft 0.9.26's default
`CommittedLeaderId` is `LeaderId{term, node_id}` — node id is stored
and compared — while WAL records carry only the term. `term_leaders`
is recorded in `save_vote` and on log append (before the WAL write;
persistence failure → storage error, fail-stop) and supplies the node
id for every fabricated `LogId{index, term}`.

- When a restarted node recovers its log, it fsyncs it before Raft
  counts any of it.

### State machine

The state machine is the existing column files/catalog/symbols.
`RaftSM::apply` feeds committed entries to the same positional apply
used by manual replication (`apply_kind_locked`): exact-position
appends apply, overlapping redelivery skips, gaps are `LogGap` errors.
The state machine therefore never contains uncommitted data, and
client retry after an unknown outcome is idempotent (positional).

### Transport

Raft RPCs ride the **existing** repl listener and framing — same
protocol-v3 mutually-authenticated handshake (both nonces/node
ids/terms bound into both proofs), same per-frame HMAC-SHA256 +
sequence-number authentication after the handshake (stop-all
upgrade from v2; see `docs/REPLICATION.md` §Replication
transport), same bounded frame allocation checked before any
payload-sized allocation. New frame types (later RPCs reuse the
cached authenticated connection):

| frame | message |
|---:|---|
| 20 / 21 | AppendEntries request / response |
| 22 / 23 | RequestVote request / response |
| 24 / 25 | InstallSnapshot request / response |

The client verifies the Welcome `node_id` equals the target raft id
(in Raft mode the repl `node_id` is the raft id as a string) *and*
the Welcome server proof (mutual authentication, above) — a
misdialled or impersonating peer is detected before any RPC payload
is sent, and every RPC frame thereafter is MAC/sequence-verified.
Garbage frames close that connection; they never panic (fuzzed in
`decoder_robustness_fuzz`).

Snapshot transport is a single `full_snapshot` frame with envelope
`[vote json][snapshot-meta json][term-leaders json][package bytes]`;
the package is the existing `create_snapshot` manifest-file
concatenation, and install reuses the Windows-safe
`snapshot::install_snapshot` root swap, then updates the sibling meta
(purged/membership). The term-leader map rides along so the installer
can fabricate identical LogIds for snapshot-covered entries from
terms it never appended itself (sender's map is authoritative and is
merged before install). Log store and SM look up `state.wal()` per
operation because install closes and reopens the WAL.

`Normal` payload bytes travel base64-encoded in the RPC JSON (nodes
still decode the earlier number-array form). Upgrade a cluster by
stopping every node, not one at a time. One AppendEntries carries at
most 32 entries or 256 KiB (always at least one entry), so that it
fits inside its timeout, which openraft takes from the heartbeat
interval.

### Leader writes: reserve → propose (pipelined) → commit → apply → ack

Append writes pipeline since Phase 7b; DDL still goes through the
serial gate. The invariant that makes pipelining safe is that
**reservation order == log order**, so positional `start_row`s stay
exact under concurrency:

1. The engine thread takes the pipeline submit lock and
   `pipeline_reserve`s a `start_row` per (table, date) from visible
   state, recording next-start + in-flight counters
   (`src/repl/raft.rs`). While the submit lock is held it also
   enqueues the planned entries to the bridge, so entries reach the
   log in exactly reservation order. (The reserved counters are
   seeded from visible state at reservation time; whenever the
   pipeline goes idle or is poisoned by an error, the next reserve
   first waits for apply through the log tail and reseeds — see
   below.)
2. The bridge task issues `client_write_ff` (fire-and-forget send)
   in receive order and spawns one reply task per write, so many
   proposals are in flight simultaneously and complete out of order.
   Reply errors map to the old serial semantics: ForwardToLeader →
   NotLeader naming the leader, membership rejection → error,
   Fatal/timeout → outcome-unknown (so fail-stop marking triggers).
3. Openraft replicates to a majority; each entry is fsynced on every
   node that counts toward quorum before it answers (hard rule above).
4. Only after majority-durable commit does the SM apply, and only
   after apply (`wait_for_seq(log_idx + 1)`) does the engine
   acknowledge the client. **Commit-before-apply is unchanged.**

Failure handling: any write error poisons the pipeline (in-flight
counters are decremented as replies drain; no new reservations are
handed out against stale counters). The first reserve after the
pipeline drains waits until the SM has applied through the log,
clears the counters, and reseeds from visible state — this is what
prevents `LogGap` fatals and duplicated rows from understated
`start_row`s after a leader kill/step-down queue of unacked writes.

DDL (`CreateTable`/`DropTable`/`Seal`, incl. engine
`close_partition`) takes the pipeline **barrier** first: an RAII
guard holding the submit lock that drains in-flight appends, waits
for apply, and clears counters; then the existing write-gate serial
propose path runs (`propose_blocking`). The guard is RAII, so early
returns cannot strand the barrier. The write gate itself is
intentionally **not** `repl_write_lock`: the SM apply task needs
that lock, so holding it across a `client_write` await would
deadlock.

Measured effect (contended laptop, `raft_bench`): 3-node 100-row
1-client 32.56 → 18.1–18.8 ms/stmt; 4 clients now run ~2.4× faster
per statement than 1 client (7.5 ms/stmt effective, 12.7–13.4k
rows/s aggregate) where the serial gate gave ≈1.0×. Absolute
targets (≤8 ms/stmt single-client) were missed on this machine —
see `docs/INGEST.md` for the honest table. Legacy
`--ack-mode`/`replicas=N` are refused in Raft mode if non-`local`,
and `--role`/`--follow`/`--wal-sync none` are refused outright
(exit 2).

### Leader write batching (Phase 7d item 6)

Pipelining removed head-of-line blocking, but every statement still
cost one log entry — hence one leader WAL fsync + one
AppendEntries round per statement, and the leader log store fsyncs
serially. The bridge now coalesces writes into ONE `Batch` log
entry: after the first write of a batch arrives it collects for a
short group-commit window (default 0.5 ms, `ESUYO_RAFT_WRITE_BATCH_MS`),
flattening nested `Batch` kinds in receive order, then issues a
single `client_write_ff`; every waiter is answered with the batch
entry's result (receive order == reservation order == log order is
preserved, so positional `start_row`s stay exact; DDL barriers
still drain the pipeline first, so batches never mix across one).
The window is adaptive: it turns off after 8 consecutive
single-write batches (an idle/single client pays no collection
latency) and back on the moment a drain finds >1 queued writes.
Max coalesced writes per entry: 64 (`ESUYO_RAFT_WRITE_BATCH=0`
disables batching entirely; any decode failure falls back to
singles in order).

Follow-up (raftwrites): collection also stops after a quiet gap
(default 0.1 ms, `ESUYO_RAFT_WRITE_BATCH_QUIET_MS`) with no new
write arrival — concurrent writers arrive as a burst (one
outstanding write each), so once the burst goes quiet the round
is complete and idling out the rest of the fixed window was
pure latency on every round. The hard window still caps total
collection time when arrivals keep coming, and a straggler after
the quiet gap simply starts the next batch (order preserved).
Defaults retuned by the round-2 small-insert measurements (was
2 ms / 0.5 ms): stage profiles showed collection hitting the
2 ms hard cap on almost every round (~2 ms of a ~4.5 ms commit
round at 8 clients, 10-row statements); 0.5 ms / 0.1 ms measured
medians of ≥3 alternating reps on the bench host — raft3,
10-row: 8 clients 15.5k → 22.1k rows/s, 16 clients 33.7k →
39.3k rows/s, 4 clients 9.5k → 10.6k rows/s, 1 client unchanged
(adaptive window off), 1-row × 8 clients +22%. `BENCHMARKS.md`
has the full small-insert matrix and the stage breakdown.
Coalescing splices the already-encoded payload bytes (the
`Batch` frame format is `[kind][len][payload]` per entry) instead
of decoding and re-encoding every statement's columns on the
bridge's async worker. The log store no longer takes a second,
lock-held `wal.sync()` after `append_at` — the group-commit
flusher already fsyncs off-lock on append notification, so the
store now waits on `synced_seq` through the flusher: exactly one
fsync wave per batch, coalescing with concurrent appends, with
fsync faults still surfacing as fail-stop errors. Periodic
snapshots trigger every 5000 logs since the last one (openraft's
default; was 500): building a snapshot copies the whole data
directory under the repl write lock, so at 500 a write-heavy
leader stalled apply — hence every ack — for the full copy every
500 entries. Finally, `limited_get_log_entries` fetches at most
one bounded batch (32 entries / ~256 KiB estimated from payload
lengths) instead of reading up to 500 WAL entries and
JSON-serializing each just to measure it.

At apply, a `Batch` entry's consecutive `Append` sub-entries for
the same partition with contiguous `start_row`s and identical
column shapes are merged into one positional append (one schema
validation, one overlap check, one `append_columns_data` call)
instead of one append per coalesced statement; everything else
(gaps, variant mismatches, sealed partitions, non-Append kinds)
keeps the per-entry path. Profiled SM apply for an 8-statement
batch dropped from ~380 µs (incl. `spawn_blocking` queue) to
~180 µs pure apply time.

Measured on the contended laptop (`raft_bench`, in-process:
3 cluster nodes + 8 client threads share 4 cores):

| scenario (100-row stmts) | before batching | after batching |
|---|---:|---:|
| raft 3-node, 8 clients | 19,343 rows/s | ~30.9k rows/s |
| raft 1-node, 8 clients | 16,303 rows/s | ~53.1k rows/s |
| raft 3-node, 1 client | 18.9–21.2 ms/stmt | 18.5–19.0 ms/stmt (window adaptive-off: unchanged) |
| raft 1-node, 4 clients | 16,024 rows/s | ~27.3k rows/s |

The 8-clients ≥100k rows/s target was **not** met on this laptop —
the in-process harness shares cores between nodes and clients, and
single-client latency remains commit-round-bound (~19 ms/stmt
3-node). The batching mechanism itself is proven by the
1.6× (3-node) / 3.3× (1-node) aggregate gain at 8 clients with no
single-client regression; the absolute target needs the
uncontended server host or pipelined (non-engine-call) clients to
verify. Safety of batching under pipelining is covered by the
existing `pipelined_*` tests, which now exercise the coalescing
bridge.

### Leader reads

Top-level SELECTs call the read gate (`ensure_leader_read_blocking`)
when a Raft runtime is attached and the mode is not `none`:

- **`readindex` (default)** — `ensure_linearizable`: the leader
  confirms leadership with a majority heartbeat round and waits until
  `commit_index` reaches its last log index, so a deposed leader
  cannot serve stale reads.
- **`lease`** — serve locally while Openraft's
  `millis_since_quorum_ack < election_min * 3/4`; otherwise fall back
  to a ReadIndex RPC.
- **`none`** — no check; a partitioned/deposed leader may serve stale
  reads (documented, opt-in).

### Fail-stop on durability errors

Storage failures (including the test-only WAL fsync fault hook behind
`cfg(any(test, feature = "fault-inject"))`) surface as openraft
`StorageError` → `Fatal`. The watcher then flips the node to failed
status (`raft_failed=…` in status rows) and the node stops acking,
proposing and granting votes — loud log lines, no silent divergence.
Covered by `fail_stop_on_fsync_failure` (leader and follower) with
disarm → kill → restart asserting the failed batch is absent
everywhere.

## Safety properties

- **Election safety**: randomized election timeouts (default
  500–1000 ms, `--raft-election-timeout-ms <min>-<max>`; a single
  value `v` means `v–2v`). The defaults were halved from
  (1000, 2000) in Phase 7f: openraft 0.9.26 derives
  `leader_lease = election_timeout_max` and
  `smaller_log_timeout = 2 × max`, and a follower campaigns only
  after `last-AE + lease + rand(min..max)`, so the old defaults put
  failure detection at ≈3–4 s — over the 3 s unavailability budget
  before any election or gateway switch. At (500, 1000) detection
  is ≈1.5–2.0 s and the lease is still 1000 ms ≈ 6.7 heartbeats
  (150 ms default), preserving the margin against spurious
  elections from a merely slow (not dead) leader. There is **no pre-vote** in openraft
  0.9.26 (verified in source, Phase 7d): a node partitioned away
  from the quorum campaigns alone and inflates its term (observed
  1 → 6 over 2.5s at 300–600ms scaled timeouts). While partitioned
  the healthy leader is undisturbed and quorum writes keep acking;
  on heal the inflated term forces at most a brief disruptive
  re-election (the stale-log node forces peers to learn its term
  but cannot win — election restriction denies its vote on log
  freshness), after which a fresh-log node leads and state is
  byte-identical. Safety is unaffected; the cost is one election
  window of unavailability on heal. Covered by
  `isolated_follower_heal_converges_no_data_loss`.
- **Commit-before-apply**: see the write path. Followers apply only
  up to `commit_index`; the state machine never runs ahead of commit.
  Pipelining does not weaken this: a client ack still waits for its
  own entry's commit + apply, positional counters are reserved and
  enqueued atomically under the submit lock (log order ==
  reservation order), errors poison the pipeline until counters are
  reseeded from applied state, and DDL drains the pipeline through
  a barrier before proposing. Covered by
  `pipelined_concurrent_writers_linearizable`,
  `pipelined_leader_kill_at_seeded_points` (10 seeds),
  `pipelined_leader_stepdown_mid_stream` and
  `pipelined_follower_restart_mid_stream` in `tests/raft_cluster.rs`.
- **Leader completeness / log matching**: standard openraft guarantees
  over the WAL-backed log; a deposed leader's uncommitted tail is
  truncated by the next leader's AppendEntries (`truncate_after`).
- **Ack semantics**: a client is acked only after the entry is
  majority-committed **and** applied on the leader. A write whose
  outcome cannot be confirmed (timeout, forward-to-leader race,
  bridge failure) returns error **SQLSTATE `40001`**
  (`OutcomeUnknown`) and is never acked as committed; the client
  settles by reading the linearizable count on the (new) leader and
  resuming — replay is safe because apply is positional/idempotent.
  Writes sent to a non-leader return **SQLSTATE `25006`**
  (`NotLeader`) naming the current leader's id/address.
- **Crash recovery**: hard state + log are fsynced before any response;
  restart reconciles meta file, WAL and state machine, truncates any
  torn/uncommitted tail per Raft rules, and never lets the state
  machine run ahead of the persisted commit.

### Known limitation: no check-quorum auto-step-down in 0.9.26

Openraft 0.9.26 has **no** check-quorum auto-step-down (verified in
source: `leader_step_down` exists only for the removed-leader
membership-commit case). A partitioned leader therefore *stays*
`Leader` in its own view: its write proposals time out as
`OutcomeUnknown`, ReadIndex reads fail `NotLeader`, and no client write
is acked — the safety property (nothing uncommitted is ever acked or
visible) holds, enforced by commit-before-apply + timeout (and, for
pipelined writes, pipeline poisoning), but the role
field does not flip on its own. Tests assert this property, not a
literal step-down. Operators should read `raft_state` together with
`millis_since_quorum_ack`-derived health (peer match/commit progress),
not role alone, when diagnosing a partitioned ex-leader.

### Failover latency budget (Phase 7d item 6)

Production defaults bound automatic failover unavailability
(last ack on the old leader → first ack on the new leader) as
follows, worst case:

| segment | bound | mechanism |
|---|---|---|
| failure detection | 1500–2000 ms | openraft lease math: followers campaign at `last-AE + leader_lease (= max, 1000 ms) + rand(min..max)` |
| election | ~one vote round | randomized timeouts avoid split votes; heartbeats 150 ms |
| role mirror (watcher) | ~100 ms | metrics change wakes the watcher immediately (100 ms tick, ~300 ms periodic refresh) |
| gateway leader switch | ~one poll round | on conn error / `25006`, a leader-bound batch triggers immediate on-demand re-discovery (Phase 7f, 3 s budget) instead of waiting for the next 250 ms poll tick |

Total ≈ ≤ 2.7 s worst case — inside the 3 s budget, with the
expected case (detection averaging ~1750 ms at the defaults)
around ~2 s. (Phase 7f corrected the pre-7f table, which assumed
detection ≈ election-timeout max and put production detection at
≈3–4 s under the old (1000, 2000) defaults.)

Measured breakdown (in-process test
`failover_unavailability_breakdown`, scaled election timeouts
300–600 ms vs production 500–1000 ms): kill=0 ms,
detection=1077–1153 ms, ack_wait=28–32 ms,
last-ack→first-ack unavailability=1105–1186 ms. The detection
segment dominates and scales with the election-timeout max, as
the budget predicts (scaled: lease 600 ms + rand(300..600) ≈
1050 ms); the test asserts the total stays ≤ 3 s.

### Known limitation: no pre-vote in 0.9.26

As noted under Election safety: without pre-vote, a node isolated
for many election rounds inflates its term campaigning alone
(observed 1 → 5/6 in 2.5 s at scaled timeouts). On heal it forces
one disruptive re-election; it cannot win while its log is stale
(election restriction), no committed entry is lost, and the
cluster converges byte-identical (`isolated_follower_heal_converges_no_data_loss`).
A transport-level vote filter (suppress candidacies from
strictly-stale logs) or an openraft upgrade with pre-vote are the
follow-up fixes; neither is needed for safety.

### Timing floors

The server applies these floors to the configured values: heartbeat at
least 150 ms; minimum election timeout at least four heartbeats (600 ms
at the default heartbeat), keeping the configured width of the range.
The default 500-1000 ms therefore runs as 600-1100 ms.

### A node whose log no longer matches its state

If a restarting node's log cannot be reconciled with what it had
applied or committed (lost or damaged segments), it copies the segments
to `<wal>/damaged-<unix seconds>/`, resets to an empty log and becomes
*fenced*: it does not campaign or grant votes until its log has caught
up to the current leader's commit index. The leader heals it by log
replication or snapshot (openraft's `loosen-follower-log-revert` is
enabled for this). Until then it does not count toward an election
quorum, so with a second node down a three-node cluster cannot elect.
A single-node cluster is never reset. Remove the `damaged-*` directory
once you no longer need it.

## Failure behaviour

| failure | behaviour |
|---|---|
| leader process killed mid-ingest | writes in flight → `40001`; survivors elect a new leader automatically (randomized timeout); client settles on the new leader's linearizable count, resumes; positional apply makes replay safe |
| leader partitioned away (minority) | ex-leader never acks (`40001` on timeout); majority elects a new leader; writes through the gateway resume on the new leader; on heal the ex-leader's uncommitted tail truncates, all three digests converge byte-identical |
| follower killed | quorum writes continue; on restart the follower catches up (log replication or snapshot) |
| rolling kill+restart | cluster keeps quorum throughout; no data loss |
| full-cluster kill + cold restart | meta + WAL + state machine reconcile; acked prefix intact; ingest resumes |
| fsync failure (injected) | node fail-stops: storage error, `raft_failed` status, no acks/votes; restart after disarm shows the failed batch absent everywhere |
| garbage/corrupt network frames | connection closed, node unaffected, never panics (bounded allocation, fuzz tested) |
| `--wal-sync none` in raft mode | refused at startup (exit 2) |
| manual dir opened as raft / raft dir opened manually | refused at startup (mode recorded in `.repl_state`) |

## Running a 3-node cluster + gateway

Build release binaries first:

```sh
cargo build --release --features server
```

Create a cluster secret file (`secret.txt`, one line of random text)
shared by all nodes and the gateway:

```sh
printf '%s\n' 'replace-with-a-long-random-secret' > secret.txt
```

Ports below match `scripts/raft_chaos.py` (PG 26432/26532/26632, raft
26433/26533/26633, gateway 26732).

Node 1:

```sh
./target/release/esuyo-server --data-dir ./node1 --listen 127.0.0.1:26432 --auth trust \
  --raft-id 1 --raft-listen 127.0.0.1:26433 \
  --raft-peer 1=127.0.0.1:26432@127.0.0.1:26433 \
  --raft-peer 2=127.0.0.1:26532@127.0.0.1:26533 \
  --raft-peer 3=127.0.0.1:26632@127.0.0.1:26633 \
  --raft-election-timeout-ms 500-1000 --raft-heartbeat-ms 150 \
  --raft-read-mode readindex --cluster-secret-file secret.txt
```

Nodes 2 and 3: identical except `--data-dir ./node2|./node3`,
`--listen`/`--raft-listen` ports, and `--raft-id 2|3`. Every node lists
**all** peers (including itself); `--raft-peer` is
`<id>=<pg_host:port>@<raft_host:port>` (the `@pg` part is optional —
the advertised raft address is the right side of `@`). With no peers
given, a single-node cluster is synthesised from the listen address.
Both `--flag value` and `--flag=value` forms are accepted. Start all
three; within ~1–2 s one node reports `raft_state=leader` — no
operator step. A 1-node cluster (`--raft-id 1` only) works the same
way and survives restarts.

Gateway (unchanged binary and flags; it discovers the Raft leader via
the mirrored `role`/`raft_state` in admin status):

```sh
./target/release/esuyo-gateway --listen 127.0.0.1:26732 --auth trust --backend-auth trust \
  --backend-user esuyo --cluster-secret-file secret.txt \
  --node 127.0.0.1:26432@127.0.0.1:26433 \
  --node 127.0.0.1:26532@127.0.0.1:26533 \
  --node 127.0.0.1:26632@127.0.0.1:26633
```

Clients connect to the gateway exactly as before. After an automatic
election the gateway switches writes to the new leader within ~2 poll
intervals (≤ ~500 ms at the 250 ms default poll; verified by
`gateway_through_automatic_election` and by `scripts/raft_chaos.py`
phase 2). In-flight leader-bound batches additionally trigger
immediate on-demand re-discovery on backend connection failure or
`25006` (bounded 3 s budget, only when provably not executed;
see `docs/GATEWAY.md`), so a write issued during the election is
acked by the new leader without any client retry
(`gateway_write_across_leader_kill_no_client_retry`).

Chaos/verification harnesses:

```sh
# in-process Rust tests (26 tests: 24 run by default + 2 ignored
# soaks, incl. 4 Phase 7b pipelining safety tests and the 2 Phase 7d
# item-6 tests — failover breakdown + heal convergence)
cargo test --test raft_cluster
cargo test --test raft_cluster -- --ignored   # soak variants

# membership change end-to-end (add node, catch up, remove node,
# remove the leader; refused admin ops leave membership unchanged;
# snapshot/compact admin ops)
cargo test --test raft_membership

# real-process harness: 3 servers + gateway + nemesis proxies,
# psycopg ingest through the gateway, seeded fault schedule
python scripts/raft_chaos.py --seed 1        # seeds 1–4 pass

# psycopg + pgjdbc unchanged through the gateway, raft-backed
python scripts/real_client_gateway_check.py --raft

# network fault injector (asyncio TCP proxy, per directed edge):
# imported Nemesis class, or standalone JSON-lines control socket
python scripts/raft_nemesis.py
```

> `scripts/raft_chaos.py` inserts through the gateway with per-assertion
> client semantics: it counts only acked batches, treats a batch error
> as unknown-outcome (settles on the new leader's linearizable count —
> stable across two reads ≥5 s apart — then resumes), and asserts the
> final contents are an exact prefix with no duplicates and
> byte-identical column files on all three nodes.

Dial overrides for fault injection: `--raft-proxy-peer <id>=<addr>`
(repeatable) overrides the *dial* address for a peer without changing
the advertised membership address — this is how the nemesis proxies get
per-(source-node, target) edge ports while membership still advertises
the real raft addresses.

## Membership

Admin operations run over the repl listener (HMAC-authenticated when a
cluster secret is configured), forwarded to the Raft runtime:

```sh
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt status
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt snapshot
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt add-node 4=127.0.0.1:26733
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt remove-node 4
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt compact
```

`add-node`/`remove-node` go through Openraft joint consensus
(`add_learner` then `change_membership`); `snapshot`/`compact` trigger
the existing snapshot machinery + WAL compaction.
`tests/raft_membership.rs` drives this end-to-end in-process over
the real TCP/admin path *as intended*: a pristine node 4 is added to
a running 3-node cluster, catches up by log replication, becomes a
voter, and serves quorum writes byte-identically with the others;
node 4 is then removed, and finally the sitting leader is removed —
the two survivors elect a new leader and keep serving writes with no
acknowledged row lost. A companion test asserts malformed and
follower-addressed membership admin operations are refused without
changing membership.

> **Fixed (membership admin path):** the admin operations used to
> hang deterministically. Root cause (instrumented on a 20-worker
> runtime): `handle_conn` called the synchronous
> `RaftRuntime::admin_blocking` inline in async context, blocking
> a tokio worker on a std-mpsc reply whose other end is the async
> bridge task. The bridge task's wakeup lands in that blocked
> worker's local run queue and parked idle workers do not steal
> it, so `BridgeMsg::Admin` was never processed (timer-woken
> tasks kept running, which is how the hang was isolated to the
> bridge wakeup). The admin path is now async end-to-end:
> `execute_admin` awaits `RaftRuntime::admin_async` (tokio oneshot
> reply, never blocks a worker), and the bridge spawns each admin
> operation as its own task so membership changes/snapshots do
> not stall queued writes. `admin_blocking` remains for blocking
> threads only (drives `admin_async` via the captured runtime
> handle). Verified in-process by `tests/raft_membership.rs` and
> against real `esuyo-server` processes (3 nodes + a 4th added
> while writing, snapshot, compact, leader removed, no
> acknowledged row lost).

Bootstrap convergence for the
declared peer set needs no manual steps, with one bootstrap rule:
only the **smallest-id peer** calls `initialize()` on a pristine
cluster (every node initializing would make every node campaign in
term 1 and transiently append conflicting entries). The other
pristine nodes join as learners via AppendEntries. If the
smallest-id node is absent at first-ever bootstrap, start it once;
after the cluster exists it is not needed for bootstrap (a wiped
smallest-id node rejoins via replication like any other).

## Observability

`SHOW esuyo_status` / `SELECT * FROM esuyo_replication` and admin
`status` additionally report, in Raft mode:

- `raft_state` — `leader|follower|candidate|learner|…`
- `leader_id`, `leader` (address)
- `commit_index`, `last_log_index` (wal-seq space, see Index mapping)
- `applied_seq` (existing row; agrees with commit space)
- `peer:<id>:match_index`, `peer:<id>:next_index` (leader's view)
- `elections`, `last_election_time_ms`
- `raft_read_mode`, and `raft_failed` while fail-stopped

PostgreSQL `ParameterStatus` carries `esuyo_role` (mirrored:
Raft Leader → `Leader`, everything else → `Replica`; the gateway
leader discovery relies on this), `esuyo_term`, `esuyo_applied_seq`,
`esuyo_raft_state` and `esuyo_commit_index`. The Raft watcher mirrors
role/term/leader/commit into `ReplState` at ~100–300 ms cadence, so
gateway polling sees elections promptly without a restart.

## Fault injection (tests and harness)

- **In-process**: per-edge network fault layer consulted on the sender
  side (drop/delay/partition/heal/hold) plus apply-pause and
  crash-drop hooks in `tests/raft_cluster.rs`; WAL fsync fault hook
  behind `#[cfg(any(test, feature = "fault-inject"))]`
  (`Wal::set_fault_fsync`; tests enable the feature via dev
  self-dependency).
- **Real processes**: `scripts/raft_nemesis.py` — an asyncio TCP proxy
  with per-directed-edge cut/delay/throttle/heal; usable imported
  (`Nemesis` class, control methods are synchronous) or standalone
  with a JSON-lines control socket (`cut|heal|delay|throttle|status|quit`).
  User-space only: no OS/firewall/service/registry/power changes, and
  every process is killed by its own recorded PID in drop/finally
  guards — nothing is left running.

## Known gaps

- **Appends pipeline; DDL still serialises** (Phase 7b): append
  writes reserve positional counters under the submit lock and are
  issued to openraft concurrently (see Leader writes). DDL takes a
  pipeline barrier + the write gate and proposes serially, which is
  deliberate (plan→propose→ack serialisation avoids the SM apply
  lock deadlock and keeps DDL ordering trivially correct). Absolute
  3-node latency on the contended Phase 7b laptop was ~18 ms/stmt
  single-client (baseline 32.56 ms) — the ≤8 ms target was missed
  there; 4-client parallelism is proven (see `docs/INGEST.md`).
- **No check-quorum step-down** in openraft 0.9.26 (see above):
  partitioned ex-leaders stay `Leader` but never ack; reads fail or
  are gated. Behaviour is safe, role reporting lags reality.
- **No pre-vote** in openraft 0.9.26 (see above): long-isolated
  nodes inflate their term; heal costs one disruptive re-election
  window, never data loss.
- **Lease mode falls back to ReadIndex** whenever the quorum-ack age
  exceeds `election_min * 3/4`; it is an optimisation, not a lease
  protocol.
- **Membership catch-up via snapshot** (see Membership): the
  end-to-end membership test adds node 4 to a small cluster, so it
  catches up by log replication; snapshot-based catch-up of a
  lagging new node during `add-node` is still not covered
  end-to-end.
- **Snapshot artifact**: a node that installed a Raft snapshot keeps a
  `snapshot.manifest` file in its data root (excluded from
  byte-identity digests in tests/harness — it is a snapshot artifact,
  and the existing snapshot machinery already skips it by name).
- **`--raft-write-timeout-ms 0`** derives the confirmation timeout
  from the election timeouts; very large batches on slow disks may
  need an explicit value.
