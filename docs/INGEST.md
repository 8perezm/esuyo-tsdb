# Ingest: COPY, batched INSERT, Raft pipelining, small writes

> Some measurements below were taken on a Windows laptop during
> development. v1 supports Linux only (see the README).

This document records the Phase 7b ingest work: making every real-client
ingest path fast — PostgreSQL `COPY`, multi-row and prepared `INSERT`,
gateway COPY pass-through, Raft write pipelining/group commit, and
low-latency small writes — with honest before/after numbers measured on
this machine (Windows laptop, release build, loopback, contended host;
treat absolute numbers as spot measurements, not guarantees).

Reproduce with:

```
cargo run --release --example ingest_bench
cargo run --release --example pg_bench -- 20000
cargo run --release --example raft_bench
```

For a first-user, client-side walkthrough (CSV inference, streaming COPY with
an explicit delimiter/NULL, batching and ten queries), see
[GETTING-STARTED.md](GETTING-STARTED.md) and the runnable
[`examples/`](../examples/) suite. Those were verified end to end on 2026-12-15
with 10M trades + 2M quotes; the CSV delimiter/NULL default trap is
[OWN-DATA-ROUGH-EDGES.md](OWN-DATA-ROUGH-EDGES.md) #1.

## Before (baseline, commit state at Phase 7b start)

`ingest_bench` (in-process PG server, tokio-postgres client shapes):

| operation | rows | time (ms) | rows/s |
|---|---:|---:|---:|
| INSERT 1 row/stmt (simple literal) | 20000 | 4286.0 | 4666 |
| INSERT 100 rows/stmt (simple literal) | 20000 | 345.9 | 57821 |
| INSERT 1000 rows/stmt (simple literal) | 200000 | 2531.6 | 79002 |
| INSERT 1 row/stmt (prepared extended) | 20000 | 4572.6 | 4374 |
| COPY text FROM STDIN | 200000 | unsupported (db error) | 0 |
| COPY CSV FROM STDIN | 200000 | unsupported (db error) | 0 |
| COPY binary FROM STDIN | 200000 | unsupported (db error) | 0 |
| INSERT 100 rows/stmt, 4 connections | 200000 | 951.8 | 210135 |

`pg_bench 20000`: prepared 1-row INSERT 5,777 rows/s; full aggregate
scan ~9.8M rows/s output.

`raft_bench` (historical Phase 6a run: wal-sync batch, election
1000–2000 ms — production defaults are 500–1000 ms since Phase 7f;
see `BENCHMARKS.md` Phase 7f for current numbers):

| scenario | rows/s | ms/stmt |
|---|---:|---:|
| raft 1-node, 1-row stmts, 1 client | 74 | 13.60 |
| raft 1-node, 100-row stmts, 1 client | 6,683 | 14.96 |
| raft 1-node, 100-row stmts, 4 clients | 7,274 | 13.75 |
| raft 3-node, 1-row stmts, 1 client | 33 | 30.55 |
| raft 3-node, 100-row stmts, 1 client | 3,072 | 32.56 |
| raft 3-node, 100-row stmts, 4 clients | 3,176 | 31.48 |

Manual replication (`ack=replicas=1`, 100-row): 10.22 ms/stmt.
Leader ReadIndex overhead: ~3.1 ms vs ~1.3 ms read-none median.

Hot spots identified before changing code:

- Per-row `Value` boxing and `Vec<Vec<Value>>` materialisation in
  `execute_insert`; sqlparser parse of huge `VALUES` lists.
- `build_disk_columns` clones every symbol string per row.
- Every disk `Table::append` rewrote `.attrs` (temp file + rename) and
  every append fsynced the symbol dictionary, even when nothing changed.
- Raft: `save_committed` fsynced+renamed the meta file on every commit;
  `wait_applied_through_log` polled every 5 ms; the bridge serialised
  `client_write` (one proposal in flight at a time); the write gate held
  plan→propose→ack for every statement.
- WAL `--wal-sync always` fsynced inline under the WAL inner lock.

## After (Phase 7b, same machine, release, loopback)

`ingest_bench`, 3 runs (±30–40% machine contention between runs; range
shown):

| operation | before | after (range) | speedup |
|---|---:|---:|---:|
| INSERT 1 row/stmt (simple literal) | 4,666 | 8,185–11,086 | ~2× |
| INSERT 100 rows/stmt (simple literal) | 57,821 | 275,705–338,551 | 4.8–5.9× |
| INSERT 1000 rows/stmt (simple literal) | 79,002 | 431,215–542,789 | 5.5–6.9× |
| INSERT 1 row/stmt (prepared extended) | 4,374 | 8,207–10,364 | ~2× |
| COPY text FROM STDIN | unsupported | 882,243–1,372,018 | new |
| COPY CSV FROM STDIN | unsupported | 477,541–807,856 | new |
| COPY binary FROM STDIN | unsupported | 762,895–1,213,169 | new |
| INSERT 100 rows/stmt, 4 connections | 210,135 | 730,314–947,371 | 3.5–4.5× |

`pg_bench 20000`: sequential prepared 1-row INSERT 5,777 → 8,685 rows/s
(this client awaits every round trip, so it is latency-bound, not
server-throughput-bound).

`raft_bench`, 2 runs:

| scenario | before | after |
|---|---|---|
| raft 1-node, 100-row, 1 client | 14.96 ms/stmt | 7.10–7.34 ms/stmt |
| raft 3-node, 1-row, 1 client | 30.55 ms/stmt | 17.29–17.66 ms/stmt |
| raft 3-node, 100-row, 1 client | 32.56 ms/stmt | 18.11–18.81 ms/stmt |
| raft 3-node, 100-row, 4 clients | 31.48 ms/stmt (~1× 1-client) | **7.46–7.87 ms/stmt** (12,714–13,398 rows/s aggregate; baseline 3,176 rows/s) |
| manual `ack=replicas=1`, 100-row | 10.22 ms/stmt | 6.24–6.54 ms/stmt |

### Targets vs. measured (honest)

| target | verdict on this machine |
|---|---|
| COPY text ≥ 1.0M rows/s | **Partial** — 2/3 runs ≥1.0M (1.11M, 1.37M); third 0.88M under contention |
| COPY binary ≥ 1.5M rows/s | **Missed wall-clock here** — 0.76–1.21M (7b); Phase 7d: 1.64M median in-process at 4MiB chunks, parse-side ~2.47M/s; 64KiB-chunk wall is client-handoff/fsync-bound on this laptop (see Phase 7d note below) |
| INSERT 1000-row ≥ 500k rows/s | **Partial** — 1/3 runs (543k; 431k twice) |
| INSERT 100-row ≥ 150k rows/s | **Met** — 276–339k all runs |
| Prepared/executemany pipelined ≥ 100k rows/s (7d target: ≥50k rows/s psycopg loopback) | **Server-side met, psycopg wall missed here** — Phase 7d Bug #16 fix: psycopg `executemany` 676 → ~42k rows/s @20k / 32–37k @50k (Python/libpq-client-bound; cProfile: server near-idle); raw-socket pipeline of the identical wire shape: 107–117k rows/s. The ≥50k psycopg figure needs the uncontended server host to verify |
| 4 connections ≥ 2× single | **Met** — 730–947k vs 276–339k single ≈ 2.5–2.8× |
| `--wal-sync batch` ≤ 20–30% loss vs no-WAL, large batches | **Unproven** — group commit remains the mechanism; no isolated no-WAL A/B was captured this pass (manual-mode latency improved 10.22 → 6.2–6.5 ms/stmt) |
| `--wal-sync always` group-committed across connections | **Implemented** — leader `Wal::append` now group-commits through the flusher (`Batch`\|`Always`); appends wait for `wait_synced`; `append_at` keeps inline sync; `fault_fsync` still errors immediately |
| Raft 3-node 100-row ≤ 8 ms/stmt (1 client) | **Missed here** — 18.1–18.8 ms (baseline 32.56 ms). 1-node meets it (7.1–7.3 ms) |
| Raft 8 clients, 100-row ≥ 100k rows/s aggregate | **Missed absolute** — 4 clients reached 12.7–13.4k rows/s, but parallelism is proven: 4-client per-stmt time (7.5 ms) is now ~2.4× better than 1-client, vs ~1.0× at baseline |
| COPY via Raft leader ≥ 400k rows/s | **Unproven** — not benched end-to-end through a 3-node leader this pass; COPY chunks (≤100k rows) use the same pipelined append path, one log entry per partition per chunk |
| Single-row INSERT p50 ≤ 5 ms; ≥8 clients ≥ 3,000 stmts/s | **Missed absolute** — 3-node 1-row is 17.3–17.7 ms/stmt sequential (baseline 30.6 ms); 1-node 6.4 ms. These absolute numbers are latency/round-trip bound on this contended laptop; the improvement ratios above are the portable result |

### Phase 7d ingest correctness + throughput (summary)

- Bug #15 (COPY trailer): post-EOF CopyData and repeated binary
  headers are `22P04` protocol errors (see COPY above).
- Bug #16 (executemany coalescing): deferred `Describe(portal)`
  NoData markers restore one-append-per-pipeline batching for
  psycopg/libpq (see Deferred coalescing above).
- COPY throughput: civil-date caches, CSV buffer pool, text fast
  path, `ingest_bench copy` harness (see COPY above).
- Raft leader batching + failover budget: see `docs/RAFT.md`
  (bridge group-commit coalescing into one `Batch` log entry,
  adaptive collection window, gateway poll default 500→250ms,
  timestamped failover-breakdown test).

## Design

### Shared typed append engine (`src/sql/exec.rs`)

All ingest paths now build typed columns once and share one append
seam. `PartitionedColumns` routes rows to day partitions (designated-ts
column parsed once, shared across paths), fills untargeted columns
with NULL sentinels (BOOL columns keep their no-NULL rule), and
converts each field by target column type (`push_typed`, mirroring the
AST path's `coerce_for_column`/`cast_scalar` semantics). `push_row`
is per-row atomic: a mid-row conversion error truncates every column
back to the pre-row length. `append_partitioned` is the single seam
after a statement's rows are built: sealed-partition check →
Raft pipelined propose / manual WAL batch / standalone
`append_columns_data`. `execute_insert` (AST path, incl.
INSERT…SELECT) was refactored onto the same builder, so fast paths
cannot drift from AST semantics.

### Fast INSERT template parser

`parse_fast_insert` is a hand-written cursor parser for
`INSERT INTO t [(cols)] VALUES (...),(...)` with literal values
(strings with `''` and `E'…'` escapes incl. `\x`/`\u`/`\U`/octal,
numbers incl. `_` separators and signs, TRUE/FALSE/T/F/YES/NO/ON/OFF/
Y/N, NULL), `$n`/`?` placeholders (mixed forms fall back), typed
strings `TYPE '…'` and trailing `::type` casts for the common types
(`FastCast::{Bool,Long,Float,Text,Timestamp}`; unknown casts fall
back). Anything outside the grammar returns `None` → the old AST
path, unchanged. Intercepts: `Engine::execute_with_stats` (simple)
and `Engine::execute_params_typed` (prepared). Parameter conversion
mirrors `pg_compat::value_to_ast_expr` hint semantics.

Error precedence is preserved deliberately: the intercepts run before
planning, so they reproduce `execute_plan`'s manual-replication
pre-check (`fast_write_reject`) — a replica/fenced node reports
`ReadOnlyReplica` naming the leader even when the target table does
not exist, exactly as the AST path does (regression-tested in
`tests/ingest_fast.rs::fast_insert_replica_rejects_before_table_lookup`
and the pre-existing `tests/repl_apply.rs` case).

### Deferred executemany coalescing (`src/pg/mod.rs`, PG layer)

Pipelined extended-protocol executes of one fast INSERT on the
unnamed portal (psycopg `executemany` with pipeline, pgjdbc
`executeBatch`) are *deferred*: BindComplete is suppressed, executes
queue in session state, and at Flush/Sync (or before any overtaking
message) one coalesced `try_execute_insert_many` runs per-execute
builders merged into a single accumulator → one append (one WAL
batch / one Raft entry per partition), then the queued
(BindComplete, CommandComplete) pairs are sent in order plus one
`esuyo_last_write_seq` ParameterStatus. Cap: 8192 queued sets, then
flush-then-continue. Wire-order details that matter and are tested
(`tests/pg_protocol.rs::pipelined_executemany_coalesced_and_prefix_on_error`):

Phase 7d fix (Bug #16): psycopg3/libpq pipelines every row as
`Bind → Describe(portal) → Execute` on the unnamed portal with no
per-row Flush/Sync. The Phase 7b code flushed the deferred queue at
every Describe, collapsing the batch to one statement per append
(~650 rows/s through psycopg). Describe(portal) on an eligible
deferred queue now queues a NoData marker instead: at flush the
wire order is re-emitted byte-identically (BindComplete → NoData →
CommandComplete per row). A Describe arriving during
`skip_until_sync` (pipeline abort after an error) is consumed
silently. A one-entry eligibility memo avoids re-parsing the SQL
per row, and `try_execute_insert_many` now builds directly into
the single accumulator (`PartitionedColumns::checkpoint/rollback`
per execute) instead of building per-execute buffers and merging.
Result on this laptop: psycopg `executemany` ~650 → ~42k rows/s
(20k rows) / 32–37k rows/s (50k rows), bounded by the Python/libpq
client (cProfile shows the server near-idle); a raw-socket pipeline
of the same shape sustains 107–117k rows/s server-side. Regression
test: `tests/pg_protocol.rs::pipelined_describe_between_bind_and_execute_coalesces`
(exact wire triples, error-prefix form, post-error re-coalescing).
An env-gated wire trace (`ESUYO_WIRE_LOG=1`) records the frontend
message sequence for diagnosis.

Bug #22 extension (unnamed statement): the same one-append-per-row
collapse happened when a pipelined client re-Parses the *unnamed*
statement per row (`Parse/Bind/Execute` × N, one Sync per N —
libpq pipeline mode with `PQsendQueryParams`, many ORM/driver
paths): `on_parse` flushed the deferred batch first, so every row
became its own append — on a disk store, one WAL group-commit
fsync per row (instrumented: single-row flush ≈0.71 ms of which
the table append is ~8 µs; raw fsync p50 on the bench host
0.538 ms; ~1.0-1.3k rows/s vs ~150k for the named pipeline).
A Parse arriving while a batch is pending now queues its
ParseComplete after the last deferred execute (emitted by the
flush after that execute's CommandComplete — identical wire
order), and a byte-identical unnamed re-Parse skips the re-parse.
Durability semantics are unchanged and worth stating plainly:
everything between two Syncs lands in ONE append, and that
append's WAL fsync (`--wal-sync batch`) completes *before* any
of its CommandCompletes or the Sync's ReadyForQuery is sent —
the same fsync-then-ack ordering per-execute execution always
had, coalesced. A client that Syncs per row still pays one fsync
per acknowledged row (that is the documented durability, not a
bug); a client that errors mid-pipeline still gets the committed
prefix, the error at the failing execute, and silence until Sync
(Parses included). Regression tests:
`pipelined_unnamed_parse_per_row_coalesces_and_prefix_on_error`
(exact wire order incl. the Describe interleaving and post-error
re-coalescing) and `pipelined_unnamed_parse_durable_across_restart`
(disk store, reopen). Numbers: `BENCHMARKS.md` (Bug #22).

- An error at execute *s* commits executes `< s` first (per-execute
  autocommit semantics), then sends the prefix pairs, the failing
  BindComplete and the ErrorResponse; later pipelined executes are
  consumed silently until Sync (`skip_until_sync`).
- Parameter *decode* errors (surfaced in `on_execute`, e.g. a
  non-numeric text value for an INT8 parameter) take the same path:
  flush prefix, send the error ourselves, skip until Sync.
- A Describe(portal) between Bind and Execute on an eligible
  queue defers a NoData marker (Phase 7d, above); a Parse arriving
  while a queue is pending likewise defers its ParseComplete
  (Bug #22, above). A Describe that cannot defer still flushes
  early, with the already-sent BindComplete credited
  (`deferred_binds_credit`) so the final flush never sends it
  twice (the pgjdbc Bind→Describe→Execute shape).

Eligibility is conservative (unnamed portal, not in a failed
transaction, SQL parses as a fast INSERT with matching parameter
count, parameters decode); anything else executes immediately on the
default path. Known accepted deviation: engine errors on
*non-deferred* fallthrough executes do not set skip-until-sync —
real pipelined clients abort to Sync on error anyway.

### COPY (`src/pg/copy.rs`, `src/pg/mod.rs`)

`COPY t [(cols)] FROM STDIN|TO STDOUT` in text, CSV and binary
formats, both `WITH (FORMAT …, DELIMITER, NULL, QUOTE, ESCAPE,
HEADER …, ENCODING …)` and old-style `WITH CSV HEADER` forms
(including optional `=` before values). `ENCODING` accepts only
`UTF8`/`SQLASCII` (else 0A000); `HEADER MATCH` is for `COPY FROM`
only (0A000 for `TO`), and `HEADER` with binary format is `42601`.
Unsupported (0A000): `COPY (SELECT …)`, server-side files,
`FORCE_NULL`/`FORCE_NOT_NULL` and other options.
Parsers are incremental across CopyData chunks (CSV state machine is
CRLF-safe across chunk boundaries incl. quoted embedded newlines and
`""` doubling; text unescaping peeks without consuming terminators;
binary reads the `PGCOPY` header/flags, i16 field counts, i32 lengths
(−1 = NULL), `0xFFFF` trailer). Rows append in chunks of
`--copy-chunk-rows` (default 100,000, `PgConfig::copy_chunk_rows`).

`COPY FROM` is **all-or-nothing**, as in PostgreSQL: chunks are staged
invisibly and become visible together when the load commits. A bad row,
a cancel or a disconnect leaves none of the load behind. Parse errors
during data are stashed and reported at CopyDone (never mid-stream, so
the client stream cannot desync). This holds across snapshots too: a
snapshot taken mid-COPY records the open transaction in its manifest
(`visible`/`open_tx`, see `docs/REPLICATION.md` §Snapshots), and a
follower installing it replays the COPY's chunks from the log and
publishes or discards them atomically at the resolution record.
Design: `docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md`.

Phase 7d fix (Bug #15): any CopyData arriving **after** the EOF
marker — the binary `0xFFFF` trailer row or the text `\.` line —
in the same or a later chunk, and a repeated binary `PGCOPY`
header mid-stream, is a protocol error (SQLSTATE `22P04`,
"received copy data after EOF marker") instead of being silently
discarded. This was silent data loss: a client that kept sending
after the trailer (or double-sent a payload) had rows dropped with
a successful COPY tag. The whole load is rejected; a missing trailer at CopyDone
remains accepted. Covered by parser unit tests plus
`tests/ingest_copy.rs::copy_binary_data_after_trailer_errors_over_raw_socket`.

COPY throughput (Phase 7d item 4): thread-local civil-date caches
in the timestamp fast parser, a CSV field-buffer pool, and a
text-format direct-from-chunk fast path. `examples/ingest_bench.rs`
gained a `copy [rows]` mode (pre-built payloads, 5 fresh-table runs
per format, min+median; `INGEST_BENCH_CHUNK` sets the CopyData
chunk size). In-process medians at 500k rows improved to roughly
text ~1.0M / CSV ~1.0M / binary ~0.77M rows/s at 64KiB chunks
(binary 1.64M median at 4MiB chunks); server *parse-side* rates
(`ESUYO_COPY_PROFILE=1` phase timers) exceed the targets — text
~1.67M, CSV ~1.46M, binary ~2.47M rows/s at 500k rows — with the
laptop wall-clock gap in client send/task handoff (in-process) and
per-chunk fsync (standalone). See `BENCHMARKS.md` Phase 7d.
The CopyIn/CopyOut overall-format byte is 0 for text *and* CSV, 1
for binary (CSV=2 desyncs libpq/psycopg). `COPY TO STDOUT` runs an
internal `SELECT` of the target columns and emits one CopyData per
row. For non-empty results the binary/CSV header is folded into the
first row's CopyData, so pgwire's row counter yields the correct tag.
A zero-row COPY still sends the CSV HEADER line and, for binary, the
19-byte `PGCOPY` signature header and 2-byte trailer exactly as
PostgreSQL does; because pgwire counts every non-empty CopyData as a
row, that case is written to the client sink directly
(`send_empty_copy_out` in `src/pg/mod.rs`) and answered with an
execution tag `COPY 0`. COPY parsers are fuzzed in unit tests
(24,000-case data fuzz + 8,000-case spec fuzz; no panics on garbage).

### Raft write pipelining (`src/repl/raft.rs`, `src/sql/exec.rs`)

Appends no longer serialise on the write gate. The problem with
naive pipelining is positional apply: the state machine requires
each Append's `start_row` to continue exactly from the node's
current length (gap ⇒ fatal `LogGap`; understated start ⇒ duplicated
rows). So reservation and log-order are made atomic:

- `pipeline_reserve` runs **under the submit lock**: for each
  (table, date) it reads the visible row count and records the
  next-start/in-flight counters; entries are then enqueued to the
  bridge in reservation order under the same lock, so log order ==
  reservation order. The bridge issues `client_write_ff`
  (fire-and-forget send) in receive order and spawns a per-write
  reply task, so many proposals are in flight at once while sends
  stay ordered. Replies map to the old serial errors
  (NotLeader naming the leader, membership rejection, fatal/timeout
  ⇒ outcome-unknown so fail-stop marking still triggers).
- Commit-before-apply is preserved: the client is acked only after
  the write reply (majority commit + SM apply) and
  `wait_for_seq(log_idx+1)`.
- Counters are reseeded whenever the pipeline goes idle/poisoned:
  on any write error the pipeline is poisoned; the next reserve
  first waits for apply to catch up through the log, then reseeds
  from visible state. DDL (`CreateTable`/`DropTable`/`Seal`) takes
  a pipeline **barrier** (RAII guard holding the submit lock after
  draining in-flight writes, clearing counters, waiting for apply),
  then proposes serially on the write gate as before.

Safety is covered by 4 new tests in `tests/raft_cluster.rs`:
concurrent-writer linearisability (monotonic whole-batch reader
samples), leader kill at 10 seeded points (acked-prefix + atomic
batches + byte-identical survivors), leader step-down mid-stream,
follower restart mid-stream. DDL barriers are wired in
`repl_create`/`repl_seal`/`repl_drop` and engine `close_partition`.

### Small writes, WAL group commit

- Disk appends rewrite `.attrs` only when the `ts_sorted` flag
  actually changes; the symbol dictionary tracks `dirty` and flush
  is a no-op when clean; `Table::flush_partition_buffers_and_symbols`
  flushes only the touched partition.
- Raft `save_committed` persists the meta file every 128 saves
  (vote/term-leaders/purged still persist immediately);
  `wait_applied_through_log` waits on a condvar instead of polling.
- `--wal-sync always`: leader `Wal::append` group-commits through
  the flusher for both `Batch` and `Always` (one fsync per flusher
  batch, appends wait until synced) instead of fsyncing inline
  under the WAL inner lock. `append_at` keeps its inline sync.

### Gateway COPY pass-through (`src/gateway/*`)

COPY is leader-bound (write class). A batch carrying COPY terminates
at Flush rather than Sync; the gateway flushes buffered frames to
the backend, then pumps client CopyData/CopyDone/CopyFail/Flush/
Sync frames through while relaying backend output (relays flush at
CopyDone/CopyFail boundaries). See `docs/GATEWAY.md`. Covered by
`tests/gateway.rs::copy_in_out_through_gateway` and the real-client
gateway checks below.

## Verification

- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`:
  clean. Full `cargo test` green (32 test files in `tests/*.rs`).
- New/updated durable tests: `src/pg/copy.rs` unit fuzz + format
  tests (10); `tests/ingest_copy.rs` (16); `tests/ingest_fast.rs` (9,
  incl. the replica-precedence regression above);
  `tests/pg_protocol.rs::pipelined_executemany_coalesced_and_prefix_on_error`;
  `tests/gateway.rs::copy_in_out_through_gateway`;
  `tests/raft_cluster.rs` pipelining tests (4) plus a hardened
  listener-rebind retry in the harness (20×100 ms → 150×100 ms with
  the last error in the panic — it flaked once under full-suite
  contention).
- Real-process: `scripts/raft_chaos.py` seeds 1–4 all PASSED with
  byte-identical convergence (3750/3950/3800/3800 rows;
  unavailability windows ~9.2–9.9 s); `scripts/e2e_kill_test.py`
  PASSED (8,700 rows, 8,061 files byte-identical).
- Real clients (psycopg 3 + pgjdbc 42.7.4, incl. COPY IN text/CSV,
  COPY OUT, bad-row recovery, executemany/executeBatch) pass
  unchanged: direct standalone, direct Raft (leader located via
  `SHOW esuyo_raft_state`), gateway manual, and gateway Raft
  (`scripts/check_psycopg.py`, `scripts/JdbcCheck.java`,
  `scripts/real_client_gateway_check.py`). One gateway-manual
  attempt flaked once with cause uncaptured; reruns (manual and
  Raft) passed clean — noted here rather than hidden.
- `scripts/` harnesses (`raft_chaos.py`, `chaos_cluster.py`,
  `e2e_kill_test.py`, `gateway_bench.py`,
  `real_client_gateway_check.py`) take the binary directory from
  `ESUYO_TARGET` (default: the pre-7b target dir), so this copy's
  private target dir can be used without touching the original.

## Known deviations / residual risks

- Zero-row COPY TO sends the CSV HEADER line and the binary signature
  header/trailer (as PostgreSQL does); pgwire's CopyData row counter is
  bypassed for that one case so the command tag stays `COPY 0`.
- Deferred coalescing: engine errors on non-deferred fallthrough
  executes do not skip-until-sync (see Design).
- COPY after the EOF marker is now a hard `22P04` protocol error
  (Phase 7d Bug #15): clients must not send CopyData after the
  binary trailer / text `\.` line; previously such rows were
  silently discarded while COPY reported success.
- Absolute Raft latency/aggregate targets were missed on this
  contended laptop (see targets table); improvement ratios and the
  1-client→4-client parallelism are the evidence the mechanism
  works. COPY-via-leader and pipelined-executemany absolute
  throughput were not directly benched this pass.
