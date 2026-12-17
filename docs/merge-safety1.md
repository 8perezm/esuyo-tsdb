# Merge safety: `fix/durability` + `fix/finance1` (`integ/safety1`)

Branch `integ/safety1` started from `fix/durability` (data-integrity
fixes F1–F7, bounded tree sync, shrink guard on CRC sidecars,
asynchronous periodic checkpoint) and merged `fix/finance1`
(single-row INSERT latency, `FILL(LINEAR)` float counts, weighted
aggregate empty groups, decimal fast paths, numeric group keys). The
merge stopped on one file, `src/repl/apply.rs`; every other
`fix/finance1` change auto-merged and was verified present (the
first-for-date reconcile gating in `src/sql/catalog.rs`,
`Table::has_writer`, the decimal/exec/expr/plan changes, and the
finance test files). Both branches had independently moved the
periodic checkpoint off the writer thread; this document records,
per conflict hunk, why the merged result is the single correct
implementation, and why a power cut cannot make the persisted
`synced_seq` watermark run ahead of the data it certifies.

## Hunk: documentation of `maybe_checkpoint_applied_locked`

`fix/durability` documented the detached worker as an O(tree)
periodic checkpoint that must never gate INSERTs, while
`fix/finance1` documented the same idea for its own worker
(sample-before-sync, certify-only-the-prefix,
`bg_seal::checkpoint_after_vacuum` discipline, apply-time
checkpoints stay synchronous). The merged comment keeps the
durability text and adds finance's two load-bearing sentences —
sample `applied_seq` before any sync work, certify only that
prefix via `mark_synced_to`, a failed step drops the checkpoint
and the next claim retries — because neither branch's comment
alone stated both the latency reason (a whole-filesystem `syncfs`
stalling a writer for ~700 ms after a large COPY) and the
certification discipline. No code changed in this hunk; the
comment now describes exactly the worker that the next hunks keep.

## Hunk: body of `maybe_checkpoint_applied_locked` and doc of `maybe_checkpoint_applied`

`fix/durability` calls `spawn_throttled_checkpoint(state)`;
`fix/finance1` calls its `spawn_periodic_checkpoint(state)`. Both
claimants already ran `claim_checkpoint_due` (one claim per
interval, ≥1024 applied seqs of progress) before spawning, so the
merged code keeps durability's call target — the worker that
carries the in-flight gate, the sidecar refresh, the epoch-fault
gate and the bounded tree sync (next hunk) — and records in the
`maybe_checkpoint_applied` doc that a failed spawn must not leave
the in-flight post claimed. Finance's version of the doc ("no
lock is taken here") is subsumed: the merged worker takes no lock
either, but additionally cannot double-spawn.

## Hunk: `maybe_checkpoint_applied` body and the detached worker (`spawn_throttled_checkpoint` vs `spawn_periodic_checkpoint`)

This is the substantive conflict: two implementations of the same
fix. Finance's worker samples `applied_seq_now`, runs
`sync_filesystem`, checks `epoch_marker_fault_armed` in the mark
condition, and calls `mark_synced_to(sampled)` — but it has no
in-flight gate (two claimed checkpoints can overlap), it never
refreshes the `.checksums` CRC sidecars (so bytes it certifies
carry no F3 bit-rot detection), and a failed spawn silently drops
the claim with no state to clean up only because it never claims
any. Durability's worker is strictly stronger on every axis the
task requires: it CAS-claims `checkpoint_in_flight` (at most one
worker per `ReplState`; a second claim lapses rather than
queueing), clears that post through an RAII guard on every exit
path including the epoch-fault early return, clears it again if
the thread spawn itself fails (via the engine's own state handle,
since the guard was never constructed), samples `upto` before
any sync work, refreshes sidecars with
`write_all_partition_checksums_best_effort` (shrink-guarded, see
below), honours the `epoch_marker_fault_armed` gate before
syncing or marking, syncs the bounded data tree, and only then
certifies at most the sampled prefix. The merge therefore keeps
durability's `spawn_throttled_checkpoint` verbatim and deletes
finance's `spawn_periodic_checkpoint`; nothing finance-specific
is lost, because finance's observable guarantees (detached
thread, sampled prefix, fault gate) are all preserved, and its
missing guarantees (CRC refresh, single-in-flight) are exactly
what the task says must survive. The synchronous
`checkpoint_applied` used for schema epochs, delete/update
commits and drop/rename is untouched by either branch's worker
and stays synchronous under the caller's locks, with its strict
(non-best-effort) sidecar write before sync + mark.

## Hunk: test module — durability-only tests retained (`torn_append_tail_healed_by_startup_replay_only`, `checkpointed_bit_rot_detected_by_verify_table_and_reopen`, `delete_update_sync_columns_before_publishing_pointer`)

These three F4/F3/F7 tests exist only on `fix/durability`; git
placed finance's new test at the same insertion point (end of
the tests module), producing the first marker. The merged file
keeps all three durability tests verbatim: they pin startup-only
healing of a torn append tail (live-stream divergence stays a
loud refusal, below-floor bytes are never rewritten from the
log), checkpointed bit-rot detection via `VERIFY TABLE`/reopen,
and sync-columns-before-publishing-pointers for
DELETE/UPDATE. Deleting any of them to make room for finance's
test would have dropped exactly the data-safety coverage this
merge exists to preserve.

## Hunk: async-checkpoint test headers and bodies (`throttled_checkpoint_runs_detached_and_advances_watermark`, `sync_filesystem_syncs_bounded_tree`, `periodic_checkpoint_marks_sampled_prefix_off_writer_thread`)

The two branches added competing async-checkpoint tests at the
same spot, and git interleaved their headers (state construction,
`node_id`, engine root argument) and bodies. The merged module
keeps both durability tests — the detached-claim test (real WAL
create/append plus 1030 Noops, asserts the claim does not block
the writer and that the worker writes the sidecar and advances
persisted `synced_seq` to the sampled seq) and the bounded-tree
sync test (nested files/dirs sync, symlink skipped,
missing/non-directory root errors) — and re-adds finance's test
as a separate function,
`periodic_checkpoint_marks_sampled_prefix_off_writer_thread`,
with its original synthetic-progress flow adapted to the merged
worker: `set_applied_for_test(2048)`, epoch fault armed, claim,
assert nothing is marked; disarm, advance to 3072 past the
throttle interval, claim again, assert the detached worker
certifies exactly 3072. Finance's coverage that durability's
test lacks is precisely the epoch-gate behaviour of the periodic
worker in isolation; durability's coverage that finance's test
lacks is the sidecar write and real-WAL apply path. Neither is
a duplicate of the other, so both survive; the duplicate worker
they tested does not. The interleaved header/body fragments
(`&root` vs `dir.path()`, each branch's `node_id` and setup) were
resolved per-test, not per-hunk, so each test constructs the
state/engine its own body expects.

## Hunk (new test): `checkpoint_worker_certifies_only_sampled_prefix`

Neither branch proved the sampled-prefix property under a
concurrent apply: both tests claim, then wait, with no writes
in between. The merged tree adds one test that injects a pause
between sampling and certifying — a root-keyed, test-only hook
(`set_checkpoint_pause_hook`, cfg `test`/`fault-inject` only,
zero calls in normal builds) parks the detached worker after it
samples `applied_seq`; the test then applies five more real WAL
Noop records (rows arriving during the notional sync), releases
the worker, and asserts the persisted `synced_seq` equals the
sampled seq exactly, and stays there with no further claim.
Root-keying makes the hook safe under parallel tests (disjoint
tempdir roots can never consume each other's pause), and the
hook runs after the sample lock is released, so applying during
the pause cannot deadlock. A regression that certified
`applied_seq_now` at mark time instead of the sample would
persist the later seq and fail this test deterministically.

## Why a power cut cannot make `synced` run ahead of the data

`synced_seq` is a replay floor, not a durability boundary:
every statement is durable through its WAL record (fsynced
before ack under the server's `batch`/`always` wal-sync modes)
before it applies, so a lagging watermark costs replay time,
never correctness, and a watermark that was persisted only
after a successful sync certifies bytes that were already
flushed to the OS by apply before `applied_seq` advanced (each
append flushes its own partition). Concretely, the merged
worker preserves the ordering sample → sidecar refresh →
bounded tree sync → `mark_synced_to(sampled)`, and
`mark_synced_to` caps certification at `min(applied_now,
sampled)` before persisting, so records applied after the
sample can never be certified by a sync that may not have
covered their column bytes; if power is cut mid-sync or
mid-mark, the persisted state is either the old watermark
(restart replays idempotently from there, re-landing any torn
column tail from the durable WAL) or, after an atomic
state-file publish that only happens post-sync, a watermark
whose every certified byte was synced by the bounded tree sync
(files before deepest-first directories, sidecar refresh
included in that same sync, everything certified living under
the data root; a missing root errors and marks nothing). The
shrink guard closes the remaining side door: the best-effort
sidecar sweep refuses to publish a CRC when a column file
shrank during its CRC (`crc32c_of_prefix` errors on short
reads), so a racing rollback/vacuum can never leave a sidecar
certifying torn shorter bytes, and recovery prefix-verifies
recorded lengths with the tail length-reconciled and
WAL-replayed. Finally, the single-in-flight CAS post prevents
two overlapping workers from certifying out of order, and the
epoch-marker fault gate — checked in the synchronous checkpoint
before marking and in the worker before syncing/marking —
guarantees an armed crash-simulation checkpoint leaves the
marker lagging for replay rather than smuggling it in. Hence
at every instant, persisted `synced_seq ≤` the seq whose data
the last completed tree sync actually reached, which is the
property the F3/F4/F7 tests and the new sampled-prefix test
pin down.
