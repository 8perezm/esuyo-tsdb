# Raft COPY/INSERT commit guard ordering

Status: current tree (`fix/perf8` = `review/perf7` = `fix/perf5` + the
`docs/perf7-fix.patch` guard-ordering fix plus the follow-up
commit-guard-after-barrier fix for scenario (f)). This document records
which per-table and Raft locks are held at each point of the two Raft
COPY commit paths, what each lock protects, and why the global lock
order has no ABBA cycle. It also records the audit of the standalone
(non-Raft) COPY commit paths.

## Locks involved

| Lock | Scope | Taken by | What it protects |
|---|---|---|---|
| `delete_guard` (`TableHandle::delete_lock`, reentrant mutex) | per table | INSERT/COPY/UPSERT/UPDATE/DELETE writers, COPY commit/group paths, manual abort | Serializes writers before their unique-key membership check through the log submit/apply; makes "check unique key, then append/commit" atomic (no duplicate unique keys). Also orders DELETE/UPDATE vs INSERT/COPY commits on the same table. |
| `commit_guard` (`TableHandle::commit_lock`, reentrant mutex) | per table | statement writers, `apply_tx_commit_inner` (state-machine apply), background seal/vacuum publish, ALTER publish | Serializes statement-level publish/merge on a table. The Raft state machine's `TxCommit` apply takes this lock to move staged bytes and publish them. |
| Raft `write_gate` (`RaftRuntime::lock_write_gate`) | per Raft runtime (leader) | COPY commit, group commit, DDL/serial proposals, abort proposals | Serializes leader serial proposals (`propose_blocking`-style paths) and keeps them out of each other's submit/apply window. It is a Raft-level lock, not needed by the state machine apply. |
| Raft pipeline barrier (`pipeline_barrier_begin`) | per Raft runtime | COPY commit, group commit, DDL, abort | Owns the pipeline submit lock; drains in-flight pipelined INSERT reservations, waits for the state machine to apply the log, sets the barrier so new pipelined reservations wait, and clears positional counters. |
| Per-table guards for group commits | per table, sorted by table name | `commit_txs_group_raft` / `commit_txs_group_manual` / `commit_txs_group_standalone` | Same as delete/commit guard, acquired in table-name order so two multi-table committers cannot deadlock. The Raft group path takes all delete guards before the gate/barrier and all commit guards after the barrier (see below); manual/standalone paths apply inline on the same thread and keep delete -> commit -> barrier. |

## Why the commit guard cannot be held across the reply OR barrier wait

`pipeline_submit` enqueues a fire-and-forget `client_write_ff`; the
bridge task answers the caller's channel after the openraft responder
resolves. Openraft 0.9.26 `Raft::client_write` (whose responder
`client_write_ff` returns) documents that the entry is "appended to the
log, committed to the cluster, and then applied to the application state
machine" before the response is returned. `await_pipeline_reply` therefore
waits for the local state-machine apply of `TxCommit`.

`pipeline_barrier_begin` also calls `wait_applied_through_log` before it
can set the barrier; it waits for the Raft state machine to apply every
entry already in the log. The state machine applies log records serially
on its own thread, and apply of `TxAbort` (the unique-key loser's
synchronous `raft_abort_tx`) calls `apply_tx_abort` ->
`tx_discard_registered` -> `handle.commit_guard()`, while
`TxCommit`/seal/vacuum apply also take the table `commit_guard`. If a
Raft COPY proposer acquires the table `commit_guard` before calling
`pipeline_barrier_begin`, it can block in `wait_applied_through_log`
waiting for an earlier `TxAbort` apply that is itself blocked on that
very commit guard: apply <-> proposer deadlock (review-perf7 scenario
(f)). Therefore both Raft commit paths acquire per-table delete guards,
then `write_gate`, then `pipeline_barrier_begin` (whose apply wait is
released while no commit guard is held), and only then acquire the
per-table commit guards (still in sorted table-name order).

`apply_tx_commit_inner` takes the target table's `commit_guard`
(`src/sql/tx.rs`, around the verification/byte-move/publish block). If the
proposer still held the same `commit_guard` across
`await_pipeline_reply`, the state-machine apply thread could never acquire
it: a self-deadlock (proposer waits on apply, apply waits on proposer's
commit guard), which is the old 10 s E40001 wedge fixed by commit
`1832387`. Dropping the commit guard after the log submit and before the
reply wait is required.

## Why the delete guard must stay held across the reply wait

The delete guard is the unique-key check-then-append serialization for
INSERT/COPY/UPDATE/DELETE and COPY commits. If the committer releases the
delete guard before the state-machine apply completes, a concurrent
INSERT or COPY can:

1. acquire the delete guard,
2. pass its unique-key membership check against the pre-apply state (the
   committer's keys are not visible yet),
3. append/submit its own log entry, which will apply after the
   committer's `TxCommit`, leaving duplicate unique keys even though both
   statements returned success (review-perf7 scenario (a)).

Keeping the delete guard held across the reply closes that window (and a
concurrent INSERT/COPY also cannot pass its check while a first
committer is blocked in the barrier apply wait). Note that the earlier
variant of this reasoning also relied on the second committer blocking on
the delete guard before taking the commit guard; the commit-guard-after-
barrier ordering above removes the barrier-time commit-guard hold directly,
so no path can block in `pipeline_barrier_begin` while owning a table
commit guard.

The state-machine apply of `TxCommit` does **not** take the delete guard
(only `commit_guard` plus publish gates); so holding the delete guard
across the apply wait cannot deadlock with it.

## `commit_raft` (single-table COPY commit, `src/sql/exec.rs`)

Order of operations from submit to publish/apply:

1. `prepare_unique_sorted` (no table guards; outside the write gate).
2. Acquire in global order: `delete_guard` -> `write_gate` ->
   `pipeline_barrier_begin` -> `commit_guard`.
   - The barrier owns the pipeline submit lock, drains in-flight
     pipelined INSERTs, waits for the state machine to apply the log,
     and sets the barrier so new INSERT reservations wait. It runs
     before the commit guard is taken, so an earlier `TxAbort`/`TxCommit`
     apply that needs this table's commit guard cannot be blocked by
     this proposer.
3. `verify_unique_prepared` under the delete guard (and gate/barrier):
   checks the COPY's landed unique keys against committed state while no
   competing writer can pass its own uniqueness check.
4. `pipeline_submit(TxCommit)` under gate + barrier + commit guard. Log
   order is the serialization point.
5. Drop `commit_guard` only. Still held: delete guard, write gate,
   pipeline barrier.
6. `await_pipeline_reply(rx)`: waits for Raft commit + state-machine
   apply. During this window:
   - the state machine's `apply_tx_commit_inner` takes only the table
     `commit_guard` (free) and publish gates; it never needs the delete
     guard, write gate or barrier;
   - a concurrent INSERT/COPY blocks in `delete_guard` before its
     uniqueness check, so it cannot pass the check on pre-apply state;
   - a concurrent COPY commit blocks in `delete_guard` before acquiring
     the write gate/barrier/commit guard, so it cannot hold a commit
     guard that this apply needs.
7. After the reply returns, drop the delete guard, then the barrier,
   then the write gate.
8. `wait_for_seq(idx + 1)` off-lock (normally already true because the
   openraft response was delivered after apply), read the tx outcome, then
   run the post-append auto-seal round (which takes gate + barrier itself).

## `commit_txs_group_raft` (multi-table COPY commit, `src/sql/exec.rs`)

1. Sort tables by name; acquire every table's `delete_guard` in sorted
   order.
2. Acquire `write_gate`, then `pipeline_barrier_begin` (apply wait runs
   with no commit guards held).
3. Acquire every table's `commit_guard` in sorted order.
4. `precheck_tx_group` for every table (unique check + schema/closed
   partition checks) under all delete/commit guards and the barrier.
5. Build all `TxCommit` entries and call `pipeline_submit(entries)` once
   (`Batch` entry, one log position for all tables).
6. Drop all `commit_guard`s; keep all `delete_guard`s (in sorted order),
   the write gate and the barrier held.
7. `await_pipeline_reply(rx)` waits for commit + state-machine apply of
   the batch; each table's `TxCommit` apply takes that table's
   `commit_guard` (all free) and never the delete guards/gate/barrier.
8. Drop all delete guards, then barrier, then write gate.
9. `wait_for_seq(idx + 1)` off-lock; read outcomes; post-append auto-seal
   round per table.

The group path has the same properties as `commit_raft`: the per-table
delete guards keep unique checks atomic; the barrier apply wait happens
before any commit guard is taken, so no committer can block on the apply
of an earlier `TxAbort`/`TxCommit` while owning that commit guard
(scenario (f) regression test:
`tests/transactions_repl.rs::raft_concurrent_multitable_tx_abort_does_not_deadlock`);
and the commit guards are dropped right after submit, before the reply
wait that waits on their apply.

## Global lock order and absence of ABBA cycles

The order is:

```
per-table delete_guard  ->  Raft write_gate
    ->  pipeline barrier (submit lock -> pipeline inner)
    ->  per-table commit_guard
    ->  (manual mode) ReplState write lock
```

(Manual/standalone commit paths apply inline on the same thread, so they
keep `delete_guard -> commit_guard -> write_gate -> barrier` without the
cross-thread apply wait; see the audit below.)

Background seal/vacuum publishes take
`commit_guard -> seal_publish_guard -> publish_write_gate -> table.writers`
and never take delete, the Raft gate, or a pipeline barrier. State-machine
apply runs under the transport's serial order (Raft SM thread / manual
repl write lock) and takes `commit_guard` plus publish gates, never a
delete guard, Raft write gate, or pipeline barrier.

Consequences:

- The proposer holds delete + gate + barrier while waiting in the barrier
  or on the reply for an apply that needs commit. Commit is acquired only
  after the barrier's apply wait and released before the reply wait, so
  there is no cycle.
- No table commit guard is ever held while waiting on `write_gate` or
  `pipeline_barrier_begin`, so the state machine's `TxAbort`/`TxCommit`
  apply cannot be blocked by a proposer waiting on that apply (scenario
  (f)).
- Any concurrent writer/committer that wants a commit guard or the write
  gate must first acquire the table delete guard, which is held by the
  first proposer; it therefore waits without holding a commit guard.
- Multi-table paths acquire table guards in sorted name order (delete
  guards before the barrier, commit guards after it, both in name order);
  no two multi-table paths can form a pairwise cycle.
- `raft_abort_tx` holds gate + barrier across its reply wait but takes no
  table guards; its apply (`TxAbort`) takes only `commit_guard`, which no
  proposer holds while in the barrier or awaiting a reply.
- Background publish/apply take the lower locks (commit and below) and
  never wait on delete/gate/barrier, so they cannot close a cycle.

## Standalone (non-Raft) commit path audit

The same `delete -> commit` ordering and guard lifetimes are present in
the standalone/manual commit paths, and none of them waits for an
asynchronous state-machine apply while holding the commit guard:

- `commit_standalone` (`src/sql/exec.rs`): takes `delete_guard` then
  `commit_guard`, verifies unique keys, allocates segment starts, writes
  the journal COMMIT, calls `tx_commit_local` (which applies and
  publishes on the same thread; `apply_tx_commit_inner`'s
  `commit_guard` is reentrant on the same thread), publishes, drops the
  commit guard before the deferred live fsync, and drops the delete guard
  at return. No async reply wait, no barrier/write-gate held while
  waiting for another thread.
- `commit_manual` (`src/sql/exec.rs`): takes delete -> commit -> pipeline
  barrier -> `lock_repl_write`, verifies unique keys, calls
  `log_and_apply_batch_locked` inline (same-thread reentrant apply), then
  waits for the ack mode and runs the post-commit seal while holding the
  guards. The apply is not on a separate thread, so there is no
  proposer/applier lock cycle.
- `commit_txs_group_standalone` and `commit_txs_group_manual`: take
  every table's delete -> commit guards in sorted name order before the
  group decision/barrier and apply inline; same thread reentrant apply.
- `manual_abort_tx` takes delete -> commit before barrier/repl lock, so
  it cannot form an ABBA against a unique INSERT/COPY commit holding
  commit while waiting for the barrier.

The `perf7-fix.patch` ordering (delete guard held across the reply,
commit guard dropped before the reply) was necessary but not sufficient:
scenario (f) still deadlocked because both Raft paths took the commit
guard before `pipeline_barrier_begin`'s `wait_applied_through_log`; the
follow-up fix moves the commit guard acquisition after the barrier in
`commit_raft` and `commit_txs_group_raft` (see above). The patch comment
was also corrected: the write gate and pipeline barrier, like the delete
guard, remain held across `await_pipeline_reply`; they are released
immediately after it, before `wait_for_seq`.
