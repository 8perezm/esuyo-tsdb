# Power-loss convergence fix (fix/powerloss3)

## Summary

The 3-node Raft cluster did not converge after simulated power loss
(`scripts/review_durability/raft_powerloss.py`): depending on the cut, nodes
came back with different row sets and stayed divergent forever. Baseline on
this branch (seed 1234, 30 cuts): **26/30 converged**; cuts 5, 20, 27 and 28
stuck. After the fix: **30/30 (seed 1234) and 100/100 (seed 1234)**, with the
harness acked-write oracle passing on every cut (no acked statement lost or
partial, no duplicates).

Three distinct failure classes were found and fixed. All fixes are
startup-only; no fsync was weakened and no checksum check was skipped.

## Failure classes

### 1. Resumed leader with the shortest log (cuts 5, 20, 27, 28 @30)

Openraft 0.9.26 restores leadership at startup from the persisted vote: if
the vote is committed and names this node, `Engine::startup` resumes it as
leader immediately — no election, no log comparison
(`RaftState::is_leader = is_leading && vote.is_committed()`). After a power
cut the `.raft_meta.json` vote can survive while the WAL tail is torn away
(different files, different fsync frontiers). The old leader then resumes
with a strict prefix of a follower's log: its commit index freezes at its own
tail, and followers holding longer logs can never be caught up by it.

Reproduced deterministically (cut 20): node 1 back as `leader, commit=9,
wal_last=9`, node 2 follower with 13 entries, node 3 with 19 — counts frozen
at 60/60/120 rows.

**Fix** (`src/repl/raft.rs`, `downgrade_resumed_leader_vote`, called from
`start_raft_node` for multi-peer clusters): a persisted committed self-vote
is downgraded to an *uncommitted* vote for the same (term, node) before the
Raft core starts. Never-vote-twice still holds (the voted-for leader in that
term does not change), but `is_leader` is now false, so the node boots as a
follower and leadership is re-decided by a fresh election at term+1, where
the election restriction guarantees the longest surviving log wins. Cost: one
election timeout per restart. Single-voter clusters are exempt (nobody else
can lead them).

### 2. Surplus column rows beyond the log-proven end are published (cut 28 @30)

Pre-restart, node 3 held 100 physical rows in its column files while every
surviving log proved only 70 (its WAL lost entries 11–13; the column files
kept the live-applied rows). Torn-append recovery equalizes column lengths
to the minimum (100 on node 3), and positional re-apply published the
physical count for fully-overlapping appends — so node 3 served 100 rows
against the converged log's 70, forever divergent on an otherwise converged
Raft log (all nodes: leader, commit=11, applied=11).

**Fixes**:

* `apply_append` publish target for a fully-overlapping (idempotent-skip)
  append is now the record's proven end `start_row + n`, never the physical
  count (`src/repl/apply.rs`). A watermark left behind by a crash between
  append and publish still heals to exactly that end; surplus physical rows
  can no longer become visible through an overlapping re-apply.
* Startup heal `Engine::heal_excess_rows_beyond_log` (below) physically cuts
  surplus rows so they cannot poison later appends either.

### 3. No surviving append proof / visible watermark seeded above the applied log (cuts 28, 54, 59 @100)

Two sharper shapes of class 2, found by the 100-cut run (97/100 after the
first two fixes):

* Cut 54: node 1's surviving WAL contained *no* append records at all
  (membership + create only) but 30 rows in its column files; nodes 2/3
  proved 20. The surplus was published by the overlapping-append path.
* Cut 28 @100: node 3's log proved batch 0 (10 rows) but the elected leader's
  log proved none; node 3's visible watermark, seeded from physical file
  lengths at open, stayed at 10 while the converged log held 0.

**Fix**: the startup heal now truncates towards the *applied*-proven end —
the same floor the Raft state machine reports at startup (persisted
`applied_seq` raised to purge/snapshot coverage). Entries above the floor
are uncommitted on this log (the next leader may truncate them) or
committed-but-not-yet-applied (the SM re-applies them after startup and
re-lands their rows), so cutting to the floor proof is safe in both
directions and the visible watermark can never exceed what the applied log
proves. A table created above coverage whose surviving log contains no
append for a partition is proven to 0 rows for that partition.

### Startup heal design (`heal_excess_rows_beyond_log`, `src/repl/apply.rs`)

Runs once at Raft startup (multi-peer only, after damaged-log reconcile and
the vote downgrade, before the Raft core starts). It scans the surviving
local WAL once (chunked `read_range_raw`, like `replay_wal`) and folds,
per `(table, partition)`, the applied-proven physical end:

* `Append` / `TxDmlCommit` inserts at seq <= floor set an absolute proof
  `start_row + n` (both reserve against the leader's physical count, so the
  value is exact regardless of the purged prefix).
* The first append for a partition above the floor proves only its
  `start_row` (the applied prefix ends exactly there); later above-floor
  appends do not extend the proof.
* Tombstone deletes and sparse updates never move the physical end and keep
  the proof. Vacuum, compression, ALTER, repair and chunked explicit
  transactions poison their partition(s) to "unknown" (whole-partition or
  whole-table rewrites the fold cannot model) — unknown partitions are
  never truncated.
* Partitions whose physical count exceeds the proof are truncated to it
  (never into a sealed clustered body). Scan/decode failures abandon the
  heal entirely (no truncation) rather than guessing. The live stream never
  heals.

Scan cost is bounded by local WAL retention (segments are purged at
snapshot; the snapshot policy keeps ~5000 logs between snapshots), the same
order as manual-mode startup replay.

## Changes

* `src/repl/raft.rs`
  * `downgrade_resumed_leader_vote` + call in `start_raft_node` (multi-peer).
  * `heal_excess_rows_beyond_log(coverage_seq)` call in `start_raft_node`
    (multi-peer), with coverage from `purged_log_id_of`.
  * Unit test `committed_self_vote_is_downgraded_at_startup`.
* `src/repl/apply.rs`
  * `apply_append`: fully-overlapping publish target = `start_row + n`.
  * `Engine::heal_excess_rows_beyond_log` + `fold_proven_rows`.
  * Unit tests `startup_heal_truncates_rows_beyond_log_proven_end`
    (happy path, idempotence, zero-proof cut-54 shape, vacuum-poison
    negative) and `fold_proven_rows_absolute_ends_poison_and_reestablish`.

No changes to fsync behaviour, WAL framing, Raft configuration, or wire
formats.

## Evidence

All runs on the Linux bench machines (laptop for harness builds/runs, server
for gates); nothing was built or tested on Windows.

| Check | Result |
|---|---|
| Baseline harness, 30 cuts, seed 1234 | 26/30 converged (cuts 5, 20, 27, 28 stuck) |
| After vote-downgrade only, 30 cuts | 28/30 (cuts 23, 28 remaining; 28 deterministic) |
| After heal + publish fix, 30 cuts | 30/30, rc=0 |
| 100 cuts, seed 1234 (first heal version) | 97/100 (cuts 28, 54, 59 — class 3) |
| 100 cuts, seed 1234 (final) | **100/100 converged, rc=0**, acked-write oracle clean |
| Manual recon of cuts 28/54/59 @100 | all converge (0/0/0, 50/50/50, 30/30/30) |
| New unit tests (laptop `--lib`) | pass (vote downgrade, heal happy/zero-proof/vacuum-poison, fold semantics, neighbours) |
| `cargo fmt --check` (server) | clean |
| `cargo clippy --all-features --all-targets -- -D warnings` (server) | clean |
| Targeted `raft_cluster`, `repl_apply`, `repl_wal`, `snapshot_two_phase` (server) | pass: 65+50+14+13 tests, 0 failed |
| Full suite `cargo test --all-features --no-fail-fast` ×2 (server, suite slots 1/2) | both rc=0, 193 test binaries ok, 0 failed |
| Timing A/B, laptop `quiet`, 3-node Raft, 20k single-row inserts ×5 alternations | main median 1538.4 rows/s vs fixed 1532.9 rows/s (−0.4%, within noise; threshold ±3% → no finding) |

The targeted targets above ran three times in total (once standalone, once
in each full suite), all green; the new `--lib` unit tests ran in both full
suites as well.

Cut-20 diagnosis (class 1), pre-restart state: all nodes
`.repl_state applied_seq=3`, meta vote committed term 1 → node 1, WAL valid
frames 9 / 13 / 19. Restarted unpatched: node 1 `raft_state=leader,
commit_index=9` with the shortest log — pure stuck-leader deadlock, no
`raft_failed`.

Cut-28 diagnosis (class 2), pre-restart: node 3 WAL 10 frames (7 appends =
70 proven rows), column files at 260/100/260/100 values across
id/px/sym/ts. Post-restart patched logs agree everywhere (commit = applied =
11) while node 3 served 100 rows.

## Variant coverage and gaps

The harness reconstructs each node at a common crash time through the
per-file monotonic-frontier power-loss model at 100 crash fractions across
the workload (leader and follower cuts, torn last records, zeroed tails,
per-file frontiers), restarts the cluster, and checks convergence to
byte-identical `id` sets plus the acked-write oracle (statements acked more
than 500 ms before the cut must be fully present; every statement must be
all-or-none). 100/100 pass under seed 1234.

Not exercised by this harness/run, stated plainly:

* Double cuts (a second crash after reconvergence) — the model cuts once per
  reconstruction; the vote-downgrade and heal are idempotent startup
  operations, but no double-cut run was done.
* Cuts during snapshot build/install and during catch-up replication: the
  workload is small (no snapshot trigger at 5000 logs), so install windows
  are covered only by `snapshot_two_phase` tests, not by power-loss cuts.
* Other seeds than 1234 for the 100-cut run.

## Notes on the gates

* `repl_log` named in the task brief does not exist as a test target; the
  WAL/log targeted suite run was `repl_wal`.
* Suite-slot and disk discipline followed (server target ≤12 GB target dir,
  test executables deleted after runs).
