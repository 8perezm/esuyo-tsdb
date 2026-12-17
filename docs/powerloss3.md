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

---

# Round 2 (independent review NO-GO remediation)

Review: `docs/review-powerloss3.md` (Hy4). Verdict there: NO-GO on
evidence grounds — the Raft vote downgrade was verified SAFE against
OpenRaft 0.9.26 and both suites were green (2,368/0), but (F1) the
acked-write oracle never actually checked an aged ack, (F2) the
power-loss model attributed fsyncs per-fd so acknowledged WAL frames
were discarded in reconstruction (write fd 13, fdatasync fd 26), and
(F3) `admin verify-data` returned rc=1 on heal-truncated nodes.
Round 2 fixed the model, the oracle, and the product (F3/F4), then
re-ran the matrix non-vacuously.

## Requirement table

| ID | requirement | status | evidence (key number) |
|---|---|---|---|
| F1 | Non-vacuous acked-write oracle: assert/print N aged acks checked per cut; fail run if N=0 | DONE | `scripts/review_durability/raft_powerloss.py` (`--inter-write-ms` default 100, per-cut `oracle_checked=N`, span guard, run-total assert); seed 1234×30 on round-1 binary: 310 aged checks, span guard active |
| F2 | Model durability per inode/path (dup, reopen, rename aliases), incl. reorder variant | DONE | `powerloss.py` open-file-description tracking + path-first resolution; `shim.c` logs `dup` ops; self-test below |
| F2 | Model self-test: fsynced data on a second fd survives, unsynced lost | DONE | `scripts/review_durability/powerloss_selftest.py`: 8/8 pass on fixed model; old model FAILS C3+C8 (alias writes dropped) — negative control |
| F3 | Healed node passes `admin verify-data` (sidecar rewrite atomic/unique staging; WAL cross-check understands healed partitions; no weakening for real corruption) | DONE | Heal publishes `wal/.healproof` marker BEFORE truncating + rewrites a pre-existing `.checksums` via existing atomic `write_partition_checksums`; `wal_append_behind_issues` skips appends above the marker floor only. Tests: `verify_data_dir_honours_heal_proof_marker` (marker clean / no-marker flagged / at-or-below-floor flagged), heal happy-path marker+sidecar assertions, absent-sidecar phase (heal creates none) |
| F4 | Crash during heal at every phase: idempotent, columns equal, verify rc 0, no acked row lost | DONE (unit-level) | Simulated kill phases in `startup_heal_truncates_rows_beyond_log_proven_end`: marker-only, between-columns, all-cut-stale-sidecar — next heal completes cut + sidecar; all assertions pass. No SIGKILL fault-injection harness (stated gap) |
| M1 | Seeds 1..5 + 1234 × 30 cuts, acked oracle, byte-identical all-3 equality, verify-data rc 0 | DONE (numbers below) | harness logs `~/bench/wt-fix-powerloss3/harness-fix-s*.log` (laptop) |
| M2 | Double cuts | DONE (numbers below) | `--double-cut` (phase-2 recon from same traces; limitation noted) |
| M3 | Simultaneous two-node cut | DONE | `--cut-nodes 1,2` (node 3 restarts untouched) |
| M4 | Snapshot build/install/catch-up cuts | PARTIAL (build+purge proven; install not proven — see evidence note) | `--snapshot-mode` (11k single-row inserts > 5000-log policy): 53,505 + 54,392 aged checks, 0 failures; metas show snapshot built (index 9999) + purged (9899), `snapshot_installed: null` |
| M5 | Model variants: torn record, zeroed tail, partial sector, reordered fsync | DONE | monotonic frontier (default) + `--nonmonotonic` run; sector tearing in model `torn_content` |
| T1 | Speed A/B vs pristine main: raft INSERT, standalone INSERT, COPY, startup 2000×3, heal cost (quiet, load<2, ≥5 s runs) | DONE (table below) | `timing-r2.jsonl` + `timing-r2b.jsonl` + `timing-copyctl.jsonl` (laptop) |
| G1 | fmt / clippy -D warnings | DONE | server `srv-fmt-r2c.rc`=0, `srv-clippy-r2c.rc`=0 (final code) |
| G2 | Targeted raft_cluster/repl_apply/repl_wal/snapshot_two_phase/delete_crash/transactions_repl ×3 | DONE | server `srv-targeted-r2-{1,2,3}.log`: rc=0 ×3, 151 passed / 0 failed / 3 ignored per run |
| G3 | Full suite ×2 (slot) | DONE | server `srv-full-r2-{1,2}.log`: rc=0 ×2, each 193 binaries, 2,369 passed / 0 failed / 25 ignored |
| NC | Negative controls (checks shown able to FAIL, with N) | DONE | model self-test old-model C3/C8 fail; verify marker test B/C fail-as-designed; harness premature-convergence bug found+fixed (see below) |

## What the repaired model/oracle found on the CURRENT (round-1) fix

With the per-inode model and the aged-ack oracle, on the unmodified
round-1 binary (seed 1234, 30 cuts, 100 ms inter-write):

* **Convergence + acked-write oracle: PASS on all 30 cuts** —
  310 aged-ack checks total, 0 lost/partial statements, all-3-node
  row sets byte-identical. The reviewer's cut-24 "19 aged acks lost"
  does not reproduce under the corrected model: it was the F2 model
  discarding fsynced WAL frames (plus, in my first fixed-model run,
  the harness's own premature-convergence bug below).
* `admin verify-data` run **after** clean stop post-catch-up: rc=0 on
  all 90 node checks — but that placement masks F3 (rows re-applied
  by then). The reviewer's mid-heal placement (rc=1, 23/90) is the
  honest F3 shape; it is covered by the F3 unit tests and fixed in
  product code (below), not by this harness placement. Stated plainly
  so the harness number is not over-read.

### Harness bug found during round 2 (premature convergence)

My first fixed-model run (seed 1234) reported converged-0-rows at
several cuts. Manual boot of the same reconstruction converged to
the full row set seconds later: right after the heal all nodes agree
on the healed prefix (0 rows) *before* the re-elected leader's SM
re-applies committed entries. Row-equality alone therefore declares
convergence on a transient state. `converged_rows` now also requires
every node applied==commit==last_log under exactly one leader,
stable across 3 polls. (Round-1's 100/100 used the weaker check; the
round-2 matrix below uses the strict one. A status-parsing bug in my
first strict version — `SHOW esuyo_status` returns one newline blob —
was caught by direct test against a live cluster; that test is the
negative control for the convergence predicate.)

## F3/F4 product changes

* `src/partition.rs`: `HEAL_PROOF_FILE` (`.healproof`) marker
  read/write (`read_heal_proof`/`write_heal_proof`, atomic unique
  staging + fsync + rename + dir fsync, merge keeping highest
  floor); `wal_append_behind_issues` takes the marker map and skips
  appends with `seq > floor` **only** for marked partitions —
  at/below-floor appends are still checked in full, and an absent
  marker preserves the original check exactly. The marker lives
  in `wal/` (read falls back to the early root location): the
  `raft_cluster` byte-identical-tree tests walk everything except
  `wal/` and `.snapshots`, so a root marker failed 4–5 of them;
  segment purges delete only `*.seg`, and a snapshot install
  resets `wal/` — harmless, as the post-install WAL holds only
  post-snapshot records.
* `src/repl/apply.rs` (`heal_excess_rows_beyond_log`): two-pass —
  measure all proven partitions, publish the marker for every
  planned cut **before** any truncation (marker failure vetoes
  cuts), then cut and rewrite each cut partition's `.checksums`
  sidecar from the truncated bytes. A partition already at/below
  proof but carrying a pre-existing marker gets its sidecar
  rewritten too — the crash-during-heal completion path, making
  every kill phase (pre-marker / post-marker / between-columns /
  pre-sidecar) converge on the next startup. The sidecar rewrite
  fires **only if a sidecar already exists**: an absent sidecar
  verifies clean as Unverified (`ShorterThanRecorded` is what
  makes `is_clean()` false), and heal-only creation broke the
  same byte-identical-tree tests (2 failures:
  `raft_node_reapplies_copy_over_newer_data`,
  `raft_nodes_restart_after_copy_and_recreate`) — the healed node
  was the only one carrying `.checksums` for that partition.

## Matrix numbers (fixed binary)

All runs: strict convergence (byte-identical rows + applied ==
commit == last_log under one leader, 3 stable polls), aged-ack
oracle active, verify-data rc checked post-stop (see F3 caveat
above — mid-heal shape is covered by unit tests).

| run | cuts | aged-ack checks | failures |
|---|---|---|---|
| seed 1 | 30 | 310 | 0 |
| seed 2 | 30 | 310 | 0 |
| seed 3 | 30 | 310 | 0 |
| seed 4 | 30 | 311 | 0 |
| seed 5 | 30 | 311 | 0 |
| seed 1234 | 30 | 311 | 0 |
| double-cut (seed 1234) | 10×2 phases | 275 | 0 |
| two-node cut 1,2 (seed 1234) | 30 | 311 | 0 |
| nonmonotonic (seed 1234) | 30 | 311 | 0 |
| snapshot-mode (seed 1234) | 8 | 53,505 | 0 |
| snapshot-mode rerun `snap2` (evidence inspection) | 8 | 54,392 | 0 |

Binary note: the matrix above ran on the first F3 binary (marker
at the data root, unconditional sidecar rewrite). The two
placement fixes it forced (marker into `wal/`, conditional
sidecar rewrite) touch only heal/verify paths; seed 1234×30 was
rerun on the final binary (below), the 5 filtered `--lib` unit
tests (incl. the new absent-sidecar phase) pass on final code,
and the server suites run on final code.

Snapshot evidence (snap2 work dir, laptop
`/dev/shm/powerloss3-runs/snap2`): all three originals'
`raft_meta.json` show `snapshot = {term 1, index 9999}` and
`purged = 9899` — snapshot build + log purge windows exercised.
But `snapshot_installed` is `null` on all three and no
snapshot/install line appears in any log (the install path in
`src/repl/raft.rs` writes no log line; it sets
`snapshot_installed = purged`). Recon-node metas are deleted per
phase, so **snapshot install is not proven exercised** by these
runs; stated plainly rather than inferred from "0 failures".

## Final-binary seed-1234 rerun

Seed 1234 × 30 cuts on the final binary (wal/ marker +
conditional sidecar): rc=0, **311 aged-ack checks, 0 failures**
(`harness-final1234.log`, laptop). The 5 filtered `--lib` unit
tests pass on final code (5 passed, 0 failed, 630 filtered).

## Speed A/B vs pristine main (laptop, `~/bench/run/quiet`)

Pristine main = laptop copy with the round-1 and round-2 patches
reverse-applied (`git apply -R` both), release-built separately;
grep confirms zero heal/vote/marker symbols. Alternating pairs,
medians of `seconds`:

| workload | runs | main median | fixed median | Δ |
|---|---|---|---|---|
| 3-node raft INSERT 20k | 7 alt | 12.917 s | 12.948 s | +0.2% |
| repl=1 INSERT 20k | 5 alt | 8.840 s | 8.899 s | +0.7% |
| standalone COPY 10M rows | 12 alt (2 batches) | 5.583 s | 5.616 s | +0.6% |
| startup 2000 partitions ×3 tables | 3 alt | 0.235 s | 0.235 s | 0.0% |
| startup-heal (cut-9 recon boot) | 3 alt | 0.085 s | 0.085 s | 0.0% |

Statement workloads all run ≥5 s per measurement. Startup/heal
boots are sub-second by construction (time to listening); the
≥5 s floor cannot apply — medians are identical at millisecond
resolution, and neither path is a statement path.

COPY caveat, with its control: the first 10M batch (5 pairs)
showed +6.2% median (new slower in 3/5 pairs). The immediate
control rerun (7 pairs, same binaries/machine) reversed the
sign: new median −3.2%, new faster in 6/7 pairs. Pooled (12
pairs): +0.6%, new faster in 8/12 pairs. Within-batch spread
reaches ±10% on this shared laptop, so the first batch is
noise, not a regression; no COPY-path code changed (heal and
marker only). Both batches are kept in the raw files.

An earlier COPY attempt (200k rows, ~0.11 s/run) was below the
≥5 s floor and is discarded. An earlier startup attempt lost
its first main pair (stderr discarded with the chain); the
table uses the clean rerun. Raw lines: `timing-r2.jsonl`,
`timing-r2b.jsonl`, `timing-copyctl.jsonl` (laptop
`~/bench/wt-fix-powerloss3/`).

## Gates (server)

Final code, suite slots held for the full runs, test executables
deleted after every run:

* `cargo fmt --check`: rc=0.
* `cargo clippy --all-targets -- -D warnings`: rc=0.
* Targeted ×3 (`raft_cluster`, `repl_apply`, `repl_wal`,
  `snapshot_two_phase`, `delete_crash`, `transactions_repl`):
  rc=0 ×3. Each run: 6 binaries, **151 passed / 0 failed /
  3 ignored** (raft_cluster 65 passed / 3 ignored per run).
* Full suite (`cargo test --all-features --no-fail-fast`) runs 1
  and 2: rc=0 ×2, each **193 binaries, 2,369 passed / 0 failed /
  25 ignored**.

Server logs: `~/bench/wt-fix-powerloss3/srv-{fmt,clippy}-r2c.*`,
`srv-targeted-r2-{1,2,3}.log`, `srv-full-r2-{1,2}.log`.

## What I did NOT do

* No SIGKILL fault-injection harness for crash-during-heal phases;
  F4 evidence is simulated phases in unit tests (marker-only,
  between-columns, all-cut-stale-sidecar), not kills of a live
  healing process.
* Snapshot-mode runs do not prove snapshot *install* windows
  (see evidence note above); build/purge windows are proven.
* Double-cut phase 2 reconstructs from the same traces (a true
  second power loss mid-recon would need a live second cut);
  no mid-heal `verify-data` placement in the harness (unit tests
  are the F3 evidence; harness placement is post-stop).
* Matrix seeds other than 1234 were not rerun on the final
  (wal-marker/conditional-sidecar) binary; see binary note.
* Flaky/negative controls beyond those listed in the table
  (model self-test old-model failures, marker B/C cases) were
  not separately injected for the timing runs; timing setup
  reuse (`partitions-src`) means the first main startup pair in
  the first attempt was lost and rerun.

## Cleanup

Own processes stopped (laptop build/test chains, server gate
chain — killed once mid-flight to apply the conditional-sidecar
fix, then rerun clean end to end). Deleted: laptop
`/dev/shm/powerloss3-target`, `powerloss3-main-target`,
`powerloss3-main-src`, `powerloss3-runs/*` (incl. `snap2` after
evidence extraction, `partitions-src`, `diag-cut9-*` copies used
by benches), `/dev/shm/diag-cut9-n*`; server target test
executables after every run (scripts do this) and the server
target dir. Kept: logs/jsonl under `~/bench/wt-fix-powerloss3/`
on both machines (laptop) / `~/bench/wt-fix-powerloss3/` (server
gate logs), synced source trees `~/bench/wt-fix-powerloss3/repo`
(laptop) and `~/bench/wt-fix-powerloss3-srv` (server) until the
leader has taken the diff.

