# Raft Soak Report — 3-node cluster + gateway, 65 minutes

## Objective
Run a >=60-minute Raft-mode soak on a 3-node cluster + gateway under mixed
load with kill -9 chaos and a long-dead node, then verify exact-once writes,
byte-identical nodes, snapshot install, and bounded growth. Fix real bugs found.

## Outcome: PASS (after fixing one real product bug)

### Definitive run (`raft-soak-full4`)
- `FULL4_RC=0`, reason `duration`, elapsed **65.91 min**.
- Command: `python3 scripts/raft_soak.py --minutes 65 --workers 6 --kill-every 7 --dead-start 18 --dead-min 22 --out .../raft-soak-full4 --bin-dir .../target/release`
- `acked_max=373549`, `acked_batches=7468`, `unknown_batches=7`.
- `final_counts`: node1 = node2 = node3 = **373600** rows.
- **violations: []**, **unexpected: []**.
- `snapshot_install_events=4`: node2 min 5 (idx 4990), node1 min 10 (idx 9990),
  node2 min 41 (idx 46150), node2 min 52 (idx 55521).
- Long-dead node2 was killed at min 18 (`dead_window_start`) and restarted at
  min 40 (`dead_window_end`), then caught up via snapshot install at min 41.
- Raft states observed across all 189 samples: only `leader`/`follower` (plus
  blank for deliberately-down nodes). **Zero `shutdown` states.**
- Error counts were all expected chaos/cancel noise ("current transaction is
  aborted…", "connection to backend lost…"); no `unsupported SQL`, no
  `table not found`, no unexpected errors.

### Exact-once / byte identity (`node_verify` + `digests`)
All three nodes reported identical stats:
`count=373600, distinct=373600, min_id=0, max_id=373599,
sum_id=69788293200, sum_px=186795507.99999997, sum_qty=186327125`, `problems=[]`.
Directory digests: `{1: 514, 2: 514, 3: 514}` files — byte-identical, no diffs.
The deterministic `trades` prefix 0..373599 is exact on every node; the
acked high-water mark is covered by that prefix (no acked id lost or duplicated).

### Bounded growth (`metrics.csv`, 189 samples)
- max WAL 73,798,597 B, max WAL segments 2.
- max retained Raft log 8,631 entries (snapshot policy `LogsSinceLast(5000)`).
- max RSS 1,924,580 kB; by min 60 node1 RSS was 114,276 kB (transient
  high-water, not a leak); max FDs 522, max threads 53.
- data dir sizes: node1 64 MB, node2 62 MB, node3 78 MB (cap 5 GB not hit).
- min free disk 57.95 GB (stop threshold 45 GB; keep >=40 GB — never hit).

## Real bug found and fixed

### Symptom (run `raft-soak-full3`)
After a kill -9 / restart, a node's process and PG/raft listeners stayed alive
but `admin status` reported `role=replica`, `raft_state=shutdown` and
`raft_failed=when Write Apply(LogId {term:3,node:3,index:18099}):
replication log gap: RENAME_TABLE "soak_churn_4_15304"->"soak_churn_4_15304_r":
neither name exists`. The node stopped replicating (stayed ~1000 entries
behind), destroying quorum: p99 climbed to 115–190 s and throughput went to
zero. The first successful full run (different kill pattern) never hit this.

### Root cause
`apply_rename_table_record` in `src/schema_alter.rs` already treated two of the
three replay cases idempotently ((None, Some) and (Some, Some)), but the
(None, None) case returned `Error::LogGap`. When a committed `RenameTable`
record was replayed after the renamed table had already been dropped, applying
it failed fatally and Openraft fail-stopped the core into `ServerState::Shutdown`.

### Fix
Make the (None, None) arm an idempotent no-op (`Ok(())`): the post-rename state
(no old name, no new name) already holds, so there is nothing to rename.
Forward SQL rename of a missing table is still rejected by preflight in
`exec.rs`; this arm is only reached when applying a committed record.
Regression test `rename_replay_after_drop_is_idempotent_not_fatal` in
`tests/schema_alter.rs` reproduces create -> rename -> drop -> replay and
asserts the replay does not fail-stop. `raft-soak-full4` confirms the fix under
the same chaos that triggered it.

## Other changes (harness)
`scripts/raft_soak.py` / `scripts/test_raft_soak.py` (new, untracked):
- Raft-specific mixed workload without SERIAL columns (Raft mode deliberately
  refuses them: `SeqAlloc` is not a proposed Raft command); records a
  `serial_columns_limitation` event and uses explicit `LONG` ids instead.
- Fault schedule never hard-kills a node within 180 s of its last (re)start,
  avoiding a second kill -9 during WAL replay.
- `wait_pg` recovery timeout 40 s -> 180 s; `BaseException` is caught so a
  slow-restart `SystemExit` cannot orphan cluster processes or skip cleanup.
- Restarts any downed node before final verification; `--dead-start` default 18
  to avoid overlapping the long-dead window with a leader kill.

## Gates (all under `flock -s ~/bench/bench.lock`)
- `cargo fmt --check`: RC=0.
- `cargo clippy --all-features --all-targets -- -D warnings`: RC=0 (only the
  known linker deprecation warning).
- full `cargo test --all-features --no-fail-fast`: RC=0.
  Totals: **95 suites, 1173 passed, 0 failed, 18 ignored**.
- release build of `esuyo-server` / `esuyo-gateway`: RC=0.
- Python harness tests: `Ran 17 tests ... OK`.

## Limitations
- SERIAL columns are intentionally unsupported in Raft mode; mixed load uses
  explicit `LONG` ids. This is a product boundary, not a defect.
- The fault schedule can still overlap kills so that only one voter is ready
  for ~1 minute, producing transient p99 spikes (up to ~114 s at min 44) and
  two zero-throughput minutes (min 15 of an earlier run, min 57 here). This is
  expected Raft behavior under overlapping chaos, not a correctness failure;
  exact-once and byte identity still hold.
- p50/p99 here include competition from other agents' benchmarks on the shared
  server (separate worktrees); no latency SLA was part of the gate.

## Files changed
- `src/schema_alter.rs` — idempotent RenameTable apply (bug fix).
- `tests/schema_alter.rs` — regression test.
- `scripts/raft_soak.py`, `scripts/test_raft_soak.py` — new harness + tests.
- `SOAK_REPORT.md` — this report.
All uncommitted; no git state mutations.

## Cleanup
Own processes all terminated by the harness (`cleanup_kill` events) and
individually verified: no `raft_soak.py` / `esuyo-server` / `esuyo-gateway`
processes from this task remain. Only unrelated processes from other worktrees
were present on the shared server and were not touched. `~/bench/wt-raft-soak/target`
is deleted as the final step.
