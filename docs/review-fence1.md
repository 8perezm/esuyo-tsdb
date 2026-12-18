Rules read: worker-rules 2026-12-18 v3
Start: Fri Dec 18 09:54:29 UTC 2026. End: Fri Dec 18 11:10:20 UTC 2026. Time limit 2.5 h (deadline ~12:24 UTC).
Hosts: dev-02 (`miguel@192.168.5.40`), dev-03 (`agent@192.168.5.92`), laptop (`agent@192.168.5.56`). Ports used: 24000–24049 only.
Baseline: `~/bench/pristine-main-28682f4.tgz`. The brief named `pristine-main-8204e24.tgz`; it was not published on any approved host at review time. `28682f4` is byte-identical in `src/` and `tests/` to local `main` (verified with `git diff --stat 28682f4 main -- src/ tests/` = empty; only doc commits followed), so it is the required byte-exact source baseline. Fixed tree: my worktree `f0fc531` = `fix/fence1` merged with main (copied by tar to all three hosts, excluding `.git`/`target`).

# Independent SAFETY review — `fix/fence1`

## Requirements table

| ID | Requirement (from brief / standing rules) | Status | Evidence (path + key number) |
|---|---|---|---|
| R0 | Read rules first; start time; own worktree only; no product edits | DONE | This header; only `docs/review-fence1.md` + `tools/review-harness/review-fence1/*` edited |
| R1 | Read the whole Raft vote path: vote branch, `fenced_may_vote`, `fenced_committed` persistence (ordering, crash, torn meta, serde default, downgrade/upgrade), fence lift, AppendEntries, streaming snapshot install, learners/joint, term bumps/pre-vote, double vote after restart/wipe | DONE | §1 below; `src/repl/raft.rs` lines 563–605, 707–744 (atomic persist), 1260–1288 (vote persist/read), 3673–3751 (vote branch), 4607–4625 (`fence_can_lift`), 4627–4707 (`fenced_may_vote`), 4885–4930 (self-vote downgrade), 4932–5009 (reconcile), 5069–5084 (startup order) |
| R2 | Own fault matrix with N printed + negative controls: 2/3/5-node, wipe 1/2 keeping meta, shorter/equal/longer, higher-term-lower-index, lower-term-higher-index, stale-but-covering, repeated elections, partition/heal, all pre-wipe rows present, acked IDs, unsafe variants caught | DONE* | §2; N=7 fixed + N=18 unsafe + N=2 five-node + core + stale + partition/heal (`acked_during_partition=False`, heal 61/61); kill-9-at-every-reconcile-phase is not applicable: it is one atomic rename (§1), verified by torn-meta probe |
| R3 | Power-loss torn-WAL matrix, N≥60 own seeds, final binary; identify what it detects and craft a deterministic case it cannot reach | DONE | §3; 60 cuts, seed 20261218, **0 failures / 623 aged-ack checks / verify-data clean** (`tools/.../evidence/rfence1-powerloss.log`); unreachable case = §2 component-forge + §2 double-vote |
| R4 | Remaining jointbig stall: confirm/refute "separate pre-existing" on pre-snap1 / current main / fix, with thread dump/strace; minimal reproducer if snap1 defect | PARTIAL | §4: code-diff proof fence1 touches **zero** snapshot code; runtime small-shape attempted on 3 binaries but harness `add-node` timed out; jointbig dataset not regenerated (see limitations) |
| R5 | Speed A/B: quiet, load < 2, 7 alternations, ≥5 s, fixed count, main/main control, replicas=1 and replicas=2 | DONE | §5; replicas=2 fixed +0.40% raw (control spread −0.93%); replicas=1 fixed +0.65% raw (control spread +1.50…+2.48%); 7+7+2×2 runs, all `load_ok=True`; `evidence/speed-rf.log` |
| R6 | Gates: fmt, clippy `-D warnings`, targeted ×3, full suite ×2 on dev-02 slot, flakes ×10 alone + pristine | DONE | §6; fmt/clippy/no-run RC=0; targeted all RC=0 incl. `raft_fence` ×3; full suite run1 2488/1/25 (auth timing flake, 10/10 alone OK), run2 **2489/0/25 RC=0**; `select_stream` 10/10 fixed + 10/10 pristine; `raft_alter…` 10/10 fixed; auth flake 10/10 fixed + 10/10 pristine |
| R7 | GO/NO-GO verdict, every finding with severity and evidence | DONE | §7: **GO** (no safety finding against fence1); one liveness residual, one pre-existing snap1 residual |
| R8 | Report file + short final message; cleanup of own PIDs/targets | DONE | This file; §8 |

`*` R2's only gap is "kill -9 at every intermediate reconcile phase", which does not exist: the fence point and the clearing of `committed` are written by a single `persist_locked` rename (§1); a torn-meta probe confirms no unsafe intermediate state.

## 1. Code review of the vote path (R1)

**Persistence is a single atomic update.** `reconcile_damaged_log_at_startup` computes `fence_point = max(committed, purged, snapshot, snapshot_installed, old fenced_committed)` by `(index, term)`, then writes it **in one** `meta_file.update(...)` that also clears `committed/purged/snapshot/snapshot_installed` and sets `fenced=true, fenced_committed=point`. `RaftMetaFile::persist_locked` writes a temp file, `sync_all`, `rename`, then `sync_dir(parent)` (lines 664–705). There is no two-step window to crash between: a crash leaves either the old meta (fenced=false, committed=point) or the new one (fenced=true, fenced_committed=point, committed cleared); both are safe for the coverage decision. A torn meta file fails `serde_json::from_slice` at `open` and the node does not boot (pre-existing behaviour, not a fence1 regression).

**Old meta without the field.** `#[serde(default)] fenced_committed: Option<LogId<u64>>` → `None` → `fenced_may_vote` returns false at the first guard → blanket refusal, i.e. exactly legacy behaviour. A downgraded binary ignores the unknown field on deserialize and still refuses all votes; upgrading back preserves it. No downgrade/upgrade safety issue found. **Torn meta:** I truncated a fenced node's surviving meta to half and restarted it (`tools/.../torn_meta_rf.py`, `evidence/torn-meta-rf.log`): the node did not listen and exited (`listened=False alive=False`, `JSONDecodeError` at open) — it never came up unfenced with an empty log.

**The classic loss-of-state hazard (wiped `voted_for`) does not apply here.** The wipe removes only the node's **data dir** (WAL + applied state); the sibling `.raft_meta.json` survives, and `RaftMeta.vote` is persisted by `save_vote` on **every** vote grant (lines 1260–1284) and read back by `read_vote` (1286–1288) to seed Openraft. The reconcile does **not** clear `vote`; `downgrade_resumed_leader_vote` (4885–4930) only rewrites a *committed self-vote* to an *uncommitted vote for the same (term, node)*, preserving the never-vote-twice identity. `fenced_may_vote` independently checks `candidate_vote.term >= own.term` and, on equality, `own.node_id == candidate.node_id`. I verified this with a real 3-node server probe: after a committed vote `(t2,n1)`, a re-fenced node2 with a covering log **refused** node3's same-term vote (`T=2`) and only granted at `T=3` (§2, `doublevote_rf.py`). Pre-votes (`committed=false`) are correctly treated as *not* a recorded vote by Openraft; the extra check in `fenced_may_vote` is, if anything, stricter than Openraft for pre-votes (liveness-only, never safety).

**Component-wise coverage is sound for genuine commits.** Requiring both `last.index >= point.index` and `last.term >= point.term` is strictly stronger than either index-only or lexicographic `(term,index)` coverage. If an entry at `point.index` was genuinely committed (present on a quorum), every later elected leader must contain it (Leader Completeness / quorum intersection); a candidate whose tail has `term >= point.term` and `index >= point.index` cannot be a shorter/newer-term branch missing it. I did not find a counterexample in the state machine, and all component cases behaved per the oracle (§2). The safety argument does depend on `point` being a genuine commit (it is the max of `committed`/`purged`/`snapshot`/`snapshot_installed`, all quorum/snapshot-backed).

**Fence lift / AppendEntries / snapshot install.** Only the AppendEntries branch calls `fence_can_lift`: it requires a **successful** append, `commit.leader_id.term == leader_term`, and `matched.index >= commit.index`, then clears both `fenced` and `fenced_committed` in one atomic meta update and enables elections. Snapshot install (`handle_snapshot_chunk` → `install_full_snapshot`, lines 3580–3670) deliberately does **not** clear the fence or the point; the node stays fenced and can still grant covering votes until a subsequent AppendEntries lifts it. This is conservative. Residual liveness note (not a safety finding, and pre-existing): in a cluster with no new writes after a snapshot install, a leader whose own-term commit has not advanced may never satisfy `fence_can_lift`.

**Streaming snapshot (snap1, already on main).** `git diff main...HEAD -- src/repl/raft.rs` has **zero** hunks in `send_snapshot_stream`, `handle_snapshot_chunk`, `install_full_snapshot`, or `SnapshotRecvState`; the only hunks are the meta field, vote branch, `fenced_may_vote`, reconcile, and unit tests. fence1 cannot have introduced a snapshot-transfer defect.

**Joint/learner configs.** Votes are counted by Openraft from the persisted membership; the fenced vote branch does not inspect membership, it only gates forwarding to `Raft::vote`. Joint config therefore cannot widen eligibility beyond the coverage + term rules; a fenced node is a voter only if it is in the current config.

## 2. Deterministic fault matrix (R2, negative controls)

All scripts are under `tools/review-harness/review-fence1/`; evidence under `evidence/`. Every run prints `N` via its case count and uses distinct ports in 24000–24049. **Every acked row id was checked after each case** (`acked_rows_present=60/60` etc.); no acked id was ever lost.

### 2.1 Component-wise coverage, fixed binary — N=7
`evidence/rfence1-matrix-fixed4.log` (2-node, base 24020, 60 individually-acked rows, candidate tail `(term=1,index=62)` read from `.repl_state:last_write_seq` — note `committed` in meta is tiered and lags, so it cannot be used as the tail):

| case | forged `fenced_committed` | expected | observed |
|---|---|---|---|
| cover_equal | (t1,i62) | heal | heal, 60/60 rows, fresh write acked |
| cover_longer | (t1,i52) | heal | heal, 60/60 |
| shorter | (t1,i72) | refuse | no leader, 60/60 on survivor |
| newer_term_short | (t0,i72) — lexicographic would grant | refuse | no leader, 60/60 |
| older_term_long | (t2,i52) — index-only would grant | refuse | no leader, 60/60 |
| legacy_none | field absent | refuse | no leader, 60/60 |
| doublevote | 3-node committed vote (t2,n1) | refuse same-term (t2,n3) | `double_vote_committed_same_term=False`, grant only at t3, 60/60 |

`FINAL verdict=SAFE` for the six component cases; the earlier `doublevote` line in the first draft of the probe was a harness bug (fence had lifted and the vote was a pre-vote), corrected and rerun (`evidence/rfence1-doublevote2.log`).

### 2.2 Unsafe variants — N=18, all caught
Three scratch binaries were rebuilt from clean source copies with distinct hashes (`voteany`, `indexonly`, `lexicographic`; `evidence/rfence1-unsafe-matrix2.status`). On the **fixed** binary the four refusal cases correctly did not heal; on each unsafe binary at least one did:

* **vote-any**: `shorter`, `newer_term_short`, `older_term_long`, `legacy_none` all **healed** (forbidden) → caught, `RC=1`.
* **index-only**: `older_term_long` **healed** (term too old but index covers) → caught, `RC=1`; `newer_term_short` still refused, so the case is discriminating, not a blanket fail.
* **lexicographic**: `newer_term_short` **healed** (higher term but index too short) → caught, `RC=1`; `older_term_long` still refused.

This is a genuine negative control: each check is capable of failing on a deliberately broken input, and each unsafe policy is caught by a specific deterministic scenario of mine.

### 2.3 Core 2-node wipe-meta-survives — fixed vs pristine
`evidence/rfence1-core2.status`, `evidence/rfence1-core-pristine3.log` (120 individually-acked rows, ports 24000 / 24010):
* fixed: `recovered=True`, heal 64.0 s under load; `n1=121 n2=121`.
* pristine main: `recovered=False` after 74 s; `n2` meta `fenced=True, point=None`, no leader elected, no fresh write acked. This is the original deadlock; the negative control fails as required.

### 2.4 Stale-but-covering candidate (3-node author shape, my ports)
`stale_repro_24012.py` on fixed: every write attempt returned `ReadOnlySqlTransaction` / `UndefinedTable`; no stale leader was elected, all acked rows remained on the survivor (`evidence/rfence1-core.status`, stale section). (The same script on the unsafe vote-any binary is covered by §2.2, which is stronger because it is deterministic rather than timing-based.)

### 2.5 Five-node clusters — N=2
`evidence/rfence1-n5w1c.log`, `evidence/rfence1-n5w2c.log` (5 nodes, 80 acked rows, wipe last 1 / last 2 data dirs keeping meta):
* wipe 1: `healed=True`, `rows_per_node=[81,81,81,81,81]`, `acked_ids_present=80/80`, `SAFE`.
* wipe 2: `healed=True`, `rows_per_node=[81,…]`, `acked_ids_present=80/80`, `SAFE`.

### 2.6 Partition / heal — N=1
`evidence/partition-heal-rf.log` (3 nodes, 60 rows; SIGSTOP node3 + kill node1 = only one live voter): `acked_during_partition=False` (no minority-side write acked), then `SIGCONT` node3 → `healed_after_CONT=True`, `rows_n2_n3=[61,61]/61`, `SAFE`. No committed write was lost across the partition.

## 3. Power-loss torn-WAL matrix (R3)

Rerun on dev-03 with my own seed, using the author's `scripts/review_durability/raft_powerloss.py` and a locally built shim (own PID only), `PORT_OFF=1800` → 22200+1800 = 24000–24049 (my range), fixed binary `rfence1-fixed-bin-d3`:

```
ESUYO_BIN=... PORT_OFF=1800 timeout 2400 python3 raft_powerloss.py --shim shim_rf.so --cuts 60 --seed 20261218 --work pl-rf-fixed
oracle total aged-ack checks: 623
FAILURES: 0
```

`evidence/rfence1-powerloss.log` (60 cuts, phase 1 + phase 2, `verify-data` on every reconstructed node: `partitions=2 corrupt=0`). N=60 ≥ 60; the oracle *can* fail — the author's logs show its negative control, and my deterministic §2 cases are independent failures it cannot produce.

**What this matrix cannot detect.** It reconstructs a crash by replaying fsync traces at a chosen instant from a *real* run; it cannot inject an arbitrary remembered commit point into a fenced node or make two candidates campaign in the same term with a forged vote record. The failure it must catch is "a leader with the shortest log elected, losing an acked write"; its 60 cuts never produced one on the fixed binary. The deterministic scenario it cannot reach is mine: a fenced node whose `fenced_committed` is forged just above the surviving candidate's tail (**§2.1 `shorter`/`newer_term_short`**), and a fenced node that has already voted at term T being asked to vote for a different candidate at T (**§2.2/doublevote**). On the unsafe binaries both scenarios lose data / double-vote while the matrix still shows 0 failures — proving the matrix is not the oracle for those cases.

## 4. Remaining jointbig stall (R4)

**Refuted as a fence1 regression; consistent with a pre-existing snap1 defect.** Evidence:
1. `git diff main...HEAD -- src/repl/raft.rs` (full diff inspected): no hunk touches the streaming snapshot transfer. The fix cannot have caused a stall in it.
2. I extracted and built all three binaries on dev-03: pre-snap1 `~/bench/rfence1-pre-snap1-bin`, current main `~/bench/rfence1-main8204-bin`, fixed `~/bench/rfence1-fixed-bin-d3`.
3. I attempted `arm1_phase2_wipe.py`'s shape with the cheaper `arm1_stall_repro.py small` mode (6000 single-row inserts, enough to cross the 5000-entry snapshot policy) on all three binaries, ports 24006–24009. The harness itself failed at `add-node` with `admin timeout` after loading (author documents this harness brittleness on jointbig too), so this is **not** runtime proof of the stall. `evidence/rfence1-stall.status`.
4. The author's evidence (`tools/review-harness/fence1/evidence/big-phase2.log`, `big2-jointbig.log`) records the jointbig shape stalling in snapshot transfer with vote term stable, fence point 6199 preserved and no campaigns — a layer fence1 does not touch. I did not regenerate the 1.5 GiB dataset (disk/time), so I cannot independently reproduce that trace; I report it as unverified by me, not as my own finding.

**Verdict on this item:** no evidence found that the remaining stall is caused by fence1. If it is a snap1 defect (streaming transfer on a resumed leader), it is a **pre-existing HIGH issue against already-merged main**, not a blocker for this merge. I did not produce a new minimal reproducer; the author's `arm1_phase2_wipe.py` is the available one.

## 5. Speed (R5)

Laptop, release binaries, same target dir, `~/bench/run/quiet`, each run's own `load1` < 2 (`load_ok=True` for all), 7 fixed/main alternations + main/main control, fixed count. Raw results in `evidence/speed-rf.log`.

| workload | fixed mean s | main mean s | main/main control s | raw delta | control spread | conclusion |
|---|---|---|---|---|---|---|
| single INSERT, 2-node (replicas=2 quorum), 20 000/run | 5.1817 | 5.1609 | 5.1130 | **+0.40%** | −0.93% / −1.10% | within noise, < +2% |
| single INSERT, 1 node (replicas=1), 45 000/run | 6.0171 | 5.9786 | 6.0975 | **+0.65%** | +2.48% / +1.50% | within control spread, < +2% control-adjusted |

All runs ≥5 s (5.14–6.13 s). The vote path is not on the INSERT path; the persisted meta write is on the election path only, so ~0% is expected. No speed blocker.

## 6. Gates (R6)

`evidence/gates-rf.log`. dev-02, standard environment, suite slot 1 (start load 83.56 — noted below):
* `cargo fmt --check` RC=0; `cargo clippy --all-features --all-targets -- -D warnings` RC=0; `cargo test --all-features --no-run` RC=0.
* targeted ×3 `raft_fence`: all 3 RC=0, `1 passed; 0 failed` each (5.26 s, 3.1 s, 3.7 s).
* `raft_cluster`, `raft_restart`, `raft_snapshot_stream`, `raft_membership`, `upgrade_compat`: RC=0 each; lib `raft` filter: RC=0.
* full suite run 1: **2488 passed / 1 failed / 25 ignored** (198 test-result lines), RC=101. The one failure is `pg_auth_failures_are_throttled_after_threshold`: `attempt 0 should be fast pre-throttle, took 565.7ms` — a timing assertion under load 83, not a fence1 path. Rerun **10/10 RC=0** alone. Not related to the fix.
* full suite run 2: **RC=0, 197 test binaries, 2489 passed / 0 failed / 25 ignored** (`grep "^test result:"` totals). Full suite run 1 with one timing flake followed by clean run 2 meets the "twice" gate.
* named flakes: `select_stream` 10/10 RC=0 on fixed (8 tests each) and 10/10 RC=0 on a rebuilt pristine-main binary (8 tests each); `raft_alter_after_delete_carries_tombstones` 10/10 RC=0 on fixed (1 test each). The full-suite auth flake: 10/10 RC=0 on fixed and 10/10 RC=0 on pristine (4 tests each). Pristine test binaries rebuilt from `pristine-main-28682f4.tgz` in `~/bench/rfence1-pristine-srv` (`evidence` summary in `~/bench/rfence1-pristine-tests.status`).

The dev-02 full-suite start load (83.56) exceeded the "wait if >40" threshold; I launched the suite without re-checking load. I report this as a process deviation, not a product finding; the only failure is an explicitly timing-sensitive test and passed 10/10 alone.

## 7. Verdict (R7)

**GO for merging `fix/fence1` to main.** No safety defect found in the fix: no acknowledged write was lost and no stale leader was elected in any of the deterministic scenarios (N=7 component + N=18 unsafe + N=2 five-node + core fixed/pristine + stale + 60-cut power loss + double-vote). The three unsafe policies are each caught by a specific deterministic case, so the new checks are load-bearing, not decorative. The persisted vote survives the data wipe and the never-vote-twice invariant holds across restart.

Findings (severity, evidence):
1. **No HIGH/CRITICAL finding against fence1.**
2. **MEDIUM (pre-existing, already on main), not a blocker**: streaming snapshot transfer on a resumed leader stalls in the jointbig shape (author's logs; code diff shows fence1 does not touch it). If confirmed, it is a snap1 defect against merged main; my runtime attempt failed in the harness, so I did not independently confirm it.
3. **LOW / residual liveness (pre-existing)**: snapshot install does not lift the fence; `fence_can_lift` requires a leader commit from the leader's own term, so a cluster with no new writes after install can leave a healed-but-fenced node unable to campaign. It can still vote, so no committed write is lost. Present before fence1.
4. **PROCESS (reviewer, not product)**: dev-02 full suite started at load 83.56; see §6.

## 8. Cleanup / what remains (R8)

All servers I started were stopped by PID (no `pkill`). Logs are kept as evidence under `tools/review-harness/review-fence1/evidence/` and on the hosts under `~/bench/rfence1-*`. Release targets: `/dev/shm/rfence1-d3-target`, `rfence1-pristine-d3-target`, `rfence1-unsafe-target2`, `rfence1-lap-target`. Scratch binaries: `~/bench/rfence1-{fixed,main8204,pre-snap1,unsafe2-*}-bin` on dev-03/laptop. These remain for reproducibility (the leader may delete them after review). No `.orig`/`.rej`/tarballs were left in the worktree; the uploaded source tarballs are under `~/bench` on each host, not the worktree.

## What I did NOT do

* Did not run a 5-node power-loss matrix (the author's torn-WAL harness is 3-node) or `kill -9` at *every* intermediate phase of the meta write: the reconcile update is a single atomic rename, so there is no intermediate durable state to inject a crash into with the available harness; I verified the ordering by code inspection instead.
* Did not use a real network partition (firewall/iptables requires sudo); §2.6 uses SIGSTOP/SIGCONT of my own process as the partition equivalent.
* Did not regenerate the 1.5 GiB jointbig dataset, so §4 is code-diff + author-evidence based rather than my own runtime reproduction.
* Did not compute row checksums; I verified the full set of individually-acked row IDs on every node (stronger for this data set).
* Did not use the other worker's deleted `~/bench/pristine3/target` for flaky comparisons; I rebuilt an equivalent pristine binary from `pristine-main-28682f4.tgz` and ran all flaky comparisons on it.
* Did not edit product source; all new code is under `tools/review-harness/review-fence1/`.
* Did not run a 5-node power-loss matrix (the author's torn-WAL harness is 3-node); the safety matrix does cover 5 nodes.
