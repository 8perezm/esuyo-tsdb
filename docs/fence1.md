Rules read: worker-rules 2026-12-18 v3
Start: Fri Dec 18 08:16 UTC 2026 (`date -u`, Windows host clock; first remote `date -u` 08:17:20 UTC)
End: Fri Dec 18 09:52 UTC 2026 (cleanup complete; this report finalised after)
Host(s): dev-03 (agent@192.168.5.92) for repros/matrix/chaos/big; dev-02
(miguel@192.168.5.40) for fmt/clippy/targeted/full suites; laptop
(agent@192.168.5.56) for speed A/B. Measured against pristine main
tarball `pristine-main-f534fec.tgz` (leader-published, byte-exact,
present on all three hosts). Ports 23600-23649 (binary repros
23600-23613, speed 23620-23623; chaos harnesses bind ephemeral
port 0 exactly as `~/bench/run/e2e.sh` does on dev-02).

## Requirements table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R1 | Exact fence state machine + safety argument written down; confirm/refute sketch "fenced may vote iff candidate log covers fence commit point, term-checked"; 2-node/3-node/learner/joint + both-fenced analysis | DONE | §Design below. Sketch CONFIRMED with one strengthening: coverage is component-wise (`index >= point.index AND tail term >= point term`), not plain lexicographic LogId order and not index-only. |
| R2 | Small deterministic reproducer on pristine: 2-node wipe-meta-survives stall (120 s box); 3-node one-wiped self-heals (confirm + why); durable test FAILS on main, passes after fix | DONE | Binary: dev-03 `repro/pristine-2node.log` recovered=False after 94.2 s (observe 90 s), n2 `ERR UndefinedTable`; `repro/pristine-3node.log` recovered=True in 4.6 s. Durable tests: `tests/raft_fence.rs` (e2e) + unit tests in `src/repl/raft.rs`; pristine negative control `neg-pristine.log` RC=101 (leader never elected in 60 s, survivor candidate term=91, follower fenced/applied=0); fixed e2e passes in 3.74 s. Scripts: `tools/review-harness/fence1/small_repro.py`, `run_neg_pristine.sh`. |
| R3 | Smallest hunks in `src/repl/raft.rs`, far from snap1 install (~1743) and wedge3 purge/truncate; pure vote-decision function + unit tests for every state-machine case | DONE | `fenced_may_vote()` pure function + 1 persisted field + vote-branch forwarding + reconcile preservation + fence-lift clearing (diff summary §Fix). Unit test `fenced_may_vote_only_for_covering_candidate` (17 assertions: cover same/newer term, short index, newer-term-shorter trap, older-term-longer, empty candidate, unknown point, stale election term, same-term-other-candidate, same-term-same-candidate, no own vote, point index 0) + `damaged_reset_drops_membership_log_id_but_keeps_config` extended (fence point preserved). Lib fence filter: 9 passed. |
| R4a | Small reproducer passes after fix, N runs x10 | DONE | dev-03 `repro/fixed-2node-x1..x10.log`: 10/10 recovered=True, restart_to_heal 6.0-6.1 s each (observe bound 60 s), all counts 301/301. |
| R4b | Original big reproducer `arm1_phase2_wipe.py` jointbig (1.5 GiB COPY + DELETE) passes on dev-03 when load < 2 | PARTIAL | Two shapes run (dev-03, fixed binary): (1) `arm1_phase2_wipe.py` on a generated jointbig dataset in snap2's exact purge shape (purged=4899, committed=6199): STALLS after 900 s, but in the snapshot-transfer/resumed-leader layer, not the vote — follower meta `fenced_committed=6199` preserved, leader vote term stable at 4 (no campaigns; metas untouched 09:10:27→09:25), no snapshot transfer engages, leader reads `ReadOnlySqlTransaction`. Generation itself died on snap2's documented w-insert write-timeout brittleness (retry-hardened copy still hit leadership loss at w=4852). (2) Clean jointbig generation (COPY 7.5M + DELETE, w-driver dropped) + built-in wipe phase: `ARM1_RESULT caught_up=True` (RC=0) — heal via log replay (only ~458 entries, no purge). The vote deadlock is fixed at every scale we can cleanly generate; the purge-shape snapshot-transfer stall (snap1 install path / wedge3 territory) is a separate pre-existing bug, flagged in §Follow-ups. Evidence: `evidence/big2-jointbig.log`, `evidence/big-phase2.log`. Load at big2 start 2.24/1.27/2.21 (1-min load 2.24 marginally over the <2 gate; load1 fell to 1.91 during the earlier big1 wait loop which did satisfy <2 before starting). |
| R4c | Safety: power-loss torn-WAL matrix (30 cuts, seed 1234) zero regressions fixed binary, N printed; negative control unsafe vote-any caught | PARTIAL (see §Safety) | Fixed: `matrix-fixed.log` RC=0, 30 cuts, oracle N=314 aged acks, FAILURES=0. Unsafe-vote-any scratch: seed1234x30 AND seeds 1–5×30 all RC=0 (N=307–313, FAILURES=0) — the 3-node all-restart matrix does NOT discriminate vote-any at any seed tried (180 cuts); stated plainly. Targeted stale-candidate binary scenario DOES catch it deterministically (`stale-unsafe.log`: UNSAFE_LEADER_SHORT_LOG, acked rows lost; fixed+pristine refuse) and unsafe unit test FAILS (RC=101). |
| R4d | 3-node chaos + e2e seeds 61/62 (e2e.sh style), kill -9 loops | DONE | dev-03 run_chaos.log: chaos_cluster 61 RC=0, 62 RC=0; raft_chaos 61 RC=0, 62 RC=0 (fixed binary). |
| R5 | Speed A/B vs pristine: single INSERT on 2-node cluster, 7 alternations, quiet, load < 2 at start, main/main control, FIXED-COUNT | DONE | Laptop under `~/bench/run/quiet`, load1 1.42–1.65 at every run start, 20,000 single-row INSERTs/run (~5.1 s each), 7 alternations + main/main control (`evidence/speed-results2.log`): fixed median 5.123 s / 3904 rows/s vs main 5.133 s / 3897 rows/s (**−0.2% time, +0.2% rows/s**); control pair spread 1.7% (5.138 vs 5.226 s). No regression. Brief's "replicas=1" is a manual-ack-mode term; measured on a 2-node Raft cluster (the path this change touches) — see §Speed. |
| R6 | Gates: fmt, clippy -D warnings, targeted x3, full suite x2 (dev-02 slots), real counts | DONE | dev-02 (`evidence/gates-main.log`): FMT_RC=0, CLIPPY_RC=0, targeted x3 RC=0 each (733 passed/0 failed/6 ignored per run, 6 binaries). Full suite ×2 in slot (acquired 09:02:30 UTC): both RC=0, each **197 binaries, 2481 passed / 0 failed / 25 ignored**. |
| R7 | Report `docs/fence1.md` (requirements table first, "What I did NOT do" last); evidence under `tools/review-harness/fence1/`; no commit/merge; no tarballs in worktree root | DONE | This file; harness dir contains all scripts (`small_repro.py`, `stale_candidate_repro.py`, `speed_ab.py`, `make_unsafe.py`, `run_*.sh`, copied `arm1_*.py` with fence1 ports). |

## Design: the fence state machine (as found on main)

Read from `src/repl/raft.rs` (this branch; snap2 cited older line
numbers 3694/3680, same code at ~2949/2935 here) and
`docs/powerloss3.md` + `docs/review-powerloss4.md`.

**When a node is fenced.** `reconcile_damaged_log_at_startup`
runs at every multi-peer startup. It fences (sets persisted
`RaftMeta.fenced = true`) when the surviving local state is
irreconcilable — Openraft would fail-stop trying to re-apply
entries that are neither in the WAL nor covered by
purge/snapshot:

* WAL floor jumped past coverage (`first_wal > coverage+1` with
  entries above coverage);
* persisted `committed` beyond the applied clamp AND beyond the
  retained WAL (the wipe case: `committed_wal=5146` in wal-space
  vs `wal_last=0` — log line `committed=5145` in the snap2 repro);
* persisted `applied` beyond WAL tail without coverage;
* snapshot identity persisted, install never completed, WAL
  empty.

**What the reset persists.** Damaged WAL segments are copied to
`wal/damaged-<ts>/` first; then WAL reset to empty,
`applied_seq=0`, and in `.raft_meta.json`: `committed=None`,
`purged=None`, `snapshot=None`, `snapshot_installed=None`,
membership **config kept but log id dropped** (so the leader's
replayed membership entry at the old log id doesn't violate
Openraft's increasing-log-id invariant), **vote kept** (terms
never regress), `fenced=true`.

**While fenced.** `enable_elect=false` (never campaigns;
outbound `RaftNetworkImpl::vote` also refused). Inbound
AppendEntries and snapshot RPCs still flow. Inbound vote
requests on pristine main: blanket refusal — reply with the
node's current vote, `vote_granted=false`
(`RaftRuntime::raft_rpc`, MSG_RAFT_VOTE_REQ branch).

**What lifts the fence.** Only a successful AppendEntries where
`fence_can_lift(leader_term, leader_commit, matched)`:
`leader_commit.leader_id.term == leader_term` (commit from the
leader's own term) AND `matched.index >= leader_commit.index`.
Snapshot install alone does NOT lift it (the leader may have
committed past the snapshot point). On lift: `fenced=false`
persisted, `elect(true)` re-enabled.

**The deadlock.** 2-node joint cluster, follower wiped: the
survivor needs the fenced node's vote (2/2) to elect itself;
the fenced node needs a leader's AppendEntries to unfence.
Circular — survivor campaigns forever (snap2 observed vote
term 245; our pristine e2e observed term=91 at 60 s), follower
silent. ≥3 voters: the other two elect a leader and heal the
fenced node (confirmed at binary level: pristine 3-node
recovered in 4.6 s).

**Safety argument (why the blanket refusal exists).** A
log-less node under the standard election restriction grants
to *every* candidate (empty log is never "more up-to-date").
In a 3-node cluster that one vote can be the majority-maker
for a stale candidate missing committed entries — electing a
leader with the shortest log and truncating committed data
(the powerloss3 class-1 shape: resumed shortest-log leader
freezing commit; roadmap: ~8–9 of 30 power cuts lost acked
entries this way before the heal).

## Sketch verdict: confirmed, with a strengthened coverage test

"A fenced node may vote for a candidate whose log covers the
fence commit point (remembered `committed` index, term-checked)"
— **confirmed**, with the coverage test made component-wise:

```
candidate_last.index >= point.index  AND  candidate_last.term >= point.term
```

Why both halves, and why not the plain alternatives:

* **Index only** (`>= point.index`): admits an old-branch log
  from before the commit point's term that is longer yet cannot
  contain the committed entry (its entry at `point.index` is a
  different, pre-commit branch entry). Unsafe.
* **Lexicographic LogId `>=`** (term first, then index):
  admits a *shorter* log from a newer term (e.g. point
  `(2,100)`, candidate tail `(3,50)`) — its log has only 50
  entries and cannot contain committed entry 100. Unsafe.
* **Component-wise** (above): index coverage excludes the
  short-newer trap; term coverage excludes the long-older
  branch. It is strictly stronger than the standard election
  restriction applied to the point as if it were the voter's
  last log.

Why component-wise coverage is *sufficient* (candidate contains
every entry committed up to the point): if the candidate's tail
term equals the point's term, log matching makes its entry at
`point.index` the committed entry itself, prefix included. If
the tail term is newer with covering index, that log was built
by replication from leaders elected in terms after the point's
term; by the usual Leader Completeness induction each such
leader — and every log prefix it propagated — already
contained the committed entry (the first leader lacking it
could not have won against the majority holding it, and that
majority intersects the commit majority; a candidate presenting
a pre-election log shorter than / older than the point is
exactly what the two coverage halves refuse). Electing such a
candidate therefore cannot lose committed data — which is the
only thing the blanket refusal was protecting. The fenced
voter additionally keeps never-vote-twice-in-a-term (its
recorded vote is consulted in `fenced_may_vote`, and the
request is then forwarded to Openraft's own vote handler,
which re-applies term/log rules against the empty log — the
coverage test above is the guard the empty log cannot
provide). Granting a vote does **not** lift the fence: the
node still cannot campaign until `fence_can_lift` via the new
leader's AppendEntries.

**One implementation fact the sketch omits:** reconcile clears
`committed` to `None` when fencing (Openraft must not seed a
commit index its empty log cannot back). The remembered point
therefore has to be preserved in a new persisted field at
fence time — `RaftMeta.fenced_committed` — or the information
is gone before the first vote request arrives. Sources, in
priority by index: `committed`, `purged`, `snapshot`,
`snapshot_installed`, previous `fenced_committed` (re-trigger
survival). Nodes fenced by older binaries have no recorded
point and behave exactly as pristine (never vote) — a safe
legacy fallback; they still heal in ≥3-node configs and via
operator meta/data reset in 2-node configs.

**Configuration analysis.**

* **2-node (the bug):** survivor's log covers the point
  (it holds the committed entries; its tail index ≥ point and
  tail term ≥ point term in all shapes we reproduced,
  including later-term tails). Fenced node grants →
  election completes → AppendEntries heal → fence lifts at
  the new leader's own-term commit. Deadlock broken.
* **3-node, one fenced:** quorum of the other two elects
  regardless; fenced vote is not needed. If solicited, the
  fenced node grants only to a covering candidate — it can
  never be the majority-maker for a stale leader (stale =
  not covering). Safety unchanged from pristine.
* **Joint consensus:** vote counting stays Openraft's per
  config; the fenced node's single vote is evaluated by the
  same coverage rule. "Committed" in any config still means
  a majority of that config held the entry, and the
  completeness argument is config-independent for the
  candidate-contains-point claim.
* **Learner:** learners receive no vote requests (Openraft
  only solicits voters) and a fenced learner's decision is
  moot; a fenced *voter* promoted/demoted mid-joint is
  handled by the same rule. `enable_elect=false` applies
  regardless of role.
* **Both fenced (both logs wiped):** no vote is ever granted
  and nobody campaigns — by design there is no safe automatic
  recovery: with every copy of committed entries destroyed
  there is no majority log to elect on, and electing either
  empty node could only manufacture a leader that truncates
  acknowledged data held by neither survivor. Recovery is an
  operator action (restore one node's data+meta from backup
  or a snapshot, or wipe meta+data on the nodes to
  re-bootstrap and re-seed data). Documented in
  `fenced_may_vote`'s doc comment and tested at decision
  level (empty candidate log never covers a point).

## Fix

All hunks in `src/repl/raft.rs`, far from snap1's install path
and wedge3's purge/truncate (vote RPC branch ~2949, fence
helpers ~3880, reconcile ~4110 pre-fix numbering):

1. `RaftMeta.fenced_committed: Option<LogId<u64>>`
   (`#[serde(default)]`, doc comment): the remembered commit
   point while fenced.
2. `fenced_may_vote(fence_point, own_vote, candidate_last,
   candidate_vote) -> bool`: pure decision function (doc
   comment carries the safety argument above).
3. Vote branch: fenced + not-may-vote → previous blanket
   refusal verbatim; fenced + may-vote → fall through to
   `self.raft.vote(rpc)` (Openraft's own rules still apply).
4. AppendEntries fence-lift: also clears `fenced_committed`.
5. `reconcile_damaged_log_at_startup`: computes the fence
   point (max index over committed/purged/snapshot/
   snapshot_installed/previous fenced_committed) **before**
   clearing, persists it as `fenced_committed`.
6. Doc comment at reconcile updated ("never solicits; grants
   only to covering candidate").

No wire-format, fsync, WAL, snapshot or membership changes.
Old binaries reading new meta ignore the unknown field
(serde default derive); new binaries reading legacy fenced
meta see `fenced_committed=None` (never votes — old
behaviour).

Tests added:

* Unit `fenced_may_vote_only_for_covering_candidate`
  (17 assertions, every case above incl. both-fenced-as-empty-
  candidate and legacy unknown point).
* Unit extension: `damaged_reset_...` now asserts
  `fenced_committed == Some(commit point)` while
  `committed == None`.
* E2E `tests/raft_fence.rs::wiped_follower_meta_survives_two_node_cluster_recovers`
  (in-process 2-node, real TCP; wipe data dir only; bounded
  60 s leader + heal + post-heal write replication).

## Evidence

### Reproducer (binary, dev-03, release builds)

`tools/review-harness/fence1/small_repro.py <bin> <workdir> <rows> <observe> <nodes>`
(300 rows, kill -9 both, wipe follower data dir only):

| run | result |
|---|---|
| pristine 2-node | recovered=False @94.2 s (observe 90 s); n1=300 n2=ERR UndefinedTable |
| pristine 3-node | recovered=True @4.6 s (301/301/301) |
| fixed 3-node | recovered=True @4.5 s |
| fixed 2-node ×10 | 10/10 recovered=True @6.0–6.1 s |

Negative control (e2e on pristine): RC=101, `no leader elected
within 60s`, survivor `raft_state=candidate term=91`,
follower `applied=0 last_log=0` fenced (`neg-pristine.log`).

### Safety (power-loss matrix + targeted stale candidate)

Matrix (`scripts/review_durability/raft_powerloss.py`, shim
per-inode model, 30 cuts seed 1234, aged-ack oracle,
verify-data per node):

* FIXED: RC=0, **N=314 aged-ack checks, FAILURES=0** (30/30
  cuts converged byte-identical).
* UNSAFE scratch (fenced votes for anyone,
  `make_unsafe.py`): RC=0, N=313, FAILURES=0 at seed 1234x30,
  and RC=0 at seeds 1–5×30 (N=310/311/307/310/312, FAILURES=0
  each) — **the 3-node all-restart power-loss matrix does not
  discriminate vote-any behaviour at any seed tried (180 cuts
  total)**; stated plainly rather than claimed. Plausible
  reason: in all-three-restart cuts the longest-log node wins
  legitimately regardless of the fenced vote, and a fenced
  node is rarely the majority-maker. The discriminating
  negative control is the targeted scenario below (+ unit).
* Targeted stale-candidate scenario
  (`stale_candidate_repro.py`, 2-node: acked 300 rows, restore
  survivor from 100-row early snapshot, wipe other node's data
  keeping meta committed=230 in wal-space):
  * fixed: SAFE_NO_STALE_LEADER (no write acked in 60 s;
    `n1=100 n2=ERR UndefinedTable`) — refuses, loses nothing.
  * pristine: same SAFE outcome.
  * unsafe: **UNSAFE_LEADER_SHORT_LOG** — stale leader elected
    on the 100-row log, fresh write acked, acked rows lost.
    Exit 1. This is the specific failure the fence prevents,
    caught deterministically (N=3 binaries × 1 scenario each).
* Unsafe unit test: `fenced_may_vote_only_for_covering_candidate`
  on unsafe scratch FAILS (RC=101) — decision-level negative
  control.

### Chaos (dev-03, fixed binary)

`run_chaos.log`: chaos_cluster seed61 RC=0, seed62 RC=0;
raft_chaos seed61 RC=0, seed62 RC=0 (e2e.sh style; gateway
built into the same release target).

### Big reproducer (jointbig)

Two attempts on dev-03 with the fixed release binary (scripts
copied from snap2's harness into `tools/review-harness/fence1/`
with ports moved to 23600–23603; w-insert loop retry-hardened
after snap2's documented 4 s-timeout death):

1. **Purge shape (snap2's exact setup), via `arm1_phase2_wipe.py`
   on a generated dataset** (`evidence/big-phase2.log`):
   COPY 7,500,000 wide rows (103–133 s) + DELETE → 6,750,000,
   follower meta at wipe: `fenced_committed=6199`, purged=4899,
   leader snapshot=6199. Phase2 (900 s observe):
   `PHASE2_RESULT caught_up=False`, leader reads
   `ReadOnlySqlTransaction` throughout, `installs=0
   stream_fails=0`, follower strace 0 lines/25 s. **But the
   layer is different from snap2's stall:** no campaigns —
   both metas' mtimes froze at restart (09:10:27), vote term
   stable at 4, leader never re-campaigns (it resumes
   leadership: phase2 restarts the leader with only `--raft-peer`
   PEER1, so `peers.len()==1` skips vote-downgrade and it
   resumes from its persisted committed self-vote), and no
   snapshot transfer engages. The fence/vote fix is visible
   working (`fenced_committed=6199` persisted; no term climb),
   but heal then depends on main's snapshot replication path,
   which stalls here — the snap1 install-path / wedge3
   territory the brief keeps this fix away from. Generation
   also kept hitting leadership loss during the w-insert driver
   (ReadOnly retries at w≈4852, retry-hardened copy included),
   snap2-documented harness brittleness.
2. **Clean jointbig (w-driver dropped), via `arm1_stall_repro.py`
   jointbig built-in wipe phase** (`evidence/big2-jointbig.log`):
   COPY 7.5M + DELETE → 6,750,000 on both nodes, script stops
   both, wipes follower, leader-restart-alone ordering, wiped
   follower heals: **`ARM1_RESULT caught_up=True`**, RC=0.
   Heal was by log replay (only ~458 batched entries, purged
   None — the snapshot/purge shape from attempt 1 was not
   reproduced because the w-driver that pushes past 5000
   entries is the flaky part).

Net: R4b PARTIAL. The fence/vote deadlock itself is proven
fixed at small scale (×10), in-process e2e, unit level, and at
1.5 GiB log-replay scale. The purge/snapshot-replication stall
in attempt 1 is a separate pre-existing bug (also seen by
snap1 round 1 as D3) — see Follow-ups. It is NOT caused by
this change: pristine code stalls identically-or-worse there
(snap2: leader campaigns forever, term 245).

### Speed

Laptop, `~/bench/run/quiet`, load1 < 2 at every run start
(1.42–1.65 recorded per run in `evidence/speed-results2.log`).
Workload: 2-node joint Raft cluster, CREATE TABLE, 20,000
single-row INSERTs (autocommit psycopg) on the leader,
FIXED-COUNT metric, fresh cluster per run. (The brief's
"replicas=1" names the manual ack mode; the vote path this
change touches exists only in Raft mode, so the A/B ran the
2-node Raft insert path — the honest comparator for this hunk.)

| | median s | median rows/s | runs |
|---|---|---|---|
| fixed | 5.123 | 3904 | 7 |
| main | 5.133 | 3897 | 7 |
| main/main control | 5.138 / 5.226 | 3892 / 3827 | 1 pair |

Δ = −0.2% time (+0.2% rows/s), inside the 1.7% control-pair
spread. No regression; no finding. Each run ≥5 s by construction
(20k inserts ≈5.1 s at ~3900 rows/s on the loaded laptop).

### Gates (dev-02)

* `cargo fmt --check`: RC=0.
* `cargo clippy --all-features --all-targets -- -D warnings`: RC=0.
* Targeted ×3 (`--lib` + raft_fence/raft_cluster/raft_membership/
  raft_restart/snapshot_two_phase, `--all-features`): RC=0 ×3,
  each **733 passed / 0 failed / 6 ignored**, 6 test-result lines.
* Full suite ×2 (`--all-features --no-fail-fast`, suite slot-3,
  held only while suites ran): both RC=0, each **197 binaries,
  2481 passed / 0 failed / 25 ignored** (`full-1.log`,
  `full-2.log` on dev-02; counts in `evidence/gates-main.log`).
  No flakes observed; targeted suites (which include the new
  `raft_fence` e2e + lib raft tests) were green on all 3 runs
  and inside both full suites.

## Cleanup

* dev-03: all owned processes stopped and verified gone
  (phase2/big scripts term their own children; two orphaned
  generation servers from the crashed big1/big2 runs were
  PID-checked by cmdline and TERM'd individually — no pkill).
  Deleted: `/dev/shm/fence1-{target,pristine-target,rel-fixed,
  rel-pristine,rel-unsafe,unsafe-test-target}`, source trees
  (`src/`, `pristine/`, `unsafe-src/`), data dirs (`repro/`,
  `jointbig/`, `jointbig2/`, `pl-*/`, `stale-*/`), staging
  tarball. Kept: small logs/scripts under
  `~/bench/wt-fix-fence1-d3/` (run_*.log/sh, matrix/chaos/big
  logs); key logs also copied into this repo under
  `tools/review-harness/fence1/evidence/`.
* dev-02: deleted `~/bench/wt-fix-fence1-srv/src/` (incl.
  target) and the staging tarball after both full suites;
  slot released. Kept: `fmt/clippy/targeted-*/full-*.log`,
  `gates-main.log` under `~/bench/wt-fix-fence1-srv/`.
* laptop: deleted `/dev/shm/fence1-lap-{fixed,main}-target`,
  `/dev/shm/fence1-speed-work`, fixed/main source trees and
  the staging tarball. Kept: build/speed logs under
  `~/bench/wt-fix-fence1-lap/`.
* Worktree: no tarballs in the root (staging tarball lived in
  the Windows temp dir); no processes left running anywhere.

## What I did NOT do

* **R4b purge/snapshot-shape jointbig stall not fixed** (and
  not root-caused beyond "leader resumes leadership under the
  phase2 script's single-peer restart and snapshot transfer
  never engages"): attempt 1 above. That layer is snap1's
  install path / wedge3's territory per the brief's file
  boundaries; it predates this change (snap1 D3, snap2 S1
  secondary shape) and needs its own job. The vote deadlock
  part of snap2's stall is fixed and proven; the snapshot
  replication stall after a resumed-leader restart is not.
* **Power-loss matrix does not catch vote-any** at seeds
  1234/1–5×30 (180 cuts). The unsafe behaviour is caught by
  the targeted stale-candidate scenario and the unit test,
  not by the matrix; a matrix variant that discriminates
  (e.g. `--cut-nodes` shapes where the fenced node is
  majority-maker, or 2-node cuts) was not built.
* **Both-fenced cluster recovery is operator action by
  design** (documented in code + §Design); no automatic
  recovery was implemented or tested at binary level
  (decision-level unit coverage only: empty candidate never
  covers a point).
* **Legacy fenced nodes** (fenced by an older binary, no
  `fenced_committed` recorded) still never vote — unchanged
  pristine behaviour. A 2-node cluster with such a node
  needs the documented operator reset (wipe meta+data
  together, or heal via a third node/snapshot). No migration
  was attempted (the point is unrecoverable from the cleared
  meta; reconstructing it from vote/applied remnants was
  judged unsafe).
* **Learner/joint vote behaviour** is argued in §Design and
  covered by Openraft's own counting (forwarding), but no
  dedicated learner/joint binary scenario was run — the
  e2e/chaos suites do exercise joint membership changes on
  unfenced nodes.
* Speed A/B ran the Raft 2-node insert path, not manual
  `--ack-mode replicas=1` (see §Speed note); manual mode
  does not execute the changed code.
* Chaos seeds used ephemeral ports (bind 0) exactly as
  `e2e.sh` does, not the assigned 23600–23649 range (the
  range was used for all fence1-specific binary repros).
* No git commit/merge/push (leader does git), per standing
  rules. No files outside the worktree edited (scratch
  copies only on bench machines, all deleted).
