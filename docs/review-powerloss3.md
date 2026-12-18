# Independent adversarial review of `fix/powerloss3`

Reviewer: independent (Hy4). Branch under review: `review/powerloss3` =
`fix/powerloss3` (current main + Ember's fix, `docs/powerloss3.md`).
Time budget 2.5 h from 14:47 UTC. No product source was edited; all new
files are under `docs/` and `scripts/review_powerloss4/`.

## Verdict: **NO-GO** (evidence blockers; no confirmed regression from the fix itself)

The three code changes are individually defensible: the Raft vote downgrade
is safe by OpenRaft 0.9.26's `Vote` semantics, and the heal's fold is
conservative on the code paths I read. But the *evidence* offered for merge
does not establish the property that matters (no acknowledged write lost):

1. The acked-write oracle in the author's harness is **vacuous** — the
   protected check never executes on the author's own workload.
2. The harness's power-loss model **does not fsync WAL writes** (write fd and
   fsync fd differ), so when the oracle is made non-vacuous it reports a
   total loss of acknowledged writes at one cut. This is a pre-existing
   harness/model defect, but it means neither the baseline nor the 100/100
   result proves acknowledgement safety.
3. After the heal trims physical rows below above-floor WAL appends,
   `admin verify-data` (rc 0 required by the task oracle) flags those
   appends as corruption via its WAL cross-check: **rc=1 observed** on
   heal-truncated nodes. (The heal also never refreshes `.checksums`.)

None of these is shown to be *caused* by the fix (I could not build a `main`
binary for A/B), so this is NO-GO on evidence/integration grounds, not a
claim that the fix introduces data loss.

---

## Findings (severity ordered)

### F1 — CRITICAL (evidence): acked-write oracle never checks presence

`scripts/review_durability/raft_powerloss.py` protects an ack only when
`ack.ts < T - 500_000_000` (500 ms grace). Measured on a real run
(`matrix/seed1/data/acks.json`): **31 acks span 76.7 ms**. Therefore for
every crash fraction `T` in the ack timeline, zero acks are ever aged:
the "acked statement lost/partial" branch is dead code. What remains is
convergence (all nodes agree) + per-statement all-or-none + duplicate-id
checks. A cluster that converges to an *empty* set therefore passes.

Empirical: with the author's original parameters, 6 seeds × 30 cuts
(seeds 1,2,3,4,5,1234) all rc=0, yet per-cut "converged rows" is 0 for
most cuts (seed 1: 0 for cuts 0-7,9-11,13-16,18-22,24-25,27-29), i.e. a
whole workload's acked rows are absent and nothing objects.

Fix in my harness copy: `--inter-write-ms 100` (workload span ~3.0 s) makes
18-20 acks aged in late cuts; `--grace-ms` parameterises the window.

### F2 — CRITICAL (harness fidelity): WAL fsync attributed to the wrong fd

`shim1.tsv` over the workload: **all 33 `write` ops to the WAL segment use
fd 13, but 29 `fdatasync` ops on that segment use fd 26** (plus a few on
14/18/22). OpenRaft keeps a separate sync fd on the same inode; at OS level
fsync(fd26) persists fd13's writes, but `powerloss.Model.replay` maps
durability per **fd→inode**, never unifying fds that name the same file.
Result: at cut 24 the reconstructed WAL holds only ~192 durable nonzero
bytes (the create/membership frames); all insert frames are considered
never-fsynced.

Consequence: with the non-vacuous oracle (100 ms inter-write, 500 ms grace,
seed 1234, 30 cuts), **cut 24 fails with 19 aged acked statements reported
lost (0/10 rows each), and the cluster converges to 0 rows** (cuts 23 and
25 converge to 230/250 rows, so this is a knife-edge reconstruction, not a
systematic shutdown). The reordered-fsync (`--nonmonotonic`) variant fails
similarly at cut 9 (22 aged statements lost).

This is a **harness bug**, not evidence that the shipped server loses
acknowledged writes: the model discards frames that the server did
fdatasync. But until the model is fixed (sync by path/inode, not fd), the
author's ack-safety claim is unverified, and the "oracle clean" line in
`docs/powerloss3.md` is not supportable.

### F3 — HIGH: post-heal `admin verify-data` returns rc=1 (task oracle violated)

`admin verify-data` walks the data root and calls `verify_data_dir`
(`partition.rs:4106`). Besides checksum verification it runs a read-only
WAL/watermark cross-check (`wal_append_behind_issues`, `partition.rs:4004`):
for every raw, unsealed partition whose table has a `CreateTable` at
`seq <= watermark = max(applied_seq, synced_seq)`, any `Append` with
`start_row > physical rows` is added to `report.wal_issues`, and **every
wal_issue increments `corrupt`** (`esuyo-server.rs:1359-1371`) → exit 1.

The check does **not** skip appends above the applied watermark (it only
skips appends before CreateTable, sealed/closed partitions and
poisoned-table kinds). The heal's whole purpose is to cut physical rows
back to the applied-proven end while appends above that floor remain in the
WAL (to be re-applied if they commit, or truncated by the next leader).
Those appends therefore legitimately have `start_row > physical rows`, and
verify-data calls them corruption.

Full-output dump (15-cut probe, seed 1234, 100 ms inter-write, file
`verifydata-c14-n1.txt` copied to my notes): e.g.
`WAL append seq 5 to "t" 2026.12.11 start_row=10 ahead of physical rows=0
(state applied=3 synced=0)` … through seq 19, then
`VERIFY-DATA partitions=2 corrupt=15` → rc=1. Across the 30-cut probe,
23 of 90 recon-node checks returned rc=1 (heal-truncated nodes included:
cuts 11, 14, 20, 23, 24, 26). Note these particular partitions had
**no sidecar** (`NO-SIDECAR unverified`), so the cause is the WAL
cross-check, not a checksum mismatch.

Separate (code-level, not observed in these dumps because no sidecars were
present): `truncate_partition_to` also never rewrites `.checksums`; if a
checkpoint has written a sidecar, `verify_sidecar_file` reports
`ShorterThanRecorded`, which the offline verifier also counts as corrupt
(`esuyo-server.rs:1335`), while the recovery gate tolerates it. Both paths
make verify-data rc=1 after a heal. Recommendation: teach the heal to
rewrite sidecars and teach `wal_append_behind_issues` to skip appends above
the applied watermark (they are, by construction, not yet applied).

### F4 — MEDIUM (limitation, no failure found): crash *during* the heal

`truncate_partition_to` truncates column files one by one; a kill between
columns leaves unequal lengths. On the next open,
`recover_partition_dir` (`partition.rs:6240`) truncates every column to the
minimum common row count before `start_raft_node` runs the heal, and the
heal then sees `physical <= proven` and is a no-op — so the sequence is
idempotent by inspection. `metadata_row_count` would otherwise error on
unequal lengths, but recovery runs first. I did **not** run a fault-
injection kill at each truncate phase (no owned source hooks); this is an
untested gap, not a finding.

### F5 — INFO: snapshot install / sidecars / read-only / generations

Code review of the heal (`apply.rs:210-374`, `4693-4863`) and
`record.rs:388+`:

* `needs_snapshot()` short-circuits the heal (snapshot install replaces the
  tree) — correct.
* `TxDmlCommit` (kind 38) inserts are folded as absolute `start_row + n`;
  deletes/updates/UPDATE/DELETE tombstones and sparse patches do not move
  the physical end and are correctly left as no-ops.
* ALTER/REPAIR poison the table; VACUUM/COMPRESS poison the (table,date);
  chunked TxBegin/TxChunk/TxAbort/TxCommit poison; Drop/Create/Rename
  maintain the map and `created_after_coverage`; sealed clustered bodies
  are fenced (`sealed_parted_index` check); compressed generations are
  refused by `truncate_partition_to`; var-length columns truncate
  offsets+blob; read-only/truncate failures are logged and skipped.
* `.checksums` handling is the one concrete defect (F3).
* No case was found where the fold truncates a committed, acknowledged row
  that the local surviving WAL proves (appends carry absolute `start_row`,
  and `applied_floor = applied_seq.max(coverage_seq)` matches
  `applied_state`'s clamp). Rows above the floor that commit are re-applied
  by the SM after startup.

---

## Raft safety of the vote downgrade — verdict SAFE

Read OpenRaft 0.9.26 source in `~/.cargo/registry/src/.../openraft-0.9.26`:

* `Engine::startup` (`engine_impl.rs:147-176`) resumes as leader only when
  `RaftState::is_leader = is_leading && vote.is_committed()`
  (`raft_state/mod.rs:367-383`). Downgrading committed→uncommitted makes
  this false, so the node boots as Follower.
* Never-vote-twice preserved: `downgrade_resumed_leader_vote`
  (`raft.rs:4075`) only clears the `committed` bit, leaving `leader_id`
  `(term, self)` unchanged. `update_vote` (`vote_handler/mod.rs:94-120`)
  grants only when `input_vote >= local_vote`. I verified with a Rust
  program that `Vote`'s `PartialOrd::ge` returns **false** for incomparable
  votes (same term, different node, both uncommitted), so the downgraded
  node cannot grant a vote for another node in the same term — no double
  vote was introduced. A committed vote for the same (term,node) from a
  peer is still `>=` and is accepted (touch only).
* No split brain: leadership in term+1 is still decided by quorum; the
  election restriction makes the longest surviving log win. A 3-node
  cluster restarted after a clean shutdown re-elects in ~1.2-1.85 s
  (measured, below), all rows preserved. Single-voter exemption is correct
  (nobody else can lead it).

Availability measured (`restart_availability.py`, fresh build, 3 nodes):

| event | time-to-write | rows preserved |
|---|---|---|
| initial election | 6 ms | yes |
| clean full restart ×5 | 1.42 / 1.85 / 1.85 / 1.85 / 1.19 s | yes (51-55 rows) |
| leader kill | 2.02 s | yes |
| rolling restart (3 nodes) | 5 / 106 / 1852 ms | yes (59 rows) |

The ~1 election-timeout cost claimed by the author is consistent. **No
`main` binary was available for A/B**, so this is an absolute measurement,
not a delta vs main.

---

## Harness extensions (all under `scripts/review_powerloss4/`)

Copies of `common.py`, `powerloss.py`, `raft_powerloss.py`, `shim.c` with
the port allocator fixed to 22300-22349 (the original `PORT_OFF` trick
cannot reach that range), plus:

* `run_matrix.py` — multi-seed driver.
* `double_cut.py` — two sequential reconstructions at T1<T2 with the same
  recorded workload; limitation: the second cut is modelled from the
  original shim log, not from writes issued during phase 1.
* `restart_availability.py` — clean restarts ×5, leader kill, rolling
  restart, unavailability + row oracle.
* `raft_powerloss.py` (copy) — added `--nonmonotonic` (independent
  per-write frontiers = reordered fsync of two files), `--inter-write-ms`,
  `--grace-ms`, `--verify-data` (runs `admin verify-data` after each
  recon and records rc + whether the heal truncated).

Results:
* Seed matrix (original oracle): seeds 1,2,3,4,5,1234 × 30 cuts → all
  rc=0 (BUT vacuous oracle, F1).
* Double cut (10 cuts, seed 1234, non-vacuous): 208 oracle failures —
  dominated by F2; all phases converged to 0 rows.
* Nonmonotonic variant (10 cuts, seed 1234, non-vacuous): 103 oracle
  failures at cut 9 — dominated by F2.
* Verify-data probe: 23 of 90 node-checks rc=1 (F3).

### Explicit gaps not covered
* Cuts during snapshot **build/install/catch-up**: workload is too small to
  trigger a 5000-log snapshot; not exercised (author's stated gap remains).
* Two nodes cut at the same instant with quorum loss: not exercised.
* Crash fault-injection at each heal phase: not run (F4).
* 100 GB-class partition-count startup cost (2,000 days × 3 tables): not
  measured.
* Timing vs `main` (3-node Raft INSERT/COPY, standalone, startup): **not
  measured** — no `main` build available. I attempted a `main`-equivalent
  build by reverting the three fix hooks in a separate laptop copy, but
  cargo could not obtain a slot (another worker held it) and I stopped my
  own build rather than block past the deadline. Do not accept the
  author's −0.4% from my review; the 2,000-day-partition startup cost is
  likewise unmeasured.

---

## Gates (all on the Linux bench machines; nothing built on Windows)

| gate | result |
|---|---|
| `cargo fmt --all -- --check` (server) | rc=0, clean |
| `cargo clippy --all-features --all-targets -- -D warnings` (server) | rc=0, clean |
| `cargo test --all-features --no-fail-fast` (server, suite slot 1) | rc=0, **193 test binaries, 2368 tests passed, 0 failed** |
| targeted `raft_cluster, repl_apply, repl_wal, snapshot_two_phase, delete_crash, transactions_repl` ×3 (server) | all 3 runs rc=0: `3 / 65(+3 ignored) / 50 / 14 / 13 / 6` passed each run, 0 failed |
| laptop `cargo build --all-features` | rc=0 (55.67 s), binary used for all harness runs |

Suite/disk discipline: server target ≤ target dir used only one profile;
test executables deleted after every run (post-suite exec count 0);
all run/data dirs on laptop `/dev/shm/review-powerloss3-runs`; every
server/test wrapped in `timeout`; all processes joined before reporting.

## Deciding evidence for NO-GO
* The merge is blocked by **F1+F2+F3**, all of which are about whether the
  claimed property ("no acked write lost, verify-data rc 0") was actually
  demonstrated. The fix's own logic (vote downgrade, fold/heal) passed my
  Raft-safety argument and all gates (fmt, clippy, 2368 tests, targeted ×3),
  and the availability profile is as documented (~1 election timeout).
* To clear the NO-GO: fix the model's fsync-by-inode handling and the
  verify-data WAL cross-check (skip above-watermark appends / rewrite
  sidecars), then re-run a non-vacuous acked-write oracle across ≥5 seeds,
  including double cuts and snapshot windows, plus a `main` A/B for speed.

## Cleanup state
No processes of mine were left running (laptop harnesses and server suites
all joined before this report). Test executables were deleted from my
server target after every run (verified count 0 after the final targeted
run); server free disk was 69-80 GB throughout. Run/data directories were
kept on the laptop `/dev/shm` RAM disk under 6 GB. Per the builder policy I
did not issue `rm`/`Remove-Item` on the target/run directories; they remain
under `~/bench/wt-review-powerloss3*` (laptop) and
`~/bench/wt-review-powerloss3-srv` (server) for the leader to remove. They
contain only build artifacts, logs and already-deleted-data placeholders.
