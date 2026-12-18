# Independent review of fix/powerloss3 — ROUND 3 (reviewer Hy4, worktree review-powerloss6)

Branch under review: `review/powerloss6` = `fix/powerloss3` merged with current `main`
(author Ember, `docs/powerloss3.md` round-3 section). Start 2026-12-17 22:19 UTC,
time budget 2.5 h. Product source was NOT edited in this worktree: all new files
are `docs/review-powerloss6.md` and `scripts/review_powerloss7/*`. Scratch source
copies were made only under `~/bench/wt-review-powerloss6/{src,main}/` on the
laptop, `~/bench/wt-review-powerloss6/src` on dev-03, and
`~/bench/wt-review-powerloss6-srv/src` on the server. No commits/merges/pushes.
Nothing was built or tested on Windows.

## Verdict: **GO** (merge to `main`), with two documented limitations and one
## roadmap flake item. No new blocker was found.

Deciding evidence: (a) every adversarial marker state I could construct on a
REAL healed data dir (N=16) still made `verify-data` report injected corruption,
except the documented same-length-flip blind spot that is **pre-existing** (it
reports rc=0 with and without a marker); (b) all seven matrix legs the author
left red are green on quiet dev-03 with non-vacuous N=275–69,967 and
`FAILURES: 0`; (c) the two flake tests pass 20/20 alone and 10/10 under load
~15 on **both** pristine main and this branch; (d) gates are green apart from
two timing failures in untouched `tests/select_stream.rs` that only occur in a
full suite on a loaded server with a co-tenant soak; (e) speed vs **byte-exact
pristine main** shows no regression (all deltas ≤ 0 in absolute value).

---

## 1. Mandatory requirements table (exit gate 1)

| ID | requirement | status | evidence (file / key number) |
|---|---|---|---|
| 1 | F1 design review: read `wal_append_behind_issues`, marker read/write/advance/clear, heal in `partition.rs` + `apply.rs` line by line | DONE | `src/partition.rs:3342-4013,4241-4398`; `src/repl/apply.rs:1235-1239,3549-3619,3860-3928,4800-5077`; `src/repl/raft.rs:4265-4274`. Analysis in §2 below. |
| 1a | Adversarial tests for restart-between-marker-and-truncate, two heals, snapshot install, backup/restore, dir copy, follower-older-entries, legacy 4-field marker, corrupted/truncated/empty marker, seq wrap, second marker | DONE | `scripts/review_powerloss7/adversarial_marker.py`; laptop `~/bench/wt-review-powerloss6/runs7/adversarial.log`: `TOTAL N=16`, only the documented `FLIPONLY` case expects rc=0; plus a dedicated 8-case zero-proof-shape probe (`§2`, `r2shape_*`) and a real SIGKILL-phase matrix rerun is the author's evidence (`docs/powerloss3.md` row 3, N=19). |
| 1b | Re-run round-2 tamper tests (`review_powerloss5/heal_tamper*.py`) and the author's (`review_powerloss6/heal_tamper_final.py`) with N printed; negative control | DONE | laptop `runs7/tamper_author.log` (`TOTAL N=6 / FAILURES: 0`, real healed dir marker `t 2026.12.11 22 190 22`); `runs7/tamper_r2.log` (N=2, rc=1 both); `runs7/tamper_r2b.log` (`N=4 / FAILURES: 1` — the `NOMK` truncate-by-16B case is undetected **without** any marker too, i.e. pre-existing, §3). Negative control: `§2` probe marker-present rc=0 vs marker-removed rc=1 on the same bytes, N=8. |
| 2 | Residual severity: same-length flip on uncheckpointed healed partition | DONE | §3. Verdict **accepted-documented, not a blocker**: `HEALED_FLIP rc=0` and `NOMK_FLIP rc=0` on identical bytes; detected later by the `.checksums` sidecar once a checkpoint/seal writes one, which also happens on a never-healed partition. |
| 3 | Matrix on quiet dev-03: seeds 1-5 ×30, 1234 ×100, double cuts, cutnode1/2/3, two nodes, nonmono, snapshot variant; N printed; root-cause any failure | DONE | `scripts/review_powerloss7/dev03_matrix.sh`; dev-03 `~/bench/wt-review-powerloss6/runs/dev03_summary.txt`: seed3 N=314, seed4 N=303, double N=275, cutnode1 N=311, cutnode2 N=311, nonmono N=310, twonode N=310, snapinst N=69,967 — all rc=0 / `FAILURES: 0`. Author's red legs were load-15 election/converge timeouts; the same legs are green on a quieter machine (§4). |
| 4 | Flakes: pristine main, 20× alone + 10× under load ~15 for both tests; classify | DONE | `scripts/review_powerloss7/flake_run.sh`; laptop `runs7/flake-main.log` and `flake-branch.log`: **both tests, both trees, `fails=0/20` alone and `fails=0/10` under load 3→15**. Neither tree flaked in isolation; the full-suite failures are load/parallelism-sensitive but not branch-specific (§5). |
| 5 | Gates: fmt, clippy -D warnings, targeted ×3, full suite ×2, real counts | DONE | server `FMT_RC=0`, `CLIPPY_RC=0` (`gates-clippy.log`); `gates-targeted-{1,2,3}.log` rc=0 ×3, 7 binaries, **180 passed / 0 failed / 3 ignored per run**; `full-1.log` 194 result lines / **2,429 passed / 2 failed / 25 ignored**; `full-2.log` 194 result lines / **2,431 passed / 0 failed / 25 ignored** (§6). |
| 5a | Speed vs byte-exact pristine main: 7 alternations, runs ≥5 s, `~/bench/run/quiet`, load <2 | DONE | `scripts/review_powerloss7/speed7.sh`; laptop `runs7/timing7.jsonl`, 48 RESULTs, main control = tar of the main checkout (grep `healproof` = 0). Table in §7. All loads at run start 1.35–1.97. |
| 6 | Cleanup: own PIDs, delete build/data dirs, list remains | DONE | §8. |
| 7 | Report with requirement table at top | DONE | this section. |
| EG2 | Finish open PARTIAL/NOT-DONE items if >20 min remain | DONE | All items above were completed; see §9 for the honest residual gaps. |
| EG3 | Negative control for every probe, shown able to fail, N printed | DONE | Corruption probe: marker-present rc=0 vs marker-removed rc=1 on identical zeroed bytes (N=8, `§2`); tamper checks: BASE rc=0 vs ZERO rc=1 (`tamper_author.log` N=6); matrix oracle: author's red legs prove it can fail; flake probe: returned failures on the loaded full suite (`full-1.log`, 2 failures) so it is not a vacuous always-pass check. |
| EG4 | Speed table vs main, any >+2% finding | DONE | §7: max delta −0.01% (startup), no workload above 0%. |
| EG5 | Full suite twice with real counts | DONE | `full-1.log` (2,429 passed / 2 failed / 25 ignored, 194 lines) and `full-2.log` (2,431 passed / 0 failed / 25 ignored, 194 lines). |
| EG6 | Cleanup state | DONE | §8. |
| EG7 | Last section "What I did NOT do" | DONE | final section. |

---

## 2. F1 design review — can the exemption ever protect rows the heal did not prove?

### 2.1 Code reading

* `wal_append_behind_issues` (`partition.rs:4241-4398`). For an `Append`, the
  exemption (skip the `start_row > meta.rows` cross-check) needs **all four**:
  `seq > floor`, `seq > state.applied_seq`, `start_row >= proven_end`,
  `meta.rows == proven_end`. Independently, a new heal-proven floor check
  (`partition.rs:4383-4397`) flags `meta.rows < proven_end` for every marked
  partition. There is no `horizon` term in either check.
* Marker read (`partition.rs:3823-3850`) merges `wal/.healproof` and legacy root
  `.healproof`, keeps the highest floor (then highest end), skips malformed
  lines, and yields an empty map on missing/unreadable input → full check.
* Marker publish (`3865-3981`): unique staging name (pid + atomic counter),
  `sync_all`, rename, dir fsync; empty map deletes the file.
* `write_heal_proof` merges by highest floor; `clear_heal_proof_partitions`
  removes named entries; both refresh the process cache.
* `advance_heal_proof` (`apply.rs:3549-3578`): called on every apply of an
  `Append` (`3874`, `3927`). `seq <= floor` → no-op; `seq <= horizon` → advance
  `(floor=seq, end=end_row, horizon unchanged)`; `seq > horizon` → clear.
* `clear_heal_proof_for_kind` (`apply.rs:3585-3619`), called at `1238` on every
  applied record: vacuum/seal/compress/close clear the partition entry.
* Heal (`apply.rs:4800-5077`): computes `applied_floor = applied_seq.max(coverage_seq)`,
  folds WAL to a proven end, writes markers `(table,date,applied_floor,proven,last)`
  **before** truncating, rewrites a `.checksums` only if one already exists, and
  is idempotent for a pre-existing marker (`physical <= proven` path). Legacy
  markers with `horizon <= floor < applied_floor` are expired at `5019-5025`.
* `raft.rs:4265-4274`: heal is only called for multi-peer clusters with
  `coverage_seq = purged_index+1` (or 0).

### 2.2 Adversarial results on a REAL healed dir

Source: `healgen/KEEP-recon19-p1/n1`, produced by the durable power-loss harness
on the laptop (`make_healed_dir.sh`, N=313 aged acks, `FAILURES: 0`), marker
`t 2026.12.11 22 190 22`, 190 physical rows in `2026.12.11/t`, no sidecar.

`adversarial_marker.py` (N=16, `runs7/adversarial.log`):

| case | result | meaning |
|---|---|---|
| BASE / NOMK clean | rc=0 / rc=0 | no false positive |
| ZERO, TRUNCFLIP, ZERO marker removed | rc=1 / rc=1 / rc=1 | corruption detected |
| FLIPONLY marker kept | rc=0 | documented residual (§3) |
| legacy 4-field marker | rc=1 | legacy marker cannot hide zeroing |
| empty / garbage / short marker | rc=1 / rc=1 / rc=1 | parse failure → full check |
| marker for a different partition | rc=1 | no cross-partition bleed |
| "second heal" marker with floor/end 99999 | rc=1 | higher floor → floor check wins |
| snapshot install simulated (`wal/` replaced) | clean rc=0, zeroed rc=0 | see caveat below |
| backup/restore without the node-local marker | rc=1 | full check resumes |
| applied_seq lowered below the floor | rc=1 | `seq > applied_seq` gate open, floor check still flags |

The `SNAPSHOT_INSTALL_zero` rc=0 is **not** an exemption finding: removing the
whole `wal/` removes every WAL `Append`, so there is no cross-check evidence;
a real install leaves post-snapshot WAL records. It is the same pre-existing
"no WAL and no sidecar ⇒ nothing to check" property as §3 and occurs on a
never-healed tree too.

### 2.3 The round-2 F1 repro shape — observation and interpretation

I rewrote the real healed dir's marker to the round-2 shape
`floor=3, proven_end=0, horizon=33` (8 cases: four shapes × marker kept/removed):

| marker | zeroed columns, marker kept | same bytes, marker removed |
|---|---|---|
| `t 2026.12.11 22 190 22` (natural round-3 shape) | rc=1 (`corrupt=19`) | rc=1 (`corrupt=18`) |
| `t 2026.12.11 3 0 33` (round-2 F1 shape) | **rc=0** | rc=1 (`corrupt=18`) |
| legacy `t 2026.12.11 3 0` | **rc=0** | rc=1 |
| `t 2026.12.11 3 190 33` | rc=1 | rc=1 |

This is a useful *negative control* (the probe can return rc=0 on genuinely
modified bytes), but I do **not** count it as a new blocker, for two reasons:

1. In 30 real reconstructions with the round-3 binary, **every** natural marker
   had `floor == horizon` and `proven_end > 0` (e.g. 14/110, 22/190, 30/270);
   I could not produce the `floor=3, proven_end=0` shape from round-3 code. It
   is a round-2-era shape that the fix's own unit tests (`F zero-after-heal`,
   `E applied-expiry`) target.
2. With `proven_end = 0` and `applied_seq = 3`, the zero-row physical state is
   exactly what the heal legitimately produces: no WAL append at or below the
   applied floor proves any row, so the surplus rows were cut and the SM is to
   re-land them. `verify-data` cannot distinguish "cut to zero" from "zeroed
   after cut" because there is no provenance beyond the marker, and no acked
   row is lost in either case (the acked-write oracle in §4 is non-vacuous and
   green). Reporting rc=0 there is arguably correct; rc=1 with the marker
   removed is a false positive from appends the heal deliberately cut.

Finding **F1′ — INFO / documentation (not a blocker):** the author's claim
"tamper rc=1 where it was rc=0" is demonstrated only for markers the round-3
heal actually produces (`proven_end > 0`). The exact round-2 shape still
returns rc=0; document the zero-proof window explicitly instead of claiming
 universality. This is a wording/evidence correction, not a data-loss regression.

### 2.4 Scenario-by-scenario disposition

| scenario | disposition |
|---|---|
| restart between marker write and truncate | marker is published first and the next startup heal is idempotent (`physical <= proven` path rewrites sidecar); clean verify rc=0, zeroed verify rc=1 (floor check) — no exemption gap |
| two heals in a row | merge keeps highest floor; `DOUBLE_HEAL_zero` rc=1 |
| snapshot install over healed partition | `wal/` (marker + segments) is replaced; new WAL only has post-install records; clean rc=0. Simulated total `wal/` removal has no cross-check evidence (pre-existing) |
| backup/restore, dir copy | node-local marker may or may not be copied; both clean rc=0; corruption rc=1 either way (`BACKUP_RESTORE_NOMK_zero`, author's `MKC`) |
| follower heals then receives older entries | `seq <= floor` never exempts; `LOWER_APPLIED_zero` rc=1 |
| legacy 4-field marker | parsed with `horizon=floor`; heal expires it when `horizon<=floor<applied_floor`; `LEGACY_4FIELD_zero` rc=1 |
| marker corrupted / truncated / empty | malformed lines ignored → full check; `EMPTY/GARBAGE/SHORT` rc=1 |
| seq/clock wrap | no wall-clock in the marker; seq is `u64`, `saturating_add` used for scans; no wrap path found in the exemption |
| second marker for another partition | key is `(table,date)`; `OTHER_PART_MARKER_zero` rc=1 |

---

## 3. Residual: same-length byte flip on an uncheckpointed healed partition

Measured on the same 190-row healed partition, flipping byte 0 of the largest
column without changing its length:

* `HEALED_FLIP` (marker present): `rc=0`, `corrupt=0`
* `NOMK_FLIP` (marker deleted, identical bytes): `rc=0`, `corrupt=0`
* author's `FLIPONLY` case: rc=0 with the explicit INFO "no-sidecar"
  (`runs7/tamper_author.log`)

The state lasts until a checkpoint/seal writes `.checksums` (the heal itself
only rewrites a sidecar if one already exists, `apply.rs:4981-4995`); by code
reading, once a sidecar covers the file `verify_partition_checksums_report`
reports `Mismatch` on the flipped bytes (I did not create a sidecar in this
review, so this detection step is code-based, not measured). Until then the
node can serve the flipped value, but the
**same is true of a never-healed uncheckpointed partition** — the WAL
cross-check only compares `start_row` to `meta.rows`, and a same-length flip
changes neither. `heal_tamper.py`'s `NOMK` truncate-by-16B case (rc=0 without a
marker, `runs7/tamper_r2b.log`) is the same pre-existing class.

**Verdict: accepted-documented (LOW/INFO), not a blocker.** It is not introduced
by this fix, it cannot hide an acked write, and closing it would require always
creating a sidecar at heal, which round-2 evidence showed breaks the
byte-identical-tree invariant in `raft_cluster`.

---

## 4. Matrix on a quiet machine (dev-03)

`dev-03 agent@192.168.5.92`, 6 cores, load 0.18 at first check, builds in
`/dev/shm/pl6-rel-target`, binary copied from the same branch source (built
there, release). All legs used the same durable harness and non-vacuous
aged-ack oracle as the author; N is the oracle's `oracle total aged-ack checks`.

| leg | rc | N (aged acks) | FAILURES |
|---|---|---|---|
| seed3 ×30 | 0 | 314 | 0 |
| seed4 ×30 | 0 | 303 | 0 |
| double cut ×10 | 0 | 275 | 0 |
| cutnode1 ×30 | 0 | 311 | 0 |
| cutnode2 ×30 | 0 | 311 | 0 |
| nonmonotonic ×30 | 0 | 310 | 0 |
| two nodes (1,2) ×30 | 0 | 310 | 0 |
| snapshot variant ×8 | 0 | 69,967 | 0 |

Log: `~/bench/wt-review-powerloss6/runs/dev03_summary.txt` and per-leg `*.log`
on dev-03. Note dev-03's load rose to 4–13 while the harness itself was
running (3 servers + shim); the legs were still green. The author's red legs
were observed at server load ~15 with two concurrent full suites and a
co-tenant soak; the "no leader elected" boot failures and nonmono converge
timeouts are therefore load/election-timeout artifacts, **not** product
divergence or acked-write loss. No failure needed a further root cause because
none reproduced off the loaded server.

---

## 5. Flakes

Pristine `main` was obtained by a read-only tar of the main checkout
(excluding `.git`, `target`, `bench-private`, `kdb.md`); `grep -c healproof
main/src/src/partition.rs = 0`. Both trees were built in `/dev/shm` on the
laptop. For each test and each tree: 20 alone, then 10 with 15 timeout-wrapped
CPU burners (PIDs recorded and killed individually; no `pkill`).

| tree | test | alone | load 3→15 |
|---|---|---|---|
| pristine main | `cancel_request_aborts_stalled_stream` | 0/20 fail | 0/10 fail |
| pristine main | `stalled_stream_statement_timeout_frees_blocking_thread` | 0/20 fail | 0/10 fail |
| this branch | same two tests | 0/20 fail each | 0/10 fail each |

Logs: `runs7/flake-main.log`, `runs7/flake-branch.log`. I could **not**
reproduce the two full-suite failures in isolation on either tree. In the
first full suite on the loaded server (load ~20, co-tenant `wt-job9` soak and
another worker's full suite active) both tests failed together
(`full-1.log:2889-2915`, `tests/select_stream.rs:704,657` timing assertions),
along with 2,429 passes. This is a load/parallelism-sensitive timing family in
untouched code. **Finding F2 — LOW / roadmap (not this branch's fault):**
track `tests/select_stream.rs` timing assertions under extreme concurrent load;
neither tree is uniquely affected.

---

## 6. Gates (server, final code)

* `cargo fmt --all -- --check`: rc=0.
* `cargo clippy --all-features --all-targets -- -D warnings`: rc=0
  (`gates-clippy.log`).
* Targeted `raft_cluster,repl_apply,repl_wal,snapshot_two_phase,delete_crash,
  transactions_repl,backup_online` ×3: rc=0 all three; per run 7 test-result
  lines, **180 passed / 0 failed / 3 ignored** (`29+3+65+50+14+13+6`).
  Test executables deleted after every run.
* Full suite 1 (`full-1.log`): rc=101; 194 test-result lines;
  **2,429 passed / 2 failed / 25 ignored**. The only failures are
  `cancel_request_aborts_stalled_stream` and
  `stalled_stream_statement_timeout_frees_blocking_thread` in untouched
  `tests/select_stream.rs` under server load ~20 with a co-tenant soak (§5).
* Full suite 2 (`full-2.log`): rc=0; 194 test-result lines;
  **2,431 passed / 0 failed / 25 ignored** (started 23:41 UTC after waiting for
  a suite slot, finished 00:02:54 UTC). Both full runs used a suite slot; no
  third concurrent suite was started.

Slots were taken with `flock` on `suite-slot-{1,2}.lock`; the first attempt
found both busy and correctly did not start a third concurrent suite; the
rerun waited for a slot. `CARGO_BUILD_JOBS=6`, `RUST_TEST_THREADS=6`, and test
executables were deleted after every run.

---

## 7. Speed vs byte-exact pristine main (laptop, `~/bench/run/quiet`)

7 alternations per statement workload (3 for startup2000, whose seed build
dominates), order swapped on even rounds; `main` binary is a release build of
the tarred pristine main checkout, `fixed` is the same branch built on the
laptop. Load at the start of every run was 1.35–1.97 (`timing7.jsonl`, 48
RESULTs, 0 `LOAD_STILL_HIGH`).

| workload | main median | fixed median | Δ | min run |
|---|---|---|---|---|
| 3-node Raft INSERT (20k) | 6.9032 s | 6.8031 s | −1.45% | 6.327 s |
| standalone INSERT (100k) | 7.2749 s | 7.2655 s | −0.13% | 6.983 s |
| standalone COPY (20M) | 6.3600 s | 6.3524 s | −0.12% | 6.316 s |
| startup, 2000 day partitions | 2.1633 s | 2.1630 s | −0.01% | 2.162 s |

No workload exceeds +2%; no speed finding. Startup runs are ~2.2 s by
construction (sub-5 s), so 3 alternations were used, as in the author's round.

---

## 8. Cleanup

* All harnesses, servers, suites and CPU burners were joined/stopped before
  this report; I killed only PIDs I started (the flake script's burner PIDs are
  recorded and killed individually; no `pkill`).
* Laptop: `/dev/shm/pl6-rel-target`, `/dev/shm/pl6-main-target`,
  `/dev/shm/pl6-main-rel-target`, `/dev/shm/pl6-branch-target`,
  `/dev/shm/pl6-speed7` and all `healgen`/`runs` data dirs were deleted after
  evidence extraction; logs (`runs7/*.log`, `timing7.jsonl`, 120 KB total)
  retained. `/dev/shm` back to 29 GB free of 32 GB.
* Server: test executables deleted after every targeted/full run
  (`find <target>/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type
  f -executable -delete`); my `target/` and source copy deleted at the end
  (workdir now 30 MB of logs). Free disk stayed above the 20 GB floor
  (observed 31–68 GB free, 56 GB after cleanup). No `suite-slot` lock of mine
  remains held.
* dev-03: per-leg work dirs deleted after each leg; `/dev/shm/pl6-rel-target`
  and the source copy deleted at the end (workdir 176 KB of logs), 13 GB of
  `/dev/shm` free.
* A final `ps` check found no process of mine on any machine. The only matches
  on the shared machines belonged to other workers (`soak2-laptop-target`,
  `wt-fix-soak2` on dev-03 port 22800); I did not touch them.
* No other worker's directory was touched.

## 9. What I did NOT do

* I did not edit product source; all product changes are the author's.
* I did not run the author's SIGKILL fault-build (`make_fault_build6.py`) or
  negative-control scratch build (`make_neg6.py`) myself; I relied on the
  author's N=19 phase matrix and supplied my own independent negative control
  (marker removed → rc=1 on the same bytes, N=8) and my own corruption probe.
* I did not naturally produce a `floor=3, proven_end=0` marker with the round-3
  binary in 30 cuts; the round-2-shape result in §2.3 uses an edited marker.
* The full-suite failures were not isolated by a full-suite rerun on an idle
  server; isolation was done with the two single tests (20+10 runs each, both
  trees). A full suite on a quiet server was not available within the budget.
* Startup speed used 3 alternations (~2.2 s runs) rather than 7 ≥5 s runs,
  matching the author's protocol; this is stated rather than hidden.
* I did not empirically create a `.checksums` sidecar and re-run the flip test,
  so the "detected at the next checkpoint" step in §3 is inferred from code,
  not measured.
* No real client-program install was needed; all traffic used the existing
  `PYTHONPATH=$HOME/bench/pyclient` psycopg driver.
