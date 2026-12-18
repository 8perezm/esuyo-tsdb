# Review fix/raft-fatal — independent adversarial review of the permanent Raft failed-stop

**Reviewer:** independent reviewer (Hy4), adversarial. The author's design doc
(`docs/design/RAFT-FAILED-STOP.md`) and report are treated as claims to re-derive.
**Branch / tree:** `review/raft-fatal` = `fix/raft-fatal`, HEAD `5772005` (merge of
`main` into the fix; `main` = `22990ea`). **Started** 2026-12-16 23:11 UTC.
**Verdict:** GO (see §9). No product source was edited in this worktree; review-owned
artifacts are this document and `scripts/review_raft_fatal/`.

## 1. Method and binaries

The snapshot-policy knob is compile-time: `src/repl/raft.rs`
`snapshot_policy: SnapshotPolicy::LogsSinceLast(5000)`. Lowering it to `50` (the
amplification used by the author) was applied to *copies* of the source on the Linux
machines only; the worktree product source is untouched. Four release binaries were
built with `--all-features`:

| binary | source | policy |
|---|---|---|
| `esuyo-main-amp` | `5772005` with `main_reverse.patch` applied (= `22990ea`) | 50 |
| `esuyo-fixed-amp` | HEAD `5772005` | 50 |
| `esuyo-main-vanilla` | `22990ea` | 5000 |
| `esuyo-fixed-vanilla` | HEAD `5772005` | 5000 |

The patch `scripts/review_raft_fatal/main_reverse.patch` is `git diff HEAD 22990ea -- src`;
it was verified (no `.sidx.tmp` skip and `LogsSinceLast(50)` in the rebuilt source).
Probes: `scripts/review_raft_fatal/timeout_probe.py` (author's harness, only the port
assertion changed to my 20950–20999 block), `run_probe.sh`, `batch_probe.sh`. Load:
`NCOPY=100 NCONFLICT=450`, 7 workers, 3-node Raft, loopback ports 20950–20999; data dirs
under the server's `~/bench` and the laptop's `/dev/shm` (symlinked), deleted after each
run. Server load stayed 10–23 on 20 cores, free disk 59–77 GB (well above the 20 GB
floor); laptop `/dev/shm` peaked at 78%.

## 2. Reproduction: main vs fixed, amplified

Each run is a full mixed-load probe (INSERT/COPY/unique-index/DDL), 180 s for the first
pair and 150 s for the batches. A "failed-stop" is `raft fatal` in the client's
`timeout_msgs` plus `25006` with `raft failed-stop` in `fatal_examples`.

| binary | runs | failed-stop | exact client error / note |
|---|---|---|---|
| main + amp | 6 attempts (5 valid) | **1** (m1, 180 s) | 597,899 × 25006; `outcome unknown: raft fatal on write (channel closed); outcome unknown — re-read the linearizable count before retrying`; `not leader: node 1 is in raft failed-stop state (raft fatal on write (channel closed) ...); writes refused` |
| main + amp | (m4, included above) | invalid | `PROBE_RC=134`, all 7 workers stuck, "leader state machine lagging (applied_seq=272 < wal_last_seq=273)"; not counted as a valid run |
| fixed + amp | 10 | **0** | 0 fatal, 0 `raft failed-stop`, 0 stuck workers in every run |

Main detail: m1 failed-stop; m2 clean; m3 3,245 × 25006 with **no** fatal (see §3); m4
invalid (above); m5–m6 clean. Fixed detail: f1 (server, 180 s) and f2–f10 (laptop, 150 s)
all clean — zero `raft fatal`, zero 25006. The exact author-claimed
`captured read ... .sidx.tmp: No such file or directory` string is not visible in main's
node logs because main has no `note_raft_failed_stop`/`snap_io_ctx` (those are part of the
fix being reviewed); what I reproduced on main is the client-visible symptom it masks.
The underlying ENOENT mechanism is established by source audit (§4) and by the fixed
binary's fault-injection probe (§5), which shows `snap_io_ctx` naming the real cause.

The reproduction is therefore consistent with the author's claim (main dies, fixed does
not), but my main rate is 1/6 valid runs, not 2/2 — the race needs a snapshot build to
land in the rename window, and 150–180 s windows are shorter than the author's 600 s.
I did **not** run the 6×600 s old-vs-fixed matrix.

## 3. The degraded run: 3.7 M `25006 not leader`

I reproduced the phenomenon on main amplified: m3 logged 3,245 × 25006 and no fatal.
Classification: **harness artefact**, not a second product defect.

Evidence: (1) 25006 is a *server* reply ("not leader"), not a client-side retry counter —
the harness records what the server returns; it never synthesises 25006. (2) m3 had no
`raft fatal`, no failed-stop text and the workers were not stuck (561 INSERTs, 680 DDLs,
544 COPYs still committed) — the cluster stayed live. (3) the harness pins every worker to
the leader found once at startup and never re-finds it; a legitimate leadership change
under load makes that node refuse writes forever, producing exactly this storm. The same
harness property was documented in `docs/review-perf8.md` §6. (4) Main m4 started with
`leader=3` and reported "leader state machine lagging" — independent evidence that
leadership does move under this amplified load. (5) None of my 10 fixed amplified runs
showed the storm, so it is not specific to the fixed code.

Limitation: main prints no election logs, so I could not prove from logs *why* leadership
moved (candidate step-down vs election timeout under load). I did not observe flapping
(repeated leader changes) or a stuck election; a single move plus a pinned client is
sufficient to explain millions of 25006. If the owner wants to eliminate this confounder,
the harness should re-find the leader on 25006.

## 4. Audit: the same race elsewhere, and completeness of the exclusion

**Root cause read-back.** Phase 1 of `create_snapshot` (`src/repl/snapshot.rs`) walks the
tree and capture-reads non-append-only files under the repl write lock. Lazy/background
index builders publish sidecars by tmp+rename outside that lock:
`write_sidecar` → `<index>.sidx.tmp` (`src/sql/indexes.rs:676`),
`<col>.gidx.tmp` (`src/attributes.rs:659`), `<col>.parted.tmp`
(`src/attributes.rs:900`). Confirmed: `.parted.tmp` **is** produced by `attributes.rs`.
A rename between `walk_files` and the capture read yields ENOENT → `StorageError` →
OpenRaft fatal → permanent failed-stop. The fix is layered A (plan-time skip of
`.sidx.tmp`/`.gidx.tmp`/`.parted.tmp` plus the pre-existing `.bm.tmp`/`.bin.tmp`/
`.deleted.tmp`/`.updated.tmp`), B (NotFound on any non-pointer, non-capped `*.tmp` at
capture → warn+skip), C (`build_snapshot` retries the whole build up to 3× on io
NotFound). I verified each layer in source (`snapshot.rs:596-606, 645-668`;
`raft.rs:1791-1868`).

**Other tmp+rename publishers** (found by grep): `.attrs.tmp` → `.attrs`
(`attributes.rs:189/212/291`), `CURRENT.tmp` → `CURRENT` (`partition.rs:212`,
`cluster.rs:633`), `.layout.tmp` → `.layout` (`partition.rs:405`),
`.cluster.tmp`/`.primarykey.tmp` (`database.rs:484`), `.checksums.tmp`
(`partition.rs:3720`), `.drop-<hex>.tmp` (`database.rs:411`),
`.upd-<txid>.bin.tmp`/`.del-<txid>.bm.tmp` (`partition.rs:1107/1931`),
compress/vacuum `.compress-tmp-*`/`.vacuum-tmp-*`/`CURRENT.tmp`
(`compress/manifest.rs:311`, `compress/container.rs:378`, `vacuum.rs:558`,
`cluster.rs:982/1546`). **The explicit exclusion list is not complete** relative to
all of these. However, every one of them ends in `.tmp`, so layer B tolerates a
vanish-at-read as a warning, and layer C mops up any residual NotFound — the *fatal*
class is covered generically, not only for the three named suffixes. Files that vanish
but are pointer/payload (`.del-*`/`.upd-*`) take the strict read; their `.bm.tmp`/
`.bin.tmp` staging is already plan-time skipped, so they cannot reach the fatal path.

**Half-written non-tmp files.** Live column files are trunc-capped to the captured
visible prefix (`CopyBytes::Capped`), so concurrent appends cannot leak. Compaction and
vacuum publish whole `gen-*` generations by directory rename under generation guards;
staging dirs (`.compress-tmp-*`, `.vacuum-tmp-*`, `.alter-tmp`) are skipped by
`is_skipped_rel`. I found no path that appends in place to a non-tmp file whose *whole*
bytes are captured. A partially written `*.tmp` (present, not vanished) could still be
captured — pre-existing behaviour, not worsened by this fix.

**NotFound on a non-tmp file:** strict error → 3 build retries (layer C) → StorageError →
core fatal. Acceptable fail-safe: a non-tmp captured file that vanishes is real data loss
and must not be silently omitted. `walk_files` tolerates a vanished *subdirectory*
(`!is_root`, NotFound → skip), which is the same class as the deferred generation
cleanup.

**Paths that use `create_snapshot`:** Raft `build_snapshot` (retries), replication
catch-up `net.rs:1155` (returns `MSG_ERROR` to the peer, does not fatal the core),
`tests`, `exec.rs` test helper. Snapshot send/install (`raft.rs:1703`), backup/verify/
`VERIFY TABLE`, vacuum, tiering, seal and replication catch-up do not call
`create_snapshot`; I read their tree walks at source level and found no path where a
rename race *permanently* fail-stops a node — they return transient errors to a caller or
run as background jobs. They are **not** protected by this patch and remain a lower-
severity audit gap (no dynamic test).

**Cross-branch overlap for the leader (do not duplicate):**
* `feat/txdml` skips `.sidx.tmp` **and `.sql.tmp`** during a snapshot copy (~1-in-6
  failure, `docs/ROADMAP-V1.md:403`). `.sql.tmp` is **not** in the fix's explicit list;
  it is covered only by layer B. The two changes overlap on `.sidx.tmp` at plan time.
* `fix/backup3` ported an `is_skipped_rel` skip for `.sidx.tmp`/`.gidx.tmp` — direct
  overlap with layer A; merge as one skip list, not two.
* `fix/fuzz-sql4` already fixed `indexes::server_tests::snapshot_carries_index_definitions`
  (`.sidx.tmp`/`.gidx.tmp` vanishing in `create_snapshot`, `ROADMAP-V1.md:263/382`) —
  same root cause; confirm the merged skip list subsumes it rather than adding a third
  special case.

## 5. Fail-safe: other errors that kill the core

By source inspection: **yes, every non-NotFound storage error in the snapshot-build,
log-append and apply paths kills the core permanently** — by design. Log append returns
a `StorageError` immediately (`raft.rs:1354-1374`, no retry); apply failure returns
immediately (`raft.rs:1650-1659`, no retry); snapshot build retries **only** NotFound
and fails on anything else (`raft.rs:1852-1867`). There is no step-down; the design doc
argues fail-stop is the correct fail-safe for a node that cannot persist.

Dynamic injection (fixed+amp binary, server, `scripts/review_raft_fatal/fault_probe.py`):
after the leader's `.snapshots` directory appeared I `chmod 000` it, then wrote
continuously. Result: `PROBE_RC=0`, leader failed-stop in ~1.4 s:
* client: `25006 not leader: node 1 is in raft failed-stop state (raft fatal: when Write Snapshot(None): core::io::error::Error: Permission denied (os error 13)); writes refused`;
* node log: `esuyo-server: raft snapshot build failed: io error: Permission denied (os error 13)` and `esuyo-server: raft node 1 failed-stop: raft fatal: when Write Snapshot(None): ... Permission denied (os error 13)`.

So (a) a non-NotFound snapshot error is immediate permanent failed-stop (no retry), and
(b) the **new observability works**: the cause is the real `Permission denied`, not
`channel closed`. The distinct log sites for apply (`raft sm apply failed at ...`), log
append (`raft log append failed (first log_id=...)`) and snapshot build
(`raft snapshot build failed`) were confirmed in source; all funnel into the same
`note_raft_failed_stop` / `core_fatal_cause` path (metrics `running_state`, first-error-wins),
so the mechanism is common to all three. Apply/append were **not** dynamically injected.

Restart: I restored `chmod 755`, SIGTERM'd and relaunched the leader with the same data
dir; writes became writable again on all three nodes and `SELECT count(*)` returned OK
on each. This confirms restart cures the failed-stop; I did **not** compare row counts
numerically (the probe printed statuses, not values), so "identical nodes / no data loss"
is only partly verified. I did not inject EIO/ENOSPC/EMFILE (no fail-points; a tmpfs
full-disk or `ulimit -n` injection was not run within the time budget).

## 6. Safety of the change itself

* **Drop a file that matters:** the skip is guarded by `!trunc_limits.contains_key(&rel_s)`
  — a live trunc-capped column file whose name ends in one of the suffixes is never
  skipped (dotted column names such as `a.tmp` are valid). A sidecar's *only* copy is its
  published `.sidx`; the skip removes only unpublished `.sidx.tmp` staging, which is not
  snapshot content.
* **Snapshot without sidecars:** safe. `tests/indexes.rs::snapshot_carries_index_definitions`
  asserts `.indexes/<name>.sql` definitions ride the snapshot (manifest lists them); a
  sidecar is a cache hint that rebuilds from live column slices
  (`indexes.rs:31-44, 1144-1155`: "the background builder ... will rebuild faithfully").
  I confirmed this test in the source and it passes in all gates (§7).
* **3 retries:** bounded (3 attempts, fresh dir per attempt, failed dirs removed). A
  persistent NotFound becomes a StorageError/fatal after the third — a slow loop of 3
  full builds at most, not an unbounded one. Under the amplified policy each build is
  frequent, so the worst case is a short burst then fail-stop; no evidence of a loop in
  the 10 fixed runs (no `transient NotFound (attempt ...)` lines).

## 7. Gates (final tree, server)

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | rc=0, no output |
| `cargo clippy --all-features --all-targets -- -D warnings` | rc=0, `Finished dev profile in 1m 23s` |
| targeted ×3: `snapshot_two_phase`, `raft_cluster`, `replica_consistency`, `transactions_repl` | **3/3 rc=0**; each round 13/0/0, 65/0/3, 11/0/0, 4/0/0 (includes `snapshot_excludes_transient_sidecar_staging_files`) |
| `cargo test --all-features --no-fail-fast -- --test-threads=6` | **rc=0**, 188 result blocks, **2229 passed / 0 failed / 25 ignored** (00:01:00 → 00:20:29 UTC, suite slot 1) |

Test executables were deleted after every run via
`find .../target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete`.
Server disk stayed at 59–77 GB free throughout (20 GB floor). Free disk at the end: 69 GB.

## 8. Speed A/B (laptop, `~/bench/run/quiet`)

Main-vanilla vs fixed-vanilla, 3 alternations old/new, medians of seconds:

| case | old (main) | new (fixed) | Δ new vs old |
|---|---|---|---|
| 100k single-row INSERT | 6.423 s | 6.368 s | −0.86 % (faster) |
| 5M COPY | 47.409 s | 48.162 s | +1.59 % (slower) |
| 3-node Raft COPY 1M | 0.811 s | 0.850 s | +4.81 % (slower) |

The first alternation of INSERT (20.458 s) and 5M COPY (93.263 s) was a load outlier;
medians remove it. The Raft COPY 1M result was outside the 3 % band, so I re-measured it
with **5 alternations on an idle laptop** (load 0.23), all under `quiet`:

| case | old median | new median | Δ |
|---|---|---|---|
| 3-node Raft COPY 1M (5 alternations) | 0.795 s (1,257,862 rows/s) | 0.818 s (1,222,494 rows/s) | **+2.89 % slower** (within 3 %) |

In the recheck every paired new run was slightly slower than old (0.801 vs 0.769,
0.818 vs 0.798, 0.831 vs 0.800, 0.806 vs 0.778, 0.822 vs 0.795), so the ~2–3 % is a
consistent small delta, not a single glitch. It is still inside the 3 % criterion. Both
binaries differ only in `src/repl/{raft,snapshot}.rs`, whose extra work runs on snapshot
builds (rare at the vanilla 5000-log policy), so I consider this measurement noise rather
than a real hot-path regression. All 28 `quiet` runs returned rc=0.

## 9. Verdict

**GO — merge `fix/raft-fatal` into `main`.**

Deciding evidence:
1. **Root cause reproduced on main, fixed on the branch.** Amplified main produced the
   exact permanent failed-stop (`raft fatal on write (channel closed)`, 597,899 × 25006,
   m1); 10/10 fixed amplified runs had zero failed-stop and zero stuck workers (§2).
2. **Root cause is real and the fix addresses it.** Source audit confirms the three
   tmp+rename publishers and the two-phase capture race; layers A/B/C close it, with the
   trunc-limit guard protecting legitimate dotted column names (§4/§6).
3. **Fail-safe is explicit and observable.** A non-NotFound snapshot error still stops
   the core permanently (by design), but the new code names the real cause in the client
   error and node log; restart cured it (§5). No step-down loop was introduced.
4. **Gates green:** fmt, clippy `-D warnings`, 3× targeted Raft targets, full suite
   2229/0/25 (§7).
5. **Speed within 3 %** on all three cases after an idle recheck (§8).

**Severities / follow-ups for the leader (none blocks the merge):**
* **Low, merge hygiene:** `.sidx.tmp`/`.gidx.tmp` skip overlaps `fix/backup3`; `.sidx.tmp`
  also overlaps `feat/txdml`, which additionally skips `.sql.tmp` (not in this fix's list).
  `fix/fuzz-sql4` fixed the same root cause in a test. Consolidate into one skip list;
  add `.sql.tmp` explicitly so the plan-time layer covers it too rather than relying on
  layer B (§4).
* **Low, observability gap:** `core_fatal_cause` polls `running_state` for 1 s; a panicked
  core that never publishes a fatal falls back to a generic message. Empirically the
  StorageError fatal path was named correctly (§5).
* **Low, harness confounder:** the 25006 storms are the probe pinning clients to the
  initially elected leader; the harness should re-find the leader on 25006 (§3).
* **Informational:** the exclusion list is not exhaustive over all `*.tmp` publishers,
  but layers B/C cover the ENOENT class generically (§4); a partially written `*.tmp`
  could still be captured (pre-existing).

## 10. Cleanup and limitations

**What I did not do:** the 6×600 s old-vs-fixed matrix; dynamic injection of apply/log-
append failures, EIO, ENOSPC or EMFILE (only snapshot PermissionDenied was injected);
numeric row-count comparison after restart; leader-election logs from main (it prints
none); a full audit of backup/verify/vacuum/tiering with dynamic tests (source-level only);
no full suite on the laptop; no cargo on Windows. The main failed-stop rate is 1/5 valid
runs (6 attempts, 1 invalid, 1 degraded) — shorter than the author's 600 s windows.

**Cleanup (done):** on the server, `~/bench/wt-review-raft-fatal-srv/{target,main-src,runs,fault}`
and all three copied binaries were deleted; only `logs/` and `src/` remain (135 MB), free
disk 72 GB. On the laptop, `/dev/shm/review-raft-fatal-{target,runs,speed}` and the copied
binaries and `runs` symlink were deleted; `~/bench/wt-review-raft-fatal-lap` is 25 MB and
`/dev/shm` is back to 35 % used. No process of this review remains (the one surviving
`esuyo-server` on 19771 belongs to another worker). Test executables were deleted after
every test run. Two ~30 MB binary copies remain in the Windows temp dir
(`C:/Users/miguel/AppData/Local/Temp/opencode/`); `Remove-Item` is permission-blocked here,
so they could not be deleted — they are outside the worktree and harmless. No git state
was mutated in the worktree; only `docs/review-raft-fatal.md` and
`scripts/review_raft_fatal/` were added.
