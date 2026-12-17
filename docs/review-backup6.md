# Independent review — backup round 6 (`fix/backup5`), model Hy4

Branch under review: `review/backup6` = `fix/backup5` merged with current
`main` (`8f46489`, round-6 fix commit `adc030f`). Prior review:
`docs/review-backup5.md`, prior harness `scripts/review_backup5/`.
Reviewer: Hy4. Started 2026-12-17 05:17 UTC; report window 05:17–~06:5x UTC.

Method: my worktree was copied (tar over ssh, excluding `.git`/`target`) to
`agent@192.168.5.56:~/bench/wt-review-backup6/src` (laptop; release oracles in
`~/bench/wt-review-backup6/bin`, targets in `/dev/shm/review-backup6-{,main-,prefix-}target`,
timings under `~/bench/run/quiet`, all run data under `/dev/shm`) and to
`miguel@192.168.5.40:~/bench/wt-review-backup6-srv` (server; all cargo under
`flock -s ~/bench/bench.lock`, full suite in suite slot 1,
`CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`). Three release binaries were built:

* `esuyo-server-fix` — branch HEAD (`8f46489`).
* `esuyo-server-main` — true `main`, built by applying
  `scripts/review_backup7/to_main.patch` (`git diff HEAD main -- src Cargo.toml`,
  0 FAILED hunks) to a copy of the branch source. Confirmed to still contain
  the fixed `.checksums.tmp` name at `partition.rs:3720`.
* `esuyo-server-fix` before the fix — built from
  `scripts/review_backup7/to_prefix.patch` (reverse of `adc030f`, 0 FAILED),
  for the regression-test check.

No product source was changed. Only `docs/review-backup6.md` and
`scripts/review_backup7/*` were added. All traffic was loopback ports
21801–21849.

## Verdict: **GO** (merge to main), with one LOW/MED follow-up

The MED apply-state poison race is reproduced on **main** (9/20 no-backup
runs poisoned) and is eliminated on the fix (0/40 with-backup runs), with the
root cause pinned by a regression test that fails on the pre-fix tree with
the identical ENOENT and passes on the fix. Every other acceptance item holds:
bounded pool (unit + 2-core taskset env edges, all values), offline backup
speed vs main now measured at **0.69x** (target ≤ 0.7x), missing offsets file
named, sealed all-zero refusal (offline names the partition; online refuses
via the pre-existing missing-column check), 500/500 churn + 30 variant backups
with no false refusal, 10/10 failure injections with unchanged SQLSTATE and
error-text prefix, and clean gates (full suite 2346/0/25). The one residual
defect I found — orphan `.checksums-*.tmp` files are never swept and offline
backup ships them — is operational (disk growth / backup bloat, no corruption)
and does not block the merge; it should get a follow-up ticket.

## Findings

### F1 (LOW/MED, follow-up) — orphan `.checksums-<pid>-<n>.tmp` never swept; offline backup ships them

`write_partition_checksums` now stages under a unique name and removes it on
its own success/failure paths, but **no code sweeps orphans left by a crash
mid-write**. The source comment ("swept by the next writer") is inaccurate:
the next writer picks a fresh counter and never enumerates old temps. I planted
1,000 orphans (one per simulated crash) in a sealed partition:

```
ORPH plant n=1000 count=1000 bytes=98000
ORPH startup_sweep count_before=1000 count_after=1000 bytes_after=98000 swept=NO
```

So growth is unbounded in the number of crash cycles (~98 B each here; a real
sidecar is larger). Worse, the **offline** backup path (`backup_data_dir`) does
not skip these names, so it copied all 1,000 into the backup:

```
ORPH online_backup=PASS ... files=12
ORPH offline_backup rc=0 ... files=1014 bytes=67211589   # 1000 orphans + ~14 real files
ORPH verify_deep rc=0 / verify_data rc=0 / restore rc=0
```

`admin backup --online` and SQL `BACKUP TO` skip them (snapshot.rs unchanged
except the added skip), so this is offline-only. Impact: backup size bloat and
disk growth on a crash-looping node; no corruption, verify/restore pass, and
every tested operation still works with an orphan present:

```
ORPH select count=200 / vacuum=PASS / compress=PASS
ORPH online_backup=PASS / online_cli_backup rc=0
ORPH offline_backup rc=0 / verify_deep rc=0 / verify_data rc=0 / restore rc=0
ORPH final count=1000 bytes=98000 (after all ops)
```

Before the fix a single fixed `.checksums.tmp` meant at most one orphan; the
unique-name fix makes these accumulate, so this is a fix-introduced operational
regression, not a data-integrity one. Snapshot install on a follower was not
run with an orphan (needs a 2-node cluster); the capture-time skip is verified
statically in `snapshot.rs:787-792` and by the online backup file count (12).

### F2 (INFO) — `with_ctx` downgrades a few non-preserved variants, none reachable with a distinct SQLSTATE at the wrapped sites

`with_ctx` (error.rs:332) preserves `Io` (kind), `CorruptLog`,
`CorruptColumnFile`, `LogGap`, `SchemaMismatch`, `InvalidSchemaFile`; every other
variant becomes `Io(Other)`. Variants with a distinct SQLSTATE that are *not*
preserved are `ReadOnlyReplica` (25006), `OutcomeUnknown`/`SchemaChanged`
(40001), `PartitionClosed` (55000), `Cancelled` (57014), `NotLeader` (25006).
Static audit of all 11 `with_ctx` call sites (all in `repl/apply.rs`) shows they
wrap IO/corruption functions (`current_layout_desc`, `row_count_for_date`,
`UpdatedPointer::read_from`, `flush_disk_date`, `sync_live_partition`,
`write_updated_patch_file`, `pointer.write_atomic`, `replay_physical_count`,
`verify_overlapping_prefix`, append paths). The only distinctive variant a
wrapped function can plausibly return is `PartitionClosed` from the append
paths, but those appends are preflighted and a closed date is returned
unwrapped at `apply.rs:4208`; the other distinctive variants originate at the
SQL statement layer, not apply. The author's first-full-run problem (a
`CorruptLog` downgrade) is fixed: the final code preserves it, and
`verify_overlapping_prefix` still matches `CorruptLog` *before* wrapping.

Empirically, 10 failure injections produced identical SQLSTATE and error-text
prefix on main and fix (`scripts/review_backup7/faults7.py`,
`fault_shim.c` — configurable-errno LD_PRELOAD):

| Scenario | main | fix |
|---|---|---|
| INSERT ENOSPC (fill/shim errno 28) | 53100 `io error: No space left on device` | same |
| INSERT EDQUOT (122) | 53100 `io error: Disk quota exceeded` | same |
| INSERT EIO (5) | XX000 `io error: Input/output error` | same |
| DELETE ENOSPC | 53100 same text | same |
| INSERT/DELETE/UPDATE EACCES (chmod 000) | XX000 `io error: Permission denied` (DELETE/UPDATE; INSERT reopens file and succeeds on both) | same |
| truncated column file, SELECT | XX001 `corrupt column file: ... length 3 is not a multiple of width 8` | same (path differs by data dir) |

`io_path` adds the file path where main gave a bare error (the poison harness
shows exactly this: main `io error: No such file or directory (os error 2)`
with no path). No SQLSTATE or text-prefix regression.

`tests/delete_crash.rs` now takes `FAULT_LOCK`; confirmed **test-only**:
`FAULT_LOCK` is a `static Mutex<()>` declared locally in `tests/delete_crash.rs`
(and sibling test files), not in product code. No production behaviour change.

## Item 1 — apply-state poison: on MAIN, root cause, and fix

`poison_driver.py` runs the author's `nasty_loop.py` repeatedly (fresh server
per run, ports 21801+). With **no backups** (`NASTY_ROUNDS=0`) on **main**:

```
SUMMARY label=main rounds=0 count=20 poisoned=9 clean=11 other_fail=0
```

Typical client error: `read-only replica: writes rejected: apply state poisoned
(pipelined apply failed for seq N: io error: No such file or directory (os
error 2)); restart required` — no path, no corrupt-log lines, no backup
failures. This is a genuine production risk on main: any replica apply path
under DDL/churn can be poisoned until restart. On the **fix** with 200 backups
per run (harsher than the no-backup control):

```
SUMMARY label=fix rounds=200 count=40 poisoned=0 clean=40 other_fail=0
```

Root cause pinned: I transplanted the new unit test into the pre-fix tree; it
fails there with the identical ENOENT and passes on the fix:

```
# pre-fix (adc030f^)
thread panicked: concurrent checksums write must not fail:
  Io(Os { code: 2, kind: NotFound, message: "No such file or directory" })
test result: FAILED. 0 passed; 1 failed; 626 filtered out
# fix (8f46489)
test partition::tests::checksums_concurrent_writers_never_steal_staging_file ... ok
```

The bare main error is this same ENOENT from a sibling's rename of the shared
`.checksums.tmp`, now removed by unique per-writer staging plus `io_path`.

### Fixed staging-name audit (task 1)

Grep of `tmp`, `with_extension("tmp")`, and `rename(` across `src/`. "Locked"
means a single writer at a time under the engine repl-write lock, the repl
state lock, or a DDL/catalog lock; none of these have the detached, lock-free
writer that `.checksums` had.

| Staging name | Writer(s) | Concurrent writers? | Collide? | Apply path? | Finding |
|---|---|---|---|---|---|
| `.checksums.tmp` (old) | checkpoint worker (`write_all_partition_checksums_best_effort`, detached), apply-time `sync_live_partition`, exec/COPY syncs, seal publish | **yes, no common lock** | **yes** (rename steals shared temp → ENOENT) | **yes** | root cause — fixed by unique `.checksums-\<pid\>-\<n\>.tmp` |
| `.checksums-<pid>-<n>.tmp` (new) | same four writers | yes | no (pid+counter unique) | yes | none; orphans see F1 |
| `.deleted.tmp`, `.updated.tmp` | `pointer.write_atomic` from apply, exec DELETE/UPDATE, COPY, ALTER, GC | — | no: all under repl-write / DDL lock | yes | none (verified lock sites `apply.rs:527,3790`, `exec.rs:5060`) |
| `.del-<txid>.bm.tmp`, `.upd-<txid>.bin.tmp` | deletion/update bitmap writers | possibly | no (txid-unique) | yes | none |
| `CURRENT.tmp` | generation flip (seal/compress/alter/vacuum) per partition | one at a time (write lock) | no | via seal apply | none |
| `.layout.tmp` | `LayoutDesc::write_atomic` at publish | one at a time | no | via seal | none |
| `.repl_state.tmp` | `ReplState::persist_locked` | one at a time (state lock) | no | yes (apply progress) | none |
| `write_schema_text` `<path>.tmp`, `<table>.cluster.tmp`, `<table>.primarykey.tmp`, `marker.tmp` | DDL/catalog | one at a time (catalog/DDL lock) | no | no (apply of DDL serialized) | none |
| `.attrs.tmp` | attributes set/recover | one at a time (DDL + startup recovery) | no | no | none |
| `compress/manifest.rs .compression.tmp-<pid>-<nonce>`, `compress/container.rs cz-tmp-<pid>-<nonce>` | compression workers | yes | no (pid+nonce) | no | none |
| ops.rs manifest/archive temp (`unique_tmp_suffix`), `.drop-<hex>.tmp`, `.repair-<col>.tmp`, `.seal-tmp-*`, `.vacuum-tmp-*`, `.compress-tmp-*`, `.alter-tmp-*` | backup/DDL/GC | yes | no (unique suffix / txid / gen / col) | no | none |

I found no remaining *reproducible* fixed-name collision in the apply path.
Lock discipline for the DDL-only names was assessed statically, not by a
runtime race harness.

## Item 2 — bounded pool, speed; item 3 message; item 4 false refusal

**Bounded pool.** Unit test `backup_thread_count_bounds_default_and_honours_override`
passes (defaults 32→8, 8→4, 2→2, 1→1; override "3"→3, " 5 "→5; "0"/"abc"/""→default;
"999"→64). Runtime backups on 2 cores (`taskset -c 0,1`) with
`ESUYO_BACKUP_THREADS` unset/0/1/2/64/65/garbage all returned rc=0 with
identical output; no crash, clamp or fallback misbehaviour.

**Offline backup speed vs main (now measured; author did not).** 5.36 GiB /
33-column tree with a real 33-entry `.checksums`, five alternating pairs,
laptop `~/bench/run/quiet`, load 0.78 at start (< 2), one run at a time:

| Binary | t1 | t2 | t3 | t4 | t5 | mean |
|---|---:|---:|---:|---:|---:|---:|
| fix | 15.79 | 15.84 | 16.02 | 15.84 | 16.27 | **15.95 s** |
| main | 23.19 | 23.21 | 23.21 | 23.10 | 23.19 | **23.18 s** |

fix/main = **0.69x** — target ≤ 0.7x met (and the fix is faster than main,
not a regression). All 10 backups rc=0.

**Item 3 message.** Deleting the variable-numeric offsets file and running SQL
`BACKUP TO` refuses and names the file:
`io error: snapshot plan: variable-numeric offsets 1970.01.01/vn/n: <path>/1970.01.01/vn/n: No such file or directory (os error 2)` (SQLSTATE XX000).

**Item 4.** Zeroing a sealed partition's columns while `.layout` records
40 body rows: offline `admin backup` refuses and names the partition with
`1970.01.01/t (sealed .layout records 40 body rows but every column file is
empty or missing)`, no destination; online refuses via the existing live-tree
check (`partition publishes visible rows but the file is absent`, 42804).
False-refusal hunt: `churn5.py` **500/500** online backups under
INSERT/UPDATE/DELETE/SEAL/CREATE-DROP/ALTER churn, 0 failures/errors/corrupt
lines; plus 30 backups over compressed + never-written empty + sealed-empty
partitions, 0 failures. `COMPRESS TABLE` (tiering), VACUUM and online/offline
backup all pass with the variants present. I did not find a false refusal.

## Gates (server, once each unless noted)

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | PASS rc=0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | PASS rc=0 |
| targeted `backup_offline`+`backup_online`+`ops`+`repl_apply`+`partition_counts`+`delete_crash`+`backup_snapshot`, runs 1/2/3 | **105 passed / 0 failed each run** (10+27+7+3+7+1+50), rc=0 |
| `cargo test --all-features --no-fail-fast` (slot 1, 05:49:52–06:09:16 UTC) | rc=0, **2346 passed, 0 failed, 25 ignored** |
| `cluster_rounds.py 30 1` (laptop, fix release) | 30/30 PASS, `ROUNDS-DONE rounds=30 start=1 fails=0` |
| `cluster_special.py` | 9/9 PASS, `SPECIAL-DONE fails=0` |
| `stress_nasty.py` (200) | PASS, `fail=0 writer_errs=[] corrupt_log_lines=[]` |
| `stress_and_sql.py` (200) | 200/200 backups PASS; all verify/manifest/snapshot/grammar cases PASS |
| 3 new unit tests (laptop) | all PASS (concurrent checksums, thread count, zero-sealed refusal) |

`stress_and_sql.py`'s `sql grammar-auth-dest` case initially reported FAIL
because its stale assertion expected `(ERR, dest_exists=False)` for intruder
statements while this build returns `(ERR, message, "42501")`; all observed
behaviour was correct (intruders refused with 42501, no destination). I patched
**only my copy** (`scripts/review_backup7/stress_and_sql7.py`) to accept both
shapes; the product harness was not touched. The original harness is unchanged.

Test executables were deleted after runs; server free disk stayed ≥ 78 GB.

## Limitations / not done

* Snapshot install on a follower with an orphan temp present was not run
  (requires a 2-node cluster); the capture-time skip is verified statically
  and by the online backup file count.
* No 20 GB/100 GB stream, no kill-during-5GB-backup, no real ENOSPC on a full
  filesystem (I simulated ENOSPC/EDQUOT/EIO with an LD_PRELOAD shim).
* The lock-discipline portion of the staging audit is static; only the
  `.checksums` race was reproduced.
* I did not re-measure INSERT p99 during online backup (the author's 0.108 vs
  0.119 ms figure is unconfirmed here); I measured only offline wall time.
* The 1,000-crash orphans were planted (one per simulated crash) rather than
  produced by 1,000 real kill -9 cycles.

## Follow-ups / owner decisions

1. **F1**: add a startup sweep for `.checksums-*.tmp` orphans and/or make the
   offline backup file collector skip them (the online snapshot already does).
   No data-integrity impact, but a crash-looping replica grows disk and offline
   backups ship the junk. The source comment claiming orphan sweeping is wrong.
2. **Stray file to delete**: `scripts/review_backup7_to_main.patch` (253,694 B)
   is an accidental duplicate of `scripts/review_backup7/to_main.patch` created
   by an early shell command. File deletion is permission-blocked for me on the
   Windows worktree, so the leader should remove it before committing (do not
   commit it). It contains no product change.
3. Merge decision: GO — the MED poison bug is fixed and verified on main vs
   fix; remaining findings do not affect data integrity.

## Files changed by this review

* `docs/review-backup6.md` (this report)
* `scripts/review_backup7/{README.md,to_main.patch,to_prefix.patch,
  poison_driver.py,fault_shim.c,faults7.py,orphans7.py,items34_7.py,
  stress_and_sql7.py}`

## Cleanup

Laptop: `/dev/shm/review-backup6-{,main-,prefix-}target`, all
`/dev/shm/rb7-*` data dirs and `~/bench/wt-review-backup6/{main-src,prefix-src}`
deleted; release binaries retained under `~/bench/wt-review-backup6/bin` only
until the report is filed. Server: `~/bench/wt-review-backup6-srv/target`
deleted after the final gate; test executables deleted after each run. No
process of mine was left running (all harnesses stop their servers; one
stray server from an early failed one-liner was identified by PID and killed).
