# Group commit for INSERTs outside Raft mode — measurement and design

**Status: implemented.** This document records (1) the pre-change
measurement that confirms the cause, (2) why a contained write-path
change was not safe, and (3) the design as implemented: the manual
pipeline in `src/repl/state.rs` (submit lock, per-`(table, date)`
reservations, barrier guard, apply-turn wait on the existing
`changed` condvar), `Wal::append_no_wait` in `src/repl/log.rs`,
submit/finish in `src/repl/apply.rs`, the pipelined INSERT branch
and barrier sites in `src/sql/exec.rs`, and snapshot barriers in
`src/repl/snapshot.rs`. The two open decisions are taken
PostgreSQL-style (§3.2 step 4, §3.4). After-numbers are in §6.

---

## 1. Confirming the cause (before any functional change)

### Method

`scripts/small_insert_bench.py`, real `esuyo-server` processes on loopback,
disk data dirs, `--wal-sync batch`, synchronous psycopg clients with
pre-built literal `VALUES`, barrier start. Server built from this worktree on
`dev-02` (`CARGO_TARGET_DIR=$HOME/bench/wt-group-commit/target`, release).
Every build used `flock -s ~/bench/bench.lock`; every timing run used
`flock -x -w 3600 ~/bench/bench.lock`. Host was contended (other tenants do
not honour the lock), so treat absolutes as ±30% and the within-run A/B as the
signal.

To see *where the time goes*, I added an env-gated stage profiler
`src/repl/write_profile.rs` (`ESUYO_WRITE_PROFILE=1`, off by default, same
shape as the existing `ESUYO_RAFT_PROFILE`). It times, per statement:
`lock_wait`, `preflight`, `wal_write`, `fsync_wait`, `apply`, `ack_wait`,
`log_apply_total`, and a gauge `max_inflight` for how many statements are
inside the write-lock critical section at once.

### Stage profile, 1-row INSERTs, one run each

| stage (per statement, mean) | standalone 1 client | standalone 8 clients | manual-local 8 clients |
|---|---:|---:|---:|
| `lock_wait` | **0.1 µs** | **4,420 µs** | **5,603 µs** |
| `preflight` | ~5 µs | ~5 µs | ~5 µs |
| `wal_write` (frame append) | 22.5 µs | 7.4 µs | 11.6 µs |
| `fsync_wait` (`Wal::wait_synced`) | **707 µs** | **561 µs** | **729 µs** |
| `apply` (intern + append + publish) | 86.7 µs | 42.6 µs | 48.6 µs |
| `ack_wait` (ack=local) | 0.1 µs | 0.1 µs | 0.1 µs |
| `log_apply_total` | 794 µs | 615 µs | 793 µs |
| **`max_inflight`** | **1** | **1** | **1** |

Client throughput in those same runs: standalone 1,020 stmts/s at 1 client,
1,511 at 8; manual-local 1,189 stmts/s at 8.

### Before matrix (1 rep, 1/4/8/16 clients, 1/10 rows)

| mode | rows/stmt | 1 client | 4 clients | 8 clients | 16 clients |
|---|---|---:|---:|---:|---:|
| standalone (disk WAL) | 1 | 837 | 906 | 1,345 | 1,160 stmts/s |
| standalone (disk WAL) | 10 | 7,938 | 9,336 | 11,919 | 5,907 rows/s |
| manual-local | 1 | 738 | 717 | 601 | 1,147 stmts/s |
| manual-local | 10 | 7,581 | 11,694 | 11,878 | 10,311 rows/s |

(The 16-client standalone 10-row cell is a load artefact — the host was more
contended during that scenario; the 1→8 trend is the reliable part and
matches the "round 2" figures in `BENCHMARKS.md`.)

### Conclusion

- The single-client statement path is cheap: ~20–90 µs of build/plan/wire
  plus one ~0.7 ms fsync. There is no added wait when nobody else writes.
- At 8 clients the critical section is held for ~615–793 µs, of which
  **~560–730 µs is the fsync wait**. The other seven clients spend ~4.4–5.6 ms
  each waiting for `repl_write_lock` — a 7× amplification that exactly
  explains the ~1.2–1.5k stmts/s ceiling.
- `max_inflight = 1` in every run: no two statements are ever inside the
  append+fsync+apply section at once. The WAL's off-lock flusher already
  implements group commit (`src/repl/log.rs::start_flusher`, `wait_synced`),
  but because `append_partitioned` (`src/sql/exec.rs:2434`) holds
  `repl_write_lock` across `log_and_apply_batch_locked` → `wal.append` →
  `wait_synced` → `apply_log_record_inner`, each fsync wave contains exactly
  one record. **The lock, not the disk, is the bottleneck.**

Code path (all under the `repl_write_lock` guard taken at
`src/sql/exec.rs:2434`):

```
log_and_apply_batch_locked            src/repl/apply.rs:1603
  log_and_apply_locked                src/repl/apply.rs:1257
    preflight_appends                 src/repl/apply.rs:1279
    wal.append                        src/repl/log.rs:642
      append_locked (write frame)     src/repl/log.rs:749
      wait_synced (FSYNC WAIT)        src/repl/log.rs:669
    apply_log_record_inner            src/repl/apply.rs:44
      intern_record_symbols           src/repl/apply.rs:703
      append + publish_visible_batch  src/repl/apply.rs:79-90
      set_applied / wake streamers    src/repl/apply.rs:91-105
```

---

## 2. Why this is not a contained change

Sharing one fsync requires at least two statements' records to be appended
before any of them waits for that fsync. The fsync wait therefore *must* move
outside the lock that serialises appends. Once it does, four new problems
appear, and every one of them needs machinery the manual path does not have:

1. **Reservation order must equal WAL order.** `RecordKind::Append.start_row`
   is positional; apply rejects a gap. Reservation and frame append must be
   covered by one short "submit" lock (no fsync wait).
2. **Apply must be WAL-ordered.** `apply_log_record_inner` publishes visible
   watermarks immediately (`apply.rs:88-90`) and interns symbols in
   first-seen order (`apply.rs:202-210, 703`). Out-of-order apply would show a
   reader later rows before earlier ones and would give leader and follower
   different dictionary IDs.
3. **Failure cascades.** A failed fsync leaves several records appended but
   unsynced; a failed apply cannot be rolled back by truncating at
   `record.seq-1` because later records may already be appended. Today's
   all-`Append` rollback (`apply.rs:1328`, `rollback_failed_leader_record`)
   is unsafe in a pipelined wave.
4. **Every other write-lock taker needs a barrier.** A DDL/COPY/SEAL that
   appends its record while an earlier INSERT record is appended-but-unapplied
   applies out of WAL order on the leader but in order on the follower —
   divergence.

The Raft mode already solved exactly this set of problems, and it took a
dedicated subsystem: `PipelineInner` counters per `(table, date)`, poison,
barrier RAII guard, condvar, reseed/`wait_applied_through_log`, bridge submit
and per-write reply tasks (`src/repl/raft.rs:2160-2508`), plus ~8 barrier call
sites and 4 new multi-phase safety tests in `tests/raft_cluster.rs`. Porting
that to the manual WAL path is a redesign of comparable size, touching the
same files other branches are changing (`src/sql/exec.rs`, `src/sql/tx.rs`,
`src/pg/copy.rs`, `src/sql/catalog.rs`, `src/repl/raft.rs`). Per the brief, I
stopped here rather than ship a fragile partial implementation.

---

## 3. Proposed design (follow-up implementation)

### 3.1 New component: `ManualWritePipeline`

Host it on `ReplState` (so leader and manual-follower share it) with:

```text
submit_lock : Mutex<()>          // held over reserve + WAL frame append only
inner       : Mutex<Inner>       // entries[(table,date)] = {next_start, in_flight}
                                 //   poisoned, barrier, next_apply_seq
applied_cv  : Condvar            // signalled by apply + completion
```

Reuse `Engine::repl_write_lock()` as the **apply lock**. Lock order:
`submit_lock` → `repl_write_lock` → `snapshot_gate_read`. Document and test
it; the streamer/follower apply path already takes `repl_write_lock` and
never `submit_lock`.

### 3.2 INSERT flow (manual WAL and standalone disk WAL)

1. Under `submit_lock`: fresh-handle schema recheck (as today), reserve each
   `(table, date)` `start_row` from `Inner.entries` (lazy seed from the
   physical count when the pipeline is idle), increment `in_flight`, and
   append the whole statement as ONE Batch frame with a **non-waiting**
   `Wal::append_no_wait()` (write + notify flusher). WAL's own inner lock
   serialises frames, so holding `submit_lock` makes WAL seq order == reservation
   order. Capture `seq`. Release `submit_lock`.
   - Single-client path adds only one uncontended mutex and one counter seed;
     no wait, no extra fsync.
2. Off-lock: `wal.wait_synced(seq)` — this is the shared group fsync. On
   error: `pipeline_complete(poison=true)`, return the fsync error, never
   apply, never ack.
3. Wait for the apply turn on the `changed` condvar **holding no
   lock** — `applied_seq >= seq-1` (all earlier records applied and
   published) — then take `repl_write_lock` (apply lock) and call
   `apply_log_record_inner` **without** the leader rollback path.
   Release the lock. `applied_seq` advance + streamer wake happen
   inside it as today. (Waiting for the turn *while holding*
   `repl_write_lock` would deadlock against the earlier record's
   applier, which needs the same lock to advance `applied_seq`.)
4. `pipeline_complete(keys, ok)`. On apply failure: poison. Fail every
   statement still in flight with `Error::OutcomeUnknown`; no success is
   reported. Do **not** truncate the WAL or roll back partitions in pipelined
   mode (unsafe once later frames exist). This is a semantic change from
   today's retryable all-`Append` rollback and must be called out and tested.
   **Decided (implemented):** deterministic failures are still caught by
   preflight before anything is logged and stay ordinary retryable errors
   (the reservation rewinds); only a failure after logging poisons the
   node until restart and reports `OutcomeUnknown` to the whole wave.
   The serial barrier path (`log_and_apply_locked` for DDL/COPY/SEAL/…)
   keeps its existing rollback semantics unchanged.
5. Off-lock: `wait_ack_mode(seq)` (replicas=1), then report success.

### 3.3 Barrier for everything else that takes the write lock

`pipeline_barrier_begin()` (RAII, same shape as Raft's): take `submit_lock`,
set `barrier=true`, wait `in_flight == 0`, wait `applied_seq == last_write_seq`,
clear counters, return a guard that clears `barrier` on drop. Reservers block
on `applied_cv` while `barrier` is set. Every non-INSERT write path takes the
barrier **before** its existing `repl_write_lock`/`log_and_apply_locked`.

### 3.4 Recovery rule — decided: accept `OutcomeUnknown`

Crash windows change: today at most one unsynced record exists at a time and
append-failure truncates it. In a pipelined wave several frames can be on disk
but never fsynced. A plain restart replays CRC-valid frames and would apply
records that were never acknowledged (or were explicitly failed). Two options
were considered:

- **durable synced watermark**: persist a synced watermark in
  `.repl_state` before acknowledging any statement in the wave; WAL replay
  truncates beyond it. Costs one small state-file fsync per wave, partially
  eroding the win, but keeps today's "never acknowledge before durability,
  never replay a failed record" contract.
- **accept `OutcomeUnknown`** (PostgreSQL-style): unacked frames may appear
  after restart; clients reconcile by re-reading.

**Decision taken: accept `OutcomeUnknown`.** No extra durable watermark
fsync is written (the existing on-disk `synced_seq` field keeps its
meaning — records whose effects are on disk — and is not reused for
pipeline bookkeeping; the pipeline's submission high-water is
`pipeline_last_submitted_seq`, in memory only). The contract is:

- a statement that received no reply (crash, fsync error) may or may not
  be present after restart, and is reported as `OutcomeUnknown` whenever
  a reply is possible — never as a clean failure that later reappears;
- every statement that reported success is present (acknowledgement
  still happens only after the shared fsync and the in-order apply).

---

## 4. Requirement-by-requirement argument

| requirement | how the proposed design keeps it |
|---|---|
| **Durability** | Ack still happens only after `wait_synced(seq)` succeeds and the record is applied. `wal-sync=none/batch/always` semantics unchanged: `none` returns after the OS write, `batch`/`always` wait on the shared flusher wave. A failed/sticky `sync_error` errors every waiter; `synced_seq` never advances past a failed wave. |
| **Visibility** | Apply and `publish_visible_batch` stay after the fsync and under one apply lock, in WAL seq order (`wait applied_seq == seq-1`). Readers never see a non-durable row or a statement prefix. A client that got its ack has applied+published and sees its own rows. |
| **Failure** | fsync failure ⇒ error for every statement in the wave, poison, no apply, no ack. Apply failure ⇒ poison + `OutcomeUnknown` for the wave, no success reported, write ban / failed-stop unchanged (`writes_banned`, `poison_apply`). Nothing is acked before its fsync. |
| **Ordering — DDL (CREATE/DROP)** | Barrier + `submit_lock` before appending/proposing; no appended-unapplied INSERT can precede the DDL record; DDL still logs+applies serially under `repl_write_lock`. |
| **Ordering — ALTER / RENAME / REPAIR** | Unlocked pre-build is unchanged; the marker phase takes the barrier, then the version recheck under it, then serial log+apply, so an in-flight INSERT cannot slip a stale `start_row` past the schema change. |
| **Ordering — DELETE** | Delete/Tx records take the barrier before computing positions/markers, so their row offsets are computed against a fully applied catalog; apply stays WAL-ordered. |
| **Ordering — COPY commit** | Chunk landing still touches only segment files (no conflict). The commit marker (`exec.rs:3611`, "INSERTs pause from here") takes the barrier before `repl_write_lock`, so no INSERT record can be appended-but-unapplied ahead of the commit; byte-identical replay preserved. |
| **Ordering — SEAL / close_partition** | Barrier + `repl_write_lock`; validation runs against fully applied partitions, so a seal never permutes a partition with in-flight appended rows. |
| **Ordering — snapshot** | `snapshot.rs` takes the barrier before `repl_write_lock` + `snapshot_gate_write`, and captures at `applied_seq`; appended-but-unapplied frames are not copied. |
| **Ordering — shutdown** | Drain: barrier, wait `applied_seq == last_write_seq`, then close the WAL. No in-flight append is lost or half-applied. |
| **Ordering — replication streaming** | Unchanged gate `seq <= applied_seq` (`net.rs:958-963`); `applied_seq` advances only after fsync + apply. A follower never receives a record the leader could still lose. |
| **Ordering — sync replication ack (`replicas=1`)** | `wait_ack_mode(seq)` runs off-lock after local apply; concurrent waits on `wait_for_replica_acks(seq)` are already seq-keyed. Timeout still returns an error, never success. |
| **Recovery** | §3.4 decided `OutcomeUnknown` (PostgreSQL-style): a statement that got no reply may appear after restart and is never reported as a clean failure; a statement that reported success is always present. Crash after fsync before apply: replay applies the retained frames in WAL order. Covered by fault-hook tests (`tests/group_commit.rs`, updated `tests/repl_statement_poison.rs`): concurrent fsync fault and concurrent mid-apply fault poison the wave, retain exactly the logged records, and restart reconciles to seed + retained count. |
| **Byte-identical followers, ≥2 symbol columns** | WAL records carry symbol *strings*, never ids (`record.rs:6-7`), so ids are assigned by apply. Pipelined apply is WAL-ordered; `apply_batch_entries_locked` already pre-interns each entry's columns in order (`apply.rs:202-210`), so two-or-more-column first-seen order is identical on leader and follower. Invariant to preserve: no build-time interning of `SymbolStr`. Test: concurrent writers introducing new symbols in ≥2 symbol columns, then byte-compare leader/follower data dirs. |

---

## 5. Risks

1. **Recovery semantics** (§3.4) — resolved: `OutcomeUnknown` accepted (no extra watermark fsync). A no-reply statement may appear after restart; it is never reported as a clean failure.
2. **Apply-failure rollback semantics** — resolved as decided in §3.2 step 4: preflight catches deterministic failures pre-log (retryable, reservation rewound); post-log failures poison + `OutcomeUnknown`. The serial barrier path keeps its rollback semantics.
3. **Barrier completeness** — every `repl_write_lock` taker must be audited; a missed site breaks leader/follower divergence. COPY/tx/catalog paths are being edited on other branches, so this work collides.
4. **Dictionary numbering** — any future build-time interning, or a merge that changes first-seen column order, silently breaks byte identity with ≥2 symbol columns.
5. **Lock-order deadlocks** — `submit_lock` → `repl_write_lock` → snapshot gate must be enforced and tested against streamer/follower apply.
6. **Measurement noise** — the bench host is contended by tenants that ignore the lock; after-implementation A/B needs ≥3 alternating old/new reps under `flock -x`, medians, and 1-client no-regression as the portable signal.
7. **Scope** — estimated ~700–1,200 lines across `exec.rs`, `apply.rs`, `log.rs`, `state.rs`, `snapshot.rs`, `tx.rs`, `copy.rs` + new tests: a redesign, not a contained write-path tweak.

---

## 6. After-numbers (implementation landed)

Measured with `scripts/small_insert_bench.py` on `dev-02` (release
builds, disk data+WAL, `--wal-sync batch` default, `flock -x` timing
runs, synchronous psycopg clients; host noise applies, within-run
A/B is the signal). Two reps for the 1-row cells; one rep for the
10/100-row cells. Final row counts matched exactly in every
quadrant (1,423,110 rows), so the exact-count invariant held at
speed. `examples/ingest_bench` hardcodes an in-memory engine (no
WAL), so it cannot measure this path; the real-server script above
is the measurement tool.

### 1-row INSERTs (stmts/s)

| mode | clients | before | after | ratio |
|---|---:|---:|---:|---:|
| standalone | 1 | 1,122 | 1,181 | 1.05× |
| standalone | 8 | 1,303 | 6,637 | **5.1×** |
| standalone | 32 | 1,296 | 4,907 | **3.8×** |
| manual-local | 1 | 736 | 722 | 0.98× |
| manual-local | 8 | 1,101 | 5,535 | **5.0×** |
| manual-local | 32 | 1,107 | 4,547 | **4.1×** |

### 10-row INSERTs (rows/s)

| mode | clients | before | after | ratio |
|---|---:|---:|---:|---:|
| standalone | 1 | 9,192 | 9,140 | 0.99× |
| standalone | 8 | 12,930 | 68,069 | **5.3×** |
| standalone | 32 | 12,341 | 47,320 | **3.8×** |
| manual-local | 1 | 6,795 | 7,233 | 1.06× |
| manual-local | 8 | 10,515 | 46,547 | **4.4×** |
| manual-local | 32 | 7,715 | 43,150 | **5.6×** |

### 100-row INSERTs (rows/s)

| mode | clients | before | after | ratio |
|---|---:|---:|---:|---:|
| standalone | 1 | 67,671 | 74,167 | 1.10× |
| standalone | 8 | 98,503 | 571,952 | **5.8×** |
| standalone | 32 | 77,007 | 848,772 | **11.0×** |
| manual-local | 1 | 35,454 | 58,074 | 1.64× |
| manual-local | 8 | 51,279 | 346,191 | **6.8×** |
| manual-local | 32 | 74,463 | 457,537 | **6.1×** |

Single-client latency does not regress (all 1-client cells within
noise of before, most slightly ahead — the uncontended path adds
one submit-lock acquisition and counter updates, no extra fsync).
The multi-client ceiling moves from the single-fsync wave
(~1.2–1.5k stmts/s) to apply/deschedule-bound throughput
(~4.5–6.6k stmts/s at 1 row), i.e. exactly the lock-held fsync wait
identified in §1 removed from the critical section.

### Gates on this worktree

See the report accompanying this change for the actual
`cargo fmt --check`, `cargo clippy --all-features --all-targets --
-D warnings`, and full `cargo test --all-features --no-fail-fast`
output (pass/fail totals).

## 7. Instrumentation kept for reproducibility

`src/repl/write_profile.rs` (new, env-gated, off by default), plus timer
hooks in `src/sql/exec.rs` (manual INSERT branch), `src/repl/apply.rs`
(`log_and_apply_locked`), and `src/repl/log.rs` (`Wal::append`). These only
observe; they never gate, delay, reorder or alter a write. A unit test asserts
they are no-ops when disabled. They can be removed when the follow-up
implementation lands its own stage timers.
