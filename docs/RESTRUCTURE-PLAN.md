# Restructure plan (roadmap job 11)

Status: DRAIN STARTED 2026-12-18 (the open feature branches are being merged;
no new feature work on the big files; see section 4). Revised 2026-12-18 by
the leader at the owner's instruction ("you can make further improvements and
refinements"; "I trust your decision"). Tracked as job 11 in
`ROADMAP-V1.md`. Owner constraint: **no change in functionality.** Every step
is a pure move, rename or dependency cut, proven by an identical test result.

Source of this plan: a read-only survey of the tree on 2026-12-17 (main at
`8543466`). Numbers below are from that survey.

## 0. Rules for every step

1. **Start the Rust steps (phase B onward) only after the open feature branches
   are merged** (see section 4 for the exact list and the drain). Owner
   decision 2026-12-16: merge first, then split. Owner decision 2026-12-18:
   do it sooner rather than later, the leader decides the timing and does not
   need to ask before starting a step (it reports each step as it merges).
2. One step = one branch = one reviewed merge. Moves and edits never share a
   commit (`git mv` commits are separate so history follows files).
3. Proof per step, before and after, must be identical:
   `cargo fmt --check`, `cargo clippy` clean, the full suite (count and
   failure list), the PostgreSQL differential tests, and a speed check on the
   standard benches. Any difference stops the step.
4. Author-2 plus reviewer-1 plus gate redundancy still applies (owner:
   keep full test redundancy).
5. Do not run a restructure branch in parallel with a feature branch that
   touches the same area. The worker limit is the target in
   `AGENT-ORCHESTRATION.md` section 0; file moves are a leader-merges job.
6. (2026-12-18) **Pure moves are proven mechanically, not by reading.** A
   split step must pass the *line-multiset proof*: concatenate every line of
   the files before the step and of the files after it, drop only the lines
   the step is allowed to add or change (`mod`/`pub use`/`use`/visibility
   edits, listed in the step's own commit), sort, and diff: the result must
   be EMPTY. It must also pass the item-set proof (the set of `fn`, `struct`,
   `enum`, `impl`, `trait`, `const`, `static`, `macro_rules!`, `type` item
   names with their enclosing module path is identical before and after, via a
   `syn`-based script), `cargo test -- --list` equal before and after, and a
   negative control (move one line by hand in a scratch copy: the proof must
   fail). Visibility edits (`pub(super)` and friends, needed when a private
   item ends up in another file) are a SEPARATE commit and are listed.
7. (2026-12-18) **Splitter tool first.** Before the first split a worker writes
   `tools/restructure/split_rs.py` (mapping file in, moved files out, proofs
   from rule 6 built in) and a dry run on a scratch copy of `exec.rs` with the
   proposed module map. The real steps then only run the tool. This keeps the
   54k-line move reviewable: the reviewer checks the map and the proofs, not
   54k lines.

## 1. What the survey found

- One crate, `esuyo-tsdb`: about 388k lines of Rust, 89 files in `src/`.
- Biggest files: `sql/exec.rs` 53k, `sql/plan.rs` 17k, `sql/pg_compat.rs` 12k,
  `pg/mod.rs` 11k, `partition.rs` 11k, `sql/expr.rs` 8.7k, `repl/apply.rs` 7k.
- About 190 flat files in `tests/`, many named after a review round
  (`review_catalog2`, `n8_adversarial`, `break_*`).
- `scripts/` has 62 top-level scripts plus 49 `review_*` / `fix_*` / `txdml*`
  directories (orchestration artifacts, 627 KB tracked) and about 100 MB of
  untracked `work*` directories.
- `docs/` has 91 files; about 45 are per-round review reports.
- Benchmarks are spread over `bench/`, `examples/bench_*.rs`,
  `scripts/*bench*.py` and `bench-private/`.

### Dependency reality (corrects the first impression)

The modules are **not** cleanly layered today. Counts of `crate::` references:

| From | Reaches into | Notes |
|---|---|---|
| `partition.rs` | `repl` 19, `sql` 5 | mostly `#[cfg(test)]` code and `crc32c`; real uses: WAL scan (`scan_wal_dir_read_only`), `LogRecord`/`RecordKind` replay |
| `compress/` | `repl::log::crc32c`, `ops::Crc32c` | a checksum helper living in the wrong module |
| `schema_alter.rs` | `repl` 15, `sql` 16 | uses WAL record kinds and sql helpers |
| `bg_seal.rs` | `repl` 4, `sql` 7 | |
| `sql/` | `repl` 139, `ops` 23, `schema_alter` 18 | `RecordKind` (30+), `RaftRuntime`, `ReplState` |
| `repl/` | `sql` 36 | `sql::keyed::*` (pk files, capture), `sql::exec` fault hooks, `sql::cancel` |
| `ops.rs` | `partition` 12, `repl` 9, `gateway` 2 | metrics reach into every layer |

So a Cargo workspace split cannot be done by cutting the crate at today's
folder lines. Phase C below removes the cycles first. Most of them are small:
a checksum, the WAL record types, and a few `sql::keyed` helpers.

## 2. Target layout

```
Cargo.toml                 workspace
crates/
  tsdb-core/     types, uuid, decimal, error, symbol, crc32c, rng, fault hooks
  tsdb-wal/      WAL record types (LogRecord, RecordKind), frame codec, log scan
  tsdb-storage/  compress/, partition, table, database, attributes, vacuum,
                 bg_seal, bg_vacuum, delete_sched, schema_alter, cluster (files)
  tsdb-sql/      parser glue, planner, executor, catalog, tz, functions
  tsdb-repl/     Raft, apply, snapshot, net
  tsdb-server/   pg wire, gateway, auth_throttle, ops/metrics
  tsdb-cli/      esuyo-server, esuyo-gateway binaries
```

Direction (arrows are "may depend on"): `cli -> server -> {sql, repl} ->
storage -> wal -> core`. `repl` and `sql` do not depend on each other except
through traits defined in `storage` or `wal`. The facade crate keeps the name
`esuyo-tsdb` and re-exports today's public API, so tests, examples and
downstream code keep compiling unchanged.

Internal `src/sql/` grouping (phase B):

```
sql/exec/     scan, aggregate, window, join (asof, window-join), dml, ddl, set_ops
sql/plan/     logical, physical, rewrite
sql/functions/  scalar_extra, pg_funcs, report_funcs, financial, seq_functions,
                ext_agg, json_agg
sql/types/    value, json_value, array_value
sql/txn/      tx, explicit_tx, locks
sql/catalog/  catalog, catalog_meta, pg_catalog_schema
sql/pubsub/   notify, subscription
```

`pg_compat.rs` (PostgreSQL dialect policy, 12k lines) moves out of `sql/` into
the server/frontend side in phase C so the SQL core stays dialect-neutral.

## 3. Phases

### Phase A: files that are not source (no build risk, do first, can overlap other work)

| Step | Move | Touches |
|---|---|---|
| A1 | `scripts/review_*`, `fix_*`, `txdml*`, `sqldiff*`, `finance_accept*`, `real_clients*`, `flaky*` directories to `tools/review-harness/<round>/` | scripts that reference these paths; roadmap and review docs |
| A2 | Remaining `scripts/*.py/.sh` into `scripts/{chaos,bench,fuzz,clients,gen}/` | `azure-pipelines.yml`, docs that quote script paths, cross-script imports (`chaos_util.py`) |
| A3 | `docs/` into `guide/`, `design/`, `roadmap/`, `reviews/` (rounds in `reviews/archive/`), plus an index `docs/README.md` | every `docs/...` link in `README.md`, the roadmaps, memory notes; check with a link checker script |
| A4 | Root files: `BENCHMARKS.md`, `SOAK_REPORT.md` into `docs/perf/`; rename the plan file with spaces | README links |
| A5 | `examples/*_probe.*` and `_doc_probe.py` etc. into `tools/probes/`; give `n5_bench`/`n8_bench` descriptive names; merge `bench/` with the bench examples under one `bench/` tree | `Cargo.toml` `[[example]]` entries if any, bench scripts, docs |
| A6 | `.gitignore`: single `scripts/**/work*/` and `/work*/` patterns | none |

Proof: build still works, doc link check passes, scripts' own self tests
(`scripts/test_*.py`) pass, no Rust diff at all.

### Phase B: split big files and group modules (pure moves inside one crate)

Order: smallest blast radius first, `exec.rs` once branches are merged.

| Step | Move |
|---|---|
| B0 | (2026-12-18) The splitter tool and the `exec.rs` dry run (rules 6 and 7): `tools/restructure/split_rs.py`, `docs/restructure/exec-split-map.md` with module boundaries, line counts per module, the cross-references between modules and the visibility edits each needs. No change to `src/`. Can run now. |
| B1 | Group `src/sql/` into the subdirectories in section 2 with `git mv` and `mod.rs` re-exports; keep every public path stable via `pub use` |
| B2 | Split `sql/exec.rs` (53k) by operator family into `sql/exec/*.rs`, each under about 2,000 lines |
| B3 | Split `sql/plan.rs`, `sql/expr.rs`, `sql/catalog.rs`, `sql/tvf.rs` |
| B4 | Split `partition.rs`, `pg/mod.rs`, `pg/copy.rs`, `ops.rs`, `repl/apply.rs`, `repl/raft.rs`, `repl/record.rs` |
| B5 | Move large inline `#[cfg(test)]` blocks (for example `partition.rs` tests from about line 8,900) into sibling `tests.rs` files |
| B6 | Add the file size check to the gates (this is the last half of job 11): fail above 4,000 lines, warn above 2,000. (2026-12-18) Until then the leader's gate script prints a warning when a file above 4,000 lines GROWS, so the files do not get bigger during the drain. |

Proof per step: identical suite result and speed; `cargo doc` public item list
diff is empty (use `cargo public-api` or compare `cargo doc` JSON).

### Phase C: cut the dependency cycles (small, real code edits, still no behaviour change)

| Step | Cut |
|---|---|
| C1 | Move `crc32c` to `tsdb-core` (one implementation; `repl::log::crc32c`, `ops::Crc32c`, `compress::crc32c` become re-exports). Removes `compress -> repl/ops`. |
| C2 | Move WAL record types and frame codec (`LogRecord`, `RecordKind`, `encode_frame_bytes`, `scan_wal_dir_read_only`) out of `repl/` into a `wal` module. Removes `partition -> repl`, `schema_alter -> repl`, `bg_seal -> repl`, and most of `sql -> repl`. |
| C3 | Move `sql::keyed` storage helpers used by `repl` (primary-key files, key encoding, capture) and `sql::tx` group-intent file helpers into storage. Removes `repl -> sql` and `partition -> sql` outside tests. |
| C4 | Replace `sql -> repl::raft::RaftRuntime / ReplState` uses with a small trait (`CommitSink`/`ReplicaView`) defined in `wal` or `storage`; `repl` implements it. |
| C5 | Fault-injection hooks (`set_*_fault`, `update_fault_checkpoint`, ...) into one `fault` module in `tsdb-core`, still behind the `fault-inject` feature, so lower layers do not import `sql::exec` to reach them. |
| C6 | `ops.rs` metrics: registry type and counters in `core`; the per-layer recording stays in each layer. Removes `ops -> partition/repl/gateway`. |
| C7 | Move `sql/pg_compat.rs` to the server/frontend side. |

Proof per step: compile, full suite, differential and speed identical. Each of
C2 and C4 gets an independent review (they touch the Raft and WAL paths).
Because the WAL record layout does not change, replay and snapshot tests must
be byte-identical; add a golden WAL fixture test before C2 if one does not
exist.

### Phase D: workspace split (after phase C removes the cycles)

| Step | Move |
|---|---|
| D1 | Create the workspace and `tsdb-core` (leaf, no behaviour). Facade crate `esuyo-tsdb` re-exports. |
| D2 | Extract `tsdb-wal`, then `tsdb-storage` (with `compress/`). |
| D3 | Extract `tsdb-sql`, then `tsdb-repl`. |
| D4 | Extract `tsdb-server` and `tsdb-cli`; the `server`, `pg-client` and `fault-inject` features move with them. `--no-default-features` then builds storage plus SQL with no tokio or openraft. |
| D5 | Update `azure-pipelines.yml`, `packaging/Dockerfile`, systemd unit, and scripts that call `cargo test --test <name>` or `cargo run --bin`. |

Expected gains: incremental builds recompile only the changed layer;
leaf crates test on their own; the embedded (no async, no Raft) build becomes
a supported, tested configuration.

### Phase E: tests

| Step | Move |
|---|---|
| E1 | Rename review-round test files after what they test (keep a rename table in this file's appendix so review reports still resolve). |
| E2 | Group the roughly 190 `tests/*.rs` into `tests/<area>/main.rs` with `mod` files (areas: storage, sql, pg, repl, delete, update, perf, fuzz). One binary per area cuts link time. Keep a few isolated binaries where a test needs its own process (kill -9, fault injection). |
| E3 | Move shared helpers to `tests/common/`; remove duplicates. |

Proof: the same set of test names runs (compare `cargo test -- --list` before
and after, mapping paths), same pass count.

## 4. Order and sizing

0. (2026-12-18, DRAIN) Merge order for the branches in flight, each after its
   review, the gates and the end-to-end run: `fix/slowcpu1` + `fix/soak2`
   (review running), `fix/onc1`, `fix/snap1`, `fix/compress1` (round 3),
   `fix/tz6` (round 9, then re-review), `fix/catalog4` (round 7, then
   review). **Until they have merged, do not launch NEW author jobs that edit
   `sql/exec.rs`, `sql/plan.rs`, `sql/pg_compat.rs`, `pg/mod.rs`,
   `partition.rs`, `repl/*.rs`, `sql/expr.rs`, `sql/catalog.rs`**; reviews,
   documentation, test/script tidying, the splitter tool and the dry run
   (rule 7) are allowed. The three stale branches (`feat/tiering` line,
   `fix/matviews3`, `feat/version-gate`, each about 260 commits behind) are
   NOT merged first: a worker ports them onto the new layout after phase B
   (re-implementation guided by their diffs); they are nice-to-have work.
   New worker evidence goes to `tools/review-harness/<task>/` (not
   `scripts/review_*`), so Phase A1 has nothing new to move.
1. Wait for the roadmap job 7 merges. Phase A (no Rust) runs once the drain has
   merged the branches that add files under `scripts/` and `docs/`; Phase A and
   B1/B2 may then run in parallel (disjoint files).
2. B1, B2, B3, B4, B5, B6 (the original job 11).
3. C1 to C7, then D1 to D5.
4. E1 to E3 can run any time after B; do them before D5 so the pipeline is
   updated once.

Effort: the edits are mechanical and done by workers, so the time is set by
the gates (full suite, differential tests, speed check, independent review per
step), not by writing code. Count steps, not days: A 6 steps, B 6, C 7, D 5,
E 3. Measured gate cost today (2026-12-18): a full suite takes 20 to 25
minutes plus the build (three server slots), the gates and the end-to-end run
about 45 to 60 minutes with queueing, an independent review 1.5 to 2.5 hours;
a step is therefore about 3 to 4 hours wall clock from worker finish to
`main`, and steps on disjoint files can run in parallel. Measure the real
gate time on the first step (A1 or B1) and size the rest from that. Phases C and D are the only ones with real risk; stop and re-plan
if C2 or C4 needs more than a trait and a move.

## 5. Risks

- Merge conflicts with in-flight branches: the reason for "merge first".
- Hidden path dependencies: scripts, the Dockerfile, CI and the memory/roadmap
  notes quote file and test names. Each step greps the whole repo, including
  `bench-private/`, for old paths.
- `pub use` facade drift: public items must not change; compare the public API
  listing before and after every step.
- Speed: crate boundaries can block inlining. Mark hot cross-crate functions
  `#[inline]`, and compare the standard benches (and consider `lto = "thin"`)
  after D2, D3.
- Fault-injection hooks cross layers today; C5 must land before D2.

## 6. Out of scope

New features, behaviour or SQL changes, on-disk or WAL format changes, and
renaming public API.
