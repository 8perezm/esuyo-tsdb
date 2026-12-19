# txdml2 proof results (2026-12-17)

Machine-readable reports from the `scripts/txdml_proof/` runs against
this branch (merged `main@16bbde2` + txdml, debug builds on the server
unless noted). Deviations are listed plainly; none were papered over.

## (a) Differential vs PostgreSQL 18.7 — PASSED

- `diff2/diff2-report.json`: 2000 fresh-seed (2026121799) scenarios,
  **0 failures**, restart persistence match = true, 359 s.
- Known deviations recorded in the report/`docs/design/TRANSACTIONS.md`
  §3 items 7–10: deferred unique enforcement to COMMIT, PK-column
  UPDATE rejected, staged TRUNCATE does not lock readers,
  same-session UPDATE-then-TRUNCATE COMMIT → 40001.

## (b) kill -9 — PASSED

- `kill9/kill9-report.json`: 200 cycles/phase.
  A (killed while staged): 200/200 rolled back.
  B (killed during COMMIT): 180 committed, 20 rolled back, **never torn**.
  C (killed after COMMIT): 200/200 replayed.

## (c) Raft 3-node — PASSED (with one partial)

- `raft/raft-report.json`: 30/30 rounds. A commit identity,
  B leader-kill-during-COMMIT mixed committed/rolled_back consistent
  across nodes, C follower restart catch-up, D lagging follower under
  live tx load (~880–1020 hammer txs/round) converged every round.
- Partial: in round D the follower converged via log catch-up;
  Raft **snapshot install was not observed**
  (`snapshot_mentioned_in_follower_log=false` in all D rounds).

## (d) Concurrency — PASSED

- `concurrency/concurrency-report.json`:
  - Same-row races match PostgreSQL exactly (writer blocks, then
    wait/re-evaluates: `upd_vs_upd_unconditional`, `upd_pred_vs_upd`,
    `upd_vs_delete` identical on both DBs; four-way: both serialize,
    all commit, final value = last committer = 4 on both).
  - Races vs INSERT (flows), SEAL (42601), VACUUM (ok), COPY into keyed
    table (0A000), concurrent ALTER (ok, then tx COMMIT → 40001 per
    touch validation), DROP of unrelated scratch (ok).
  - 20-minute 16-session mixed load: 41,767 txs completed, watchdog
    never tripped, model match exact (19,440 rows, 0 mismatches).
    Frequent 40001s in the samples come from the concurrent
    SEAL/VACUUM sessions' touch validation; the model accounts for
    them and still matches exactly.

## (e) Speed vs main — PASSED (no regression beyond noise)

- `perf/perf-report.json`: release binaries on the laptop under
  `~/bench/run/quiet`, 3 alternations (AB/BA/AB), fresh data dir per
  run, `--wal-sync batch`. Medians of 3 reps, new vs main:
  - INSERT 100k (executemany, batches of 1000): 1.185 s vs 1.207 s (**−1.82 %**)
  - COPY 5M rows (server-side file): 2.065 s vs 2.078 s (**−0.63 %**)
  - full-scan aggregate over 5M rows: 0.003 s vs 0.004 s (−25 % on a
    3–4 ms measurement — timer noise floor, both sides equal in kind)
  - GROUP BY over 5M rows: 0.030 s vs 0.030 s (**0.0 %**)
- Caveat: laptop 1-minute load was ~3.2 at launch (no cargo running;
  `quiet` held both cargo slots for the whole run). Absolute times
  are indicative; the alternating A/B medians are the comparison.

## Full suites (server, `cargo test --all-features --no-fail-fast`)

- Suite #1: 2278 passed, 0 failed, 190 suites.
- Suite #2 (final gate, after guard-order fix + docs): **2278 passed,
  0 failed, 190 suites** (03:04 UTC; log `suite2.log` on the server).
- Also green before suite #2: `cargo fmt --all --check` and
  `cargo clippy --all-features --all-targets -- -D warnings`.
- Targeted: `transactions_pg` 33/33, `transactions_repl` 6/6
  (both reconciled Raft tests pass).
