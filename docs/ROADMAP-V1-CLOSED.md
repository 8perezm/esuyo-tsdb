# Closed items from the version 1 roadmap

Items removed from `ROADMAP-V1.md`. A row is closed when its fix is on `main`
(commit or merge and the test or document that proves it), when the owner
accepted or decided it, or when it was proven not a bug. One line per closed
item: date closed, short title, severity, evidence. No open finding is moved
here. Process notes that are now rules are logged the same way.

## Closed findings (92)

| Date closed | Short title | Sev | Evidence |
|---|---|---|---|
| 2026-12-16 | UNION ALL stack overflow abort | H | `a82d0e2` (lineage `fix/wirefuzz`); `tests/depth_safety.rs`; `docs/SECURITY.md` H-1 |
| 2026-12-16 | 30k-row query-shape VALUES stack overflow | H | `b5fe11c`, `a82d0e2`; `docs/review-wirefuzz2.md` H2-1; `docs/SECURITY.md` H-1 |
| 2026-12-16 | Own-data review/gate status note (review done, gate pending) | - | merge `32800d5` (08:10), `030ab8f`; full suite 2,176/0, chaos, Raft chaos, real clients |
| 2026-12-16 | COPY/INSERT deadlock on unique-key tables | H | `45ba08a`; `tests/transactions_repl.rs::raft_concurrent_multitable_tx_abort_does_not_deadlock`; `docs/review-perf8.md` section 9 |
| 2026-12-16 | False 23505 after delete-all and reseed (stale index tail) | H | `45ba08a`; `scripts/review_perf6/delete_reseed_probe.py`, 100k keys x 6 cycles, `fails=0`; `docs/review-perf6.md` |
| 2026-12-16 | Own-data merged log note (status line, not a bug) | - | merge `32800d5`, job table done 2026-12-16 08:10 |
| 2026-12-17 | NaN variance/stddev returns a finite number | H | `032bd53` (lineage `583af36`); `docs/review-fuzz-sql6.md` section 0 |
| 2026-12-16 | Three Raft test targets fail on `fix/perf5` | H | `45ba08a`; `docs/review-perf8.md` section 9, new regression test green 3x |
| 2026-12-16 | `fix/perf5` merge conflicts with main (2 hunks) | M | resolved 14:30 on `fix/perf5`; merged in `45ba08a` |
| 2026-12-16 | Power-loss boot refusal (replication log gap) | H | `eac19b1`; `docs/review-safety2.md` section 3; `docs/review-safety1.md` F-R1 |
| 2026-12-16 | `verify-data` reports corrupt=0 on unbootable directory | M | `eac19b1`; `docs/review-safety2.md` section 3 (rc 1 / corrupt 2) |
| 2026-12-16 | `executemany` 4.4% slower after durability merge | L | `eac19b1`; `docs/review-safety2.md` section 8 (+1.2%), measurement noise |
| 2026-12-16 | 1M-row VALUES materialises 2.9 GB under the cap | M | `a82d0e2`; `docs/MEMORY.md`; test `frame_memory_budget_bounds_declared_inflight_frames` |
| 2026-12-16 | `pg_protocol` binary test hung over 33 minutes | M | `a82d0e2`; `docs/review-wirefuzz7.md` section 4; `pg_protocol` 39/39 x3 |
| 2026-12-17 | Fuzz round-5 NO-GO blockers (eager division, signed zero, GROUP BY float) | H | `032bd53`; `docs/review-fuzz-sql6.md` sections 0 and 9; `tests/n5_literals.rs` |
| 2026-12-17 | Snapshot sidecar temp flake and deterministic checkpoint flake | M | `032bd53`, `6b28de5`; `tests/indexes.rs::snapshot_carries_index_definitions` |
| 2026-12-16 | Login throttle queues correct logins behind wrong ones | H | `a82d0e2`; `tests/auth_hardening.rs::pg_auth_failures_are_throttled_after_threshold`; `docs/SECURITY.md` M-4 |
| 2026-12-16 | 1M-row VALUES allocates 3.3 GB before refusal | M | `a82d0e2`; `docs/MEMORY.md` (1 MiB budget, 138 MB) |
| 2026-12-16 | Chunked DELETE kill -9 LogGap refuses to boot | H | `eac19b1`; `docs/review-safety2.md` section 5 (`chunk_audit.py`) |
| 2026-12-16 | Distributed brute force after throttle redesign | M | `a82d0e2`; `docs/SECURITY.md` round-5 F1/F2 (global per-username failure layer) |
| 2026-12-16 | Torn column set after DROP/CREATE power cut | H | `eac19b1`; proven harness artifact on the pre-fix base: `docs/review-safety2.md` section 4 |
| 2026-12-16 | Duplicate unique keys on Raft after early guard drop | H | `45ba08a`; `docs/review-perf8.md` section 9.1; `scripts/review_perf8/unique_race_hard.py` |
| 2026-12-16 | Group commit wedge on Raft with early guard drop | H | `45ba08a`; `docs/review-perf8.md` section 9.2; scenario f 100 rounds clean |
| 2026-12-16 | Scenario c: four concurrent transactions on one row | M | `45ba08a`; `docs/review-perf8.md` section 4, scenario c `fails=0` |
| 2026-12-16 | `tokio-postgres` default-on dependency | M | owner decision 2026-12-16 23:50, `a4800bf`; allowed, stays default-on |
| 2026-12-17 | Class D last-ulp difference on the fuzz branch | L | `032bd53`; `docs/review-fuzz-sql6.md` section 3, branch-only mismatches 0 |
| 2026-12-16 | Distributed brute force 4,377/s from 100 addresses | M | `a82d0e2`; `docs/SECURITY.md` round-5 F1/F2 |
| 2026-12-16 | Success resets the whole per-address counter; unbounded map | L | `a82d0e2`; `docs/SECURITY.md` round-5 F1/F2 (success halves, 50k cap) |
| 2026-12-16 | 16 GiB host default budget refuses 1M-row VALUES | L | `a82d0e2`; `docs/MEMORY.md` section "What the defaults do on a 16 GiB host" |
| 2026-12-16 | Whole-file LF to CRLF churn in `src/sql/mod.rs` | L | `9ad5b3a`; rule recorded in `docs/AGENT-ORCHESTRATION.md` section 8 |
| 2026-12-17 | Permanent Raft failed-stop after `raft fatal on write` | H | `032bd53`; `docs/review-raft-fatal.md` section 9; `snapshot_excludes_transient_sidecar_staging_files` |
| 2026-12-16 | Immediate 53300 refusal leaks the verified guess | H | `a82d0e2`; `docs/review-wirefuzz7.md` section (a); `docs/SECURITY.md` round-6 F2 |
| 2026-12-16 | Sleeping failures exhaust `max_connections` permits | H | `a82d0e2`; `docs/review-wirefuzz7.md` section (a); `PermitSlot` unit tests |
| 2026-12-16 | `pg_protocol` binary copy date/interval hang | M | `a82d0e2`; `docs/review-wirefuzz7.md` section 4 (test bug, 39/39 x3) |
| 2026-12-16 | Truncating success halving; replication keyed on `node_id` | M | `a82d0e2`; `docs/SECURITY.md` round-6 F2; `success_halves_with_rounding_up_not_truncation`, `replication_scoped_key_is_source_address_not_node_id` |
| 2026-12-16 | `ESUYO_AUTH_THROTTLE_*` truncated with `as u32` | L | `a82d0e2`; `docs/review-wirefuzz7.md` section 3; `env_values_are_bounded_before_cast` |
| 2026-12-16 | OpenCode provider outage and session-resume note | M | process note resolved: reviews `c8ee760` and `5e3bf9c` completed and merged |
| 2026-12-16 | Early-disconnect guessing oracle | M | owner accepted option A 2026-12-16 22:58; `8244762`, `62f043d`; `docs/SECURITY.md` M-4b |
| 2026-12-16 | Server disk incident (24.6 GB) | L | closed by leader 2026-12-16; `e0cf97a`; disk recovered to 64 GB |
| 2026-12-16 | Replica acknowledges write before sync under `--wal-sync batch` | H | `eac19b1`; `docs/durability-perf.md` sections 1 and 3; `docs/review-safety2.md` sections 1 and 8 |
| 2026-12-16 | Flipped bit served as a wrong value, no read-time check | M | `eac19b1`; `docs/review-safety2.md` section 6 (`bitrot.py`, `verify_smoke.py`) |
| 2026-12-16 | Recovery refuses to start on a torn column tail | M | `eac19b1`; `docs/durability-perf.md` section 2 (F4 startup heal unchanged) |
| 2026-12-16 | Best-effort directory syncs at publish points | M | `eac19b1`; `docs/durability-perf.md` section 2 (bounded strict tree sync) |
| 2026-12-16 | Replication without a secret grants cluster admin | M | `a82d0e2`; `start_node_refuses_no_secret_without_opt_in`; `docs/SECURITY.md` M-1 |
| 2026-12-16 | 256 MiB pre-MAC frame allocation | M | `a82d0e2`; `secure_frame_small_type_cap_rejected_from_header`, `secure_frame_declared_huge_body_is_not_preallocated` |
| 2026-12-16 | Auth oracles: unknown user vs wrong password | M | `a82d0e2`; `tests/auth_hardening.rs::scram_unknown_user_runs_full_mock_challenge`; `docs/SECURITY.md` M-3 |
| 2026-12-16 | No login throttling (177 to 2,700 guesses/s) | M | `a82d0e2`; `tests/auth_hardening.rs::pg_auth_failures_are_throttled_after_threshold`; `docs/SECURITY.md` M-4 |
| 2026-12-16 | `FILL(LINEAR)` rounds interpolated `count(*)` | L | `eac19b1`; `43978b4` finance acceptance fixes |
| 2026-12-16 | Two concurrent COPYs commit the same keys (perf round 3) | H | `45ba08a`; `docs/review-perf8.md` section 9.1 |
| 2026-12-16 | Weighted aggregates with `WHERE false`; `avg(a*1.0/(a+b))` 80x slower | M | `eac19b1`; `43978b4` finance acceptance fixes |
| 2026-12-16 | Debug vs release speed comparison (process) | process | `docs/durability-perf.md` section 1; rule in `docs/AGENT-ORCHESTRATION.md` section 11 |
| 2026-12-16 | Workers deleting each other's test executables; server disk full | process | `docs/AGENT-ORCHESTRATION.md` sections 6 and 11 (one target per worker, suite slots) |
| 2026-12-17 | `mem_insert_during_scan_survives` collides through the global pause hook | L | `f945194`; root-scoped pause, serial lock; `docs/review-flaky-tests2.md` (0/200 after) |
| 2026-12-17 | `INSERT ... VALUES` literals bypass the parser memory budget; 1M-row VALUES peak | L | `f945194`; `tests/memlimit.rs::insert_values_literals_are_charged_to_query_memory_limit`; `docs/review-limits-batch2.md` |
| 2026-12-17 | Two flaky checkpoint/bit-rot lib tests (process-global epoch-marker fault) | L | `f945194`; serial lock over 6 tests; `docs/review-flaky-tests2.md` (0/200 after) |
| 2026-12-17 | Two flaky lib tests at the network-branch gate (chunked delete marker, sampled prefix) | M | `f945194`; same fix; `docs/review-flaky-tests2.md` |
| 2026-12-17 | `SET` accepts any name silently; `admin snapshot` advertised but rejected | L | `f945194`; `tests/set_validation.rs`, `tests/pg_user_settable.txt` (201 PG 18.7 names); `docs/review-limits-batch2.md` (matrix 0 refused-but-accepted) |
| 2026-12-17 | `replay_end_checkpoint_does_not_synced_past_queued_seal_record` flaky under load | L | `f945194`; `docs/review-flaky-tests2.md` (main 10/20 failed, fix 0/100) |
| 2026-12-17 | SCRAM salt oracle (known vs unknown user salt) | M | already on main: `stable_scram_salt`; `tests/auth_hardening.rs::scram_unknown_user_runs_full_mock_challenge`; `docs/limits-batch.md` |
| 2026-12-17 | Memory limits not charged for unique-index builds and dense `SAMPLE BY` buffers | M | `f945194`; `tests/memlimit.rs::create_unique_index_key_materialisation_is_charged`; SAMPLE BY was already charged |
| 2026-12-17 | `BACKUP` failed in 69% of first attempts under mixed load (manifest entries missing from staging) | H | `7a1a45d`; `docs/review-backup6.md` (500/500 churn rounds, `stress_nasty` 200, `stress_and_sql` 200) |
| 2026-12-17 | After `ALTER ... ADD COLUMN` on a `CLUSTER BY` table every `BACKUP` failed until restart | H | `7a1a45d`; `docs/review-backup6.md`, `tests/backup_online.rs` |
| 2026-12-17 | Incremental backup resurrected files deleted between links | H | `7a1a45d`; `docs/review-backup5.md`, `docs/review-backup6.md` |
| 2026-12-17 | `BACKUP` inside an explicit transaction shipped staged rows that restore as committed after `ROLLBACK` | H | `7a1a45d`; `docs/review-backup5.md` (refused with `25001`-class error) |
| 2026-12-17 | WAL archiver froze the active segment at its first copy; PITR beyond about seq 152 refused | H | `7a1a45d`; `docs/review-backup5.md` |
| 2026-12-17 | PITR replayed a foreign timeline's WAL without a lineage check | H | `7a1a45d`; `docs/review-backup5.md` |
| 2026-12-17 | New Raft cluster bootstrapped from a backup never converged / never elected a leader | H | `7a1a45d`; cluster_rounds 30/30 and cluster_special 9/9 in `docs/review-backup6.md` |
| 2026-12-17 | Restoring a follower backup into a new follower or live node froze at the backup's seq (WAL floor) | H | `7a1a45d`; `docs/review-backup5.md` |
| 2026-12-17 | Backup copied a truncated or zeroed column file silently; `verify --deep` passed | M | `7a1a45d`; source checksums, sealed all-zero refusal; `docs/review-backup6.md` (zeroed sealed partition refused and named) |
| 2026-12-17 | Apply-state poisoning on any replica: shared `.checksums.tmp` staging name | H | `7a1a45d`; unit test `checksums_concurrent_writers_never_steal_staging_file` fails before, passes after; main 9/20 poisoned, fix 0/40 (`docs/review-backup6.md`) |
| 2026-12-17 | Online backup round 2 had no re-review and gate runs | ? | `docs/review-backup5.md`, `docs/review-backup6.md` (clippy, targeted x3, suite 2,346/0) |
| 2026-12-17 | Transactional DML merged with main without re-running proofs or independent review | M | `1983d3b`; reviews `docs/review-txdml3.md`, `docs/review-txdml5.md` (GO), proofs in `scripts/txdml_proof`, 40.7-min stress + 20-min Raft stress, suite 2,364/1 (known flake), e2e clean |
| 2026-12-17 | Merge hang: txdml commit held the table commit guard across the apply's root-wide settle wait (deadlock with bg-seal publish) | H | `1983d3b`; `tests/backup_online.rs` `txdml3_*` per-kind matrix tests, `high4_backup_inside_explicit_tx_refused` 0.12 s; `docs/txdml3-merge.md`, `docs/review-txdml5.md` (pre-fix tree hangs, fix passes) |
| 2026-12-17 | CRITICAL R8-1: a `CREATEROLE` role could `ALTER`/`DROP ROLE` the virtual bootstrap superuser (missing catalog row counted as administrable) | H | `de40a24`; fixed round 8, `docs/review-roles8.md`, probes rerun in `docs/review-roles10.md` (R8-1 1 OK/6 INFO) |
| 2026-12-17 | R9-1: benign `ALTER ROLE esuyo CONNECTION LIMIT` materialised the bootstrap superuser with an empty verifier | M | `de40a24`; `docs/review-roles9.md`, `docs/review-roles10.md` (28 OK/6 INFO) |
| 2026-12-17 | Roles speed: per-statement `lex()`/`tainted_cte_names` cost (multi-row INSERT +8 to +18%); tx DELETE +4.7% | H | `de40a24`; `docs/review-roles10.md`: multi-row INSERT at parity, tx DELETE +1.7%, tx UPDATE ~+2.7% (borderline LOW), main/main control, load < 2 |
| 2026-12-17 | Column-alias privilege hole, `ARRAY(SELECT ...)` privilege skip, public `pg_stat_statements`, `ALTER ROLE SET/RESET` (roles rounds 4-7) | H | `de40a24`; `docs/review-roles7.md` to `review-roles10.md`; 268-attempt empty-catalog/catalog-churn probe 0 blockers |
| 2026-12-17 | Column-privileged role could read other columns through a select-list subquery (seven variants) | H | `de40a24`; `tests/roles.rs`; `docs/review-roles10.md` security probes |
| 2026-12-17 | Role DDL inside an explicit transaction not rolled back by `ROLLBACK` | M | `de40a24`; publish-first with WARNING and ROLLBACK recap (documented deviation), `tests/transactions_pg.rs` `role_ddl_in_block_warns_and_survives_rollback`; psql, psycopg (24 cases), tokio-postgres checked |
| 2026-12-17 | Roles merged to `main` (rounds 7-10, password policy, four independent reviews) | M | `de40a24`; suite 2,427/0 (195 binaries), fmt and clippy clean, e2e clean |
| 2026-12-17 | Owner decision: dependencies are the leader's call; `stringprep` accepted as a direct dependency (already in `Cargo.lock` via `pgwire`) | - | owner message 2026-12-17 |
| 2026-12-18 | Raft torn WAL after a power cut: 8 to 9 of 30 cuts did not converge; follower with a torn WAL tail failed stop on catch-up; committed self-vote revived a leader with the shortest log; surplus rows beyond the log-proven end; no append proof above the applied log | H | `ef08f1e`; `docs/powerloss3.md`, reviews `docs/review-powerloss3.md`, `review-powerloss4.md`, `review-powerloss6.md` (GO); matrix on the final binary: seeds 1-5 x 30, 1234 x 100, double, cut node 1-3, two nodes, snapshot variant, N 275-69,967, 0 failures; suite 2,431/0, e2e clean |
| 2026-12-18 | `verify-data` rc=1 on a healed node, then the `.healproof` marker disabled the WAL cross-check for the healed partition for good (round 2 review F1, HIGH) | H | `ef08f1e`; bounded marker exemption with live lifecycle; tamper test rc=1, lifecycle, 9 SIGKILL heal phases, negative control fails (`docs/powerloss3.md`, `docs/review-powerloss6.md`) |
| 2026-12-18 | Raft power loss on the unfixed and on the earlier fixed binary: 9 of 30 and 4 of 30 cuts did not converge | M | `ef08f1e`; superseded by the final-binary matrix above (0 failures) |
| 2026-12-18 | One simulated Raft power-loss cut did not converge in 45 s, "probably a model artifact" | L | `ef08f1e`; the model was repaired (per-inode durability, non-vacuous oracle with selftest) and the cut converges (`docs/review-powerloss4.md`) |
| 2026-12-18 | Constraints (PRIMARY KEY, UNIQUE, NOT NULL, CHECK, DEFAULT/generated columns): round 3 fixes (INSERT without column list on generated columns, `ALTER TYPE` of a generated expression, `DROP COLUMN` that empties the table) and round 4 statement-time checks in explicit transactions and COPY-in-tx | M | `7a5d283`; reviews `docs/review-constraints3.md`, `docs/review-constraints4.md` (GO: 1,559 PG 18.7 probes with negative control, Raft 6/6, race 5/5, speed A/B within +2%); suite 2,475/0, e2e clean |
| 2026-12-18 | Constraints: NULL into timestamp refused (deliberate), `catalog_reports_constraints_defaults_and_generated_columns` flake, clean back-to-back suite | M | `7a5d283`; the flake did not recur in 4 suites (2,471/0 x2 review, 2,475/0 gate) |
| 2026-12-18 | `update_replication::follower_matches_after_update_restart_and_catchup` failed on dev-03: REAL bug (follower interned a new symbol only into a BufWriter, so a restart lost a TxDml update patch) | M | `66a374f` (`fix/slowcpu1`, GO in `docs/review-ss1.md`: repro 0/10 on old tarball, cured 10/10 with only the flush); suite 2,476/0 + 1 load flake, e2e clean on a quiet server |
| 2026-12-18 | `corrupt column file` reader error under load (500 ms torn-length retry expired) | M | `66a374f` (`fix/soak2`, `live_row_count` complete-row minimum; review GO: 30-min writer + 8 readers 0 findings, unit negative control) |
| 2026-12-18 | Multi-row `INSERT ... ON CONFLICT DO UPDATE SET sym = EXCLUDED.sym` with new symbols failed with `DataCorrupted` / `XX001 UPDATE patch symbol id does not resolve` | M | `2a596a6` (`fix/onc1`, review GO `docs/review-onc1.md`: pristine repro, 487-statement differential vs PG 18.7 with 276-failure control, replication 30 cycles kill -9, crash 0/200); suite 2,479/0/25, e2e clean. Merge condition recorded for `fix/compress1`. |
| 2026-12-18 | A Raft node could not be caught up by snapshot once the data passed about 256 MiB (one-frame, in-memory package capped by `MAX_FRAME`; add-node and follower recovery after log purge) | H | `0a2281c` (`fix/snap1`: streamed package v2, chunked with CRC and retries, `PROTO_VERSION` 6; review GO `docs/review-snap2.md`: 74-case fault matrix with negative control, independent 3-node proof 600 MiB add-node + 1.5 GiB purge recovery with kill -9, rolling-upgrade fail-closed, 3 e2e tests with negative controls); suite 2,487/0/25, e2e clean |
| 2026-12-18 | Wiped-follower recovery stall > 5 min (suspected snapshot bug) | H | root-caused by `docs/snap1.md` snap2 S1 and confirmed in review: NOT a snapshot defect but the 2-node fence/vote deadlock, tracked as its own open row (fix `fix/fence1` running) |

## Finished job history (moved from the ROADMAP-V1 job table)

Long dated notes for finished jobs are kept here so the job table reads as a
live list. All commits below are on `main`.

- Job 1: 17:22 the bisect patch was wrong (duplicate unique keys in 3 of 30 rounds and a group-commit wedge); 19:35 `fix/perf8` done with both guard fixes and the TxAbort/commit-guard deadlock, scenarios a-h x 30 rounds clean, three Raft targets green 3x, suites 2,198/0 twice, speed within 3%; 20:55 Hy4 review GO (guard order proven, scenario f 100 rounds, 2,228 passed, the 600 s Raft write error pre-existing); 21:20 merged and pushed (`45ba08a`), gates on the merged tree fmt/clippy clean, full suite 2,228/0, chaos seeds 61/62, real psycopg standalone and Raft all pass.
- Job 2: merged 2026-12-16 17:22 (`eac19b1`, pushed) with the boot-failure-after-power-cut fix, crash-atomic `DROP TABLE`, chunked `DELETE` recovery, `verify-data` hardening and finance fixes; gates fmt/clippy, 2,203 passed with two checkpoint-test flakes (rerun 8/8 lib runs green; reviewer's two suites 2,205/0), chaos seeds 61/62 standalone and Raft, real psycopg standalone and Raft rc 0.
- Job 3: 20:20 round-6 review NO-GO (53300 oracle, sleeping failures holding permits, integer halving, rotatable node id, env truncation, `pg_protocol` hang); 22:10 round 6 done (parked failures, separate budgets, 36/36 and 30/30 correct logins, suite twice clean); 22:55 Hy4 review conditional GO (~3,000 verified guesses/s, 2,262 passed); 22:58 owner accepted option A and the role password policy; 23:35 merged and pushed (`a82d0e2`), gates clean, suite 2,261 passed with one unrelated flake.
- Job 4: reviewed 12:30 NO-GO with fix round 3 queued (NaN variance, window speed); rounds 3 to 6 each NO-GO for new findings; round 7 done and reviewed GO; merged 2026-12-17 01:50 (`032bd53`).
- Job 5: 17:42 round-2 review NO-GO (HIGH-7 Raft bootstrap, follower restore regression, silent corrupt column); 20:50 round 4 done (Raft bootstrap 10/10, WAL floor, checksums, optional `pg-client`); 22:00 round-4 review NO-GO (missing column shipped silently, offline backup 3.5x slower); 00:40 round 5 done (`fix/backup4`, 400 churn rounds clean, offline 0.64x main, suites 2,261/0 on run 2); round-5 review still running.
- Job 6: `fix/owndata2` merged 08:10, `integ/safety1` merged 17:22; reviews of perf, network, fuzz-sql and backup all subsequently reported GO in `docs/review-perf8.md`, `docs/review-wirefuzz7.md`, `docs/review-fuzz-sql6.md` and the backup review rounds.
