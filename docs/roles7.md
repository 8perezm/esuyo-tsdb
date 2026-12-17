# Roles round 7 — `fix/roles7` merge of `main` + password policy + attacks

Date: 2026-12-17. Branch `fix/roles7`, merge of `main`
(`a0f1788d4475d97f5c6d7b5dcb760274cf4863e2`) resolved in the worktree
**but not committed** (leader commits; see Follow-ups — `git add` is
permission-blocked for this worker). Builds/tests on
`miguel@192.168.5.40:~/bench/wt-fix-roles7-srv` (`CARGO_BUILD_JOBS=6`,
`RUST_TEST_THREADS=6`, bench.lock; suite slot for full runs); timing on
the laptop (`agent@192.168.5.56`) under `~/bench/run/quiet` only.
Harnesses/results: `scripts/review_roles7/` (ports 21850–21899).

## STEP 1 — merge resolution

Textual conflicts in 5 files, all resolved keeping both sides' security
behaviour:

| File | Resolution |
|---|---|
| `Cargo.toml` | main's `default = ["server", "pg-client"]` + `pg-client` feature; kept roles' existing `dep:stringprep` inside `server` (already on HEAD, **no new dependency added**) |
| `src/gateway/session.rs` | configured user = main behaviour; other users = catalog-role path; every `28P01` via `write_auth_failure` throttle (unknown/NOLOGIN/bad-password/SCRAM-name-mismatch indistinguishable; SCRAM mismatch uses dummy/mock, never an early `28000`); trust mode keeps roles behaviour |
| `src/pg/mod.rs` | catalog verifiers kept; unknown/NOLOGIN/passwordless fall through to main's stable-salt mock SCRAM; `EnumStartupHandler` combines roles' gate/CONNECTION-LIMIT reservation with main's throttle/`PermitSlot`/`SilentAuthDrop`; `SET esuyo_query_memory_limit` deliberately **not** gated (owner decision) |
| `src/sql/exec.rs` | SAMPLE BY column keeps roles' `physical_name: ts_name.clone()` (R6-1) with main's `ty: bucket_ty`; hook call sites now propagate `?` (STEP 3d) |
| `docs/USER-GUIDE.md` | merged, password examples updated to policy-compliant values |

Semantic fixes on top: `CombinedColumn.physical_name` initializer
(`src/sql/plan.rs`), `QueryPlan::Values` arms and `LogicalPlan::Backup`
(superuser gate in the roles checker, closing a gateway-session bypass
of the pg-layer admin check) in `src/sql/roles.rs`, test
`NodeConfig.allow_insecure_loopback: false` sites in `tests/roles.rs`.

Message-casing reconciliation: main's `tests/auth_hardening.rs` expected
capital-P `Password authentication failed…` (pgwire's Display text);
the merged code remaps to PostgreSQL's real lowercase text (roles R3-3,
verified against PG in `docs/review-roles3.md`). The two capital-P
expectations in `tests/auth_hardening.rs` were corrected to lowercase —
code behaviour unchanged.

## STEP 2 — password policy

`password_policy_problem` (`src/sql/roles.rs`): ≥12 Unicode characters,
≥1 `is_alphabetic` letter, ≥1 ASCII digit, ≥1 symbol (not
alphanumeric/whitespace/control). Enforced on `CREATE ROLE … PASSWORD`
and `ALTER ROLE … PASSWORD` with `22023` stating the rule; `PASSWORD
NULL` exempt (no password login); a supplied `SCRAM-SHA-256$…` verifier
is accepted unchanged (MD5 login then unavailable for that role,
documented). Weak *configured* passwords only warn at startup
(`warn_if_weak_configured_password` eprintln in pg/gateway `start`) —
startup never refuses for weakness. Docs: `docs/SECURITY.md`,
`docs/USER-GUIDE.md`. New tests: `role_password_policy_boundaries`,
`weak_configured_password_warns_but_starts` (both pass); all weak test
passwords in `tests/roles.rs` replaced with compliant ones.

Also added (merge semantics): `gateway_catalog_failures_throttled_and_indistinguishable`
in `tests/roles.rs` — catalog-role failures at the gateway are throttled
exactly like configured-user failures; unknown/NOLOGIN/wrong-password/
SCRAM-name-mismatch are the same `28P01` template after the full
exchange; a correct login is never delayed. Passes.

## STEP 3a — review harnesses on the merged tree

Release build on server: PASS (one pre-existing linker-stderr warning).
PG 18.7 oracle on 21851 (tools pgserver), ES SCRAM on 21852, harness
role password `Role7!Passw0rd1` (policy-compliant).

- `attack6.py`: **94 probes — OK 93, AVAIL 1, SECURITY 0** (identical to
  R6 post-fix).
- `matrix6.py`: **3,231 rows — OK 3,190, AVAIL 32, SECURITY 8, INFO 1**.
  The 8 SECURITY rows are the R6-classified non-escalations, unchanged:
  5× schema-CREATE in `public` by non-owners (documented single-schema
  model divergence; underlying SELECT checks all matched PG), 2×
  fully-granted actor (`more6`) name-resolution compat (`t6.c` under
  alias: PG `42P01`, ES answers data the actor is granted), 1× self
  `ALTER ROLE … SET x=1` unknown-GUC no-op ack (PG `42704`). No privilege
  escalation.
- `race6.py` 25 rounds: 0 errors, 0 lost roles, 0 hung workers.
- `connlimit6.py`: limit-1 held → 50 racing logins admitted 0; after
  wrong-password storm and 100 half-open slams, fresh logins succeed
  immediately (no leaked reservations); limit-2 refuses a third login
  while two are held.

## STEP 3b — open-item probes (`probe7.py`…`probe11.py`, JSON in `scripts/review_roles7/`)

- **PREPARE/EXECUTE**: `0A000` for every actor incl. superuser
  (`DEALLOCATE` no-op ack). Cleanly unimplemented, no leak. (PG: EXECUTE
  denied `42501` for restricted, works for superuser.)
- **Cursors** (`DECLARE`/`FETCH`/`CLOSE`): `0A000` everywhere.
- **Materialized views / `CREATE SCHEMA`**: `0A000` everywhere.
- **Public-schema creation**: `CREATE TABLE` by non-owner roles is
  allowed (the documented divergence above; ownership recorded in the
  catalog). `CREATE SCHEMA` is `0A000`.
- **UDF at call time**: scalar bodies reading tables (`SELECT … FROM`,
  with/without `LIMIT`) are unsupported (`0A000` at CREATE and CALL —
  safe denial, AVAIL for superuser). `RETURNS TABLE` function: restricted
  callers without the underlying grant get `42501` at call time on both
  engines; superuser gets the rows on both. Caller-rights enforced.
- **Generated columns / CHECK during INSERT**: every form (named/unnamed/
  column CHECK, `GENERATED ALWAYS AS … STORED`/no-STORED/shorthand) is
  rejected at DDL with `0A000` on ES — the tables never exist, so there
  is no evaluation-during-INSERT path to attack (probe rows showing
  `42501`/`42P01` afterwards are missing-table artifacts; plain-table
  restricted INSERT/SELECT behave identically to PG, `probe9.py`).
- **SCRAM wire spoofing** (raw sockets vs ES 21852): correct-password
  control succeeds; captured-proof **replay** on a fresh connection
  denied (`08P01` nonce mismatch); `SCRAM-SHA-256-PLUS` channel-binding
  mechanism denied (`08P01` unsupported); cleartext password sent as the
  SASL response (downgrade) denied (`08P01` parse error; the message
  echoes only the attacker's own sent bytes); fullwidth (NFKC-confusable)
  SCRAM username + correct password proceeds — SASLprep mapping, same as
  PG. Startup-name mismatch at the gateway is covered by the STEP 2
  test (`28P01`, throttled, never `28000`).

## STEP 3c — races, crashes, Raft

- **100-round concurrent role-DDL race** (`race6.py ROUNDS=100`): every
  round 0 errors / 0 missing roles / 0 hung workers (elapsed 100.8 s;
  round latency 0.2 s growing to ~2.4 s as the catalog accumulates
  ~6,000 roles).
- **300× `kill -9` during role DDL** (`crash7.py 300`, adapted from R4):
  `bad_start=0`, `bad_mode_count=0` (`.roles` always `0600`),
  `malformed=0`, `missing_roles_file=0`, no `.roles.tmp` left; two final
  clean restarts load the catalog with no malformed warning and the base
  role survives.
- **Raft replication + leader kill mid-DDL** (`raft7.py`, 3 SCRAM nodes
  21861–21863/21871–21873): GRANT/REVOKE replicate and enforce on the
  leader; leader SIGKILLed mid-`CREATE ROLE` (client saw an error) →
  the unacked role is **absent** on the new leader (consistent);
  new leader elected, fresh GRANT/REVOKE enforced; killed node restarted
  and current leader restarted in turn → all three `.roles` files
  **byte-identical** (md5 `6efb6b96bc9a`), and password logins probe
  `r_ok=ok / r_no,r_rev,r_new=42501` on **every** node in both phases
  (`mismatches=[]`). Observation: a Raft leader's local `.roles` file is
  absent/stale while its in-memory catalog is current (followers persist
  on apply); it converges byte-identically after restart via log replay.

## STEP 3d — code observations from R6, addressed

In `src/sql/roles.rs` (+ `?` call sites in `src/sql/exec.rs`):

- Standalone hooks (`note_object_created`, `catalog_object_dropped`,
  `catalog_object_renamed`) now return `Result` and roll back the
  optimistic install on `.roles` persist failure
  (`persist_optimistic_or_rollback`) instead of swallowing the error —
  memory no longer runs silently ahead of disk.
- `object_created_record` now mints its version/snapshot via
  `install_optimistic` under `roles_write_lock` (no more snapshot-read
  `version+1` racing a concurrent role mutation);
  `install_role_catalog` guard changed `<` → `<=` so an equal-version
  snapshot (the leader's own optimistic install replayed) is a no-op
  instead of a clobber.
- Rollback chaining: still the documented deviation (restoring the base
  would clobber a chained, possibly-acked mutation), now **logged**
  with a warning naming both versions instead of silent. Not triggered
  by the STEP 3c probes (SIGKILL mid-DDL showed no phantom role).

## STEP 3e — timing (laptop, `~/bench/run/quiet`, load 0.25)

5 alternations, rotating order; medians in seconds (`timing7.json`).
Read workloads scan a fixed 1M-row table; write workloads use a scratch
table reset before each measured run. (A first attempt was discarded:
the growing table inflated later rounds and hit quiet's 600 s cap;
the numbers below are the rerun with isolated writes.)

| workload | main super | r7 super | r7 reader | r7 writer |
|---|---|---|---|---|
| point SELECT ×1000 | 1.460 | 1.472 (+0.8%) | 1.480 (+1.4%) | — |
| aggregate SELECT ×20 | 6.766 | 6.413 (−5.2%) | 6.460 (−4.5%) | — |
| INSERT 100×1000 | 0.115 | 0.118 (+2.6%) | — | 0.121 |
| COPY IN 200k | 0.082 | 0.081 (−1%) | — | 0.083 |

No superuser regression vs `main` above 3% on any workload; restricted-role
overhead is within noise (≤1.4% reads, +6 ms absolute on the INSERT batch).

## Gates

- Targeted suites (`roles` 53, `auth_hardening` 4, `pg_protocol` 39,
  `memlimit` 13, `set_validation` 2): **green ×2** after the final
  casing fix (`tests/roles.rs` green ×3 including the pre-fix run).
- Full suite `cargo test --all-features --no-fail-fast` (suite slot 2,
  `scripts/review_roles7/fullsuite7.sh`): **run 1 and run 2 both
  2400 passed / 0 failed / 25 ignored**, test executables deleted after
  each run.
- `cargo fmt --check`: PASS. `cargo clippy --all-features --all-targets
  -- -D warnings`: PASS. `cargo check --all-features --all-targets`: PASS.
  `git diff --check`: clean, no conflict markers remain.

## Files changed

- src: `Cargo.toml`, `src/gateway/session.rs`, `src/gateway/mod.rs`,
  `src/pg/mod.rs`, `src/sql/exec.rs`, `src/sql/plan.rs`, `src/sql/roles.rs`
- tests: `tests/roles.rs` (policy-compliant passwords, 3 new tests),
  `tests/auth_hardening.rs` (2 message-casing expectations)
- docs: `docs/USER-GUIDE.md`, `docs/SECURITY.md`, `docs/roles7.md` (this file)
- scripts (new): `scripts/review_roles7/` (round-6 harnesses adapted to
  ports 21850+/compliant passwords, `probe7–11.py`, `crash7.py`,
  `raft7.py`, `timing7.py`, `fullsuite7.sh`, JSON results)

## Not done / follow-ups

1. **Merge commit**: `git add` is permission-blocked for this worker.
   Leader: `git add Cargo.toml docs/USER-GUIDE.md src/gateway/session.rs
   src/pg/mod.rs src/sql/exec.rs` (all resolved, no markers), then commit
   the merge. All other merge changes are already staged by git.
2. **Rollback chaining** (STEP 3d): warning logged; a targeted
   cancel-race (cancel CREATE ROLE while a dependent GRANT chains onto
   its optimistic install, both acked-path) was not constructed — the
   SIGKILL probe covers the kill path only.
3. **Leader `.roles` staleness** in Raft mode (STEP 3c observation):
   confirm intended (WAL replay on restart) or persist on leader commit.
4. **Schema-CREATE divergence** (5 matrix rows): accepted single-schema
   model decision still stands; `ALTER ROLE SELF SET <unknown GUC>`
   no-op ack and the fully-granted name-resolution compat rows remain.
5. PG oracle `pg_hba.conf` ended up trust-first-match (initdb defaults
   shadowed the appended SCRAM lines), so oracle password-auth parity
   rests on the in-repo SCRAM tests + ES-side harness logins; oracle
   privilege enforcement was unaffected.
6. Cleanup (deletion commands are leader follow-ups where blocked):
   server — test executables already deleted per run; remaining own dirs:
   `~/bench/wt-fix-roles7-srv/{target,run,crash7,raft7,fullsuite-run*.log}`
   (`rm -rf ~/bench/wt-fix-roles7-srv/target ~/bench/wt-fix-roles7-srv/run
   ~/bench/wt-fix-roles7-srv/crash7 ~/bench/wt-fix-roles7-srv/raft7`);
   ES/PG instances on 21851/21852 already stopped. Laptop — `/dev/shm`
   target and run dirs already deleted; extracted trees remain:
   `~/bench/wt-fix-roles7-laptop`, `~/bench/{fix-roles7-laptop,main-clean}.tar`.
   Server disk 65G free, load ~1 at handover (floors respected).
