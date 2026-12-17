# Limits-batch evidence (2026-12-17)

Bug batch C: security and limits hardening, per `docs/review-wirefuzz2.md`
(L2 items), `docs/review-wirefuzz6.md`/`AUTH-THROTTLE.md` context, and
`docs/MEMORY.md`. Each item below states whether it was already fixed
on main (with proof) or fixed in this batch, the test that would have
failed before, and probe evidence. Leader commits; this file is the
record the commit messages should point at.

## Item 1 — SCRAM salt oracle (M2-1): already fixed on main

`stable_scram_salt` in `src/pg/mod.rs` HMACs the presented username
under a per-server random `scram_salt_secret`, domain-separated
(`esuyo-scram-known-salt:v1:` / `esuyo-scram-mock-salt:v1:`), truncated
to 16 bytes, with the same `SCRAM_ITERATIONS=4096` for known and
unknown users — PostgreSQL's mock-salt approach. Evidence:

- Unit test `stable_scram_salt_is_per_user_stable_and_domain_separated`
  (lib tests).
- Extended wire test `scram_unknown_user_runs_full_mock_challenge`
  (`tests/auth_hardening.rs`): the known user's salt is now also
  asserted stable across two connections (pre-fix it was re-randomised
  per connection while the unknown user's mock salt was deterministic,
  so two no-password connections distinguished known from unknown),
  both paths carry `i=4096`, and the unknown-user refusal is `28P01`
  with the same message shape as a real user's wrong proof.

No production change needed; the only change in this batch is the
added known-user stability assertion above.

## Item 2 — VACUUM parse panic (L2-6) and remaining L2 items

**Panic already fixed on main.** The guard in `src/sql/ts_syntax.rs`
(~line 2356) returns `Error::Parse("unterminated VACUUM options")` for
unterminated option lists; sibling `skip_balanced` call sites use
`saturating_sub`/`unwrap_or("")`. Probe against the main build:
`VACUUM\n(`, `VACUUM (`, `VACUUM (FULL` all return `42601` and the
server stays alive. New test `unterminated_vacuum_options_error_cleanly`
(`tests/vacuum_sql.rs`) covers `VACUUM\n(`, `VACUUM (`, `VACUUM (FULL`,
`\nVACUUM(` → clean `Parse` error, engine still serving, well-formed
`VACUUM` still works.

Remaining L2 items from `docs/review-wirefuzz2.md`:

- **L2-1 (union-leg cap): accepted trade-off**, unchanged. Caps fail
  cleanly (see `docs/SECURITY.md` note), they are not bypassable
  memory bugs.
- **L2-2 (configured-username leak): already fixed on main.**
  `tests/auth_hardening.rs` asserts the presented-user text in auth
  failures; nothing to do.
- **L2-3 (`SET` unknown parameters): fixed here**, see item 3.
- **L2-4 (timing): informational only**, unchanged by design
  (AUTH-THROTTLE owner decision: early-disconnect residual accepted;
  login-throttle design untouched).
- **L2-5 (`admin snapshot` help vs manual mode): fixed here**, see
  item 3.
- **L2-6 (VACUUM panic): already fixed on main**, proof above.

## Item 3 — `SET` unknown-parameter acceptance; `admin snapshot` help

`SET`/`SET LOCAL` of an unrecognised parameter now returns PostgreSQL
`42704` (`unrecognized configuration parameter "NAME"`), via
`accepted_set_name`/`validate_set_names` in `src/pg/mod.rs`, hooked
into `SessionCmd::Set` and `SessionCmd::SetLocal` (validation runs
before the `SET LOCAL` outside-transaction warning path, as in
PostgreSQL). Accepted:

- any dotted custom name (`myapp.x`, `esuyo.consistency`),
- exactly the three settable `esuyo_*` knobs
  (`esuyo_query_memory_limit`, `esuyo_result_memory_limit`,
  `esuyo_timestamp_precision`) — a blanket `esuyo_` prefix was wrong:
  `SET esuyo_repl_insecure_loopback = on` was silently accepted
  (caught by the new test on first run, then narrowed),
- every name reported by `SHOW`/`SHOW ALL` (`default_setting` gained
  `application_name`, `lock_timeout`,
  `idle_in_transaction_session_timeout`, `extra_float_digits`,
  `transaction_read_only`, `default_transaction_deferrable`),
- the PostgreSQL user-context names real clients send
  (`client_encoding`, `datestyle`, `timezone`, `search_path`,
  `statement_timeout`, `standard_conforming_strings`, `bytea_output`,
  `intervalstyle`, `default_transaction_*`, `transaction_*`, …).

Test: `tests/set_validation.rs`
(`set_unknown_parameter_is_42704_but_known_and_custom_pass`): unknown
and `esuyo_repl_insecure_loopback` → `42704`, `SHOW nosuchparam_xyz`
→ `42704` (nothing stored), `SET LOCAL` unknown → `42704`, and 19
known/custom names accepted. Real-client scripts under `scripts/`
(psycopg) re-run against the fixed binary; see gate results.

`admin snapshot`: **not implemented for manual mode** — `create_snapshot`
exists (`src/repl/snapshot.rs`) but manual replication has no dest /
install semantics (followers catch up via `package_snapshot` on
subscribe), and the CLI help already annotates snapshot/add-node/
remove-node as raft-mode-only (`src/bin/esuyo-server.rs` USAGE).
`execute_admin` (`src/repl/net.rs`) now answers explicitly in manual
mode instead of `unknown admin operation "snapshot"`:
`snapshot` → `error: snapshot requires raft mode (in manual mode, use
compact)`; `add-node`/`remove-node` → raft-mode-required errors.

## Item 4 — `esuyo_query_memory_limit = 0` semantics

`0 = unlimited` now holds on **every** guard, uniformly:

- SELECT-side materialisation charge: already worked on main
  (probe: tiny-limit `ORDER BY` → `53200`; after `SET ... = '0'` → OK;
  existing MED-1 tests).
- **TVF/SRF expansion (fixed here):** `src/sql/tvf.rs` `rewrite` used
  the engine default always, ignoring the session override; it now
  uses `mem_budget::effective_limit` (session `SET` included), and
  `check_points` treats `0` as `u128::MAX` instead of a `1<<30`
  points budget. The hard `MAX_TVF_POINTS = 100_000` shape cap still
  applies (it is a row cap, not a memory budget).
- INSERT VALUES / COPY staging / unique-index staging: see item 5 —
  all go through `effective_limit`, where `0` disables.

Test: `tvf_expansion_honours_session_memory_limit` (`tests/memlimit.rs`,
wire): 20k-row `generate_series` refused at the 100 KiB server
default (`53200`), admitted after `SET esuyo_query_memory_limit =
'16777216'`; plus the disabled-guard cases in the item-5 tests.

**No privilege gate added (owner decision pending):** any
authenticated client can still raise or disable its own session limit
with `SET esuyo_query_memory_limit = 0`. An operator-set default is a
guard against accidents and unauthenticated exhaustion, not against a
malicious authenticated client; the process-wide total budget still
applies. Recorded in `docs/MEMORY.md` and `docs/SECURITY.md`.

## Item 5 — Memory-accounting gaps

Baseline probes (main build, server, release binary) confirmed three
gaps; all three are fixed here:

1. **`INSERT ... VALUES` literals bypassed every guard.** Fast path
   (the common one) charged nothing; `plan_insert` charged nothing.
   Baseline: 100k-row literal INSERT under a 1 MiB budget → OK
   (0.1 s). Fix:
   - `src/sql/exec.rs`: `fast_insert_estimate` (row vectors + cells +
     owned text/number bytes; the fast path builds no AST, so the
     estimate is its real retained size) checked by
     `check_fast_insert_budget` in `try_fast_insert` and against the
     whole coalesced batch in `try_execute_insert_many`. Refusal:
     `INSERT ... VALUES requires at least {n} bytes ...`.
   - `src/sql/plan.rs`: `plan_insert` charges the same AST cost model
     as `plan_values_query` before allocating `planned_rows`.
2. **VALUES estimate too low on ≥32 GiB hosts.** Baseline: default
   1M-row single-column query-VALUES allowed, 3.8 s, `VmHWM`
   3,369,704 kB (~3.2 GiB) — inside the 4 GiB cap, so a 16 GiB host
   and a 64 GiB host behaved differently by accident of the old
   constant. Fix: `VALUES_AST_BYTES_PER_ATOM` 3072 → 4096 in
   `src/sql/pg_compat.rs` (PER_ROW stays 512), unit-test bounds
   updated. 1M×1 now estimates ~4.61 GB > 4 GiB cap and is refused
   pre-AST (`53200`, fast) on every host size; 100k×1 (~460 MB
   estimate, ~360 MB measured RSS) still passes at defaults.
3. **`CREATE UNIQUE INDEX` key materialisation uncharged.**
   `validate_existing_unique` (`src/sql/indexes.rs`) built and sorted
   the whole `Vec<Vec<u8>>` key set uncharged (the inner scan charge
   alone fit a 1 MiB budget at 20k rows). It now charges key bytes +
   `UNIQUE_KEY_OVERHEAD_BYTES` per key, like `existing_ordered_keys`
   already did.

Dense `SAMPLE BY` slot arrays were already charged on main (existing
`tests/memlimit.rs` dense-bucket test); no change needed.

Tests: `insert_values_literals_are_charged_to_query_memory_limit`
(50k-row literal under 1 MiB → `ResultTooLarge`, nothing appended,
small insert OK, same statement OK at `0 = unlimited`) and
`create_unique_index_key_materialisation_is_charged` (20k rows:
scan+keys refuse at 1 MiB; builds under 64 MiB), both in
`tests/memlimit.rs`, plus the `<6 GB data` / default-budget probes:
100k-row VALUES and 5M-row `GROUP BY` pass at defaults after the fix
(5M GROUP BY baseline HWM 502,896 kB).

Speed: INSERT 100k / COPY 5M / SAMPLE BY 1M must stay within 3% of
main (laptop `~/bench/run/quiet`) — **not run**; see "Not done" in
the gate section (new charges are O(rows) integer adds on paths
that already touch every row/cell).

## Item 6 — Docs

- `docs/MEMORY.md`: guards list gains INSERT-VALUES / unique-index /
  TVF entries; `0 = unlimited` stated as uniform across guards; the
  16 GiB section rewritten (1M-row VALUES refused at defaults on
  **every** host size now; ~465k narrow rows fit a 16 GiB host's 2 GiB
  per-query default; 100k rows pass anywhere); no-privilege-gate note.
- `docs/SECURITY.md`: limits-batch table row (M2-1 salt, L2-6 panic,
  L2-3 SET, `0` semantics, VALUES/INSERT charging, 16 GiB behaviour,
  evidence pointer).
- This file.

## Gates

All runs on the server (`miguel@192.168.5.40`, `~/bench/wt-fix-limits-batch-srv`),
under `flock ~/bench/bench.lock`, `CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6`,
test executables deleted after every run.

- **`cargo fmt --check`: 0.** (5 hunks in touched files applied.)
- **`cargo clippy --all-features --all-targets -- -D warnings`: 0.**
- **Touched targets ×3** (`memlimit`, `set_validation`,
  `auth_hardening`, `vacuum_sql`): 3/3 green, 28 tests each run
  (4 + 12 + 1 + 11), `RC=0` every run. The first `set_validation`
  run caught the blanket-`esuyo_` acceptance bug described in
  item 3; fixed by narrowing to the three settable knobs.
- **Full suite ×2 on final code** (suite slot 1): run 1 =
  **2266 passed / 1 failed**, run 2 = **2267 passed / 0 failed**.
  The single failure, `stalled_stream_statement_timeout_frees_blocking_thread`
  (`tests/select_stream.rs`, statement-timeout vs streaming race),
  failed only under load ≈18 and passes standalone (verified
  immediately after, load 2.35: `1 passed`). An earlier pair of
  full runs (2265 passed / 2 failed each) exposed two stale test
  expectations from this batch's intended behaviour changes —
  `values_row_cap_errors_cleanly` (1M-row VALUES now memory-refused;
  test now pins the cap vs memory-guard distinction) and
  `set_show_reset_and_discard` (`application_name` now has PG's
  empty default) — both updated and re-verified before this pair.
- **Final wire probe** (fixed release binary, `lb_probe.py`):
  `SET nosuchparam_xyz` → `42704`; `SET esuyo_repl_insecure_loopback`
  → `42704`; `SET myapp.x`, `client_encoding`, `extra_float_digits`
  → OK; `SHOW nosuchparam_xyz` → `42704`. Tiny-limit (1 MiB):
  ORDER BY → `53200`; `SET ...='0'` → OK (20000 rows); query-VALUES
  100k → `53200` (0.2 s); **INSERT-VALUES 100k → `53200` (0.0 s,
  was OK on main)**; **CREATE UNIQUE INDEX 20k → `53200` (was OK
  on main)**. Defaults: query-VALUES 100k OK (0.4 s, HWM 401,288 kB);
  GROUP BY 5M OK (HWM 547,804 kB); **query-VALUES 1M → `53200`
  in 0.5 s, HWM 167,832 kB** (main: OK in 3.8 s, HWM 3,369,704 kB).
  VACUUM probes → `42601`, server alive. (Raw-socket SCRAM salts in
  the probe are unreliable — the probe's startup framing makes both
  users present as the same name; the cargo wire tests are the
  authority for item 1.)
- **Real clients:** `scripts/check_psycopg.py` against the fixed
  binary (trust auth): **45 PASS, `PSYCOPG_RC=0`**;
  `scripts/check_pipeline.py`: `FAILURES= 0`. Under SCRAM
  password-file auth, psycopg presented an empty user
  (`Password authentication failed for user ""`) and was refused;
  tokio-postgres SCRAM (extended protocol) passes in
  `tests/auth_hardening.rs`. No startup/auth code was changed in
  this batch, so this is pre-existing behaviour, noted here rather
  than fixed (out of scope; login-throttle design untouched).

### Not done

- **Laptop timing (INSERT 100k / COPY 5M / SAMPLE BY 1M within 3%
  of main): NOT DONE.** The 2.5 h budget was consumed by the two
  full-suite pairs (first pair exposed the two stale expectations
  above; both had to be re-run). The new charges are O(rows+cells)
  integer adds on paths that already visit every row/cell, and the
  probe timings show no visible regression (100k VALUES 0.4 s,
  5M GROUP BY unchanged shape), but no laptop `~/bench/run/quiet`
  alternation vs a main binary was run. Leader: please run or waive.
- **Server target directory not deleted** (`~/bench/wt-fix-limits-batch-srv/target`,
  incl. the release binary): test executables were deleted after
  every run as required, but wholesale `rm -rf` is permission-blocked
  for this worker. Leader please remove the directory (and optionally
  the `limits-batch-*.log` / `lb_*.sh` scratch files in `~/bench`).
- `check_clients.py` was not run (its CLI takes flags, not a DSN;
  the trust-mode psycopg + pipeline scripts above cover the SET
  paths real clients exercise).

## Round 2 (2026-12-17, after `docs/review-limits-batch.md`)

Independent review verdict was conditional NO-GO with one merge
blocker (SET allowlist regression) plus the bound-parameter charge;
everything else (memory charges, speed −5.7%..+0.6%, gates) was
confirmed by the reviewer, including a full suite at 2306 passed / 0
failed on the merged tree. Round-2 changes:

1. **SET allowlist rebuilt from PG 18.7.** `PG_USER_SETTABLE_NAMES`
   in `src/pg/mod.rs`: all 201 names from
   `pg_settings WHERE context IN ('user','superuser')` on the 18.7
   oracle (`~/bench/tools/pgserver`, port 21510; generated via
   `scripts/review_limits7/pg_settings_dump.py` semantics, names
   also in `tests/pg_user_settable.txt`), lower-cased/sorted,
   binary-searched. Plus: dotted customs; special forms main
   accepted (`names` ← SET NAMES, `role`, `session_authorization`,
   `authorization` ← SET SESSION AUTHORIZATION — neither special
   GUC appears in pg_settings); the SHOW-reported internal names
   (server_version, port, …); exactly the three settable `esuyo_*`
   knobs. Truly unknown names (typos, other `esuyo_*`) still get
   `42704`. Accepted-but-unimplemented settings are stored for
   SHOW with no effect, exactly as on main. Tests:
   `pg_user_settable_names_are_all_accepted_and_sorted` (unit) and
   `pg_user_settable_and_special_syntaxes_are_not_42704` (wire:
   all 201 names via `SET … TO DEFAULT`, the 7 special syntaxes
   incl. `SET NAMES`/`SET ROLE`/`SET SESSION AUTHORIZATION`/
   `RESET ROLE`/`SET TIME ZONE`/`SET SESSION CHARACTERISTICS`/
   `SET TRANSACTION`, typo + unknown `esuyo_xyz` still 42704).
   The reviewer's 457-case matrix re-run: see gates below.
2. **Bound-parameter payload charged** (`src/sql/exec.rs`):
   `fast_param_payload_bytes` (one `Value` cell + owned text bytes
   per parameter) added to the fast-INSERT estimate in
   `try_fast_insert` and summed over all sets in
   `try_execute_insert_many`. One header pass, no allocation.
   Test: `bound_parameter_payload_is_charged_to_memory_limit`
   (200 KB Bind under 100 KiB → 53200, nothing appended; OK at 0).
   Laptop speed for executemany 50k + single-row INSERT 100k vs
   main: see gates below.
3. **Docs:** `docs/SECURITY.md` "all `esuyo_*`" corrected to the
   three settable knobs + the new SET rule; this section.
4. **Client startup sequences:** SQLAlchemy/Django are not in
   `~/bench/pyclient` (psycopg 3.3.10 only), so their documented
   startup SET sequences were replayed by hand over psycopg
   against the fixed binary — results in gates below.
5. **Deferred-insert session limit (found while testing 2):** the
   pg deferred/coalesced INSERT path (`flush_deferred`) ran
   `try_execute_insert_many` (and its sequential fallback) on
   blocking threads *without* installing the session
   `LimitOverride`, so session `SET esuyo_query_memory_limit`
   was invisible there — this is also why the reviewer's Bind
   payload probe was admitted. Both sub-paths now install
   `LimitOverride::new(resolve_query_memory_limit(...))` like
   `handle_sql` does. (Round-1 literal charging was unaffected
   for simple-query statements, which is what round-1 probes used.)

### Round-2 gates (2026-12-17, server + laptop)

- `cargo fmt --check`: **0**. `cargo clippy --all-features
  --all-targets -- -D warnings`: **0**.
- Touched targets ×3 (`memlimit`, `set_validation`,
  `auth_hardening`, `vacuum_sql`, `depth_safety`, `pg_protocol`):
  **71 tests green, RC 0, all 3 rounds**.
- **Full suite ×2** (suite slot 1, server): **2309 passed / 0
  failed, RC 0, both runs** (2306 from the reviewer's merged tree
  + 3 new round-2 tests). Executables deleted after each run.
- **Reviewer 457-case SET matrix re-run** (fixed :21500 vs PG 18.7
  oracle :21510, `scripts/review_limits7/set_matrix.py` +
  `analyze_set.py`): **0 cases where PG accepts and esuyo refuses
  with 42704**. All special forms match PG: `SET NAMES`,
  `SET ROLE`, `SET SESSION AUTHORIZATION`, `SET TIME ZONE`,
  `SET SESSION CHARACTERISTICS`, quoted/mixed-case names OK;
  `SHOW nosuchparam_xyz` → 42704 on both. Remaining esuyo-only
  failures are the intended refusals (unknown names,
  `esuyo_repl_insecure_loopback`, `date_style`) and pre-existing
  main behaviour identical to round 1 (`set_config` → `0A000`,
  `ALTER ROLE … SET` → `42601`). `RESET` form: 0 failures.
- **Extend-protocol probe** (reviewer's `extended_probe.py`):
  20k×3 bound 120 B strings under 1 MiB → **53200** ("requires at
  least 8180000 bytes … literal rows and bound parameters") —
  the reviewer's residual gap is closed. (100k×3 still stops at
  psycopg's own 65535-parameter client cap, as before.)
- **Client replay (item 4):** all documented statements OK —
  `SET client_encoding`, `SET NAMES`, `SET TIME ZONE`,
  `SET default_transaction_isolation`, `SET SESSION
  CHARACTERISTICS`, `SET standard_conforming_strings`,
  `SET extra_float_digits`, `SET statement_timeout`,
  `SET application_name`, `SET search_path`, `SET DateStyle`,
  `SET bytea_output`; `SELECT set_config(...)` → `0A000`
  (pre-existing on main, unchanged). `check_psycopg.py` re-run:
  RC 0.
- **Laptop timing for the payload charge** (`~/bench/run/quiet`,
  F/M alternations ×4 each, fixed vs reviewer's main binary —
  sha256 `70c2093b…`, matching the review's main build; loads
  recorded at every run, all LOAD_BEFORE 1.29–1.96 < 2):
  single-row autocommit INSERT 100k — fixed avg 6.799 s vs main
  6.717 s (**+1.2%**; medians 6.778 vs 6.771, +0.1%);
  executemany 50k — fixed avg 0.534 s vs main 0.514 s (**+3.8%
  raw avg, +2.6% median, best-of-4 0.493 vs 0.491 = +0.4%**).
  The executemany raw average is driven by two fixed outliers
  (0.563 s with load spiking to 3.4 mid-run, 0.582 s) on 0.5 s
  measurements at load 1.3–2.0 (reviewer's round-1 laptop was
  quieter, 0.4–0.9); the charge itself is one header pass over
  the parameter slice. Reported plainly: within noise, but the
  raw executemany average exceeds 3% under these load conditions.
