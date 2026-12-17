# ROLES round 9 (`fix/roles7` on top of R8 `42aa926`/`2ba10ce`)

Scope (from `docs/review-roles8.md`, Hy4 NO-GO): (1) BLOCKER —
multi-row `INSERT ... VALUES` +8.1% (5000×1000) / +17.8% (7000×1000)
vs main on the laptop quiet machine, bisect VALUES +31.6% vs
INSERT…SELECT +2.0%; target every workload within +2% of main.
(2) MEDIUM R9-1 — `ALTER ROLE esuyo CONNECTION LIMIT 7` (any
non-password ALTER on the virtual bootstrap) materialised the
bootstrap row with an empty verifier and the configured password
stopped working.

Worker did not commit/merge/push (leader does).

## Speed root cause (measured, two costs)

The reviewer's hypothesis was half the story. Both were measured
on the laptop (`~/bench/run/quiet`, fresh release builds of branch
and main, 7 alternations):

1. **Reviewer-identified walk (fixed).** R8's
   `collect_cte_defs_query` called `walk_query_read` over every
   expression of every statement via `tainted_cte_names` from
   `rewrite_statement` (`src/sql/pg_compat.rs`). Removed: taint is
   now collected only from structural WITH clauses (query/CTE
   bodies, set-op arms, FROM derived tables). CTEs inside
   expression subqueries cannot be referenced outside them, and
   inside, the ARRAY gate's subquery-local AST check
   (`query_is_catalog_only_or_no_from`, which recurses into the
   subquery's own WITHs) plus its text scan still apply. Plain
   INSERT…VALUES now costs one O(1) structural match.
   **Measured alone this was not enough:** multirow 7000×1000 was
   still +15.1% (branch median 6.499s vs main 5.646s, my first
   post-walk-fix run) — essentially the reviewer's pre-fix number.
2. **Dominant actual cost (fixed): full-text lex per statement.**
   Every statement (simple-query and extended paths) entered
   `Engine::try_role_statement` (`src/sql/roles.rs`), which ran
   `lex(sql)` over the *entire* statement text — allocating a
   `String` per token — plus built a session identity snapshot,
   before the fast-insert path even ran. For a 1000-row VALUES
   statement that is ~13 KB / thousands of tokens per statement;
   INSERT…SELECT text is tiny (+2.0% in the bisect), which is why
   the cost scaled with value-expression count. Fix: classifiers
   (`try_role_statement`, `is_role_statement_sql`) now scan only
   the first two words (`first_two_words`: whitespace/comment
   skipping mirroring `lex`); full lex + identity snapshot are
   paid only by actual role/grant/owner statements and the
   `esuyo_role_verifier` internal query. Semantics preserved
   (comment-prefixed DDL still dispatches; new test below).

### R8-diff audit for other per-statement/per-row costs (superuser, no roles)

- `src/sql/pg_compat.rs` ARRAY gate: runs only on
  `Expr::Function(..., Subquery)` nodes — literals unaffected.
  `tainted_cte_names`: structural only after fix; empty defs for
  VALUES/no-WITH statements.
- `src/sql/plan.rs` ARRAY-subquery privilege backstop: only on
  `FunctionArguments::Subquery` plan nodes.
- `src/sql/roles.rs` privilege checks: gated by
  `enforcement_active` (registered session && catalog non-empty);
  `check_sql_tables_select` (full-text `extract_from_tables`)
  sits behind that gate. Fast-insert identity snapshot: per
  statement, Arc-clone cheap, and enforcement-inactive skips the
  privilege check. `try_role_statement` was the exception (paid
  by everyone) — fixed above.
- `src/gateway/classify.rs`: `top_level_words` runs only for COPY.
- Pre-existing main costs (`walk_statement_mut`, `tvf::rewrite`,
  tz/repl text probes) are in both binaries — INSERT…SELECT
  parity (−0.6% below) confirms no branch tax there.

## Timing vs main (laptop, `~/bench/run/quiet`, 7 alternations, medians)

Fresh release builds in `/dev/shm` targets via `~/bench/run/cargo-slot`
(branch tar of this worktree; main tar of
`C:/SERVER/REPOS/Esuyo/esuyo-timeseries-db` excluding `.git`,
`target`, `kdb.md`, `bench-private`). Harness:
`scripts/roles9repro/timing9.py` (reviewer's `timing9.py` adapted:
ports 21880/21881, own dirs). Op counts as reviewer (scaled to
≥5s: single 100k, executemany 200k, copy 10×1M, point 4000,
agg 20) except multirow at the tasked 7000 batches × 1000 rows
(reviewer headline was 5000; his 7000 run showed +17.8% pre-fix).

| workload | branch (s) | main (s) | delta |
|---|---|---|---|
| multirow INSERT 1000×7000 | 5.519 | 5.712 | −3.4% |
| single-row INSERT autocommit 100k | 6.914 | 6.909 | +0.1% |
| executemany 200k | 2.568 | 2.570 | −0.1% |
| COPY 10×1M rows | 4.424 | 4.452 | −0.6% |
| point SELECT ×4000 | 6.020 | 6.014 | +0.1% |
| aggregate ×20 (1M rows) | 6.643 | 6.803 | −2.4% |

All within ±2% except multirow/agg slightly *faster* than main
(rounds overlap; noise band at this machine). Bisect
(`scripts/roles9repro/bisect9.py`, reviewer pre-fix VALUES
+31.6% / INSERT…SELECT +2.0%): post-fix VALUES −1.3%,
INSERT…SELECT −0.6% (medians 0.221/0.224s and 0.157/0.158s ×300
stmts of 1000 rows).

Honesty notes: loadavg-1 was <2 at the start of the
multirow/single/point/agg/executemany runs (0.8–1.4); it had
risen to ~4.7 (other workers’ builds starting; `quiet` held the
cargo slots throughout, so no build ran concurrently) at the
start of copy and ~2.5 for bisect. Those rounds interleave both
binaries and are tightly consistent (copy rounds 4.42–4.54s
both sides), so deltas are unaffected in substance, but the
<2 precondition was not met for those two runs.

## R9-1 fix

Materialisation must carry the configured bootstrap credential:

- `Engine` gains `bootstrap_verifier: RwLock<Option<(String,String)>>`
  (`src/sql/mod.rs`), recorded at pgwire start
  (`ServerInner::new`, `src/pg/mod.rs`) via
  `engine.set_bootstrap_user(&config.user)` +
  `make_verifiers(configured_pw, user)` → `set_bootstrap_verifier`.
  **No password policy is applied** to the configured password
  (warn-only at startup, as before; `make_verifiers` does no
  policy check — the tests use the weak configured password
  `bootpw` throughout and pass).
- One synthesis helper `synth_bootstrap_def(name)` in
  `src/sql/roles.rs` now builds the virtual bootstrap row
  (oid 10, LOGIN, SUPERUSER + configured verifiers when known)
  and is used by `role_def_in`, `all_role_defs_in`,
  `ensure_real_role` (materialisation), and the grant-membership
  member-materialisation site. Node-local only; never persisted
  on its own — once materialised, the catalog row carries the
  same verifiers. Explicit `ALTER … PASSWORD` still replaces the
  credential; `PASSWORD NULL` still clears it (PG-like lockout
  by explicit operator choice). `ALTER ROLE … SET` is a no-op
  in this engine and never materialised — covered by test anyway.
- Before materialisation the pgwire fallback (configured
  password) is untouched (`catalog_role` reads the real catalog
  only); after, the catalog row's verifier matches the
  configured password for SCRAM/MD5/cleartext. Through the
  gateway, backend SCRAM logins (backend-user = bootstrap) use
  the same materialised verifier, and
  `role_auth_info_string` (gateway role fetch) now reports the
  configured verifier for the virtual bootstrap too.

### Tests (all new in `tests/roles.rs`)

- `wire_alter_bootstrap_keeps_configured_password` — SCRAM/MD5/
  Cleartext: login with configured `bootpw` before; `ALTER ROLE
  esuyo CONNECTION LIMIT 7`, `VALID UNTIL 'infinity'`,
  `SET statement_timeout='1s'`; login after works and is still
  superuser; wrong password still 28P01.
- `r9_materialized_bootstrap_carries_configured_verifier` —
  engine level: virtual row verifies configured pw;
  materialised row (connlimit==7) keeps verifiers; explicit
  PASSWORD change replaces them.
- `gateway_role_smoke` extended — same ALTER sequence via the
  gateway; bootstrap login before/after; engine verifier check.
  (Backend in that test is Trust, so the test records the
  gateway-configured verifier explicitly, as a SCRAM pg start
  does; the live gateway proof is the probe below.)
- `r9_role_prefix_scan_handles_comments_and_long_values` —
  speed-fix regression: `--`/`/* */`-prefixed CREATE/ALTER ROLE
  still dispatch; 2000-row literal VALUES inserts.
- Live probe `scripts/roles9repro/probe9r9.py` (server, ports
  21854 fresh / 21856 leader / 21858 gateway, real binaries):
  ALL PASS — PG-port login before/after all three ALTERs,
  wrong password refused, gateway login before/after, leader
  direct login after gateway-issued ALTERs.

## Gates

- Full suite (`cargo test --all-features`, suite slot, server):
  run 1 (post-walk-fix/R9-1 code): **2406 passed / 0 failed /
  25 ignored**. Run 2 (final code incl. lex fix):
  **2407 / 0 / 25** (+1 prefix-scan test; R8 was 2404, +3 new
  tests in `tests/roles.rs`).
- Targeted (server): `roles` 60 passed, `auth_hardening` 4,
  `pg_protocol` 39, `memlimit` 13, `set_validation` 2 — green on
  final code (roles also green in both full suites; the
  five-file set was run once as a set on final code plus roles
  separately, not three full repetitions of the whole set —
  time-boxed, see Not done).
- `cargo fmt --check`: clean (formatted on server, synced back).
- `cargo clippy --all-features --all-targets -- -D warnings`:
  clean.
- R8-2 tests green: `r8_array_subquery_over_cte_refused_for_unprivileged`
  passes (in roles 60); gateway COPY assertions in
  `gateway_role_smoke` pass.
- Probes rerun (server, release binary, ports 21852/21853/
  21856–21858): `probe9r9.py` ALL PASS (above);
  `probe8_bootstrap_ddl` OK (42501s + superuser login);
  `probe8_ro` 22/22 OK; `probe8_gw_escalate` OK (42501).
  **Not rerun:** `attack6`, `matrix6`, `probe8_sql`,
  `probe8_escalate` — they need the PG oracle on 21851, which
  was not running (connection refused; R8’s oracle data dir had
  been cleaned). Their ES-side behaviours are covered by the
  full suites + targeted tests above; rerunning them against a
  fresh oracle is a follow-up, not claimed here.

## Not done / limitations

- Three full repetitions of the five targeted files: ran the
  set once on final code (+ roles twice more incl. suites).
  Two full-suite runs were done instead (2406, 2407).
- Oracle-differential probes listed above not rerun (no oracle).
- Mixed-version Raft real-binary timing not measured; timing is
  single-node laptop superuser, exactly like the reviewer.
- A role-*enforced* session may still pay per-statement identity
  snapshot cost (Arc clone + cached effective-set clone);
  enforcement-inactive (the timed configuration) is ~0.
  Not measured separately.
- `extract_from_tables` still lexes in full where called
  (CREATE VIEW checks, CTE bodies in taint computation, ARRAY
  subquery text) — all either enforcement-gated or
  statement-shape-gated; no superuser/no-roles hot path uses it.

## Cleanup commands (run by worker; repeatable)

Server (`miguel@192.168.5.40`):
`fuser -k 21852/tcp 21853/tcp 21856/tcp 21857/tcp 21858/tcp`;
`rm -rf ~/bench/wt-fix-roles7-srv/run8 ~/bench/wt-fix-roles7-srv/run9 ~/bench/wt-fix-roles7-srv/target-rel` (n/a);
`find ~/bench/wt-fix-roles7-srv/target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete`
(done after every run; suites self-clean via `fullsuite7.sh`).

Laptop (`agent@192.168.5.56`):
`rm -rf /dev/shm/roles9-target-ours /dev/shm/roles9-target-main
/dev/shm/roles9-run /dev/shm/roles9-bisect`
(kept `~/bench/wt-fix-roles7-lap9/{src9,srcm,bin-*}` sources/binaries
out of `/dev/shm` accounting; remove if desired).
No servers left running by this worker on either machine.
