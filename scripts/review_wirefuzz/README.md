# review/wirefuzz harness

Structure-aware fuzzing + security probes for the esuyo-tsdb network
surface. Pure Python 3 stdlib (raw sockets); no product source is
modified by this audit. Findings: `docs/review-wirefuzz.md`.

## Files

- `wirefuzz.py` — main harness. Phases (`--phase`):
  - `startup` — SSL/GSS/Cancel negotiation, absurd/truncated startup
    lengths, invalid UTF-8, trickle.
  - `protocol` — post-auth state-machine violations on a trust
    listener (Bind before Parse, Execute of closed portals, Sync
    storms, COPY data outside COPY, negative/huge frame lengths,
    1000 prepared statements, 10k pipelined queries).
  - `mutation` — deterministic byte-level mutations of valid message
    sequences (`--iterations`, seed fixed) with liveness probes.
  - `timeout-probe` — actual stop latency of long queries under a
    5 s `statement_timeout`, incl. CancelRequest behaviour.
  - `flood` — connection flood past `--max-connections`, pre-auth
    slowloris, post-auth idle hold.
  - `auth` — SCRAM/MD5/cleartext probes: correct/wrong password,
    unknown-user timing + error-text comparison (username-normalised),
    30-attempt brute-force rate. Needs `--pg-scram/--pg-md5/
    --pg-cleartext` ports.
  - `repl` — forged replication peer: garbage/downgrade/zero-proof
    handshakes against a secret-configured listener (refusals), and
    against a no-secret loopback listener (full forged Subscribe +
    Admin `status`, 256 MiB declared-length secure frame, replay).
    Secret via env `REPL_SECRET`.
  - `gateway` — startup fuzz + user-enumeration + pre-auth oversized
    password frame against the gateway listener.
  - `metrics` — HTTP head/method/size/slow-head probes against the
    ops endpoint + secret scan of `/metrics`.
  - `copyfile` — server-side COPY path traversal (absolute, `../`,
    symlink, FIFO, hardlink, `/dev/zero`, NUL, over-long) against a
    `--copy-dir` listener; legit-inside controls.
  Every phase appends JSON lines to `--out` and runs `SELECT 1`
  liveness probes after cases (panic in a connection task = FAIL).

- `hostile_sql.py` — generates the ≥300-statement resource-exhaustion
  corpus (`corpus/hostile.sql` when run with `--corpus`), seeds table
  `t`, executes each query with an 8 s client timeout (server expected
  to enforce its 5 s `statement_timeout`), attempts CancelRequest on
  timeout, checks liveness periodically, and finishes with a dedicated
  CancelRequest test. `--pid` enables `/proc/<pid>` RSS sampling.

- `run_all.sh` — bench orchestration (Linux laptop, loopback
  19200–19249): config-refusal probes, starts the trust+secret-repl+
  metrics+copy-dir server, the no-secret repl server, the gateway,
  and sequential SCRAM/MD5/cleartext `:memory:` servers; runs all
  phases; secret-leakage grep over logs; data-dir `stat`; kills only
  its own PIDs.

- `build_bench.sh` — detached release + debug builds, `cargo fmt
  --check`, clippy (the two-slot cargo wrapper is honoured via plain
  `cargo` through `flock -s ~/bench/bench.lock`).

## Bench usage

```sh
# on the Linux benchmark host, from the copied worktree src dir:
nohup bash scripts/review_wirefuzz/build_bench.sh > ~/bench/wt-review-wirefuzz/build.log 2>&1 &
bash scripts/review_wirefuzz/run_all.sh            # all phases
bash scripts/review_wirefuzz/run_all.sh hostile   # just the corpus
```

Never run `cargo` on a non-bench host for this audit; never bind
non-loopback ports.
