#!/usr/bin/env python3
"""Repeatable write-speed regression check.

Wraps ``scripts/small_insert_bench.py`` and turns its per-scenario
``RESULT`` lines into a pass/fail gate, in one of two modes:

* floor mode (default): run the ``--bin`` binary ``--repeats`` times
  and require the median rows/s of every scenario to stay above a
  floor. Floors are built in for the standalone matrix below
  (conservative fractions of the measured medians when the
  writer-cached row count landed); override any of them with
  ``--floor CLIENTS:ROWS=ROWS_PER_S`` (repeatable). Scenarios with
  no built-in/overridden floor are reported but not gated.
* compare mode (``--before-bin``): alternate before/after runs
  (``--pairs`` pairs) on the same host/session and require the
  after median to be at least ``--tolerance`` (default 0.85) of the
  before median in every scenario. This is the mode to use after
  any write-path change when a pre-change binary is available; it
  is immune to slow host drift between days, unlike absolute
  floors.

The bench host is shared and noisy, so absolute floors are
deliberately loose (roughly 40-50% of the post-fix medians); the
compare mode is the sharp tool.

Examples (run on the bench host, inside the exclusive bench lock
if your setup requires one)::

    PYTHONPATH=$HOME/bench/pyclient python3 scripts/write_perf_check.py \
        --bin ~/bench/wt-write-speed/server-p2 --mode standalone

    PYTHONPATH=$HOME/bench/pyclient python3 scripts/write_perf_check.py \
        --bin ~/bench/wt-write-speed/server-p2 \
        --before-bin ~/bench/wt-write-speed/server-before \
        --mode raft3 --clients 1,8,32 --rows 1,100

Exit status: 0 = pass, 1 = a gate failed, 2 = no usable results.
"""

import argparse
import os
import re
import statistics
import subprocess
import sys

RESULT_RE = re.compile(
    r"RESULT mode=\S+ label=\S+ pipeline=\d+ clients=(\d+) "
    r"rows_per_stmt=(\d+) stmts=\d+ rows=\d+ secs=[\d.]+ "
    r"rows_per_s=([\d.]+) stmts_per_s=[\d.]+ us_per_stmt_client=\d+")

# Built-in standalone floors (rows/s), keyed by (clients, rows_per_stmt).
# Set at roughly 40-50% of the medians measured after the
# writer-cached-count + borrowed-apply fixes, on this bench host,
# so normal host noise does not flake the gate while a reintroduced
# per-statement metadata probe (the original ~3x standalone loss)
# trips it.
STANDALONE_FLOORS = {
    (1, 1): 700,
    (8, 1): 2500,
    (32, 1): 6000,
    (1, 100): 35000,
    (8, 100): 100000,
    (32, 100): 250000,
}


def run_bench(args, binary, label, port, work_dir):
    """Run one small_insert_bench invocation; return {(clients, rows): rows_per_s}."""
    cmd = [
        sys.executable,
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "small_insert_bench.py"),
        "--bin", binary,
        "--work-dir", work_dir,
        "--mode", args.mode,
        "--base-port", str(port),
        "--label", label,
        "--clients", args.clients,
        "--rows", args.rows,
        "--stmts-per-client-1row", str(args.stmts_per_client_1row),
        "--stmts-per-client-10row", str(args.stmts_per_client_10row),
    ]
    if args.executemany:
        cmd.append("--executemany")
    if args.pipeline_depth:
        cmd += ["--pipeline-depth", str(args.pipeline_depth)]
    print("+ " + " ".join(cmd), flush=True)
    proc = subprocess.run(cmd, capture_output=True, text=True,
                          timeout=args.timeout_per_run)
    results = {}
    for line in (proc.stdout or "").splitlines():
        m = RESULT_RE.search(line)
        if m:
            results[(int(m.group(1)), int(m.group(2)))] = float(m.group(3))
            print("  " + line, flush=True)
    if proc.returncode != 0 or not results:
        print("  !! bench run failed (rc={}); stderr tail:\n{}".format(
            proc.returncode, (proc.stderr or "")[-2000:]), file=sys.stderr, flush=True)
    return results


def run_bench_retry(args, binary, label, port_fn, work_root):
    """One bench run with a single retry on a fresh port/dir.

    The bench host is shared: another worker's server can be
    squatting on the chosen port, which surfaces as the bench
    server exiting rc=1 before it ever accepts a connection.
    One retry on the next port/step absorbs that without masking
    a genuinely broken binary (which fails both attempts).
    """
    res = run_bench(args, binary, label, port_fn(),
                    fresh_work_dir(work_root, label))
    if not res:
        retry_label = label + "-retry"
        print("  retrying {} on a fresh port/dir".format(label), flush=True)
        res = run_bench(args, binary, retry_label, port_fn(),
                        fresh_work_dir(work_root, retry_label))
    return res


def fresh_work_dir(root, tag):
    path = os.path.join(root, tag)
    n = 0
    while os.path.exists(path):
        n += 1
        path = os.path.join(root, "{}-{}".format(tag, n))
    return path


def median_outcome(runs):
    """runs: list of {(clients,rows): rps}. Return {key: median} over runs that have it."""
    keys = set()
    for r in runs:
        keys.update(r)
    out = {}
    for k in keys:
        vals = [r[k] for r in runs if k in r]
        out[k] = statistics.median(vals)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bin", required=True, help="binary under test (the 'after')")
    ap.add_argument("--before-bin", default=None,
                    help="pre-change binary; enables alternating compare mode")
    ap.add_argument("--mode", default="standalone",
                    choices=["standalone", "standalone-memory", "manual-local",
                             "manual-replicas", "raft1", "raft3"])
    ap.add_argument("--clients", default="1,8,32")
    ap.add_argument("--rows", default="1,100")
    ap.add_argument("--stmts-per-client-1row", type=int, default=400)
    ap.add_argument("--stmts-per-client-10row", type=int, default=80)
    ap.add_argument("--repeats", type=int, default=2, help="floor mode run count")
    ap.add_argument("--pairs", type=int, default=2, help="compare mode alternating pairs")
    ap.add_argument("--tolerance", type=float, default=0.85,
                    help="compare mode: after must be >= tolerance * before (median)")
    ap.add_argument("--floor", action="append", default=[],
                    help="CLIENTS:ROWS=ROWS_PER_S rows/s floor override (repeatable)")
    ap.add_argument("--base-port", type=int, default=33000)
    ap.add_argument("--work-root", default="write-perf-check-runs")
    ap.add_argument("--executemany", action="store_true")
    ap.add_argument("--pipeline-depth", type=int, default=0)
    ap.add_argument("--timeout-per-run", type=int, default=600)
    args = ap.parse_args()

    floors = dict(STANDALONE_FLOORS) if args.mode == "standalone" else {}
    for spec in args.floor:
        key, _, val = spec.partition("=")
        c, _, r = key.partition(":")
        floors[(int(c), int(r))] = float(val)

    os.makedirs(args.work_root, exist_ok=True)
    port = args.base_port

    def next_port():
        nonlocal port
        p = port
        port += 100
        return p

    failures = []

    if args.before_bin:
        before_runs, after_runs = [], []
        order = []
        for i in range(args.pairs):
            order.append(("before", args.before_bin, "before-{}-{}".format(i, args.mode)))
            order.append(("after", args.bin, "after-{}-{}".format(i, args.mode)))
        for tag, binary, label in order:
            res = run_bench_retry(args, binary, label, next_port, args.work_root)
            (before_runs if tag == "before" else after_runs).append(res)
        before = median_outcome(before_runs)
        after = median_outcome(after_runs)
        if not before or not after:
            print("FAIL: no usable bench results", file=sys.stderr)
            return 2
        print("\n{:>8} {:>8} {:>14} {:>14} {:>8}  verdict".format(
            "clients", "rows", "before rows/s", "after rows/s", "ratio"))
        for key in sorted(set(before) & set(after)):
            b, a = before[key], after[key]
            ratio = a / b if b else float("inf")
            ok = ratio >= args.tolerance
            if not ok:
                failures.append("{}:{} ratio {:.2f} < {:.2f}".format(key[0], key[1], ratio, args.tolerance))
            print("{:>8} {:>8} {:>14.0f} {:>14.0f} {:>8.2f}  {}".format(
                key[0], key[1], b, a, ratio, "ok" if ok else "REGRESSION"))
        # Floors still enforced when explicitly given / built in.
        for key in sorted(set(after) & set(floors)):
            if after[key] < floors[key]:
                failures.append("{}:{} below floor {:.0f} ({:.0f})".format(
                    key[0], key[1], floors[key], after[key]))
    else:
        runs = []
        for i in range(args.repeats):
            label = "check-{}-{}".format(i, args.mode)
            runs.append(run_bench_retry(args, args.bin, label, next_port, args.work_root))
        med = median_outcome(runs)
        if not med:
            print("FAIL: no usable bench results", file=sys.stderr)
            return 2
        print("\n{:>8} {:>8} {:>14} {:>14}  verdict".format(
            "clients", "rows", "median rows/s", "floor rows/s"))
        for key in sorted(med):
            floor = floors.get(key)
            if floor is None:
                print("{:>8} {:>8} {:>14.0f} {:>14}  (no floor set)".format(
                    key[0], key[1], med[key], "-"))
            else:
                ok = med[key] >= floor
                if not ok:
                    failures.append("{}:{} median {:.0f} < floor {:.0f}".format(
                        key[0], key[1], med[key], floor))
                print("{:>8} {:>8} {:>14.0f} {:>14.0f}  {}".format(
                    key[0], key[1], med[key], floor, "ok" if ok else "BELOW FLOOR"))

    if failures:
        print("\nWRITE-PERF CHECK: FAIL")
        for f in failures:
            print("  - " + f)
        return 1
    print("\nWRITE-PERF CHECK: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
