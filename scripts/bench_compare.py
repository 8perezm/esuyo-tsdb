#!/usr/bin/env python3
"""Benchmark regression compare for the GitHub Actions bench job.

Extracted from the old Azure pipeline's inline Python so the exact
gate logic is unit-testable (scripts/bench_compare_test.py) and can be
proved on a Linux host without GitHub Actions. The bench job runs the
full bench (50M rows, never --quick) three times, collects the
`sum(px) full scan` and `naive regen` table lines into bench-runs.txt,
and calls this script.

Gate (unchanged from Azure): fail only when ALL of these hold for the
median of the 3 runs against the baseline (the medians from the last
green main run, carried in the actions cache):
  * sum(px) full scan time worsens by > 1.75x,
  * the same-run ratio vs the in-process naive regen+sum loop (which
    cancels whole-machine speed/load differences) worsens by > 1.75x,
  * the absolute worsening is > 20 ms.

With no baseline (first run or cache miss) the medians are written to
the current file, a warning is printed, and the job passes; the
workflow only promotes them into the cached baseline after a passing
run on main, so a regressed-but-red main can never normalise a
regression. See .github/workflows/bench.yml for why hosted runners
need a threshold this wide.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys

FACTOR = 1.75  # both metrics must worsen by more than this
ABS_FLOOR_MS = 20.0  # ... and by more than this absolute amount
EXPECTED_RUNS = 3


def parse_runs(lines):
    """Return [(sum_ms, sum_ms / naive_ms), ...] paired per bench run."""
    runs = []
    cur = {}
    for line in lines:
        parts = [p.strip() for p in line.split("|")]
        # ['', label, rows, ms, Mrows/s, GB/s, result, '']
        if len(parts) < 4:
            continue
        try:
            ms = float(parts[3])
        except ValueError:
            continue
        if parts[1].startswith("sum(px) full"):
            cur["sum"] = ms
        elif parts[1].startswith("naive regen"):
            cur["naive"] = ms
        if "sum" in cur and "naive" in cur:
            runs.append((cur["sum"], cur["sum"] / cur["naive"]))
            cur = {}
    return runs


def medians(runs):
    return (
        statistics.median(r[0] for r in runs),
        statistics.median(r[1] for r in runs),
    )


def is_regression(med_sum, med_ratio, baseline):
    return (
        med_sum > FACTOR * baseline["sum_ms"]
        and med_ratio > FACTOR * baseline["ratio"]
        and med_sum > baseline["sum_ms"] + ABS_FLOOR_MS
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", default="bench-runs.txt")
    parser.add_argument(
        "--baseline", default=os.path.join(".bench-baseline", ".bench-baseline.json")
    )
    parser.add_argument("--current", default="bench-current.json")
    args = parser.parse_args(argv)

    with open(args.runs) as f:
        runs = parse_runs(f)
    if len(runs) != EXPECTED_RUNS:
        print(f"expected {EXPECTED_RUNS} bench runs, parsed {len(runs)}: {runs}")
        return 1
    med_sum, med_ratio = medians(runs)
    print(f"runs (sum_ms, ratio): {runs}")
    print(f"medians: sum={med_sum:.1f} ms ratio={med_ratio:.2f}x")

    current = {"sum_ms": med_sum, "ratio": med_ratio}
    # Always record the current medians outside the cached directory;
    # the workflow (green push to main only) decides whether they
    # become the baseline for future runs.
    with open(args.current, "w") as f:
        json.dump(current, f, indent=2)

    baseline = None
    if os.path.exists(args.baseline):
        with open(args.baseline) as f:
            baseline = json.load(f)

    if baseline is None:
        print(
            "WARNING: no baseline found (first run, expired cache, "
            "or cache miss); recording current medians as the "
            "bench-current.json seed, not failing."
        )
        return 0

    print(
        f"baseline: sum={baseline['sum_ms']:.1f} ms ratio={baseline['ratio']:.2f}x"
    )
    if is_regression(med_sum, med_ratio, baseline):
        print(
            f"BENCHMARK REGRESSION: sum {baseline['sum_ms']:.1f} -> {med_sum:.1f} ms "
            f"({med_sum / baseline['sum_ms']:.2f}x), ratio {baseline['ratio']:.2f}x -> "
            f"{med_ratio:.2f}x ({med_ratio / baseline['ratio']:.2f}x); "
            f"threshold {FACTOR}x on both + {ABS_FLOOR_MS} ms floor."
        )
        return 1
    print("no regression beyond threshold")
    return 0


if __name__ == "__main__":
    sys.exit(main())
