#!/usr/bin/env python3
"""Unit tests for scripts/bench_compare.py (no bench run needed).

Run: python3 scripts/bench_compare_test.py
Covers parsing of the bench table lines, the median of 3 runs, the
>1.75x-on-both-metrics + >20 ms gate (including the negative controls:
a run that is slower on only one metric, or by less than the absolute
floor, must pass), the no-baseline seed path, and the wrong-run-count
failure.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import bench_compare as bc


def bench_text(pairs):
    lines = []
    for sum_ms, naive_ms in pairs:
        lines.append(f"| sum(px) full scan | 50000000 | {sum_ms} | 1.0 | 1.0 | 1 |")
        lines.append(
            f"| naive regen+sum loop (baseline) | 50000000 | {naive_ms} | 1.0 | 1.0 | - |"
        )
    return "\n".join(lines) + "\n"


def run_main(pairs, baseline=None):
    """Run bc.main in a temp dir; return (rc, current dict or None)."""
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        (root / "bench-runs.txt").write_text(bench_text(pairs), encoding="utf-8")
        if baseline is not None:
            bdir = root / ".bench-baseline"
            bdir.mkdir()
            (bdir / ".bench-baseline.json").write_text(
                json.dumps(baseline), encoding="utf-8"
            )
        rc = bc.main(
            [
                "--runs",
                str(root / "bench-runs.txt"),
                "--baseline",
                str(root / ".bench-baseline" / ".bench-baseline.json"),
                "--current",
                str(root / "bench-current.json"),
            ]
        )
        current = json.loads((root / "bench-current.json").read_text(encoding="utf-8"))
        return rc, current


class ParseTests(unittest.TestCase):
    def test_pairs_sum_with_following_naive(self) -> None:
        runs = bc.parse_runs(bench_text([(100.0, 50.0), (110.0, 50.0)]).splitlines())
        self.assertEqual(runs, [(100.0, 2.0), (110.0, 2.2)])

    def test_median_of_three_kills_outlier(self) -> None:
        pairs = [(100.0, 50.0), (900.0, 50.0), (104.0, 52.0)]
        med_sum, med_ratio = bc.medians(bc.parse_runs(bench_text(pairs).splitlines()))
        self.assertEqual(med_sum, 104.0)
        self.assertAlmostEqual(med_ratio, 2.0)

    def test_unpaired_sum_is_not_a_run(self) -> None:
        text = "| sum(px) full scan | 50000000 | 100.0 | 1.0 | 1.0 | 1 |\n"
        self.assertEqual(bc.parse_runs(text.splitlines()), [])


class GateTests(unittest.TestCase):
    BASELINE = {"sum_ms": 100.0, "ratio": 2.0}

    def test_no_regression_passes_and_writes_current(self) -> None:
        rc, current = run_main([(110.0, 55.0)] * 3, self.BASELINE)
        self.assertEqual(rc, 0)
        self.assertEqual(current, {"sum_ms": 110.0, "ratio": 2.0})

    def test_large_regression_on_both_metrics_fails(self) -> None:
        # 2x absolute and 2x ratio, > 20 ms: the gate must fire.
        rc, _ = run_main([(200.0, 50.0)] * 3, self.BASELINE)
        self.assertEqual(rc, 1)

    def test_slower_absolute_but_same_ratio_passes(self) -> None:
        # Whole machine slower (naive also 2x): ratio unchanged. The
        # machine-normalised metric must veto the absolute one.
        rc, _ = run_main([(200.0, 100.0)] * 3, self.BASELINE)
        self.assertEqual(rc, 0)

    def test_worse_on_both_but_within_absolute_floor_passes(self) -> None:
        # Baseline 10 ms / ratio 2.0; current 18 ms / ratio 4.0 worsens
        # >1.75x on both metrics, but the absolute delta is only 8 ms,
        # under the 20 ms floor, so the floor alone must veto it.
        rc, _ = run_main([(18.0, 4.5)] * 3, {"sum_ms": 10.0, "ratio": 2.0})
        self.assertEqual(rc, 0)

    def test_no_baseline_seeds_and_passes(self) -> None:
        rc, current = run_main([(500.0, 50.0)] * 3, None)
        self.assertEqual(rc, 0)
        self.assertEqual(current, {"sum_ms": 500.0, "ratio": 10.0})

    def test_wrong_run_count_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "bench-runs.txt").write_text(
                bench_text([(100.0, 50.0)] * 2), encoding="utf-8"
            )
            rc = bc.main(
                [
                    "--runs",
                    str(root / "bench-runs.txt"),
                    "--baseline",
                    str(root / ".bench-baseline.json"),
                    "--current",
                    str(root / "bench-current.json"),
                ]
            )
        self.assertEqual(rc, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
