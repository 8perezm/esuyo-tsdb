#!/usr/bin/env python3
"""Durable tests for the finance acceptance generator/oracle/catalogue.

No server needed. Run with:

    PYTHONPATH=<numpy/pandas/psycopg site>:scripts/finance_accept \
        python3 scripts/finance_accept/test_gen_oracle.py

(equivalently: python3 -m pytest scripts/finance_accept/test_gen_oracle.py
when pytest + pandas are available). Covers: generator determinism and
shape realism (seeded reproducibility, session bounds incl. the DST
offset shift, heavy-tailed sizes, spread>0), oracle primitives against
brute-force hand computations, and catalogue invariants (>=150 entries,
unique ids, every rows-expectation has an oracle, SQL placeholders are
only {S0}/{S1}).
"""
from __future__ import annotations

import datetime as dt
import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalogue  # noqa: E402
import gen as genmod  # noqa: E402
from oracle import Ctx, bars, compare, fill_bars  # noqa: E402


def tiny_cfg(**kw):
    base = dict(symbols=5, days=3, trades=3000, quotes=4500, seed=7)
    base.update(kw)
    return genmod.GenConfig(**base)


class TestGenerator(unittest.TestCase):
    def test_deterministic_same_seed(self):
        a = list(genmod.iter_day_frames(tiny_cfg()))
        b = list(genmod.iter_day_frames(tiny_cfg()))
        self.assertEqual([n for n, _ in a], [n for n, _ in b])
        for (na, fa), (_, fb) in zip(a, b):
            pd.testing.assert_frame_equal(fa, fb)

    def test_different_seed_differs(self):
        a = list(genmod.iter_day_frames(tiny_cfg(seed=1)))
        b = list(genmod.iter_day_frames(tiny_cfg(seed=2)))
        ta = pd.concat([f for n, f in a if n == "trades"])
        tb = pd.concat([f for n, f in b if n == "trades"])
        self.assertFalse(ta["px"].equals(tb["px"]))

    def test_session_bounds_dst_shift(self):
        # 2026-03-06 is EST (UTC-5): 09:30 ET = 14:30 UTC.
        # 2026-03-09 is EDT (UTC-4): 09:30 ET = 13:30 UTC.
        o1, c1 = genmod.session_bounds(dt.date(2026, 3, 6))
        o2, c2 = genmod.session_bounds(dt.date(2026, 3, 9))
        self.assertEqual((o1.hour, o1.minute), (14, 30))
        self.assertEqual((o2.hour, o2.minute), (13, 30))
        self.assertEqual((c1.hour, c2.hour), (21, 20))

    def test_trades_inside_session_and_positive_spread(self):
        cfg = tiny_cfg()
        uni = genmod.build_universe(cfg)
        frames = dict(genmod.iter_day_frames(cfg, uni))
        tr, qu = frames["trades"], frames["quotes"]
        self.assertGreater(len(tr), 1000)
        for day in uni.trading_days:
            o, c = genmod.session_bounds(day)
            day_tr = tr[tr["ts"].dt.date == day]
            if len(day_tr):
                self.assertGreaterEqual(day_tr["ts"].min(), pd.Timestamp(o))
                self.assertLessEqual(day_tr["ts"].max(), pd.Timestamp(c))
        self.assertTrue((qu["ask"] > qu["bid"]).all())
        self.assertTrue((tr["px"] > 0).all())
        self.assertTrue((tr["qty"] >= 1).all())

    def test_heavy_tailed_sizes(self):
        cfg = tiny_cfg(trades=20000)
        frames = dict(genmod.iter_day_frames(cfg))
        q = frames["trades"]["qty"]
        # heavy tail: max orders of magnitude above the median, and a
        # Pareto-ish share of very large trades
        self.assertGreater(q.max(), 100 * q.median())
        self.assertGreater((q > 10000).mean(), 0.001)

    def test_orders_fills_referential(self):
        frames = dict(genmod.iter_day_frames(tiny_cfg()))
        o_fills = frames["fills"]
        child_ids = set(frames["orders"]["order_id"])
        self.assertTrue(set(o_fills["order_id"]) <= child_ids)
        parents = frames["orders"][
            frames["orders"]["parent_id"] == frames["orders"]["order_id"]]
        self.assertGreater(len(parents), 10)

    def test_bars_match_trades(self):
        frames = dict(genmod.iter_day_frames(tiny_cfg()))
        tr = frames["trades"]
        b1 = frames["bars_1m"]
        tot_vol = b1.groupby("sym")["volume"].sum()
        self.assertTrue((tot_vol == tr.groupby("sym")["qty"].sum()).all())
        # vwap identity on one bucket
        row = b1.iloc[0]
        bucket = tr[(tr["sym"] == row["sym"]) &
                    (tr["ts"] >= row["ts"]) &
                    (tr["ts"] < row["ts"] + pd.Timedelta(minutes=1))]
        vw = float((bucket["px"] * bucket["qty"]).sum() / bucket["qty"].sum())
        self.assertAlmostEqual(vw, float(row["vwap"]), places=9)


class TestOracle(unittest.TestCase):
    def _ctx(self):
        cfg = tiny_cfg()
        uni = genmod.build_universe(cfg)
        frames = dict(genmod.iter_day_frames(cfg, uni))
        return Ctx(frames, {}), frames

    def test_bars_vs_bruteforce(self):
        ts = pd.to_datetime(["2026-03-02 14:30:10", "2026-03-02 14:30:40",
                             "2026-03-02 14:31:05"])
        df = pd.DataFrame({"ts": ts, "sym": "X", "px": [100.0, 102.0, 101.0],
                           "qty": [10, 30, 20]})
        out = bars(df, "1min")
        self.assertEqual(len(out), 2)
        self.assertEqual(out.iloc[0]["open"], 100.0)
        self.assertEqual(out.iloc[0]["close"], 102.0)
        self.assertAlmostEqual(out.iloc[0]["vwap"],
                               (100 * 10 + 102 * 30) / 40, places=12)

    def test_fill_bars_null_and_prev(self):
        ts = pd.to_datetime(["2026-03-02 14:30:10", "2026-03-02 14:32:10"])
        df = pd.DataFrame({"ts": ts, "sym": "X", "px": [100.0, 104.0],
                           "qty": [5, 7]})
        b = bars(df, "1min")
        nulls = fill_bars(b, ("sym",), "1min", "NULL")
        self.assertEqual(len(nulls), 3)
        mid = nulls.iloc[1]
        self.assertTrue(pd.isna(mid["open"]))
        self.assertEqual(mid["n"], 0)
        prev = fill_bars(b, ("sym",), "1min", "PREV")
        self.assertEqual(prev.iloc[1]["open"], 100.0)
        lin = fill_bars(b, ("sym",), "1min", "LINEAR")
        self.assertAlmostEqual(lin.iloc[1]["open"], 102.0)

    def test_compare_tolerances(self):
        self.assertTrue(compare([(1, 2.5)], [(1, 2.5000001)])[0])
        self.assertFalse(compare([(1, 2.5)], [(2, 2.5)])[0])
        self.assertFalse(compare([(1,)], [(1,), (2,)])[0])


class TestCatalogue(unittest.TestCase):
    def test_at_least_150_unique(self):
        ids = [e["id"] for e in catalogue.ENTRIES]
        self.assertGreaterEqual(len(ids), 150)
        self.assertEqual(len(ids), len(set(ids)))

    def test_oracles_present_for_rows(self):
        for e in catalogue.ENTRIES:
            if e["expect"] == "rows":
                self.assertIsNotNone(e["oracle"], e["id"])

    def test_placeholders_only_S0_S1(self):
        for e in catalogue.ENTRIES:
            sql = e["sql"]
            rest = sql.replace("{S0}", "").replace("{S1}", "")
            self.assertNotIn("{", rest, e["id"])
            self.assertNotIn("}", rest, e["id"])

    def test_oracles_run_on_tiny_ctx(self):
        # every oracle must execute on a tiny generated universe (this is
        # the test that caught the ns/us and merge-suffix bugs)
        cfg = tiny_cfg()
        uni = genmod.build_universe(cfg)
        frames = dict(genmod.iter_day_frames(cfg, uni))
        ctx = Ctx(frames, {})
        for e in catalogue.ENTRIES:
            if e["oracle"] is None:
                continue
            try:
                rows = e["oracle"](ctx)
            except Exception as exc:  # noqa: BLE001
                self.fail(f"{e['id']} oracle raised {type(exc).__name__}: {exc}")
            self.assertIsInstance(rows, list, e["id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
