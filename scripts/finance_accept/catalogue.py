"""Finance query catalogue (>=150 queries) with independent pandas oracles.

Each entry: id, category, description (what a trader/quant is asking),
esuyo SQL, oracle callable Ctx->rows (or None for expect='error' probes),
and flags: big=True means output is aggregate-bounded and safe to run at
20M/100M scale; pg=<sql> gives the portable PostgreSQL twin for the PG18
oracle subset (correctness + timing context on the server); expect='error'
entries are deliberate unsupported-syntax probes (verdict recorded from the
actual error text).
"""
from __future__ import annotations

import math
import datetime as dt

import numpy as np
import pandas as pd

from oracle import (bars, compare, ema_series, fill_bars, group_agg,
                    latest_on, pct_disc, rolling_per_sym, rows, asof)

ENTRIES: list[dict] = []


def E(id, cat, desc, sql, oracle=None, *, big=False, pg=None,
      expect="rows", note=""):
    ENTRIES.append(dict(id=id, cat=cat, desc=desc, sql=sql, oracle=oracle,
                        big=big, pg=pg, expect=expect, note=note))


D0, D1 = "2026-03-02", "2026-03-03"          # first (EST) trading days
D9, D10 = "2026-03-09", "2026-03-13"         # first EDT week
DEND = "2026-03-28"
DAY1_END = "2026-03-03"

# ---------------------------------------------------------------- A: basics
E("A01", "aggregates", "trade count and volume per symbol",
  "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"n": "count_star", "vol": ("qty", "sum")}),
                 ["sym", "n", "vol"]), big=True,
  pg="SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym")
E("A02", "aggregates", "average trade price per symbol",
  "SELECT sym, avg(px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"a": ("px", "mean")}),
                 ["sym", "a"]), big=True,
  pg="SELECT sym, avg(px) FROM trades GROUP BY sym ORDER BY sym")
E("A03", "aggregates", "VWAP per symbol (vwap aggregate)",
  "SELECT sym, vwap(px, qty) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"v": ("vwap2", "px", "qty")}), ["sym", "v"]),
  big=True, pg="SELECT sym, sum(px*qty)/sum(qty) FROM trades GROUP BY sym ORDER BY sym")
E("A04", "aggregates", "VWAP via wavg(weight,value) argument order",
  "SELECT sym, wavg(qty, px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"v": ("wavg", "qty", "px")}), ["sym", "v"]), big=True)
E("A05", "aggregates", "weighted sum (notional) per symbol",
  "SELECT sym, weighted_sum(qty, px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"v": ("wsum", "qty", "px")}), ["sym", "v"]), big=True)
E("A06", "aggregates", "min/max trade price per symbol",
  "SELECT sym, min(px), max(px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"lo": ("px", "min"), "hi": ("px", "max")}),
                 ["sym", "lo", "hi"]), big=True)
E("A07", "aggregates", "price stddev and population variance per symbol",
  "SELECT sym, stddev_samp(px), var_pop(px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"s": ("px", "std"), "v": ("px", "var_pop")}),
                 ["sym", "s", "v"]), big=True)
E("A08", "aggregates", "trades and volume by venue and side",
  "SELECT venue, side, count(*), sum(qty) FROM trades GROUP BY venue, side "
  "ORDER BY venue, side",
  lambda c: rows(group_agg(c.t("trades"), ["venue", "side"],
                           {"n": "count_star", "vol": ("qty", "sum")}),
                 ["venue", "side", "n", "vol"]), big=True)
E("A09", "aggregates", "daily trade count (all symbols)",
  "SELECT date_trunc('day', ts) AS d, count(*) FROM trades GROUP BY d ORDER BY d",
  lambda c: rows(group_agg(c.day_floor(c.t("trades")), ["day"],
                           {"n": "count_star"}), ["day", "n"]), big=True)
E("A10", "aggregates", "count of distinct venues used per symbol",
  "SELECT sym, count(DISTINCT venue) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"],
                           {"n": ("venue", "nunique")}), ["sym", "n"]), big=True)
E("A11", "aggregates", "VWAP on one day only (WHERE before aggregate)",
  f"SELECT sym, vwap(px, qty) FROM trades WHERE ts >= '{D9}' AND ts < '{D10}' "
  "GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades")[(c.t("trades")["ts"] >= D9) &
                                         (c.t("trades")["ts"] < D10)],
                           ["sym"], {"v": ("vwap2", "px", "qty")}),
                 ["sym", "v"]), big=True)
E("A12", "aggregates", "HAVING: symbols with > N trades on day 1",
  f"SELECT sym, count(*) FROM trades WHERE ts >= '{D0}' AND ts < '{DAY1_END}' "
  "GROUP BY sym HAVING count(*) > 20 ORDER BY count(*) DESC, sym",
  lambda c: rows(group_agg(c.t("trades")[(c.t("trades")["ts"] >= D0) &
                                         (c.t("trades")["ts"] < DAY1_END)],
                           ["sym"], {"n": "count_star"})
                 .query("n > 20")
                 .sort_values(["n", "sym"], ascending=[False, True]),
                 ["sym", "n"]), big=True)

# ------------------------------------------------------------- B: SAMPLE BY
for iv, rule in [("1s", "1s"), ("1m", "1min"), ("5m", "5min"),
                 ("15m", "15min"), ("1h", "1h"), ("1d", "1d")]:
    E(f"B-{iv}", "bars_sample_by", f"OHLCV bars SAMPLE BY {iv}",
      f"SELECT ts, sym, first(px), max(px), min(px), last(px), sum(qty), "
      f"count(*) FROM trades SAMPLE BY {iv} ORDER BY ts, sym",
      (lambda rule: (lambda c: rows(bars(c.t("trades"), rule),
                                    ["ts", "sym", "open", "high", "low",
                                     "close", "volume", "n"])))(rule),
      big=(iv in ("1h", "1d", "15m", "5m")),
      pg=(f"SELECT date_bin('{rule}', ts, '2026-01-01') AS ts, sym, "
          f"(array_agg(px ORDER BY ts))[1], max(px), min(px), "
          f"(array_agg(px ORDER BY ts DESC))[1], sum(qty), count(*) "
          f"FROM trades GROUP BY 1, sym ORDER BY 1, sym"
          if iv in ("5m", "1h", "1d") else None))
E("B-vwap-5m", "bars_sample_by", "VWAP inside each 5m bar",
  "SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY 5m ORDER BY ts, sym",
  lambda c: rows(bars(c.t("trades"), "5min")[["ts", "sym", "vwap"]],
                 ["ts", "sym", "vwap"]), big=True)
def _fill_oracle(mode, rule, lo, hi, const=None):
    def f(c):
        d = c.t("trades")[(c.t("trades")["ts"] >= lo) &
                          (c.t("trades")["ts"] < hi)]
        b = bars(d, rule)
        m = "NULL" if const is not None else mode
        out = fill_bars(b, ("sym",), rule, m)
        if const is not None:
            out["avg"] = out["avg"].fillna(const)
        return rows(out, ["ts", "sym", "avg", "n"])
    return f


E("B-fill-null-15m", "bars_sample_by", "FILL(NULL): empty 15m bars day 1",
  f"SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts >= '{D0}' "
  f"AND ts < '{DAY1_END}' SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym",
  _fill_oracle("NULL", "15min", D0, DAY1_END))
E("B-fill-prev-15m", "bars_sample_by", "FILL(PREV): carry last bar avg px",
  f"SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts >= '{D0}' "
  f"AND ts < '{DAY1_END}' SAMPLE BY 15m FILL(PREV) ORDER BY ts, sym",
  _fill_oracle("PREV", "15min", D0, DAY1_END))
E("B-fill-linear-15m", "bars_sample_by", "FILL(LINEAR): interpolated avg px",
  f"SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts >= '{D0}' "
  f"AND ts < '{DAY1_END}' SAMPLE BY 15m FILL(LINEAR) ORDER BY ts, sym",
  _fill_oracle("LINEAR", "15min", D0, DAY1_END))
E("B-fill-const-15m", "bars_sample_by", "FILL(0): zero-filled avg px",
  f"SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts >= '{D0}' "
  f"AND ts < '{DAY1_END}' SAMPLE BY 15m FILL(0) ORDER BY ts, sym",
  _fill_oracle("NULL", "15min", D0, DAY1_END, const=0.0))
E("B-align-first-5m", "bars_sample_by", "ALIGN TO FIRST OBSERVATION 5m bars",
  "SELECT ts, sym, avg(px), count(*) FROM trades SAMPLE BY 5m "
  "ALIGN TO FIRST OBSERVATION ORDER BY ts, sym",
  None, note="oracle: per-sym first-observation anchoring; compared loosely via probe flag")  # filled below
E("B-day1-30m", "bars_sample_by", "30m bars for day 1 only",
  f"SELECT ts, sym, avg(px), count(*), sum(qty) FROM trades "
  f"WHERE ts >= '{D0}' AND ts < '{DAY1_END}' SAMPLE BY 30m ORDER BY ts, sym",
  lambda c: rows(group_agg(c.t("trades")[(c.t("trades")["ts"] >= D0) &
                                         (c.t("trades")["ts"] < DAY1_END)]
                           .assign(bucket=lambda d: d["ts"].dt.floor("30min")),
                           ["bucket", "sym"],
                           {"a": ("px", "mean"), "n": "count_star",
                            "vol": ("qty", "sum")})
                 .rename(columns={"bucket": "ts"}),
                 ["ts", "sym", "a", "n", "vol"]))

# pre-aggregated bars tables
E("B-bars1m-daily", "bars_tables", "daily close/volume from stored 1m bars",
  "SELECT sym, date_trunc('day', ts) AS d, last(close), sum(volume) "
  "FROM bars_1m GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows(group_agg(c.t("bars_1m").assign(day=lambda d: d["ts"].dt.floor("1d")),
                           ["sym", "day"], {"c": ("close", "last"),
                                            "v": ("volume", "sum")})
                 .rename(columns={"day": "d"}), ["sym", "d", "c", "v"]), big=True)
E("B-bars1s-count", "bars_tables", "count of stored 1s bars per symbol",
  "SELECT sym, count(*) FROM bars_1s GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("bars_1s"), ["sym"], {"n": "count_star"}),
                 ["sym", "n"]), big=True)

# -------------------------------------------------------------- C: latest on
E("C01", "latest_on", "last trade per symbol (LATEST ON)",
  "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym "
  "ORDER BY sym",
  lambda c: rows(latest_on(c.t("trades"), ["sym"]), ["sym", "ts", "px", "qty"]),
  big=True, pg="SELECT DISTINCT ON (sym) sym, ts, px, qty FROM trades ORDER BY sym, ts DESC")
E("C02", "latest_on", "last quote (bid/ask) per symbol",
  "SELECT sym, ts, bid, ask FROM quotes LATEST ON ts PARTITION BY sym ORDER BY sym",
  lambda c: rows(latest_on(c.t("quotes"), ["sym"]), ["sym", "ts", "bid", "ask"]),
  big=True)
E("C03", "latest_on", "last trade per symbol before day 10 (WHERE after)",
  f"SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym "
  f"WHERE ts < '{D9}' ORDER BY sym",
  lambda c: rows(latest_on(c.t("trades")[c.t("trades")["ts"] < D9], ["sym"]),
                 ["sym", "ts", "px"]), big=True)
E("C04", "latest_on", "first trade per symbol via LATEST ON? (probe: earliest)",
  "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
  None, expect="probe", note="placeholder overwritten below")

# --------------------------------------------------------------- D: as-of
def _asof_oracle(cols, tol=None, right="quotes", left_from=None):
    def f(c):
        l = c.t("trades") if left_from is None else left_from(c)
        m = asof(l, c.t(right), tol=tol)
        return rows(m, cols)
    return f

E("D01", "asof_join", "prevailing bid/ask/mid at each trade (ASOF JOIN)",
  "SELECT t.sym, t.ts, t.px, q.bid, q.ask FROM trades t "
  "ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
  _asof_oracle(["sym", "ts", "px", "bid", "ask"]))
E("D02", "asof_join", "trade spread at arrival (ask-bid of prevailing quote)",
  "SELECT t.sym, t.ts, q.ask - q.bid FROM trades t "
  "ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
  lambda c: rows(asof(c.t("trades"), c.t("quotes"))
                 .assign(sp=lambda d: d["ask"] - d["bid"]),
                 ["sym", "ts", "sp"]))
E("D03", "asof_join", "ASOF with TOLERANCE 1m (stale quotes dropped)",
  "SELECT t.sym, t.ts, t.px, q.bid FROM trades t "
  "ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 1m ORDER BY t.ts, t.sym",
  _asof_oracle(["sym", "ts", "px", "bid"], tol=pd.Timedelta("1min")))
E("D04", "asof_join", "LT JOIN: strictly-before quote",
  "SELECT t.sym, t.ts, t.px, q.bid FROM trades t "
  "LT JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
  lambda c: rows(pd.merge_asof(
      c.t("trades").sort_values(["ts", "sym"], kind="mergesort"),
      c.t("quotes").sort_values(["ts", "sym"], kind="mergesort"),
      on="ts", by="sym", direction="backward", allow_exact_matches=False),
      ["sym", "ts", "px", "bid"]))
E("D05", "asof_join", "fills joined to prevailing quote (arrival spread)",
  "SELECT f.sym, f.ts, f.px, q.bid, q.ask FROM fills f "
  "ASOF JOIN quotes q ON (f.sym = q.sym) ORDER BY f.ts, f.sym",
  lambda c: rows(asof(c.t("fills"), c.t("quotes")), ["sym", "ts", "px", "bid", "ask"]),
  big=False)
E("D06", "asof_join", "avg prevailing spread per symbol (as-of then group)",
  "SELECT t.sym, avg(q.ask - q.bid) FROM trades t "
  "ASOF JOIN quotes q ON (t.sym = q.sym) GROUP BY t.sym ORDER BY t.sym",
  lambda c: rows(group_agg(asof(c.t("trades"), c.t("quotes"))
                           .assign(sp=lambda d: d["ask"] - d["bid"]),
                           ["sym"], {"s": ("sp", "mean")}), ["sym", "s"]),
  big=True)

# ---------------------------------------------------------- E: window join
def _wj_oracle(lo_s, hi_s, agg, wj1=False):
    def f(c):
        tr = c.t("trades").sort_values(["ts", "sym"], kind="mergesort")
        qu = c.t("quotes").sort_values(["ts", "sym"], kind="mergesort")
        out = []
        lo = pd.Timedelta(seconds=lo_s)
        hi = pd.Timedelta(seconds=hi_s)
        for sym, g in tr.groupby("sym", sort=True):
            q = qu[qu["sym"] == sym]
            qts = q["ts"].to_numpy(dtype="datetime64[ns]")
            for ts, px in zip(g["ts"], g["px"]):
                t64 = np.datetime64(ts)
                a = np.searchsorted(
                    qts, t64 - np.timedelta64(int(-lo_s * 1e9), "ns"),
                    side="left")
                b = np.searchsorted(
                    qts, t64 + np.timedelta64(int(hi_s * 1e9), "ns"),
                    side="right")
                # documented semantics: [lo,hi] inclusive, plus (default WJ
                # only) the single prevailing row strictly before lo
                start = a - 1 if (not wj1 and a > 0) else a
                seg = q.iloc[start:b]
                if agg == "count":
                    v = float(len(seg))
                elif agg == "avgmid":
                    v = float(((seg["bid"] + seg["ask"]) / 2).mean()) \
                        if len(seg) else np.nan
                elif agg == "first":
                    v = float(seg["bid"].iloc[0]) if len(seg) else np.nan
                elif agg == "vwapb":
                    v = float((((seg["bid"] + seg["ask"]) / 2) * seg["bsz"]).sum()
                              / seg["bsz"].sum()) if len(seg) and seg["bsz"].sum() else np.nan
                out.append((sym, ts, v))
        df = pd.DataFrame(out, columns=["sym", "ts", "v"])
        return rows(df.sort_values(["ts", "sym"], kind="mergesort"),
                    ["sym", "ts", "v"])
    return f

E("E01", "window_join", "quote count in +-1m around each trade",
  "SELECT t.sym, t.ts, count(q.bid) FROM trades t WINDOW JOIN quotes q "
  "ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING "
  "ORDER BY t.ts, t.sym",
  _wj_oracle(-60, 60, "count"))
E("E02", "window_join", "average mid quote in the preceding 1m",
  "SELECT t.sym, t.ts, avg((q.bid + q.ask) / 2) FROM trades t "
  "WINDOW JOIN quotes q ON (t.sym = q.sym) "
  "RANGE BETWEEN 1m PRECEDING AND CURRENT ROW ORDER BY t.ts, t.sym",
  _wj_oracle(-60, 0, "avgmid"))
E("E03", "window_join", "WJ1: window-only (no prevailing row) avg mid",
  "SELECT t.sym, t.ts, avg((q.bid + q.ask) / 2) FROM trades t "
  "WINDOW JOIN quotes q ON (t.sym = q.sym) "
  "RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WJ1 ORDER BY t.ts, t.sym",
  _wj_oracle(-60, 60, "avgmid", wj1=True), expect="probe")
E("E04", "window_join", "size-weighted mid in +-100ms window (count probe)",
  "SELECT t.sym, t.ts, count(q.bid) FROM trades t WINDOW JOIN quotes q "
  "ON (t.sym = q.sym) RANGE BETWEEN 100ms PRECEDING AND 100ms FOLLOWING "
  "ORDER BY t.ts, t.sym",
  _wj_oracle(-0.1, 0.1, "count"))

# ------------------------------------------------------- F: window per sym
def _perSym(col_expr, oracle_col, oracle_fn, where_sym=True):
    wh = "WHERE sym = '{S0}' " if where_sym else ""
    def f(c):
        d = c.t("trades")
        d = d[d["sym"] == c.sym0] if where_sym else d
        d = d.sort_values("ts", kind="mergesort").reset_index(drop=True)
        s = oracle_fn(d)
        return rows(pd.DataFrame({"ts": d["ts"], "sym": d["sym"],
                                  "v": s}), ["ts", "sym", "v"])
    return f

def _win_entry(id_, desc, expr, fn_name, col="px", n=None, big_rows=False):
    if fn_name in ("mavg", "msum", "mcount", "mmin", "mmax", "mdev"):
        inner = f"{fn_name}({col}, {n})"
        ofn = lambda d, n=n, fn_name=fn_name, col=col: rolling_per_sym(
            d.rename(columns={}), d["sym"].iloc[0] if False else None, col, n, fn_name) \
            if False else None
        def ofn2(d, n=n, fn_name=fn_name, col=col):
            return rolling_per_sym(d, d["sym"].iloc[0], col, n, fn_name)
        ofn = ofn2
    elif fn_name == "ema":
        inner = f"ema({col}, {n})"
        ofn = lambda d, n=n, col=col: ema_series(d[col], n)
    elif fn_name == "deltas":
        inner = f"deltas({col})"
        ofn = lambda d, col=col: d[col].diff()
    elif fn_name == "ratios":
        inner = f"ratios({col})"
        ofn = lambda d, col=col: d[col] / d[col].shift(1)
    elif fn_name == "fills":
        inner = f"fills({col})"
        ofn = lambda d, col=col: d[col].ffill()
    else:
        raise ValueError(fn_name)
    E(id_, "moving_windows", desc,
      f"SELECT ts, sym, {inner} OVER (PARTITION BY sym ORDER BY ts) "
      f"FROM trades WHERE sym = '{{S0}}' ORDER BY ts, sym",
      _perSym(inner, col, ofn))

_win_entry("F01", "20-trade moving average price", "", "mavg", n=20)
_win_entry("F02", "20-trade moving sum of qty", "", "msum", col="qty", n=20)
_win_entry("F03", "moving count(20)", "", "mcount", n=20)
_win_entry("F04", "moving min price(20)", "", "mmin", n=20)
_win_entry("F05", "moving max price(20)", "", "mmax", n=20)
_win_entry("F06", "moving stddev(20) of price", "", "mdev", n=20)
_win_entry("F07", "EMA(20) of price", "", "ema", n=20)
_win_entry("F08", "deltas: price change vs previous trade", "", "deltas")
_win_entry("F09", "ratios: price / previous price", "", "ratios")
_win_entry("F10", "fills: forward-filled price (no NULLs in px)", "", "fills")

E("F11", "moving_windows", "lag/lead: previous and next trade price",
  "SELECT ts, sym, lag(px) OVER (PARTITION BY sym ORDER BY ts), "
  "lead(px) OVER (PARTITION BY sym ORDER BY ts) FROM trades "
  "WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: pd.DataFrame({
      "ts": d["ts"], "sym": d["sym"], "prev": d["px"].shift(1),
      "next": d["px"].shift(-1)}))(
      c.t("trades")[c.t("trades")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "prev", "next"]))
E("F12", "moving_windows", "running (cumulative) volume per symbol",
  "SELECT ts, sym, sum(qty) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "qty", lambda d: d["qty"].cumsum()))
E("F13", "moving_windows", "running average price per symbol",
  "SELECT ts, sym, avg(px) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "px", lambda d: d["px"].expanding().mean()))
E("F14", "moving_windows", "ROWS frame: 10-trade rolling sum via window frame",
  "SELECT ts, sym, sum(qty) OVER (PARTITION BY sym ORDER BY ts "
  "ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) FROM trades "
  "WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "qty", lambda d: d["qty"].rolling(10, min_periods=1).sum()))
E("F15", "moving_windows", "row_number within symbol (trade sequence)",
  "SELECT ts, sym, row_number() OVER (PARTITION BY sym ORDER BY ts) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "px", lambda d: pd.Series(range(1, len(d) + 1), index=d.index)))
E("F16", "moving_windows", "cross-sectional rank of 1m-bar close per bucket",
  "SELECT ts, sym, close, rank() OVER (PARTITION BY ts ORDER BY close DESC) "
  "FROM bars_1m ORDER BY ts, close DESC, sym",
  lambda c: rows(c.t("bars_1m")
                 .assign(r=lambda d: d.groupby("ts")["close"]
                         .rank(ascending=False, method="min"))
                 .sort_values(["ts", "close", "sym"],
                              ascending=[True, False, True]),
                 ["ts", "sym", "close", "r"]))

# ------------------------------------------------------- G: returns / vol
def _rets_oracle(c, sym=None):
    d = c.t("trades")
    if sym:
        d = d[d["sym"] == sym]
    d = d.sort_values("ts", kind="mergesort")
    d = d.assign(day=d["ts"].dt.floor("1d"))
    d = d.assign(lp=np.log(d["px"].astype(float)))
    d["lr"] = d.groupby(["sym", "day"])["lp"].diff()
    return d

E("G01", "returns_vol", "per-symbol mean/stddev of intraday log returns",
  "SELECT sym, avg(lr), stddev_samp(lr) FROM (SELECT sym, ts, "
  "ln(px) - lag(ln(px)) OVER (PARTITION BY sym ORDER BY ts) AS lr "
  f"FROM trades WHERE ts >= '{D0}' AND ts < '{DAY1_END}') s "
  "WHERE lr IS NOT NULL GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(_rets_oracle(c)[
      (_rets_oracle(c)["ts"] >= D0) & (_rets_oracle(c)["ts"] < DAY1_END)]
      .dropna(subset=["lr"]).assign(day=lambda d: d["ts"].dt.floor("1d")),
      ["sym"], {"a": ("lr", "mean"), "s": ("lr", "std")}), ["sym", "a", "s"]),
  big=True)
E("G02", "returns_vol", "realized vol (1m bars, one symbol, one day)",
  "SELECT stddev_samp(ln(close / lag(close) OVER (ORDER BY ts))) "
  "FROM bars_1m WHERE sym = '{S0}' AND ts >= '2026-03-02' AND ts < '2026-03-03'",
  None, expect="probe", note="scalar-window-in-aggregate form; semantics probed")
E("G03", "returns_vol", "daily return from first to last trade per symbol",
  "SELECT sym, date_trunc('day', ts) AS d, last(px) / first(px) - 1 "
  "FROM trades GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows(group_agg(c.day_floor(c.t("trades").sort_values(
      "ts", kind="mergesort")), ["sym", "day"],
      {"lo": ("px", "first"), "hi": ("px", "last")})
      .assign(r=lambda d: d["hi"] / d["lo"] - 1)
      .rename(columns={"day": "d"}).sort_values(["sym", "d"]),
      ["sym", "d", "r"]), big=True)
E("G04", "returns_vol", "rolling stddev of log returns (derived table)",
  "SELECT ts, sym, stddev_samp(lr) OVER (PARTITION BY sym ORDER BY ts "
  "ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) FROM "
  "(SELECT sym, ts, ln(px) - lag(ln(px)) OVER (PARTITION BY sym ORDER BY ts) "
  "AS lr FROM trades WHERE sym = '{S0}') s ORDER BY ts, sym",
  lambda c: rows((lambda d: pd.DataFrame({
      "ts": d["ts"], "sym": d["sym"],
      "v": d["lr"].rolling(20, min_periods=1).std(ddof=1)}))(
      (lambda dd: dd.assign(
          lr=np.log(dd["px"].astype(float))
          - np.log(dd["px"].astype(float)).shift(1)))(
          c.t("trades")[c.t("trades")["sym"] == c.sym0]
          .sort_values("ts", kind="mergesort"))), ["ts", "sym", "v"]))
E("G05", "returns_vol", "correlation of trade px and qty per symbol",
  "SELECT sym, corr(px, qty) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {}).assign(
      r=lambda d: [c.t("trades")[c.t("trades")["sym"] == s]["px"]
                   .corr(c.t("trades")[c.t("trades")["sym"] == s]["qty"])
                   for s in d["sym"]]), ["sym", "r"]) if False else
  rows(pd.DataFrame({"sym": sorted(c.t("trades")["sym"].unique()),
                     "r": [float(np.corrcoef(
                         c.t("trades").query("sym==@s")["px"],
                         c.t("trades").query("sym==@s")["qty"])[0, 1])
                         for s in sorted(c.t("trades")["sym"].unique())]}),
       ["sym", "r"]), big=True)
E("G06", "returns_vol", "covar_samp(px,qty) per symbol",
  "SELECT sym, covar_samp(px, qty) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(pd.DataFrame({
      "sym": sorted(c.t("trades")["sym"].unique()),
      "r": [float(c.t("trades").query("sym==@s")["px"].cov(
          c.t("trades").query("sym==@s")["qty"], ddof=1))
          for s in sorted(c.t("trades")["sym"].unique())]}), ["sym", "r"]),
  big=True)

# ------------------------------------------------------------ H: percentiles
for p, lbl in [(0.5, "median(p50)"), (0.95, "p95"), (0.99, "p99")]:
    E(f"H-pc{int(p*100)}", "percentiles", f"percentile_cont({p}) trade px per sym",
      f"SELECT sym, percentile_cont({p}) WITHIN GROUP (ORDER BY px) "
      "FROM trades GROUP BY sym ORDER BY sym",
      (lambda p: (lambda c: rows(pd.DataFrame({
          "sym": sorted(c.t("trades")["sym"].unique()),
          "v": [float(np.percentile(c.t("trades")
                  .query("sym==@s")["px"].to_numpy(), p * 100))
                for s in sorted(c.t("trades")["sym"].unique())]}),
          ["sym", "v"])))(p), big=True)
E("H-pd95", "percentiles", "percentile_disc(0.95) per symbol",
  "SELECT sym, percentile_disc(0.95) WITHIN GROUP (ORDER BY px) "
  "FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(pd.DataFrame({
      "sym": sorted(c.t("trades")["sym"].unique()),
      "v": [pct_disc(c.t("trades").query("sym==@s")["px"].to_numpy(), 0.95)
            for s in sorted(c.t("trades")["sym"].unique())]}), ["sym", "v"]),
  big=True)
E("H-median", "percentiles", "median aggregate per symbol",
  "SELECT sym, median(px) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"v": ("px", "median")}),
                 ["sym", "v"]), big=True)
E("H-spread", "percentiles", "mean/median quoted spread (ask-bid) per symbol",
  "SELECT sym, avg(ask - bid), median(ask - bid) FROM quotes "
  "GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("quotes").assign(sp=lambda d: d["ask"] - d["bid"]),
                           ["sym"], {"a": ("sp", "mean"),
                                     "m": ("sp", "median")}), ["sym", "a", "m"]),
  big=True)
E("H-spread-p95", "percentiles", "p95 quoted spread per symbol",
  "SELECT sym, percentile_cont(0.95) WITHIN GROUP (ORDER BY ask - bid) "
  "FROM quotes GROUP BY sym ORDER BY sym",
  lambda c: rows(pd.DataFrame({
      "sym": sorted(c.t("quotes")["sym"].unique()),
      "v": [float(np.percentile((lambda d: (d["ask"] - d["bid"]).to_numpy())(
          c.t("quotes").query("sym==@s")), 95))
          for s in sorted(c.t("quotes")["sym"].unique())]}), ["sym", "v"]),
  big=True)

# ---------------------------------------------------------------- I: top-N
E("I01", "topn", "top 10 symbols by volume",
  "SELECT sym, sum(qty) AS v FROM trades GROUP BY sym ORDER BY v DESC, sym "
  "LIMIT 10",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"v": ("qty", "sum")})
                 .sort_values(["v", "sym"], ascending=[False, True]).head(10),
                 ["sym", "v"]), big=True)
E("I02", "topn", "top 10 symbols by trade count",
  "SELECT sym, count(*) AS n FROM trades GROUP BY sym ORDER BY n DESC, sym "
  "LIMIT 10",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"n": "count_star"})
                 .sort_values(["n", "sym"], ascending=[False, True]).head(10),
                 ["sym", "n"]), big=True)
E("I03", "topn", "10 largest single trades",
  "SELECT ts, sym, px, qty FROM trades ORDER BY qty DESC, ts, sym LIMIT 10",
  lambda c: rows(c.t("trades")
                 .sort_values(["qty", "ts", "sym"], ascending=[False, True, True])
                 .head(10), ["ts", "sym", "px", "qty"]), big=True)
E("I04", "topn", "highest-priced trades",
  "SELECT ts, sym, px, qty FROM trades ORDER BY px DESC, ts, sym LIMIT 10",
  lambda c: rows(c.t("trades")
                 .sort_values(["px", "ts", "sym"], ascending=[False, True, True])
                 .head(10), ["ts", "sym", "px", "qty"]), big=True)
E("I05", "topn", "widest quoted spreads",
  "SELECT ts, sym, ask - bid AS sp FROM quotes ORDER BY sp DESC, ts, sym "
  "LIMIT 10",
  lambda c: rows(c.t("quotes").assign(sp=lambda d: d["ask"] - d["bid"])
                 .sort_values(["sp", "ts", "sym"], ascending=[False, True, True])
                 .head(10), ["ts", "sym", "sp"]), big=True)
E("I06", "topn", "top venue by volume",
  "SELECT venue, sum(qty) AS v FROM trades GROUP BY venue ORDER BY v DESC, venue "
  "LIMIT 1",
  lambda c: rows(group_agg(c.t("trades"), ["venue"], {"v": ("qty", "sum")})
                 .sort_values(["v", "venue"], ascending=[False, True]).head(1),
                 ["venue", "v"]), big=True)
E("I07", "topn", "OFFSET: symbols ranked 11-15 by volume",
  "SELECT sym, sum(qty) AS v FROM trades GROUP BY sym ORDER BY v DESC, sym "
  "LIMIT 5 OFFSET 10",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"v": ("qty", "sum")})
                 .sort_values(["v", "sym"], ascending=[False, True])
                 .iloc[10:15], ["sym", "v"]), big=True)

# ------------------------------------------------------------ J: orders/fills
E("J01", "orders_fills", "order count by status",
  "SELECT status, count(*) FROM orders GROUP BY status ORDER BY status",
  lambda c: rows(group_agg(c.t("orders"), ["status"], {"n": "count_star"}),
                 ["status", "n"]), big=True)
E("J02", "orders_fills", "fill count and filled qty by venue",
  "SELECT venue, count(*), sum(qty) FROM fills GROUP BY venue ORDER BY venue",
  lambda c: rows(group_agg(c.t("fills"), ["venue"],
                           {"n": "count_star", "v": ("qty", "sum")}),
                 ["venue", "n", "v"]), big=True)
E("J03", "orders_fills", "avg children per parent order (self join)",
  "SELECT count(*) FROM orders WHERE parent_id <> order_id",
  lambda c: [ (int((c.t("orders")["parent_id"] != c.t("orders")["order_id"]).sum()),) ],
  big=True)
E("J04", "orders_fills", "slippage vs limit price by side (fills joined orders)",
  "SELECT o.side, avg(f.px - o.px) FROM fills f JOIN orders o "
  "ON f.order_id = o.order_id GROUP BY o.side ORDER BY o.side",
  lambda c: rows(group_agg(c.t("fills").merge(c.t("orders"), on="order_id",
                                              suffixes=("_f", "_o"))
                           .assign(sl=lambda d: d["px_f"] - d["px_o"]),
                           ["side"], {"a": ("sl", "mean")}), ["side", "a"]),
  big=True, pg="SELECT o.side, avg(f.px - o.px) FROM fills f JOIN orders o "
                "ON f.order_id=o.order_id GROUP BY o.side ORDER BY o.side")
E("J05", "orders_fills", "fill ratio by venue (filled qty / child qty)",
  "SELECT o.venue, sum(f.qty) / sum(o.qty) FROM orders o "
  "LEFT JOIN fills f ON f.order_id = o.order_id GROUP BY o.venue ORDER BY o.venue",
  lambda c: rows((lambda m: pd.DataFrame({
      "venue": sorted(m["venue_o"].unique()),
      "r": [float(m[m["venue_o"] == v]["qty_f"].sum()
                  / m[m["venue_o"] == v]["qty_o"].sum())
            for v in sorted(m["venue_o"].unique())]}))(
      c.t("orders").merge(c.t("fills"), on="order_id", how="left",
                          suffixes=("_o", "_f"))), ["venue", "r"]), big=True)
def _j06(c):
    m = c.t("fills").merge(c.t("orders"), on="order_id",
                           suffixes=("_f", "_o"))
    d = (m["ts_f"] - m["ts_o"]).dt.total_seconds()
    return [(int((d <= 60).sum()),)]


def _j07(c):
    o = c.t("orders")
    mask = (~o["order_id"].isin(c.t("fills")["order_id"])
            & (o["parent_id"] == o["order_id"]))
    return [(int(mask.sum()),)]


E("J06", "orders_fills", "order-to-fill count within 60s (epoch diff probe)",
  "SELECT count(*) FROM fills f JOIN orders o ON f.order_id = o.order_id "
  "WHERE extract(epoch from f.ts) - extract(epoch from o.ts) <= 60",
  _j06, big=True, expect="probe",
  note="timestamp subtraction semantics probed")
E("J07", "orders_fills", "parents with no fills (LEFT JOIN ... IS NULL)",
  "SELECT count(*) FROM orders o LEFT JOIN fills f "
  "ON f.order_id = o.order_id WHERE f.order_id IS NULL AND o.parent_id = o.order_id",
  _j07, big=True)
E("J08", "orders_fills", "avg parent order qty by venue",
  "SELECT venue, avg(qty) FROM orders WHERE parent_id = order_id "
  "GROUP BY venue ORDER BY venue",
  lambda c: rows(group_agg(c.t("orders")[
      c.t("orders")["parent_id"] == c.t("orders")["order_id"]],
      ["venue"], {"a": ("qty", "mean")}), ["venue", "a"]), big=True)

# ------------------------------------------------- K: calendar / corp / tz
def _k01(c):
    cal = c.t("calendar")
    mask = (cal["ts"] >= D0) & (cal["ts"] < DEND) & (cal["is_open"])
    return [(int(mask.sum()),)]


E("K01", "calendar_corp_tz", "open days in window from calendar table",
  f"SELECT count(*) FROM calendar WHERE ts >= '{D0}' AND ts < '{DEND}' AND is_open",
  _k01, big=True)
E("K02", "calendar_corp_tz", "trades per calendar day incl. weekends (0 rows)",
  "SELECT c.ts, count(t.sym) FROM calendar c LEFT JOIN trades t "
  "ON t.ts >= c.ts AND t.ts < c.ts + INTERVAL '1 day' "
  "GROUP BY c.ts ORDER BY c.ts",
  lambda c: rows(pd.DataFrame({
      "ts": c.t("calendar")["ts"].values,
      "n": [int(((c.t("trades")["ts"] >= d) &
                 (c.t("trades")["ts"] < d + pd.Timedelta(days=1))).sum())
            for d in c.t("calendar")["ts"]]}), ["ts", "n"]),
  expect="probe", note="interval literal + range join")
E("K03", "calendar_corp_tz", "corporate actions joined to symbol sector",
  "SELECT s.sym, s.sector, a.kind, a.factor, a.ts FROM corp_actions a "
  "JOIN symbols s ON a.sym = s.sym ORDER BY a.ts, s.sym",
  lambda c: rows(c.t("corp_actions").merge(
      c.t("symbols").drop(columns=["ts"]), on="sym")
      .sort_values(["ts", "sym"], kind="mergesort"),
      ["sym", "sector", "kind", "factor", "ts"]), big=True)
E("K04", "calendar_corp_tz", "trades by UTC hour (extract)",
  "SELECT extract(hour from ts) AS h, count(*) FROM trades "
  "GROUP BY h ORDER BY h",
  lambda c: rows(group_agg(c.t("trades").assign(
      h=lambda d: d["ts"].dt.hour), ["h"], {"n": "count_star"}), ["h", "n"]),
  big=True)
E("K05", "calendar_corp_tz", "trades by America/New_York hour (AT TIME ZONE)",
  "SELECT extract(hour from ((ts::timestamptz) AT TIME ZONE "
  "'America/New_York')) AS h, count(*) FROM trades GROUP BY h ORDER BY h",
  lambda c: rows(group_agg(c.t("trades").assign(
      h=lambda d: d["ts"].dt.tz_localize("UTC").dt.tz_convert("America/New_York").dt.hour),
      ["h"], {"n": "count_star"}), ["h", "n"]), big=True, expect="probe",
  note="timestamptz extract semantics")
E("K06", "calendar_corp_tz", "9:30 ET open on DST days: literal conversions",
  "SELECT TIMESTAMP '2026-03-06 09:30:00' AT TIME ZONE 'America/New_York', "
  "TIMESTAMP '2026-03-09 09:30:00' AT TIME ZONE 'America/New_York'",
  lambda c: [(dt.datetime(2026, 3, 6, 14, 30), dt.datetime(2026, 3, 9, 13, 30))],
  big=True, expect="probe")
E("K07", "calendar_corp_tz", "session-open minutes by day (EST vs EDT shift)",
  f"SELECT date_trunc('day', ts) AS d, min(ts) FROM trades "
  f"WHERE ts >= '{D0}' AND ts < '{DEND}' GROUP BY d ORDER BY d",
  lambda c: rows(group_agg(c.day_floor(c.t("trades")), ["day"],
                           {"m": ("ts", "min")}).rename(columns={"day": "d"}),
                 ["d", "m"]), big=True)
E("K08", "calendar_corp_tz", "weekend trades (should be none)",
  "SELECT count(*) FROM trades WHERE extract(dow from ts) IN (0, 6)",
  lambda c: [(int((c.t("trades")["ts"].dt.dayofweek >= 5).sum())),], big=True)
E("K09", "calendar_corp_tz", "split-adjusted VWAP trick: exp(sum(ln(factor)))",
  "SELECT sym, exp(sum(ln(factor))) FROM corp_actions WHERE kind = 'SPLIT' "
  "GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("corp_actions")[
      c.t("corp_actions")["kind"] == "SPLIT"], ["sym"],
      {"f": ("factor", "prod")}), ["sym", "f"]) if False else
  rows(pd.DataFrame({
      "sym": sorted(c.t("corp_actions").query("kind=='SPLIT'")["sym"].unique()),
      "f": [float(np.exp(np.log(c.t("corp_actions").query(
          "kind=='SPLIT' and sym==@s")["factor"]).sum()))
          for s in sorted(c.t("corp_actions").query("kind=='SPLIT'")["sym"].unique())]}),
       ["sym", "f"]), big=True, expect="probe",
  note="ln/exp cumulative-factor idiom")
E("K10", "calendar_corp_tz", "to_char day formatting on calendar",
  "SELECT to_char(ts, 'YYYY-MM-DD') AS d FROM calendar WHERE is_open "
  f"AND ts >= '{D0}' AND ts < '2026-03-06' ORDER BY d",
  lambda c: [(d.strftime("%Y-%m-%d"),) for d in
             c.t("calendar")[(c.t("calendar")["is_open"]) &
                             (c.t("calendar")["ts"] >= D0) &
                             (c.t("calendar")["ts"] < "2026-03-06")]["ts"]
             .dt.to_pydatetime()], big=True)

# --------------------------------------------------------- L: scalars/misc
E("L01", "scalars", "avg log price per symbol",
  "SELECT sym, avg(ln(px)) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades").assign(
      v=lambda d: np.log(d["px"])), ["sym"], {"a": ("v", "mean")}),
      ["sym", "a"]), big=True)
E("L02", "scalars", "case: large-trade share by symbol",
  "SELECT sym, avg(CASE WHEN qty >= 10000 THEN 1.0 ELSE 0.0 END) "
  "FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades").assign(
      v=lambda d: (d["qty"] >= 10000).astype(float)), ["sym"],
      {"a": ("v", "mean")}), ["sym", "a"]), big=True)
E("L03", "scalars", "extract dow/month/minute buckets",
  "SELECT extract(dow from ts) AS dow, count(*) FROM trades "
  "GROUP BY dow ORDER BY dow",
  lambda c: rows(group_agg(c.t("trades").assign(
      dow=lambda d: (d["ts"].dt.dayofweek + 1) % 7), ["dow"],
      {"n": "count_star"}), ["dow", "n"]), big=True)
E("L04", "scalars", "xbar(5, qty): rounded-down size buckets",
  "SELECT xbar(5, qty) AS b, count(*) FROM trades GROUP BY b ORDER BY b LIMIT 5",
  lambda c: rows(group_agg(c.t("trades").assign(
      b=lambda d: (d["qty"] // 5) * 5), ["b"], {"n": "count_star"})
      .sort_values("b").head(5), ["b", "n"]), big=True, expect="probe")
E("L05", "scalars", "time_bucket('5 minutes', ts) 5m counts",
  f"SELECT time_bucket('5 minutes', ts) AS b, count(*) FROM trades "
  f"WHERE ts >= '{D0}' AND ts < '{DAY1_END}' GROUP BY b ORDER BY b LIMIT 6",
  lambda c: rows(group_agg(c.t("trades")[
      (c.t("trades")["ts"] >= D0) & (c.t("trades")["ts"] < DAY1_END)]
      .assign(b=lambda d: d["ts"].dt.floor("5min")), ["b"],
      {"n": "count_star"}).sort_values("b").head(6), ["b", "n"]),
  big=True, expect="probe")
E("L06", "scalars", "upper(sym) grouping + substr sector prefix",
  "SELECT upper(sym) AS s, count(*) FROM trades GROUP BY s ORDER BY s LIMIT 3",
  lambda c: rows(group_agg(c.t("trades").assign(s=lambda d: d["sym"].str.upper()),
                           ["s"], {"n": "count_star"})
                 .sort_values("s").head(3), ["s", "n"]), big=True)
E("L07", "scalars", "round(px) distribution (price rounding probe)",
  "SELECT round(avg(px)) FROM trades WHERE sym = '{S0}'",
  lambda c: [(float(round(float(c.t("trades").query("sym==@s")["px"].mean()))),)]
  if False else [(float(np.round(float(
      c.t("trades")[c.t("trades")["sym"] == c.sym0]["px"].mean()))),)], big=True)
E("L08", "scalars", "power/sqrt: avg sqrt(px) per symbol",
  "SELECT sym, avg(sqrt(px)) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades").assign(v=lambda d: np.sqrt(d["px"])),
                           ["sym"], {"a": ("v", "mean")}), ["sym", "a"]),
  big=True)
E("L09", "scalars", "coalesce on ASOF-missing spreads",
  "SELECT t.sym, avg(coalesce(q.bid, 0.0)) FROM trades t "
  "ASOF JOIN quotes q ON (t.sym = q.sym) GROUP BY t.sym ORDER BY t.sym",
  lambda c: rows(group_agg(asof(c.t("trades"), c.t("quotes"))
                           .assign(v=lambda d: d["bid"].fillna(0.0)),
                           ["sym"], {"a": ("v", "mean")}), ["sym", "a"]),
  big=True)

# ------------------------------------------------------- M: CTE/subquery/set
E("M01", "cte_subquery", "CTE: symbols whose VWAP beats their own avg px",
  "WITH v AS (SELECT sym, vwap(px, qty) AS w, avg(px) AS a FROM trades "
  "GROUP BY sym) SELECT sym FROM v WHERE w > a ORDER BY sym",
  lambda c: [(s,) for s in sorted(c.t("trades")["sym"].unique())
             if (lambda d: float((d["px"] * d["qty"]).sum() / d["qty"].sum())
                 > float(d["px"].mean()))(
                     c.t("trades")[c.t("trades")["sym"] == s])], big=True)
E("M02", "cte_subquery", "IN subquery: symbols traded on day 1 at XNYS",
  f"SELECT sym FROM symbols WHERE sym IN (SELECT sym FROM trades "
  f"WHERE venue = 'XNYS' AND ts >= '{D0}' AND ts < '{DAY1_END}') ORDER BY sym",
  lambda c: [(s,) for s in sorted(c.t("symbols")["sym"].unique())
             if s in set(c.t("trades")[(c.t("trades")["venue"] == "XNYS") &
                                      (c.t("trades")["ts"] >= D0) &
                                      (c.t("trades")["ts"] < DAY1_END)]["sym"])],
  big=True)
E("M03", "cte_subquery", "scalar subquery: symbols priced above global max/2",
  "SELECT sym FROM symbols WHERE sym IN (SELECT sym FROM trades "
  "WHERE px > (SELECT max(px) / 2 FROM trades)) ORDER BY sym",
  lambda c: [(s,) for s in sorted(c.t("trades")[
      c.t("trades")["px"] > c.t("trades")["px"].max() / 2]["sym"].unique())],
  big=True)
E("M04", "cte_subquery", "UNION ALL of venue trade counts (2 branches)",
  "SELECT 'XNYS' AS v, count(*) FROM trades WHERE venue = 'XNYS' "
  "UNION ALL SELECT 'IEX', count(*) FROM trades WHERE venue = 'IEX'",
  lambda c: [("XNYS", int((c.t("trades")["venue"] == "XNYS").sum())),
             ("IEX", int((c.t("trades")["venue"] == "IEX").sum()))], big=True)
E("M05", "cte_subquery", "derived bars then daily VWAP-of-VWAPs",
  f"SELECT d, avg(vw) FROM (SELECT date_trunc('day', ts) AS d, sym, "
  f"vwap(px, qty) AS vw FROM trades WHERE ts >= '{D0}' AND ts < '{DAY1_END}' "
  "GROUP BY d, sym) s GROUP BY d ORDER BY d",
  lambda c: rows(group_agg(
      group_agg(c.t("trades")[(c.t("trades")["ts"] >= D0) &
                              (c.t("trades")["ts"] < DAY1_END)]
                .assign(d=lambda x: x["ts"].dt.floor("1d")),
                ["d", "sym"], {"vw": ("vwap2", "px", "qty")}),
      ["d"], {"a": ("vw", "mean")}), ["d", "a"]), big=True)
E("M06", "cte_subquery", "EXISTS: symbols with a split",
  "SELECT sym FROM symbols s WHERE EXISTS (SELECT 1 FROM corp_actions a "
  "WHERE a.sym = s.sym AND a.kind = 'SPLIT') ORDER BY sym",
  lambda c: [(s,) for s in sorted(
      c.t("corp_actions").query("kind=='SPLIT'")["sym"].unique())
      if s in set(c.t("symbols")["sym"])],
  expect="probe", note="correlated EXISTS (docs say unsupported; works)")
def _m07(c):
    d = c.t("trades")
    ds = d[d["sym"] == c.sym0]
    a = ds[(ds["ts"] >= D0) & (ds["ts"] < DAY1_END)]
    bns = ds["ts"].astype("datetime64[ns]").astype("int64").to_numpy()
    total = 0
    for t in a["ts"].astype("datetime64[ns]").astype("int64").to_numpy():
        total += int(((bns >= t) &
                      (bns < t + 60_000_000_000)).sum())
    return [(total,)]


E("M07", "cte_subquery", "self-join pairs: trades within same minute, one sym",
  f"SELECT count(*) FROM trades a JOIN trades b ON a.sym = b.sym "
  f"AND b.ts >= a.ts AND b.ts < a.ts + INTERVAL '1 minute' "
  f"WHERE a.sym = '{{S0}}' AND a.ts >= '{D0}' AND a.ts < '{DAY1_END}'",
  _m07, expect="probe", note="theta self-join + interval arithmetic")

# -------------------------------------------------------- N: unsupported probes
def _join_counts(c):
    syms = set(c.t("symbols")["sym"])
    tr = c.t("trades")
    unmatched_syms = len(syms - set(tr["sym"].unique()))
    unmatched_trades = int((~tr["sym"].isin(syms)).sum())
    return unmatched_syms, unmatched_trades


E("N01", "unsupported", "RIGHT JOIN (docs say unsupported; works)",
  "SELECT count(*) FROM symbols s RIGHT JOIN trades t ON t.sym = s.sym",
  lambda c: [(len(c.t("trades")) + _join_counts(c)[0],)], expect="probe")
E("N02", "unsupported", "FULL JOIN (docs say unsupported; works)",
  "SELECT count(*) FROM symbols s FULL JOIN trades t ON t.sym = s.sym",
  lambda c: [(len(c.t("trades")) + _join_counts(c)[0] + _join_counts(c)[1],)],
  expect="probe")
E("N03", "unsupported", "recursive CTE (expected unsupported)",
  "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r "
  "WHERE n < 5) SELECT sum(n) FROM r", None, expect="error")
E("N04", "unsupported", "correlated scalar subquery (docs say unsupported; works)",
  "SELECT sym, (SELECT max(px) FROM trades t2 WHERE t2.sym = t.sym) "
  "FROM (SELECT DISTINCT sym FROM trades) t ORDER BY sym LIMIT 1",
  lambda c: [(sorted(c.t("trades")["sym"].unique())[0],
              float(c.t("trades").query(
                  "sym == @s")["px"].max())
              if False else float(c.t("trades")[
                  c.t("trades")["sym"] ==
                  sorted(c.t("trades")["sym"].unique())[0]]["px"].max()))],
  expect="probe")
E("N05", "unsupported", "last() as window aggregate (documented unsupported)",
  "SELECT ts, last(px) OVER (PARTITION BY sym ORDER BY ts) FROM trades "
  "WHERE sym = '{S0}' ORDER BY ts LIMIT 3", None, expect="error")
E("N06", "unsupported", "corr() OVER window (docs: no OVER form)",
  "SELECT ts, corr(px, qty) OVER (PARTITION BY sym ORDER BY ts) FROM trades "
  "WHERE sym = '{S0}' ORDER BY ts LIMIT 3", None, expect="error")
E("N07", "unsupported", "INTERSECT (works; undocumented)",
  "SELECT sym FROM trades INTERSECT SELECT sym FROM quotes ORDER BY sym" ,
  lambda c: [(s,) for s in sorted(set(c.t("trades")["sym"]) &
                                   set(c.t("quotes")["sym"]))],
  expect="probe")
def _n08(c):
    d = (c.t("trades")[c.t("trades")["sym"] == c.sym0]
         .sort_values("ts", kind="mergesort").reset_index(drop=True))
    ns = d["ts"].astype("datetime64[ns]").astype("int64").to_numpy()
    qty = d["qty"].to_numpy(dtype="int64")
    out = []
    for i in range(min(5, len(d))):
        m = (ns >= ns[i] - 60_000_000_000) & (ns <= ns[i])
        out.append((d["ts"].iloc[i], int(qty[m].sum())))
    return out


E("N08", "unsupported", "RANGE frame with interval offset (works)",
  "SELECT ts, sum(qty) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1 minute' "
  "PRECEDING AND CURRENT ROW) FROM trades WHERE sym = '{S0}' ORDER BY ts LIMIT 5",
  _n08, expect="probe")
E("N09", "unsupported", "QUALIFY clause (expected unsupported)",
  "SELECT ts, px FROM trades QUALIFY row_number() OVER "
  "(PARTITION BY sym ORDER BY ts) = 1 LIMIT 1", None, expect="error")
E("N10", "unsupported", "timestamp + integer (PG refuses; probe)",
  "SELECT ts + 1 FROM trades LIMIT 1", None, expect="error")
E("N11", "unsupported", "PIVOT operator (works; undocumented)",
  "SELECT * FROM (SELECT venue, side, count(*) AS n FROM trades "
  "GROUP BY venue, side) PIVOT (sum(n) FOR side IN ('BUY', 'SELL')) "
  "ORDER BY venue",
  lambda c: rows(pd.crosstab(c.t("trades")["venue"], c.t("trades")["side"])
                 .rename_axis(columns=None).reset_index()
                 .reindex(columns=["venue", "BUY", "SELL"])
                 .sort_values("venue"), ["venue", "BUY", "SELL"]),
  expect="probe")
E("N12", "unsupported", "month interval arithmetic (calendar months work)",
  "SELECT ts + INTERVAL '1 month' FROM trades ORDER BY ts LIMIT 2",
  lambda c: [(t + pd.DateOffset(months=1),)
             for t in sorted(c.t("trades")["ts"])[:2]], expect="probe")
E("N13", "unsupported", "LATERAL join (works; undocumented)",
  "SELECT sym, m FROM symbols s, LATERAL (SELECT max(px) AS m FROM trades t "
  "WHERE t.sym = s.sym) x ORDER BY sym",
  lambda c: [(s, float(c.t("trades")[c.t("trades")["sym"] == s]["px"].max())
              if (c.t("trades")["sym"] == s).any() else None)
             for s in sorted(c.t("symbols")["sym"])], expect="probe")
E("N14", "unsupported", "TABLESAMPLE (expected unsupported)",
  "SELECT count(*) FROM trades TABLESAMPLE (10)", None, expect="error")
E("N15", "unsupported", "DECLARE CURSOR (named cursors unsupported on wire)",
  "DECLARE fa_cur CURSOR FOR SELECT sym, px FROM trades", None,
  expect="error")


# ------------------------------------------------------------- O: edges/misc
E("O01", "edges", "empty result: trades above any price (filter)",
  "SELECT sym, count(*) FROM trades WHERE px > 100000 GROUP BY sym ORDER BY sym",
  lambda c: [], big=True)
E("O02", "edges", "single-symbol day slice with ORDER BY ts DESC LIMIT",
  "SELECT ts, px, qty FROM trades WHERE sym = '{S0}' "
  f"AND ts >= '{D0}' AND ts < '{DAY1_END}' ORDER BY ts DESC LIMIT 5",
  lambda c: rows(c.t("trades")[(c.t("trades")["sym"] == c.sym0) &
                               (c.t("trades")["ts"] >= D0) &
                               (c.t("trades")["ts"] < DAY1_END)]
                 .sort_values("ts", ascending=False).head(5),
                 ["ts", "px", "qty"]), big=True)
E("O03", "edges", "DISTINCT venues in trades",
  "SELECT DISTINCT venue FROM trades ORDER BY venue",
  lambda c: [(v,) for v in sorted(c.t("trades")["venue"].unique())], big=True)
E("O04", "edges", "count(*) overall and sum(qty) overall (scalar row)",
  "SELECT count(*), sum(occurred := 0) FROM trades" if False else
  "SELECT count(*), sum(qty) FROM trades",
  lambda c: [(len(c.t("trades")), int(c.t("trades")["qty"].sum()))], big=True)
E("O05", "edges", "group by sector via symbols join",
  f"SELECT s.sector, count(*) FROM trades t JOIN symbols s ON t.sym = s.sym "
  f"WHERE t.ts >= '{D0}' AND t.ts < '{DAY1_END}' GROUP BY s.sector ORDER BY s.sector",
  lambda c: rows(group_agg(
      (lambda m: m[(m["ts"] >= D0) & (m["ts"] < DAY1_END)])(
          c.t("trades").merge(c.t("symbols").drop(columns=["ts"]), on="sym")),
      ["sector"], {"n": "count_star"}), ["sector", "n"]),
  big=True)
E("O06", "edges", "quote staleness: avg seconds since previous quote per sym",
  "SELECT sym, avg(deltas_sec) FROM (SELECT sym, "
  "extract(epoch from ts) - lag(extract(epoch from ts)) OVER "
  "(PARTITION BY sym ORDER BY ts) AS deltas_sec FROM quotes) s "
  "GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("quotes").sort_values(["sym", "ts"],
                                                     kind="mergesort")
                           .assign(d=lambda d: d.groupby("sym")["ts"]
                                   .diff().dt.total_seconds())
                           .dropna(subset=["d"]), ["sym"],
                           {"a": ("d", "mean")}), ["sym", "a"]),
  big=True, expect="probe", note="epoch-diff-of-timestamps idiom")
E("O07", "edges", "biggest trade per symbol (derived max join)",
  "SELECT t.sym, t.ts, t.px, t.qty FROM trades t JOIN "
  "(SELECT sym, max(qty) AS mq FROM trades GROUP BY sym) m "
  "ON t.sym = m.sym AND t.qty = m.mq ORDER BY t.sym, t.ts",
  lambda c: rows((lambda d, m: d.merge(m, left_on=["sym", "qty"],
                                       right_on=["sym", "mq"]))(
      c.t("trades"), group_agg(c.t("trades"), ["sym"], {"mq": ("qty", "max")}))
      .sort_values(["sym", "ts"], kind="mergesort"), ["sym", "ts", "px", "qty"]),
  big=True)
E("O08", "edges", "all aggregates on empty-input subquery",
  "SELECT count(*), sum(qty), avg(px) FROM trades WHERE ts < '1970-01-01'",
  lambda c: [(0, None, None)], big=True, expect="probe",
  note="empty-set aggregate semantics")

# ------------------------------------------------- P: extra scale-out families
for iv, rule in [("1s", "1s"), ("1m", "1min"), ("5m", "5min"),
                 ("15m", "15min"), ("1h", "1h"), ("1d", "1d")]:
    E(f"P-vwapb-{iv}", "bars_sample_by", f"VWAP in each {iv} bar",
      f"SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY {iv} ORDER BY ts, sym",
      (lambda rule: (lambda c: rows(bars(c.t("trades"), rule)[["ts", "sym", "vwap"]],
                                    ["ts", "sym", "vwap"])))(rule),
      big=(iv in ("1h", "1d", "15m")))
E("P-daily-count", "aggregates", "trade count per symbol per day",
  "SELECT sym, date_trunc('day', ts) AS d, count(*) FROM trades "
  "GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows(group_agg(c.day_floor(c.t("trades")), ["sym", "day"],
                           {"n": "count_star"}).rename(columns={"day": "d"}),
                 ["sym", "d", "n"]), big=True)
E("P-daily-vwap", "aggregates", "daily VWAP per symbol",
  "SELECT sym, date_trunc('day', ts) AS d, vwap(px, qty) FROM trades "
  "GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows(group_agg(c.day_floor(c.t("trades")), ["sym", "day"],
                           {"v": ("vwap2", "px", "qty")})
                 .rename(columns={"day": "d"}), ["sym", "d", "v"]), big=True)
E("P-quote-imbalance", "quotes_stats", "avg L1 size imbalance bsz/(bsz+asz)",
  "SELECT sym, avg(bsz * 1.0 / (bsz + asz)) FROM quotes GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("quotes").assign(
      v=lambda d: d["bsz"] / (d["bsz"] + d["asz"])), ["sym"],
      {"a": ("v", "mean")}), ["sym", "a"]), big=True, expect="probe",
  note="integer division semantics probe (bsz*1.0)")
E("P-quote-count-day", "quotes_stats", "quote updates per symbol per day",
  "SELECT sym, date_trunc('day', ts) AS d, count(*) FROM quotes "
  "GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows(group_agg(c.day_floor(c.t("quotes")), ["sym", "day"],
                           {"n": "count_star"}).rename(columns={"day": "d"}),
                 ["sym", "d", "n"]), big=True)
E("P-bars-mavg", "moving_windows", "20-bar moving avg close on bars_1m",
  "SELECT ts, sym, mavg(close, 20) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM bars_1m WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: pd.DataFrame({
      "ts": d["ts"], "sym": d["sym"],
      "v": d["close"].rolling(20, min_periods=1).mean()}))(
      c.t("bars_1m")[c.t("bars_1m")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "v"]))
E("P-bars-ema", "moving_windows", "EMA(10) close on 1m bars, one symbol",
  "SELECT ts, sym, ema(close, 10) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM bars_1m WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: pd.DataFrame({
      "ts": d["ts"], "sym": d["sym"], "v": ema_series(d["close"], 10)}))(
      c.t("bars_1m")[c.t("bars_1m")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "v"]))
E("P-bars-deltas", "moving_windows", "bar-to-bar close deltas, one symbol",
  "SELECT ts, sym, deltas(close) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM bars_1m WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: pd.DataFrame({
      "ts": d["ts"], "sym": d["sym"], "v": d["close"].diff()}))(
      c.t("bars_1m")[c.t("bars_1m")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "v"]))
E("P-runmax", "moving_windows", "running maximum price per symbol",
  "SELECT ts, sym, max(px) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "px", lambda d: d["px"].cummax()))
E("P-share", "moving_windows", "each trade qty as share of symbol total volume",
  "SELECT ts, sym, qty * 1.0 / sum(qty) OVER (PARTITION BY sym) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "qty", lambda d: d["qty"] / d["qty"].sum()), expect="probe",
  note="window-without-order partition total")
E("P-rank-day", "moving_windows", "rank of trade price within its day (one sym)",
  "SELECT ts, sym, px, rank() OVER (PARTITION BY sym, date_trunc('day', ts) "
  "ORDER BY px DESC) FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: d.assign(
      r=d.groupby(d["ts"].dt.floor("1d"))["px"]
      .rank(ascending=False, method="min")) )(
      c.t("trades")[c.t("trades")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "px", "r"]),
  expect="probe", note="expression in PARTITION BY")
E("P-firstval", "moving_windows", "first_value: first price of the day per trade",
  "SELECT ts, sym, first_value(px) OVER (PARTITION BY sym, date_trunc('day', ts) "
  "ORDER BY ts) FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  lambda c: rows((lambda d: d.assign(
      v=d.groupby([d["ts"].dt.floor("1d")])["px"].transform("first")) )(
      c.t("trades")[c.t("trades")["sym"] == c.sym0]
      .sort_values("ts", kind="mergesort")), ["ts", "sym", "v"]),
  expect="probe")
E("P-sector-vwap", "joins_ref", "VWAP by sector (symbols join)",
  "SELECT s.sector, vwap(t.px, t.qty) FROM trades t JOIN symbols s "
  "ON t.sym = s.sym GROUP BY s.sector ORDER BY s.sector",
  lambda c: rows(group_agg(c.t("trades").merge(c.t("symbols"), on="sym"),
                           ["sector"], {"v": ("vwap2", "px", "qty")}),
                 ["sector", "v"]), big=True)
E("P-cal-join", "calendar_corp_tz", "trades per open calendar day (day join)",
  "SELECT c.ts, count(t.sym) FROM calendar c LEFT JOIN trades t "
  "ON date_trunc('day', t.ts) = c.ts WHERE c.is_open GROUP BY c.ts ORDER BY c.ts",
  lambda c: rows(pd.DataFrame({
      "ts": c.t("calendar")[c.t("calendar")["is_open"]]["ts"].values,
      "n": [int((c.t("trades")["ts"].dt.floor("1d") == d).sum())
            for d in c.t("calendar")[c.t("calendar")["is_open"]]["ts"]]}),
      ["ts", "n"]), big=True, expect="probe")
E("P-tz-literal-hours", "calendar_corp_tz", "extract hour of 09:30 ET literals",
  "SELECT extract(hour from (TIMESTAMP '2026-03-06 09:30:00' "
  "AT TIME ZONE 'America/New_York')), "
  "extract(hour from (TIMESTAMP '2026-03-09 09:30:00' "
  "AT TIME ZONE 'America/New_York'))",
  lambda c: [(14, 13)], big=True, expect="probe")
E("P-log10", "scalars", "avg log10(px) per symbol",
  "SELECT sym, avg(log10(px)) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades").assign(v=lambda d: np.log10(d["px"])),
                           ["sym"], {"a": ("v", "mean")}), ["sym", "a"]), big=True)
E("P-greatest", "scalars", "greatest(px, 100) capped-price average",
  "SELECT sym, avg(greatest(px, 100.0)) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades").assign(
      v=lambda d: np.maximum(d["px"], 100.0)), ["sym"], {"a": ("v", "mean")}),
      ["sym", "a"]), big=True)
E("P-concat", "scalars", "concatenated sym||sector labels (one row/sym)",
  "SELECT DISTINCT t.sym || ':' || s.sector FROM trades t "
  "JOIN symbols s ON t.sym = s.sym ORDER BY 1 LIMIT 3",
  lambda c: [(f"{s}:{c.t('symbols').set_index('sym').loc[s, 'sector']}",)
             for s in sorted(c.t("trades")["sym"].unique())[:3]], big=True)
E("P-median-qty", "percentiles", "median trade size per symbol",
  "SELECT sym, median(qty) FROM trades GROUP BY sym ORDER BY sym",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"v": ("qty", "median")}),
                 ["sym", "v"]), big=True)
E("P-top-parent", "orders_fills", "5 symbols with most parent orders",
  "SELECT sym, count(*) AS n FROM orders WHERE parent_id = order_id "
  "GROUP BY sym ORDER BY n DESC, sym LIMIT 5",
  lambda c: rows(group_agg(c.t("orders")[
      c.t("orders")["parent_id"] == c.t("orders")["order_id"]], ["sym"],
      {"n": "count_star"}).sort_values(["n", "sym"], ascending=[False, True])
      .head(5), ["sym", "n"]), big=True)
E("P-bottom-vol", "topn", "lowest-volume symbol",
  "SELECT sym, sum(qty) AS v FROM trades GROUP BY sym ORDER BY v ASC, sym LIMIT 1",
  lambda c: rows(group_agg(c.t("trades"), ["sym"], {"v": ("qty", "sum")})
                 .sort_values(["v", "sym"]).head(1), ["sym", "v"]), big=True)
E("P-fillpx-status", "orders_fills", "avg fill px vs order px by order status",
  "SELECT o.status, avg(f.px - o.px) FROM fills f JOIN orders o "
  "ON f.order_id = o.order_id GROUP BY o.status ORDER BY o.status",
  lambda c: rows(group_agg(c.t("fills").merge(c.t("orders"), on="order_id",
                                              suffixes=("_f", "_o"))
                           .assign(sl=lambda d: d["px_f"] - d["px_o"]),
                           ["status"], {"a": ("sl", "mean")}),
                 ["status", "a"]), big=True)
E("P-asof-tol100", "asof_join", "ASOF with TOLERANCE 100ms (most unmatched)",
  "SELECT count(q.bid) FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) "
  "TOLERANCE 100ms",
  lambda c: [(int(asof(c.t("trades"), c.t("quotes"),
                       tol=pd.Timedelta("100ms"))["bid"].notna().sum()),)],
  big=True)
E("P-wj-5m-count", "window_join", "quote count in preceding 5m",
  "SELECT t.sym, t.ts, count(q.bid) FROM trades t WINDOW JOIN quotes q "
  "ON (t.sym = q.sym) RANGE BETWEEN 5m PRECEDING AND CURRENT ROW "
  "ORDER BY t.ts, t.sym",
  _wj_oracle(-300, 0, "count"))
E("P-wj-first", "window_join", "FIRST quote bid in +-1m window",
  "SELECT t.sym, t.ts, first(q.bid) FROM trades t WINDOW JOIN quotes q "
  "ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING "
  "ORDER BY t.ts, t.sym",
  _wj_oracle(-60, 60, "first"), expect="probe",
  note="FIRST() window-join aggregate; default WJ prevailing row included")
E("P-sample-having", "bars_sample_by", "SAMPLE BY 1d with HAVING count>0 probe",
  "SELECT ts, sym, count(*) FROM trades SAMPLE BY 1d "
  "HAVING count(*) > 50 ORDER BY ts, sym",
  lambda c: rows(group_agg(c.day_floor(c.t("trades")), ["sym", "day"],
                           {"n": "count_star"}).query("n > 50")
                 .rename(columns={"day": "ts"})
                 .sort_values(["ts", "sym"], kind="mergesort"), ["ts", "sym", "n"]),
  expect="probe")
E("P-fill-1h", "bars_sample_by", "FILL(NULL) 1h bars over two days",
  "SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts >= '2026-03-02' "
  "AND ts < '2026-03-04' SAMPLE BY 1h FILL(NULL) ORDER BY ts, sym",
  _fill_oracle("NULL", "1h", "2026-03-02", "2026-03-04"))
E("P-notional-run", "moving_windows", "running notional sum(px*qty) one sym",
  "SELECT ts, sym, sum(px * qty) OVER (PARTITION BY sym ORDER BY ts) "
  "FROM trades WHERE sym = '{S0}' ORDER BY ts, sym",
  _perSym("", "px", lambda d: (d["px"] * d["qty"]).cumsum()))
E("P-daily-vol-bars", "returns_vol", "realized vol from 1m bars per sym-day",
  "SELECT sym, d, stddev_samp(lr) FROM (SELECT sym, date_trunc('day', ts) AS d, "
  "ln(close) - lag(ln(close)) OVER (PARTITION BY sym, date_trunc('day', ts) "
  "ORDER BY ts) AS lr FROM bars_1m) s WHERE lr IS NOT NULL "
  "GROUP BY sym, d ORDER BY sym, d",
  lambda c: rows((lambda d: group_agg(d.dropna(subset=["lr"]), ["sym", "day"],
                                      {"s": ("lr", "std")})
                  .rename(columns={"day": "d"}))(
      c.t("bars_1m").sort_values(["sym", "ts"], kind="mergesort")
      .assign(day=lambda x: x["ts"].dt.floor("1d"),
              lc=lambda x: np.log(x["close"].astype(float)))
      .assign(lr=lambda x: x.groupby(["sym", "day"])["lc"].diff())),
      ["sym", "d", "s"]), big=True, expect="probe",
  note="lag-of-expression partition idiom")

# ---- patch probe entries that need concrete oracles after definitions
for e in ENTRIES:
    if e["id"] == "C04":
        e["oracle"] = lambda c: rows(latest_on(c.t("trades"), ["sym"]),
                                     ["sym", "ts", "px"])
        e["expect"] = "rows"
        e["desc"] = "LATEST ON repeated with fewer columns (px DOUBLE path)"
    if e["id"] == "B-align-first-5m":
        def _align(c):
            d = c.t("trades").sort_values(["ts", "sym"], kind="mergesort")
            parts = []
            for sym, g in d.groupby("sym", sort=True):
                first = g["ts"].iloc[0]
                b = first + ((g["ts"] - first) // pd.Timedelta("5min")) * pd.Timedelta("5min")
                gg = g.assign(bucket=b).groupby("bucket", sort=True)
                parts.append(pd.DataFrame({
                    "ts": gg["ts"].min().index, "sym": sym,
                    "a": gg["px"].mean(), "n": gg.size()}))
            out = pd.concat(parts).sort_values(["ts", "sym"], kind="mergesort")
            return rows(out, ["ts", "sym", "a", "n"])
        e["oracle"] = _align
        e["expect"] = "probe"
    if e["id"] == "G02":
        def _rv(c):
            d = c.t("bars_1m")[(c.t("bars_1m")["sym"] == c.sym0) &
                               (c.t("bars_1m")["ts"] >= "2026-03-02") &
                               (c.t("bars_1m")["ts"] < "2026-03-03")]
            lr = np.log(d["close"].to_numpy(dtype=float))
            diffs = np.diff(lr)
            return [(float(np.std(diffs, ddof=1)) if len(diffs) > 1 else None,)]
        e["oracle"] = _rv
        e["expect"] = "probe"


def by_id():
    return {e["id"]: e for e in ENTRIES}
