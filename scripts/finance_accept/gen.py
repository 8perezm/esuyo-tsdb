#!/usr/bin/env python3
"""Seeded realistic finance-workload generator for the acceptance suite.

Synthetic but realistic tick data (the shape a quant/trader feeds kdb+/esuyo):

* 50-500 symbols (default 100), 20 trading days spanning the 2026-03-08
  America/New_York spring-forward (so session UTC offsets change mid-window).
* Per symbol/day: a Brownian mid-price on a 1-second grid (lognormal walk,
  per-symbol daily volatility), Poisson trade arrivals with a U-shaped
  intraday activity profile, heavy-tailed (mixture lognormal/Pareto) sizes,
  L1 quotes derived from the same mid (1..50 tick spreads), and parent/child
  orders with realistic partial fills (slippage vs the prevailing mid).
* Reference data: symbols/sectors, a trading calendar, corporate actions
  (splits change the price level; dividends are cash amounts).
* Pre-aggregated 1-minute bars always; 1-second bars when asked (default on
  up to 20M trades).

Output modes (both deterministic for a given --seed):

* CSV files per table in --out-dir (for COPY file loads / PostgreSQL oracle).
* ``iter_day_frames()`` yields (table, pandas.DataFrame) chunks in timestamp
  order so a loader can stream COPY without materialising files (100M+ rows).

Timestamps are UTC. The session is 09:30-16:00 America/New_York, so the
stored UTC session is 13:30-20:00 in EST and 13:00-19:30 in EDT. Timestamps
carry microsecond precision in CSV (the wire protocol truncates to us;
see <https://esuyo.com/tsdb/docs/query/bars/>).

Requires numpy + pandas.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from dataclasses import dataclass, field
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ET = ZoneInfo("America/New_York")
SESSION_SECONDS = 6 * 3600 + 30 * 60  # 09:30..16:00 ET = 23400 s
VENUES = ("XNYS", "XNAS", "ARCX", "BATS", "IEX")
VENUE_W = np.array([0.35, 0.30, 0.15, 0.10, 0.10])
SECTORS = ("TECH", "FIN", "HEALTH", "ENERGY", "CONS", "IND", "UTIL", "MATL")

# Plausible ticker pool (famous names first, then systematic synthetics).
_FAMOUS = (
    "AAPL MSFT NVDA AMZN GOOG META TSLA AVGO AMD ORCL ADBE CRM INTC QCOM TXN "
    "AMAT MU LRCX ADI CSCO IBM NOW INTU WDAY PANW SNPS CDNS MCHP".split()
)
def _ticker_pool(n: int) -> list[str]:
    pool = list(_FAMOUS)
    # financial-sounding synthetics, deterministic
    heads = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH", "III",
             "JJJ", "KKK", "LLL", "MMM", "NNN", "OOO", "PPP", "QQQ", "RRR",
             "SSS", "TTT", "UUU", "VVV", "WWW", "XXX", "YYY", "ZZZ",
             "AA", "BB", "CC", "DD", "EE", "FF", "GG", "HH", "II", "JJ",
             "KK", "LL", "MM", "NN", "OO", "PP", "QQ", "RR", "SS", "TT"]
    tails = ["", "X", "Y", "Z", "A", "B", "C", "P", "Q", "R", "S", "T"]
    for h in heads:
        for t in tails:
            pool.append(h + t)
    out: list[str] = []
    seen: set[str] = set()
    for t in pool:
        if t not in seen:
            seen.add(t)
            out.append(t)
            if len(out) >= n:
                return out
    # fallback: numbered
    i = 0
    while len(out) < n:
        t = f"S{i:04d}"
        if t not in seen:
            out.append(t)
        i += 1
    return out


@dataclass
class GenConfig:
    symbols: int = 100
    days: int = 20
    trades: int = 1_000_000
    quotes: int | None = None  # default: == trades
    orders_parents: int | None = None  # default: trades // 400 (min 200)
    seed: int = 42
    start_date: dt.date = dt.date(2026, 3, 2)  # Monday; DST springs fwd 3/8
    bars_1s: bool = True
    halt_fraction: float = 0.02  # sym-days with no trades (halts)

    def quotes_total(self) -> int:
        return self.trades if self.quotes is None else self.quotes

    def parents_total(self) -> int:
        if self.orders_parents is not None:
            return self.orders_parents
        return max(200, self.trades // 400)


@dataclass
class Universe:
    tickers: list[str]
    sectors: list[str]
    base_px: dict[str, float]
    activity_w: dict[str, float]  # sums to 1 across symbols
    daily_vol: dict[str, float]   # per-symbol daily sigma of log mid
    splits: list[dict]            # {sym, day_index, ex_date, factor, kind}
    dividends: list[dict]
    trading_days: list[dt.date]   # ET dates
    calendar_days: list[dt.date]


def trading_days(start: dt.date, n: int) -> list[dt.date]:
    out = []
    d = start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


def build_universe(cfg: GenConfig) -> Universe:
    tickers = _ticker_pool(cfg.symbols)
    rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, 7]))
    sectors = [SECTORS[int(rng.integers(0, len(SECTORS)))] for _ in tickers]
    base_px = {}
    for t in tickers:
        px = float(np.exp(rng.normal(np.log(120.0), 1.0)))
        base_px[t] = round(min(max(px, 3.0), 1500.0), 2)
    # activity: Zipf-like; top symbols dominate, as in real tapes
    ranks = rng.permutation(cfg.symbols)
    w = np.empty(cfg.symbols)
    for rank_pos, sym_idx in enumerate(ranks):
        w[sym_idx] = 1.0 / (rank_pos + 1) ** 0.7
    w = w / w.sum()
    activity = {t: float(w[i]) for i, t in enumerate(tickers)}
    vols = {t: float(np.clip(rng.normal(0.016, 0.007), 0.004, 0.045))
            for t in tickers}
    days = trading_days(cfg.start_date, cfg.days)
    cal_start = days[0]
    cal_end = cal_start + dt.timedelta(days=(days[-1] - cal_start).days + 2)
    calendar = [cal_start + dt.timedelta(days=i)
                for i in range((cal_end - cal_start).days + 1)]
    splits, dividends = [], []
    for t in tickers:
        u = rng.random()
        if u < 0.15 and cfg.days >= 12:
            factor = int(rng.choice([2, 2, 3, 4, 5]))
            di = int(rng.integers(6, cfg.days - 3))
            splits.append({"sym": t, "day_index": di,
                           "ex_date": days[di].isoformat(),
                           "factor": float(factor), "kind": "SPLIT"})
        elif u < 0.25 and cfg.days >= 8:
            di = int(rng.integers(3, cfg.days - 2))
            cash = round(float(rng.uniform(0.05, 3.5)), 2)
            dividends.append({"sym": t, "day_index": di,
                              "ex_date": days[di].isoformat(),
                              "factor": cash, "kind": "DIV"})
    return Universe(tickers, sectors, base_px, activity, vols,
                    splits, dividends, days, calendar)


def session_bounds(day: dt.date) -> tuple[dt.datetime, dt.datetime]:
    """UTC (session_open, session_close) for an ET trading day."""
    o = dt.datetime(day.year, day.month, day.day, 9, 30, tzinfo=ET)
    c = dt.datetime(day.year, day.month, day.day, 16, 0, tzinfo=ET)
    return o.astimezone(dt.timezone.utc).replace(tzinfo=None), \
        c.astimezone(dt.timezone.utc).replace(tzinfo=None)


def _profile_cdf() -> np.ndarray:
    """CDF over session seconds for the U-shaped intraday activity profile."""
    t = np.arange(SESSION_SECONDS, dtype=float)
    p = (0.55 + 1.3 * np.exp(-t / 1500.0)
         + 1.3 * np.exp(-(SESSION_SECONDS - t) / 1500.0)
         + 0.35 * np.exp(-((t - SESSION_SECONDS / 2) / 2400.0) ** 2))
    cdf = np.cumsum(p)
    cdf /= cdf[-1]
    return cdf


_PROFILE_CDF = _profile_cdf()


def _sample_times(rng: np.random.Generator, n: int) -> np.ndarray:
    """n session seconds (float, incl. sub-second jitter) from the profile."""
    if n <= 0:
        return np.empty(0)
    u = rng.random(n)
    secs = np.interp(u, _PROFILE_CDF, np.arange(SESSION_SECONDS))
    return secs + rng.random(n)  # jitter within the second


def _sizes(rng: np.random.Generator, n: int) -> np.ndarray:
    if n <= 0:
        return np.empty(0, dtype=np.int64)
    u = rng.random(n)
    out = np.empty(n)
    m1 = u < 0.75
    m2 = (u >= 0.75) & (u < 0.95)
    m3 = ~(m1 | m2)
    out[m1] = np.exp(rng.normal(np.log(120.0), 0.9, int(m1.sum())))
    out[m2] = np.exp(rng.normal(np.log(900.0), 1.0, int(m2.sum())))
    if m3.any():
        # Pareto(alpha=1.3, xm=500), capped
        p = rng.pareto(1.3, int(m3.sum())) + 1.0
        out[m3] = np.minimum(500.0 * p, 250_000.0)
    return np.maximum(1, np.round(out)).astype(np.int64)


def _round_tick(px: np.ndarray) -> np.ndarray:
    return np.maximum(0.01, np.round(px * 100.0) / 100.0)


@dataclass
class _DayData:
    trades: pd.DataFrame
    quotes: pd.DataFrame
    orders: pd.DataFrame
    fills: pd.DataFrame
    bars_1s: pd.DataFrame | None
    bars_1m: pd.DataFrame
    mids: dict[str, np.ndarray] = field(default_factory=dict)


def _bars(trades: pd.DataFrame, rule: str) -> pd.DataFrame:
    if trades.empty:
        return pd.DataFrame(columns=["ts", "sym", "open", "high", "low",
                                     "close", "volume", "vwap",
                                     "trades_count"])
    df = trades.copy()
    df["bucket"] = df["ts"].dt.floor(rule)
    df["pv"] = df["px"] * df["qty"]
    g = df.groupby(["sym", "bucket"], sort=True)
    out = pd.DataFrame({
        "open": g["px"].first(),
        "high": g["px"].max(),
        "low": g["px"].min(),
        "close": g["px"].last(),
        "volume": g["qty"].sum(),
        "trades_count": g.size(),
        "_pv": g["pv"].sum(),
    }).reset_index().rename(columns={"bucket": "ts"})
    out["vwap"] = out["_pv"] / out["volume"]
    out = out.drop(columns=["_pv"])
    out["volume"] = out["volume"].astype("int64")
    out["trades_count"] = out["trades_count"].astype("int64")
    return out[["ts", "sym", "open", "high", "low", "close", "volume",
                "vwap", "trades_count"]]


def _gen_day(cfg: GenConfig, uni: Universe, day_idx: int,
             day_factor: float, order_id_start: int) -> _DayData:
    day = uni.trading_days[day_idx]
    open_utc, _ = session_bounds(day)
    open_ns = np.datetime64(open_utc)
    trades_per_day = cfg.trades / cfg.days
    quotes_per_day = cfg.quotes_total() / cfg.days
    parents_per_day = cfg.parents_total() / cfg.days

    # split adjustment per symbol for this day: (price_div, vol_mult)
    adj: dict[str, tuple[float, float]] = {}
    for t in uni.tickers:
        div, mult = 1.0, 1.0
        for s in uni.splits:
            if s["sym"] == t and day_idx >= s["day_index"]:
                div *= s["factor"]
                mult *= s["factor"]
        adj[t] = (div, mult)

    t_frames, q_frames = [], []
    mids: dict[str, np.ndarray] = {}
    rng_day = np.random.default_rng(np.random.SeedSequence([cfg.seed, 1000 + day_idx]))

    for si, sym in enumerate(uni.tickers):
        rng = np.random.default_rng(
            np.random.SeedSequence([cfg.seed, 1000 + day_idx, si]))
        div, mult = adj[sym]
        base = uni.base_px[sym] / div
        vol = uni.daily_vol[sym] * float(rng_day.uniform(0.8, 1.25))
        incr = rng.normal(0.0, vol / np.sqrt(SESSION_SECONDS), SESSION_SECONDS)
        drift = rng.normal(0.0, vol * 0.15)
        logmid = np.log(base) + np.cumsum(incr) + drift * (
            np.arange(SESSION_SECONDS) / SESSION_SECONDS)
        mid = np.exp(logmid)
        mids[sym] = mid
        w = uni.activity_w[sym]
        halted = rng.random() < cfg.halt_fraction
        n_tr = 0 if halted else int(rng.poisson(trades_per_day * day_factor * w))
        n_qu = int(rng.poisson(max(1.0, quotes_per_day * day_factor * w)))
        # ---- quotes
        if n_qu > 0:
            qsecs = _sample_times(rng, n_qu)
            # guarantee an early quote each sym-day (opening auction print)
            qsecs = np.concatenate([qsecs, [rng.uniform(0, 30)]])
            qsec_i = np.clip(qsecs.astype(int), 0, SESSION_SECONDS - 1)
            qmid = mid[qsec_i]
            illiq = 1.0 / max(w * cfg.symbols, 0.05)
            ticks = 1 + rng.poisson(np.clip(1.2 * illiq, 0.3, 12.0), len(qsecs))
            ticks = np.minimum(ticks, 60)
            half = ticks * 0.01 / 2.0
            bid = _round_tick(qmid - half)
            ask = _round_tick(np.maximum(qmid + half, bid + 0.01))
            qts = (open_ns + qsecs.astype("timedelta64[s]")
                   + (qsecs % 1 * 1_000_000).astype("timedelta64[us]"))
            q_frames.append(pd.DataFrame({
                "ts": pd.to_datetime(qts), "sym": sym, "bid": bid,
                "ask": ask,
                "bsz": np.maximum(1, np.round(
                    np.exp(rng.normal(np.log(300.0), 1.0, len(qsecs))))).astype("int64"),
                "asz": np.maximum(1, np.round(
                    np.exp(rng.normal(np.log(300.0), 1.0, len(qsecs))))).astype("int64"),
            }))
        # ---- trades
        if n_tr > 0:
            tsecs = _sample_times(rng, n_tr)
            tsec_i = np.clip(tsecs.astype(int), 0, SESSION_SECONDS - 1)
            tmid = mid[tsec_i]
            side_buy = rng.random(n_tr) < 0.5
            spread = (1 + rng.poisson(1.5, n_tr)) * 0.01
            px = tmid + np.where(side_buy, spread / 2, -spread / 2)
            px = _round_tick(px)
            qty = _sizes(rng, n_tr)
            if mult != 1.0:
                qty = np.maximum(1, np.round(qty * mult)).astype(np.int64)
            tts = (open_ns + tsecs.astype("timedelta64[s]")
                   + (tsecs % 1 * 1_000_000).astype("timedelta64[us]"))
            venues = rng.choice(VENUES, n_tr, p=VENUE_W)
            t_frames.append(pd.DataFrame({
                "ts": pd.to_datetime(tts), "sym": sym, "px": px,
                "qty": qty, "venue": venues,
                "side": np.where(side_buy, "BUY", "SELL"),
            }))

    trades = (pd.concat(t_frames, ignore_index=True)
              .sort_values("ts", kind="mergesort").reset_index(drop=True)
              if t_frames else pd.DataFrame(
                  columns=["ts", "sym", "px", "qty", "venue", "side"]))
    quotes = (pd.concat(q_frames, ignore_index=True)
              .sort_values("ts", kind="mergesort").reset_index(drop=True)
              if q_frames else pd.DataFrame(
                  columns=["ts", "sym", "bid", "ask", "bsz", "asz"]))

    # ---- orders & fills (parents span the day; children fill vs mid grid)
    rng_o = np.random.default_rng(
        np.random.SeedSequence([cfg.seed, 777, day_idx]))
    n_par = int(rng_o.poisson(parents_per_day * day_factor))
    o_rows, f_rows = [], []
    oid = order_id_start
    sym_arr = np.array(uni.tickers)
    w_arr = np.array([uni.activity_w[t] for t in uni.tickers])
    for _ in range(n_par):
        sym = str(sym_arr[rng_o.choice(len(sym_arr), p=w_arr)])
        mid = mids[sym]
        div, mult = adj[sym]
        psec = float(_sample_times(rng_o, 1)[0])
        psec_i = min(int(psec), SESSION_SECONDS - 1)
        pmid = float(mid[psec_i])
        buy = bool(rng_o.random() < 0.5)
        side = "BUY" if buy else "SELL"
        qty = int(max(1, round(float(np.exp(rng_o.normal(
            np.log(4000.0), 1.1))) * mult)))
        adv = rng_o.uniform(0.0002, 0.01)  # limit vs arrival mid (adverse)
        limit = pmid * (1 + adv) if buy else pmid * (1 - adv)
        limit = float(_round_tick(np.array([limit]))[0])
        venue = str(rng_o.choice(VENUES, p=VENUE_W))
        pid = oid
        oid += 1
        children = []
        n_child = int(rng_o.integers(1, 7))
        sizes = rng_o.random(n_child)
        sizes = sizes / sizes.sum()
        child_statuses = []
        for ci in range(n_child):
            cqty = max(1, int(round(qty * float(sizes[ci]))))
            csec = min(psec + float(rng_o.uniform(0, 300)),
                       SESSION_SECONDS - 1.0)
            cid = oid
            oid += 1
            f = 0.0 if rng_o.random() < 0.3 else float(
                rng_o.uniform(0.05, 1.0))
            filled = int(round(cqty * f))
            child_statuses.append("FILLED" if f >= 0.999 else
                                  "PARTIAL" if f > 0 else "CANCELLED")
            children.append((cid, cqty, csec, filled,
                             str(rng_o.choice(VENUES, p=VENUE_W))))
        overall = ("FILLED" if all(s == "FILLED" for s in child_statuses)
                   else "PARTIAL" if any(s != "CANCELLED"
                                          for s in child_statuses)
                   else "CANCELLED")
        pts = open_ns + dt.timedelta(seconds=float(psec))
        o_rows.append((pd.Timestamp(pts), pid, pid, sym, side, qty,
                       limit, venue, overall))
        for cid, cqty, csec, filled, cvenue in children:
            cts = open_ns + dt.timedelta(seconds=float(csec))
            cstatus = ("FILLED" if filled >= cqty else
                       "PARTIAL" if filled > 0 else "CANCELLED")
            o_rows.append((pd.Timestamp(cts), cid, pid, sym, side, cqty,
                           limit, cvenue, cstatus))
            if filled > 0:
                nf = int(rng_o.integers(1, 5))
                cuts = np.sort(rng_o.random(nf))
                parts = np.diff(np.concatenate([[0.0], cuts, [1.0]]))
                got = 0
                for fi in range(nf):
                    fq = filled - got if fi == nf - 1 else max(
                        1, int(round(filled * float(parts[fi]))))
                    got += fq
                    fsec = csec + float(rng_o.exponential(20.0))
                    fsec = min(fsec, SESSION_SECONDS - 1.0)
                    fmid = float(mid[min(int(fsec), SESSION_SECONDS - 1)])
                    slip = abs(float(rng_o.normal(0.0, 0.0004))) + 0.0001
                    fpx = fmid * (1 + slip) if buy else fmid * (1 - slip)
                    fpx = float(_round_tick(np.array([fpx]))[0])
                    fts = open_ns + dt.timedelta(seconds=float(fsec))
                    f_rows.append((pd.Timestamp(fts), cid, sym, fpx, fq,
                                   cvenue))
    orders = pd.DataFrame(o_rows, columns=["ts", "order_id", "parent_id",
                                           "sym", "side", "qty", "px",
                                           "venue", "status"])
    if not orders.empty:
        orders = orders.sort_values("ts", kind="mergesort").reset_index(drop=True)
    fills = pd.DataFrame(f_rows, columns=["ts", "order_id", "sym", "px",
                                          "qty", "venue"])
    if not fills.empty:
        fills = fills.sort_values("ts", kind="mergesort").reset_index(drop=True)

    bars_1m = _bars(trades, "1min") if not trades.empty else _bars(trades, "1min")
    bars_1s = _bars(trades, "1s") if cfg.bars_1s else None
    return _DayData(trades, quotes, orders, fills, bars_1s, bars_1m, mids)


def _ref_frames(cfg: GenConfig, uni: Universe):
    listing = pd.Timestamp(cfg.start_date.year, cfg.start_date.month,
                           cfg.start_date.day)
    symbols = pd.DataFrame({
        "ts": listing, "sym": uni.tickers, "sector": uni.sectors,
        "base_px": [uni.base_px[t] for t in uni.tickers]})
    cal = pd.DataFrame({
        "ts": pd.to_datetime([dt.datetime(d.year, d.month, d.day)
                              for d in uni.calendar_days]),
        # lowercase text so CSV COPY boolean parsing is unambiguous
        "is_open": ["true" if d.weekday() < 5 else "false"
                    for d in uni.calendar_days]})
    actions = []
    for s in uni.splits + uni.dividends:
        d = dt.date.fromisoformat(s["ex_date"])
        actions.append((pd.Timestamp(d.year, d.month, d.day), s["sym"],
                        s["kind"], s["factor"]))
    corp = pd.DataFrame(actions, columns=["ts", "sym", "kind", "factor"])
    return symbols, cal, corp


TABLE_COLUMNS = {
    "symbols": ["ts", "sym", "sector", "base_px"],
    "calendar": ["ts", "is_open"],
    "corp_actions": ["ts", "sym", "kind", "factor"],
    "trades": ["ts", "sym", "px", "qty", "venue", "side"],
    "quotes": ["ts", "sym", "bid", "ask", "bsz", "asz"],
    "orders": ["ts", "order_id", "parent_id", "sym", "side", "qty", "px",
               "venue", "status"],
    "fills": ["ts", "order_id", "sym", "px", "qty", "venue"],
    "bars_1s": ["ts", "sym", "open", "high", "low", "close", "volume",
                "vwap", "trades_count"],
    "bars_1m": ["ts", "sym", "open", "high", "low", "close", "volume",
                "vwap", "trades_count"],
}


def iter_day_frames(cfg: GenConfig, uni: Universe | None = None):
    """Yield (table, DataFrame) chunks: reference tables first, then per-day
    trades/quotes/orders/fills/bars. Deterministic for a given config."""
    uni = uni or build_universe(cfg)
    symbols, cal, corp = _ref_frames(cfg, uni)
    yield "symbols", symbols
    yield "calendar", cal
    yield "corp_actions", corp
    rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, 55]))
    day_factors = np.exp(rng.normal(0.0, 0.18, cfg.days))
    day_factors = day_factors / day_factors.mean()
    oid = 1
    for di in range(cfg.days):
        data = _gen_day(cfg, uni, di, float(day_factors[di]), oid)
        oid = order_next(data, oid)
        for name, frame in (("trades", data.trades), ("quotes", data.quotes),
                            ("orders", data.orders), ("fills", data.fills),
                            ("bars_1m", data.bars_1m),
                            ("bars_1s", data.bars_1s)):
            if frame is not None:
                yield name, frame


def order_next(data: _DayData, _unused: int) -> int:
    if data.orders.empty:
        return _unused
    return int(data.orders["order_id"].max()) + 1


def write_csvs(cfg: GenConfig, out_dir: str) -> dict:
    os.makedirs(out_dir, exist_ok=True)
    uni = build_universe(cfg)
    counts: dict[str, int] = {}
    handles: dict[str, object] = {}
    headers_written: set[str] = set()

    def emit(name: str, frame: pd.DataFrame) -> None:
        cols = TABLE_COLUMNS[name]
        path = os.path.join(out_dir, f"{name}.csv")
        fh = handles.get(name)
        if fh is None:
            fh = open(path, "w", encoding="utf-8", newline="\n")
            handles[name] = fh
        frame[cols].to_csv(fh, index=False,
                           header=name not in headers_written,
                           date_format="%Y-%m-%d %H:%M:%S.%f")
        headers_written.add(name)
        counts[name] = counts.get(name, 0) + len(frame)

    try:
        for name, frame in iter_day_frames(cfg, uni):
            emit(name, frame)
    finally:
        for fh in handles.values():
            fh.close()
    meta = {
        "config": {"symbols": cfg.symbols, "days": cfg.days,
                   "trades_target": cfg.trades,
                   "quotes_target": cfg.quotes_total(),
                   "parents_target": cfg.parents_total(),
                   "seed": cfg.seed, "start_date": cfg.start_date.isoformat(),
                   "bars_1s": cfg.bars_1s},
        "counts": counts,
        "splits": uni.splits, "dividends": uni.dividends,
        "base_px": uni.base_px,
        "trading_days": [d.isoformat() for d in uni.trading_days],
    }
    with open(os.path.join(out_dir, "meta.json"), "w") as f:
        json.dump(meta, f, indent=1)
    return meta


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--symbols", type=int, default=100)
    p.add_argument("--days", type=int, default=20)
    p.add_argument("--trades", type=int, default=1_000_000)
    p.add_argument("--quotes", type=int, default=None)
    p.add_argument("--orders-parents", type=int, default=None)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--start-date", default="2026-03-02")
    p.add_argument("--no-bars1s", action="store_true")
    a = p.parse_args()
    cfg = GenConfig(symbols=a.symbols, days=a.days, trades=a.trades,
                    quotes=a.quotes, orders_parents=a.orders_parents,
                    seed=a.seed, start_date=dt.date.fromisoformat(a.start_date),
                    bars_1s=not a.no_bars1s and a.trades <= 20_000_000)
    meta = write_csvs(cfg, a.out_dir)
    print(json.dumps(meta["counts"], indent=1))


if __name__ == "__main__":
    main()
