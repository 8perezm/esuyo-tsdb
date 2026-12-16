"""Independent oracle primitives (pandas/numpy) for the finance catalogue.

Every expected result in the catalogue is computed here from the generated
CSV/frames with pandas -- never by translating the SQL under test. The
runner loads the small-scale frames once into a Ctx and each catalogue
entry's oracle callable maps Ctx -> expected rows (list of tuples).
"""
from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal

import numpy as np
import pandas as pd


class Ctx:
    def __init__(self, frames: dict[str, pd.DataFrame], meta: dict | None = None):
        self.f = frames
        cal = self.f.get("calendar")
        if cal is not None and len(cal) and cal["is_open"].dtype != bool:
            cal = cal.copy()
            cal["is_open"] = cal["is_open"].astype(str).str.lower().isin(
                ["true", "t", "1"])
            self.f["calendar"] = cal
        self.meta = meta or {}
        t = self.t("trades")
        counts = t.groupby("sym").size() if len(t) else pd.Series(dtype=int)
        self.top_sym = counts.idxmax() if len(counts) else "AAPL"
        ordered = counts.sort_values(ascending=False).index.tolist()
        self.sym2 = ordered[1] if len(ordered) > 1 else self.top_sym
        self.symbols_sorted = sorted(frames.get("symbols", pd.DataFrame())
                                     .get("sym", pd.Series(dtype=str)).tolist())
        if self.symbols_sorted:
            self.sym0 = self.symbols_sorted[0]

    def t(self, name: str) -> pd.DataFrame:
        return self.f[name]

    def trades_sorted(self) -> pd.DataFrame:
        return self.t("trades").sort_values(["ts", "sym"], kind="mergesort")

    def day_floor(self, df: pd.DataFrame) -> pd.DataFrame:
        out = df.copy()
        out["day"] = out["ts"].dt.floor("1d")
        return out


def norm(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, dt.datetime) and v.tzinfo is not None:
        return v.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return v


def rows(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    return [tuple(norm(v) for v in row)
            for row in df[cols].itertuples(index=False, name=None)]


def is_close(exp, act) -> bool:
    if isinstance(exp, int) and not isinstance(exp, bool):
        return act is not None and not isinstance(act, bool) \
            and float(act) == float(exp)
    if isinstance(exp, float):
        if act is None:
            return False
        a = float(act)
        return abs(a - exp) <= 1e-9 + 1e-6 * max(1.0, abs(exp))
    return exp == act


def compare(expected: list[tuple], actual: list[tuple]) -> tuple[bool, str]:
    if len(expected) != len(actual):
        return False, f"rowcount expected {len(expected)} got {len(actual)}"
    for i, (e, a) in enumerate(zip(expected, actual)):
        if not isinstance(e, (tuple, list)):
            e = (e,)
        if not isinstance(a, (tuple, list)):
            a = (a,)
        if len(e) != len(a):
            return False, f"row {i}: width expected {len(e)} got {len(a)}"
        for j, (ev, av) in enumerate(zip(e, a)):
            avn = norm(av)
            if not is_close(ev, avn):
                return False, (f"row {i} col {j}: expected {ev!r} "
                               f"got {avn!r} (e={e} a={a})")
    return True, ""


# ---------------------------------------------------------------- primitives

def group_agg(df: pd.DataFrame, keys: list[str], spec: dict,
              order: list[str] | None = None) -> pd.DataFrame:
    """spec: out_col -> (src_col, pandas_agg) or ('vwap',(px,qty)) etc.
    Supported agg strings: count,sum,avg,min,max,first,last,std,var_pop,
    var_samp,median,nunique, and computed 'vwap','wavg','wsum','spread'."""
    if df.empty:
        cols = keys + list(spec.keys())
        return pd.DataFrame(columns=cols)
    g = df.groupby(keys, sort=True, dropna=False)
    data: dict[str, object] = {}
    for out, s in spec.items():
        if s == "vwap":
            data[out] = (g["px"] * g["qty"]).sum() if False else None
        elif isinstance(s, tuple) and s[0] in ("vwap2", "wavg", "wsum"):
            continue
        elif s == "count_star":
            data[out] = g.size()
        else:
            col, fn = s
            if fn == "count":
                data[out] = g[col].count()
            elif fn == "std":
                data[out] = g[col].std(ddof=1)
            elif fn == "var_pop":
                data[out] = g[col].var(ddof=0)
            elif fn == "var_samp":
                data[out] = g[col].var(ddof=1)
            elif fn == "nunique":
                data[out] = g[col].nunique()
            else:
                data[out] = g[col].agg(fn)
    for out, s in spec.items():
        if isinstance(s, tuple) and s[0] == "vwap2":
            _, pxc, qc = s
            data[out] = (df.assign(_pv=df[pxc] * df[qc])
                         .groupby(keys, sort=True, dropna=False)["_pv"].sum()
                         / g[qc].sum())
        elif isinstance(s, tuple) and s[0] == "wavg":
            _, wc, vc = s
            data[out] = (df.assign(_wv=df[wc] * df[vc])
                         .groupby(keys, sort=True, dropna=False)["_wv"].sum()
                         / g[wc].sum())
        elif isinstance(s, tuple) and s[0] == "wsum":
            _, wc, vc = s
            data[out] = (df.assign(_wv=df[wc] * df[vc])
                         .groupby(keys, sort=True, dropna=False)["_wv"].sum())
    out = pd.DataFrame(data).reset_index()
    if order:
        out = out.sort_values(order, kind="mergesort").reset_index(drop=True)
    return out


def bars(df: pd.DataFrame, rule: str, keys=("sym",)) -> pd.DataFrame:
    """OHLCV+vwap bars; bucket first (epoch floor). Returns sorted by
    (bucket, key...) with ts = bucket like SAMPLE BY output."""
    if df.empty:
        return pd.DataFrame(columns=["ts", *keys, "open", "high", "low",
                                     "close", "volume", "vwap", "avg", "n"])
    d = df.copy()
    d["bucket"] = d["ts"].dt.floor(rule)
    d["pv"] = d["px"] * d["qty"]
    g = d.groupby(["bucket", *keys], sort=True)
    out = pd.DataFrame({
        "open": g["px"].first(), "high": g["px"].max(), "low": g["px"].min(),
        "close": g["px"].last(), "volume": g["qty"].sum(), "n": g.size(),
        "avg": g["px"].mean(),
        "vwap": g["pv"].sum() / g["qty"].sum(),
    }).reset_index().rename(columns={"bucket": "ts"})
    return out.sort_values(["ts", *keys], kind="mergesort").reset_index(drop=True)


def fill_bars(bar_df: pd.DataFrame, keys: tuple[str, ...], rule: str,
              mode: str) -> pd.DataFrame:
    """FILL semantics per README: between each key's first and last observed
    bucket. mode NULL|PREV|LINEAR|const handled by caller for const."""
    if bar_df.empty:
        return bar_df
    parts = []
    all_buckets = pd.date_range(bar_df["ts"].min(), bar_df["ts"].max(),
                                freq=rule)
    for key_vals, g in bar_df.groupby(list(keys), sort=True):
        if not isinstance(key_vals, tuple):
            key_vals = (key_vals,)
        lo, hi = g["ts"].min(), g["ts"].max()
        grid = pd.DataFrame({"ts": all_buckets[
            (all_buckets >= lo) & (all_buckets <= hi)]})
        for j, k in enumerate(keys):
            grid[k] = key_vals[j]
        m = grid.merge(g, on=["ts", *keys], how="left", indicator=True)
        obs = m["_merge"] == "both"
        for c in ["open", "high", "low", "close", "vwap", "avg"]:
            if mode == "PREV":
                m[c] = m[c].ffill()
            elif mode == "LINEAR":
                # interpolate over bucket index between non-null endpoints;
                # ends held constant (pandas limit_direction both)
                m[c] = m[c].interpolate(limit_direction="both")
            else:  # NULL
                pass
        if mode == "NULL":
            m["volume"] = m["volume"].fillna(0)
            m["n"] = m["n"].fillna(0)
        elif mode == "LINEAR":
            m["volume"] = m["volume"].interpolate(limit_direction="both")
            m["n"] = m["n"].interpolate(limit_direction="both")
        else:  # PREV
            m["volume"] = m["volume"].ffill()
            m["n"] = m["n"].ffill()
        parts.append(m.drop(columns=["_merge"]))
    out = pd.concat(parts, ignore_index=True)
    return out.sort_values(["ts", *keys], kind="mergesort").reset_index(drop=True)


def asof(left: pd.DataFrame, right: pd.DataFrame, by: str = "sym",
         tol: pd.Timedelta | None = None) -> pd.DataFrame:
    """Last right row at-or-before each left row (merge_asof backward)."""
    l = left.sort_values(["ts", by], kind="mergesort").reset_index(drop=True)
    r = right.sort_values(["ts", by], kind="mergesort").reset_index(drop=True)
    return pd.merge_asof(l, r, on="ts", by=by, direction="backward",
                         tolerance=tol, suffixes=("", "_r"))


def latest_on(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    d = df.sort_values(["ts", *keys], kind="mergesort")
    return (d.groupby(keys, sort=True, as_index=False).tail(1)
            .sort_values(keys, kind="mergesort").reset_index(drop=True))


def pct_disc(vals: np.ndarray, p: float):
    s = np.sort(np.asarray(vals, dtype=float))
    if len(s) == 0:
        return None
    k = int(math.ceil(p * len(s)))
    return float(s[max(0, min(k - 1, len(s) - 1))])


def rolling_per_sym(df: pd.DataFrame, sym: str, col: str, n: int,
                    fn: str) -> pd.Series:
    s = (df[df["sym"] == sym].sort_values("ts", kind="mergesort")[col]
         .reset_index(drop=True))
    if fn == "mavg":
        return s.rolling(n, min_periods=1).mean()
    if fn == "msum":
        return s.rolling(n, min_periods=1).sum()
    if fn == "mcount":
        return s.rolling(n, min_periods=1).count()
    if fn == "mmin":
        return s.rolling(n, min_periods=1).min()
    if fn == "mmax":
        return s.rolling(n, min_periods=1).max()
    if fn == "mdev":
        return s.rolling(n, min_periods=1).std(ddof=1)
    raise ValueError(fn)


def ema_series(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(span=n, adjust=False).mean()
