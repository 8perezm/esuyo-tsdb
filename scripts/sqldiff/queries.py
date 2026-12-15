"""Random query templates and their independent expected results.

Each template is a function ``f(ds, rng) -> Query`` where ``ds`` is the
in-memory dataset (see generate.py) and ``rng`` is a deterministic RNG.
``Query.sql`` is the SQL sent to the engine; ``Query.rows`` is the expected
result computed purely in Python (the independent reference)."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_HALF_UP, localcontext
from typing import Any, Callable

from . import oracle as O

INTERVALS = [
    ("5m", 300 * O.NS_SEC),
    ("15m", 900 * O.NS_SEC),
    ("30m", 1800 * O.NS_SEC),
    ("1h", 3600 * O.NS_SEC),
    ("2h", 7200 * O.NS_SEC),
    ("1d", O.NS_DAY),
    ("1w", 7 * O.NS_DAY),
]


@dataclass
class Query:
    name: str
    sql: str
    rows: list[list[Any]]
    unordered: bool = False
    # DML templates optionally mutate the dataset; reference application is
    # done by the template itself on a copied dataset.
    kind: str = "read"


def _filtered(ds, pred) -> list[dict]:
    if pred is None:
        return list(ds["t"])
    fn = O.predicate_sql_to_fn(pred)
    return [r for r in ds["t"] if fn(r) is True]


def _where(pred) -> str:
    return "" if pred is None else f" WHERE {O.predicate_sql(pred)}"


def _row_out(r: dict, cols: list[str]) -> list[Any]:
    return [r[c] for c in cols]


# ---------------------------------------------------------------------------
# WHERE / ORDER BY / LIMIT
# ---------------------------------------------------------------------------

def q_where_order(ds, rng):
    pred = rng.choice([
        None,
        ("col_cmp", "f", ">", 15.0),
        ("and", [("col_eq", "sym", "AAA"), ("col_cmp", "l", ">=", 3)]),
        ("or", [("col_eq", "sym", "BBB"), ("col_cmp", "f", ">", 100.0)]),
        ("and", [("is_null", "f"), ("col_cmp", "ts", ">=", O.TS(O.day_start(1)))]),
        ("and", [("is_not_null", "sym"), ("col_cmp", "l", ">=", 5)]),
        ("not", ("col_cmp", "f", ">", 20.0)),
        ("and", [("is_null", "sym"), ("is_null", "l")]),
        ("and", [("is_not_null", "f"), ("col_cmp", "i", ">=", 2)]),
        ("between", "f", 15.0, 120.0),
        ("in", "sym", ["AAA", "CCC"]),
    ])
    rows = _filtered(ds, pred)
    cols = ["ts", "sym", "f", "l", "id"]
    rows = sorted(rows, key=lambda r: (O._SortKey(r["ts"], False),
                                       O._SortKey(r["sym"], False), r["id"]))
    expected = [_row_out(r, cols) for r in rows]
    sql = (f"SELECT ts, sym, f, l, id FROM t{_where(pred)} "
           f"ORDER BY ts, sym, id")
    return Query("where_order", sql, expected)


_ORDER_SPECS = [
    ("ts DESC, id DESC", [("ts", True), ("id", True)]),
    ("f DESC, id", [("f", True), ("id", False)]),
    ("sym DESC, ts, id", [("sym", True), ("ts", False), ("id", False)]),
    ("f, id", [("f", False), ("id", False)]),
    ("l DESC, ts, id", [("l", True), ("ts", False), ("id", False)]),
]


def q_order_limit(ds, rng):
    label, spec = rng.choice(_ORDER_SPECS)
    k = rng.randrange(0, 9)
    off = rng.randrange(0, 4)
    rows = list(ds["t"])
    O.cmp_rows(rows, [(c, desc) for c, desc in spec])
    expected = [_row_out(r, ["ts", "sym", "f", "l", "id"])
                for r in rows[off:off + k]]
    sql = (f"SELECT ts, sym, f, l, id FROM t ORDER BY {label} "
           f"LIMIT {k} OFFSET {off}")
    return Query("order_limit_" + label.replace(" ", "_").replace(",", ""),
                 sql, expected)


def col_idx(c: str) -> int:
    return O.COLUMNS.index(c)


# ---------------------------------------------------------------------------
# GROUP BY / HAVING / aggregates
# ---------------------------------------------------------------------------

_AGGS = [
    ("count(*)", lambda rows: len(rows)),
    ("count(f)", lambda rows: O.agg_value("count", "f", [r["f"] for r in rows])),
    ("count(l)", lambda rows: O.agg_value("count", "l", [r["l"] for r in rows])),
    ("sum(l)", lambda rows: O.agg_value("sum", "l", [r["l"] for r in rows])),
    ("sum(f)", lambda rows: O.agg_value("sum", "f", [r["f"] for r in rows])),
    ("avg(f)", lambda rows: O.agg_value("avg", "f", [r["f"] for r in rows])),
    ("avg(l)", lambda rows: O.agg_value("avg", "l", [r["l"] for r in rows])),
    ("min(f)", lambda rows: O.agg_value("min", "f", [r["f"] for r in rows])),
    ("max(f)", lambda rows: O.agg_value("max", "f", [r["f"] for r in rows])),
    ("min(l)", lambda rows: O.agg_value("min", "l", [r["l"] for r in rows])),
    ("max(l)", lambda rows: O.agg_value("max", "l", [r["l"] for r in rows])),
    ("sum(n)", lambda rows: O.agg_value("sum", "n", [r["n"] for r in rows])),
]


def q_groupby(ds, rng):
    pred = rng.choice([None,
                       ("col_eq", "sym", "AAA"),
                       ("col_cmp", "f", ">", 15.0),
                       ("between", "ts", O.TS(O.day_start(0)), O.TS(O.day_start(2))),
                       ("in", "sym", ["AAA", "CCC"])])
    having = rng.random() < 0.35
    aggs = rng.sample(_AGGS, 5)
    rows = _filtered(ds, pred)
    groups: dict[Any, list[dict]] = {}
    for r in rows:
        groups.setdefault(r["sym"], []).append(r)
    expected = []
    for sym in sorted(groups, key=lambda s: O._SortKey(s, False)):
        g = groups[sym]
        if having and len(g) <= 2:
            continue
        expected.append([sym] + [fn(g) for _, fn in aggs])
    having_sql = " HAVING count(*) > 2" if having else ""
    sql = (f"SELECT sym, {', '.join(e for e, _ in aggs)} FROM t"
           f"{_where(pred)} GROUP BY sym{having_sql} ORDER BY sym")
    return Query("groupby", sql, expected)


def q_global_agg(ds, rng):
    pred = rng.choice([
        ("col_eq", "sym", "ZZZ"),
        ("col_cmp", "f", ">", 9999.0),
        ("between", "ts", O.TS(O.day_start(2)), O.TS(O.day_start(3) - 1)),
        ("true",),
    ])
    aggs = rng.sample(_AGGS, 6)
    rows = _filtered(ds, pred)
    expected = [[fn(rows) for _, fn in aggs]]
    sql = f"SELECT {', '.join(e for e, _ in aggs)} FROM t{_where(pred)}"
    return Query("global_agg", sql, expected)


# ---------------------------------------------------------------------------
# SAMPLE BY (with and without FILL)
# ---------------------------------------------------------------------------

def _bucket(ts: int, interval: int, anchor: int | None) -> int:
    a = anchor if anchor is not None else 0
    return a + (ts - a) // interval * interval


def _sample_groups(rows, interval, align_first, keys):
    anchors: dict[tuple, int] = {}
    if align_first:
        for r in rows:
            key = tuple(r[c] for c in keys)
            anchors[key] = min(anchors.get(key, r["ts"]), r["ts"])
    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        key = tuple(r[c] for c in keys)
        b = _bucket(r["ts"], interval, anchors.get(key))
        groups.setdefault((b, key), []).append(r)
    out = []
    for (b, key), grows in groups.items():
        out.append((b, key, [fn(grows) for _, fn in _SAMPLE_AGGS]))
    out.sort(key=lambda x: (x[0], tuple(O._SortKey(v, False) for v in x[1])))
    return out


_SAMPLE_AGGS = [
    ("count(*)", lambda rows: len(rows)),
    ("count(f)", lambda rows: O.agg_value("count", "f", [r["f"] for r in rows])),
    ("sum(l)", lambda rows: O.agg_value("sum", "l", [r["l"] for r in rows])),
    ("avg(f)", lambda rows: O.agg_value("avg", "f", [r["f"] for r in rows])),
    ("min(f)", lambda rows: O.agg_value("min", "f", [r["f"] for r in rows])),
    ("max(f)", lambda rows: O.agg_value("max", "f", [r["f"] for r in rows])),
]
_SAMPLE_SQL = ", ".join(e for e, _ in _SAMPLE_AGGS)


def q_sample(ds, rng):
    label, interval = rng.choice(INTERVALS)
    keys = rng.choice([[], ["sym"], ["sym"], ["l"], ["sym", "l"]])
    pred = rng.choice([None,
                       ("between", "ts", O.TS(O.day_start(0)), O.TS(O.day_start(2))),
                       ("in", "sym", ["AAA", "CCC"]),
                       ("col_cmp", "f", ">", 15.0),
                       ("col_eq", "sym", "ZZZ")])
    align = rng.random() < 0.25 and keys in ([], ["sym"])
    rows = _filtered(ds, pred)
    groups = _sample_groups(rows, interval, align, keys)
    order_variant = rng.randrange(4)
    expected = []
    for b, key, vals in groups:
        expected.append([O.TS(b)] + list(key) + vals)
    if order_variant == 2:
        nkeys = len(keys)
        expected.sort(key=lambda r: (O._SortKey(r[0], True),
                                     [O._SortKey(v, False) for v in r[1:1 + nkeys]]))
    key_sql = "".join(f"{k}, " for k in keys)
    order_sql = {0: " ORDER BY ts" + "".join(f", {k}" for k in keys),
                 1: "",
                 2: " ORDER BY ts DESC" + "".join(f", {k}" for k in keys),
                 3: " ORDER BY ts" + "".join(f", {k}" for k in keys)}[order_variant]
    limit_sql = ""
    if order_variant == 1 and rng.random() < 0.5:
        expected = expected[:3]
        limit_sql = " LIMIT 3"
    align_sql = " ALIGN TO FIRST OBSERVATION" if align else ""
    sql = (f"SELECT ts, {key_sql}{_SAMPLE_SQL} FROM t{_where(pred)} "
           f"SAMPLE BY {label}{align_sql}{order_sql}{limit_sql}")
    return Query(f"sample_{label}", sql, expected)


# --- FILL -------------------------------------------------------------------

def _fill_null(prev, next_, s, total):
    out = []
    for i, v in enumerate(prev):
        out.append(0 if i in (0, 1) else None)  # count(*), count(f) -> 0
    return out


def _fill_const(prev, k):
    out = []
    for v in prev:
        if isinstance(v, Decimal):
            out.append(Decimal(k))
        elif isinstance(v, float):
            out.append(float(k))
        else:
            out.append(int(k))
    return out


def _round_ratio_half_away(num: int, den: int) -> int:
    """Round num/den to nearest integer, halves away from zero (i128 path)."""
    q = abs(num) // den
    if 2 * (abs(num) % den) >= den:
        q += 1
    return q if num >= 0 else -q


def _interp(prev_v, next_v, s, total):
    """Mirror exec.rs `interp_decimal_fill`: anchor + rounded *adjustment*.
    Rounding the adjustment (rather than the final value) matters on .5 ties
    when the anchor coefficient is odd."""
    if prev_v is None or next_v is None:
        return prev_v
    if isinstance(prev_v, bool):
        return prev_v
    if isinstance(prev_v, int):
        a, b = int(prev_v), int(next_v)
        return a + _round_ratio_half_away((b - a) * s, total)
    if isinstance(prev_v, Decimal):
        with localcontext() as ctx:
            ctx.prec = 80
            exp = min(prev_v.as_tuple().exponent, next_v.as_tuple().exponent, 0)
            quant = Decimal(1).scaleb(exp)
            ai = Decimal(prev_v).quantize(quant)
            bi = Decimal(next_v).quantize(quant)
            delta = ((bi - ai) * Decimal(s) / Decimal(total)).quantize(
                quant, rounding=ROUND_HALF_UP)
            return ai + delta
    a, b = float(prev_v), float(next_v)
    return a + (b - a) * s / total


def _fill_linear(anchors, prev, bucket, interval):
    out = []
    for j, pv in enumerate(prev):
        col = anchors[j]
        pa = [x for x in col if x[0] < bucket]
        na = [x for x in col if x[0] > bucket]
        if pa and na:
            out.append(_interp(pa[-1][1], na[0][1],
                               (bucket - pa[-1][0]) // interval,
                               (na[0][0] - pa[-1][0]) // interval))
        elif pa:
            out.append(pa[-1][1])
        elif na:
            out.append(na[0][1])
        else:
            out.append(pv)
    return out


_FILL_SQL = {
    "null": "FILL(NULL)",
    "prev": "FILL(PREV)",
    "linear": "FILL(LINEAR)",
    "const": "FILL(0)",
}


def q_sample_fill(ds, rng):
    label, interval = rng.choice(INTERVALS[1:])
    kind = rng.choice(["null", "prev", "linear", "const"])
    with_sym = rng.random() < 0.75
    align = rng.random() < 0.4
    pred = rng.choice([None,
                       ("between", "ts", O.TS(O.day_start(0)), O.TS(O.day_start(2))),
                       ("col_cmp", "ts", ">=", O.TS(O.day_start(0)))])
    keys = ["sym"] if with_sym else []
    rows = _filtered(ds, pred)
    groups = _sample_groups(rows, interval, align, keys)
    per_key: dict[tuple, list[tuple[int, list]]] = {}
    for b, key, vals in groups:
        per_key.setdefault(key, []).append((b, vals))
    expected = []
    for key, grows in per_key.items():
        grows.sort(key=lambda x: x[0])
        nagg = len(grows[0][1])
        anchors = []
        for j in range(nagg):
            anchors.append([(b, vals[j]) for b, vals in grows
                            if isinstance(vals[j], (int, float, Decimal))
                            and not isinstance(vals[j], bool)])
        for i, (b, vals) in enumerate(grows):
            if i > 0:
                pb, prev = grows[i - 1]
                nb, next_ = grows[i]
                total = (nb - pb) // interval
                for s in range(1, total):
                    bucket = pb + s * interval
                    if kind == "linear":
                        vals_filled = _fill_linear(anchors, prev, bucket, interval)
                    elif kind == "null":
                        vals_filled = _fill_null(prev, next_, s, total)
                    elif kind == "const":
                        vals_filled = _fill_const(prev, 0)
                    else:
                        vals_filled = list(prev)
                    expected.append([O.TS(bucket)] + list(key) + vals_filled)
            expected.append([O.TS(b)] + list(key) + vals)
    expected.sort(key=lambda r: (r[0], tuple(O._SortKey(v, False)
                                             for v in r[1:1 + len(keys)])))
    key_sql = "sym, " if with_sym else ""
    align_sql = " ALIGN TO FIRST OBSERVATION" if align else ""
    sql = (f"SELECT ts, {key_sql}{_SAMPLE_SQL} FROM t{_where(pred)} "
           f"SAMPLE BY {label} {_FILL_SQL[kind]}{align_sql} "
           f"ORDER BY ts{', sym' if with_sym else ''}")
    return Query(f"sample_fill_{label}_{kind}", sql, expected)


# ---------------------------------------------------------------------------
# LATEST ON
# ---------------------------------------------------------------------------

def q_latest(ds, rng):
    by_l = rng.random() < 0.35
    pred = rng.choice([None,
                       ("col_cmp", "l", ">=", 3),
                       ("col_cmp", "ts", "<", O.TS(O.day_start(2))),
                       ("col_cmp", "f", ">", 20.0)])
    rows = _filtered(ds, pred)
    keys = ["sym", "l"] if by_l else ["sym"]
    best: dict[tuple, dict] = {}
    for r in rows:
        key = tuple(r[c] for c in keys)
        cur = best.get(key)
        if cur is None or (r["ts"], r["id"]) > (cur["ts"], cur["id"]):
            best[key] = r
    expected = []
    for key in sorted(best, key=lambda k: tuple(O._SortKey(v, False) for v in k)):
        r = best[key]
        expected.append([r["sym"], O.TS(r["ts"]), r["f"], r["l"], r["id"]])
    part = "PARTITION BY sym, l" if by_l else "PARTITION BY sym"
    order = "sym, l" if by_l else "sym"
    where = "" if pred is None else f" WHERE {O.predicate_sql(pred)}"
    sql = (f"SELECT sym, ts, f, l, id FROM t LATEST ON ts {part}{where} "
           f"ORDER BY {order}")
    return Query("latest_on", sql, expected)


# ---------------------------------------------------------------------------
# ASOF / LT JOIN
# ---------------------------------------------------------------------------

def _asof_match(left, quotes, strict, tol):
    best = None
    for q in quotes:
        if left["sym"] is None or q["sym"] is None or left["sym"] != q["sym"]:
            continue
        ok = q["ts"] < left["ts"] if strict else q["ts"] <= left["ts"]
        if not ok:
            continue
        if tol is not None and left["ts"] - q["ts"] > tol:
            continue
        if best is None or (q["ts"], q["id"]) > (best["ts"], best["id"]):
            best = q
    return best


def q_asof(ds, rng):
    variant = rng.randrange(5)
    tol = {0: None, 1: 60 * O.NS_SEC, 2: None,
           3: 0, 4: 900 * O.NS_SEC}[variant]
    strict = variant == 2
    cross = rng.random() < 0.2 and not strict
    agg_only = rng.random() < 0.25
    quotes = ds["q"]
    pairs = [(l, _asof_match(l, quotes, strict, tol) if not cross else
              max((q for q in quotes
                   if (q["ts"] < l["ts"] if strict else q["ts"] <= l["ts"])
                   and (tol is None or l["ts"] - q["ts"] <= tol)),
                  key=lambda q: (q["ts"], q["id"]), default=None))
             for l in ds["t"]]
    if agg_only:
        n = len(pairs)
        cnt_px = sum(1 for _, q in pairs if q is not None and q["px"] is not None)
        # SUM is NULL only when there are no non-NULL inputs; a sum of 0.0
        # is 0.0, never NULL (`x or None` would wrongly turn 0.0 into NULL).
        px_vals = [q["px"] for _, q in pairs if q is not None and q["px"] is not None]
        sum_px = O.agg_value("sum", "px", px_vals)
        diffs = [l["f"] - q["px"] for l, q in pairs
                 if q is not None and q["px"] is not None and l["f"] is not None]
        avg_diff = sum(diffs) / len(diffs) if diffs else None
        expected = [[n, cnt_px, sum_px, avg_diff]]
        join = "LT JOIN" if strict else "ASOF JOIN"
        tol_sql = _tol_sql(tol)
        cond = "t.sym = q.sym" if not cross else "q.ts <= t.ts"
        sql = (f"SELECT count(*), count(q.px), sum(q.px), avg(t.f - q.px) "
               f"FROM t {join} q ON ({cond}){tol_sql}")
        return Query("asof_agg", sql, expected)
    expected = []
    for l, q in pairs:
        expected.append([O.TS(l["ts"]), l["sym"], l["f"],
                         None if q is None else q["px"],
                         None if q is None else q["id"], l["id"]])
    expected.sort(key=lambda r: (O._SortKey(r[0], False),
                                 O._SortKey(r[1], False), r[5]))
    for r in expected:
        del r[5]
    join = "LT JOIN" if strict else "ASOF JOIN"
    tol_sql = _tol_sql(tol)
    cond = "t.sym = q.sym" if not cross else "q.ts <= t.ts"
    sql = (f"SELECT t.ts, t.sym, t.f, q.px, q.id FROM t {join} q ON ({cond})"
           f"{tol_sql} ORDER BY t.ts, t.sym")
    return Query("lt_join" if strict else "asof_join", sql, expected)


def _tol_sql(tol):
    if tol is None:
        return ""
    m = {0: "0s", 60 * O.NS_SEC: "1m", 300 * O.NS_SEC: "5m",
         900 * O.NS_SEC: "15m", 3600 * O.NS_SEC: "1h"}
    return f" TOLERANCE {m.get(tol, '1h')}"


# ---------------------------------------------------------------------------
# Window functions (ROW_NUMBER / RANK / DENSE_RANK / LAG / LEAD / moving)
# ---------------------------------------------------------------------------

_WIN_FUNCS = ["sum", "avg", "count", "min", "max", "first_value", "last_value"]
_WIN_COLS = {"sum": "f", "avg": "f", "count": "f", "min": "f", "max": "f",
             "first_value": "f", "last_value": "f"}
# (label, lower bound, upper bound); bounds are (kind, n) tuples where
# kind in U (unbounded), P (n preceding), C (current), F (n following).
_WIN_FRAMES = [
    ("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", ("U", 0), ("C", 0)),
    ("ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING", ("P", 2), ("P", 1)),
    ("ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", ("P", 1), ("F", 1)),
    ("ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", ("C", 0), ("U", 0)),
    ("ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", ("U", 0), ("U", 0)),
    ("ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING", ("P", 3), ("F", 2)),
]


def _bound_index(b, i: int, n: int, is_lower: bool) -> int:
    kind, k = b
    if kind == "U":
        return 0 if is_lower else n - 1
    if kind == "P":
        return i - k
    if kind == "C":
        return i
    if kind == "F":
        return i + k
    raise ValueError(b)


def _win_kind(fn: str) -> str:
    if fn == "first_value":
        return "first"
    if fn == "last_value":
        return "last"
    return fn


def _window_compute(rows, part_keys, order_spec, lo, hi, fn, col):
    parts: dict[tuple, list[dict]] = {}
    for r in rows:
        key = tuple(r[c] for c in part_keys)
        parts.setdefault(key, []).append(r)
    out: dict[int, Any] = {}
    for grows in parts.values():
        grows.sort(key=lambda r: tuple(O._SortKey(r[c], d) for c, d in order_spec))
        n = len(grows)
        for i, r in enumerate(grows):
            raw_start = _bound_index(lo, i, n, True)
            raw_end = _bound_index(hi, i, n, False)
            if raw_start > raw_end or raw_end < 0 or raw_start >= n:
                frame = []
            else:
                start = max(0, raw_start)
                end = min(n - 1, raw_end)
                frame = grows[start:end + 1]
            out[r["id"]] = O.agg_value(_win_kind(fn), col,
                                       [x[col] for x in frame])
    return out


def q_window_rows(ds, rng):
    lo_label, lo, hi = rng.choice(_WIN_FRAMES)
    fn1 = rng.choice(_WIN_FUNCS)
    fn2 = rng.choice([f for f in _WIN_FUNCS if f != fn1])
    order_spec = rng.choice([
        [("ts", False), ("id", False)],
        [("ts", True), ("id", True)],
        [("f", False), ("id", False)],
        [("f", True), ("id", False)],
    ])
    order_sql = ", ".join(f"{c}{' DESC' if d else ''}" for c, d in order_spec)
    pred = rng.choice([None, ("in", "sym", ["AAA", "BBB"]),
                       ("col_cmp", "f", ">", 15.0)])
    rows = _filtered(ds, pred)
    part1 = rng.choice([[], ["sym"], ["l"], ["sym", "l"]])
    part2 = rng.choice([[], ["sym"], ["l"], ["sym", "l"]])
    w1 = _window_compute(rows, part1, order_spec, lo, hi, fn1, "f")
    w2 = _window_compute(rows, part2, order_spec, lo, hi, fn2, "f")
    expected = []
    for r in rows:
        expected.append([r["sym"], r["id"], O.TS(r["ts"]), r["f"],
                         w1[r["id"]], w2[r["id"]]])
    expected.sort(key=lambda r: (O._SortKey(r[0], False), O._SortKey(r[2], False), r[1]))

    def part_sql(keys):
        return (("PARTITION BY " + ", ".join(keys) + " ") if keys else "")

    sql = (f"SELECT sym, id, ts, f, {fn1}(f) OVER ({part_sql(part1)}ORDER BY {order_sql} "
           f"{lo_label}) AS w1, {fn2}(f) OVER ({part_sql(part2)}ORDER BY {order_sql} "
           f"{lo_label}) AS w2 FROM t{_where(pred)} ORDER BY sym, ts, id")
    return Query("window_rows", sql, expected)


def q_window_rank(ds, rng):
    variant = rng.randrange(4)
    desc = rng.random() < 0.35
    order = "ts DESC" if desc else "ts"
    rows = list(ds["t"])
    parts: dict[Any, list[dict]] = {}
    for r in rows:
        parts.setdefault(r["sym"], []).append(r)
    computed: dict[int, tuple] = {}
    for grows in parts.values():
        grows.sort(key=lambda r: (O._SortKey(r["ts"], desc), r["id"]))
        if variant == 0:
            prev, rank, dense = None, 0, 0
            for i, r in enumerate(grows):
                if prev is None or r["ts"] != prev:
                    dense += 1
                    rank = i + 1
                    prev = r["ts"]
                computed[r["id"]] = (i + 1, dense)
        elif variant == 1:
            i = 0
            while i < len(grows):
                j = i
                while j + 1 < len(grows) and grows[j + 1]["ts"] == grows[i]["ts"]:
                    j += 1
                frame = grows[:j + 1]
                sv = O.agg_value("sum", "f", [x["f"] for x in frame])
                av = O.agg_value("avg", "f", [x["f"] for x in frame])
                for r in grows[i:j + 1]:
                    computed[r["id"]] = (sv, av)
                i = j + 1
        elif variant == 3:
            for r in grows:
                computed[r["id"]] = (r["f"], r["f"])
        else:
            for i, r in enumerate(grows):
                lag = grows[i - 1]["f"] if i > 0 else None
                lead = grows[i + 2]["f"] if i + 2 < len(grows) else -1.0
                computed[r["id"]] = (lag, lead)
    label_and_sql = {
        0: ("window_rank", f"row_number() OVER (PARTITION BY sym ORDER BY {order})",
            f"dense_rank() OVER (PARTITION BY sym ORDER BY {order})"),
        1: ("window_default_frame", f"sum(f) OVER (PARTITION BY sym ORDER BY {order})",
            f"avg(f) OVER (PARTITION BY sym ORDER BY {order})"),
        3: ("window_lag_lead_zero", f"lag(f, 0) OVER (PARTITION BY sym ORDER BY {order})",
            f"lead(f, 0) OVER (PARTITION BY sym ORDER BY {order})"),
        2: ("window_lag_lead", f"lag(f) OVER (PARTITION BY sym ORDER BY {order})",
            f"lead(f, 2, -1.0) OVER (PARTITION BY sym ORDER BY {order})"),
    }
    name, e1, e2 = label_and_sql[variant]
    expected = [[r["sym"], r["id"]] + list(computed[r["id"]]) for r in rows]
    expected.sort(key=lambda r: (O._SortKey(r[0], False), r[1]))
    sql = (f"SELECT sym, id, {e1} AS a, {e2} AS b FROM t "
           f"ORDER BY sym, id")
    return Query(name, sql, expected)


# ---------------------------------------------------------------------------
# WINDOW JOIN
# ---------------------------------------------------------------------------

def q_window_join(ds, rng):
    before, after = rng.choice([(60 * O.NS_SEC, 60 * O.NS_SEC),
                                (5 * 60 * O.NS_SEC, 0),
                                (0, 15 * O.NS_SEC),
                                (30 * O.NS_SEC, 30 * O.NS_SEC)])
    wj1 = rng.random() < 0.5
    with_on = rng.random() < 0.8
    quotes = ds["q"]
    expected = []
    for l in ds["t"]:
        lo, hi = l["ts"] - before, l["ts"] + after
        inside = [q for q in quotes
                  if lo <= q["ts"] <= hi
                  and (not with_on or (q["sym"] is not None and l["sym"] is not None
                                       and q["sym"] == l["sym"]))]
        if wj1:
            window = inside
        else:
            pred = [q for q in quotes if q["ts"] < lo
                    and (not with_on or (q["sym"] is not None and l["sym"] is not None
                                         and q["sym"] == l["sym"]))]
            if pred:
                best_ts = max(q["ts"] for q in pred)
                pv = max((q for q in pred if q["ts"] == best_ts),
                         key=lambda q: q["id"])
                window = [pv] + inside
            else:
                window = inside
        cnt = len(window)
        pxvals = [q["px"] for q in window]
        avg = O.agg_value("avg", "px", pxvals)
        expected.append([O.TS(l["ts"]), l["sym"], cnt, avg, l["id"]])
    expected.sort(key=lambda r: (O._SortKey(r[0], False), O._SortKey(r[1], False), r[4]))
    for r in expected:
        del r[4]
    mode = "WJ1" if wj1 else "WJ"
    b_str = _interval_sql(before) + " PRECEDING" if before else "CURRENT ROW"
    a_str = _interval_sql(after) + " FOLLOWING" if after else "CURRENT ROW"
    on = " ON (t.sym = q.sym)" if with_on else ""
    sql = (f"SELECT t.ts, t.sym, count(*), avg(q.px) FROM t WINDOW JOIN q{on} "
           f"RANGE BETWEEN {b_str} AND {a_str} {mode} ORDER BY t.ts, t.sym")
    return Query("window_join", sql, expected)


def _interval_sql(ns: int) -> str:
    m = {O.NS_SEC: "1s", 15 * O.NS_SEC: "15s", 30 * O.NS_SEC: "30s",
         60 * O.NS_SEC: "1m", 5 * 60 * O.NS_SEC: "5m"}
    return m.get(ns, f"{ns // O.NS_SEC}s")


# ---------------------------------------------------------------------------
# INNER / LEFT JOIN
# ---------------------------------------------------------------------------

def q_join(ds, rng):
    left = ds["t"]
    right = ds["q"]
    is_left = rng.random() < 0.5
    pred = rng.choice([None, ("col_cmp", "l", ">=", 2)])
    lrows = _filtered(ds, pred)
    joined = []
    for l in lrows:
        matches = [q for q in right
                   if l["sym"] is not None and q["sym"] is not None
                   and l["sym"] == q["sym"]]
        if matches:
            for q in matches:
                joined.append([O.TS(l["ts"]), l["sym"], l["id"],
                               O.TS(q["ts"]), q["px"], q["id"]])
        elif is_left:
            joined.append([O.TS(l["ts"]), l["sym"], l["id"], None, None, None])
    joined.sort(key=lambda r: (r[2], O._SortKey(r[5], False)))
    jt = "LEFT JOIN" if is_left else "JOIN"
    sql = (f"SELECT t.ts, t.sym, t.id, q.ts, q.px, q.id FROM t {jt} q "
           f"ON (t.sym = q.sym){_where(pred)} ORDER BY t.id, q.id")
    return Query("left_join" if is_left else "inner_join", sql, joined)


# ---------------------------------------------------------------------------
# Expressions and casts
# ---------------------------------------------------------------------------

def q_expr_cast(ds, rng):
    variant = rng.randrange(8)
    rows = list(ds["t"])
    if variant == 0:
        expr, col, expected = "abs(f)", "a", [[abs(r["f"]) if r["f"] is not None else None,
                                              r["id"]] for r in rows]
    elif variant == 1:
        expr, col, expected = "f + l", "a", [[r["f"] + r["l"] if r["f"] is not None and r["l"] is not None else None,
                                             r["id"]] for r in rows]
    elif variant == 2:
        expr, col, expected = "coalesce(f, -1.0)", "a", [[r["f"] if r["f"] is not None else -1.0,
                                                         r["id"]] for r in rows]
    elif variant == 3:
        expr, col, expected = "s::LONG", "a", [[int(r["s"]) if r["s"] is not None else None,
                                               r["id"]] for r in rows]
    elif variant == 4:
        expr, col, expected = "upper(sym)", "a", [[r["sym"].upper() if r["sym"] else None,
                                                  r["id"]] for r in rows]
    elif variant == 5:
        expr, col, expected = "n * 2", "a", [[r["n"] * 2 if r["n"] is not None else None,
                                             r["id"]] for r in rows]
    elif variant == 6:
        expr, col, expected = "round(f, 1)", "a", [[round(r["f"], 1) if r["f"] is not None else None,
                                                   r["id"]] for r in rows]
    else:
        expr, col, expected = "f - l", "a", [[r["f"] - r["l"]
                                             if r["f"] is not None and r["l"] is not None else None,
                                             r["id"]] for r in rows]
    expected.sort(key=lambda r: r[1])
    sql = f"SELECT {expr} AS a, id FROM t ORDER BY id"
    return Query(f"expr_{variant}", sql, expected)


# ---------------------------------------------------------------------------
# UPDATE / DELETE with RETURNING
# ---------------------------------------------------------------------------

def q_dml(ds, rng):
    is_update = rng.random() < 0.5
    pred = rng.choice([("col_cmp", "f", ">", 50.0),
                       ("col_cmp", "l", ">=", 5),
                       ("col_eq", "sym", "AAA"),
                       ("is_null", "f")])
    fn = O.predicate_sql_to_fn(pred)
    affected = [r for r in ds["t"] if fn(r) is True]
    affected = sorted(affected, key=lambda r: r["id"])
    cols = ["id", "ts", "f", "l"]
    if is_update:
        expected = [[r["id"], O.TS(r["ts"]), r["f"] + 1.0 if r["f"] is not None else None,
                     r["l"]] for r in affected]
        sql = (f"UPDATE t SET f = f + 1.0 WHERE {O.predicate_sql(pred)} "
               f"RETURNING id, ts, f, l")
        # Apply to reference model.
        for r in affected:
            if r["f"] is not None:
                r["f"] += 1.0
    else:
        expected = [[r["id"], O.TS(r["ts"]), r["f"], r["l"]] for r in affected]
        sql = (f"DELETE FROM t WHERE {O.predicate_sql(pred)} "
               f"RETURNING id, ts, f, l")
        keep = set(r["id"] for r in affected)
        ds["t"] = [r for r in ds["t"] if r["id"] not in keep]
    # RETURNING rows arrive in scan/storage order, so compare as a multiset.
    return Query("update_returning" if is_update else "delete_returning",
                 sql, expected, unordered=True, kind="dml")


# ---------------------------------------------------------------------------
# All-supported-types coverage: filters, aggregates and casts
# ---------------------------------------------------------------------------

_TYPES_PREDS = [
    ("is_null", "s"), ("col_cmp", "s", "<", 0),
    ("col_cmp", "i", ">=", 0), ("col_eq", "b", True),
    ("col_eq", "b", False), ("between", "r", -10.0, 100.0),
    ("is_null", "u"), ("is_not_null", "n"),
    ("col_cmp", "l", "<", 0), ("is_null", "i"),
]


def q_types_where(ds, rng):
    pred = rng.choice(_TYPES_PREDS)
    rows = sorted(_filtered(ds, pred), key=lambda r: r["id"])
    import uuid as _uuid
    cols = ["id", "b", "s", "i", "l", "r", "f", "n", "u"]
    expected = []
    for r in rows:
        row = []
        for c in cols:
            v = r[c]
            row.append(_uuid.UUID(v) if c == "u" and v is not None else v)
        expected.append(row)
    sql = (f"SELECT {', '.join(cols)} FROM t{_where(pred)} ORDER BY id")
    return Query("types_where", sql, expected)


_TYPES_AGGS = [
    ("count(*)", lambda rows: len(rows)),
    ("sum(s)", lambda rows: O.agg_value("sum", "s", [r["s"] for r in rows])),
    ("sum(i)", lambda rows: O.agg_value("sum", "i", [r["i"] for r in rows])),
    ("sum(l)", lambda rows: O.agg_value("sum", "l", [r["l"] for r in rows])),
    ("sum(n)", lambda rows: O.agg_value("sum", "n", [r["n"] for r in rows])),
    ("avg(i)", lambda rows: O.agg_value("avg", "i", [r["i"] for r in rows])),
    ("avg(n)", lambda rows: O.agg_value("avg", "n", [r["n"] for r in rows])),
    ("min(r)", lambda rows: O.agg_value("min", "r", [r["r"] for r in rows])),
    ("max(r)", lambda rows: O.agg_value("max", "r", [r["r"] for r in rows])),
    ("count(u)", lambda rows: O.agg_value("count", "u", [r["u"] for r in rows])),
]


def q_types_agg(ds, rng):
    pred = rng.choice([None, ("col_cmp", "i", ">", -1000),
                       ("is_not_null", "f")])
    aggs = rng.sample(_TYPES_AGGS, 6)
    rows = _filtered(ds, pred)
    expected = [[fn(rows) for _, fn in aggs]]
    sql = f"SELECT {', '.join(e for e, _ in aggs)} FROM t{_where(pred)}"
    return Query("types_agg", sql, expected)


_TYPES_CASTS = [
    ("s::LONG", lambda r: None if r["s"] is None else int(r["s"])),
    ("i::DOUBLE", lambda r: None if r["i"] is None else float(r["i"])),
    ("r::NUMERIC", lambda r: None if r["r"] is None else Decimal(str(r["r"]))),
    ("b::LONG", lambda r: int(bool(r["b"]))),
    ("n::DOUBLE", lambda r: None if r["n"] is None else float(r["n"])),
]


def q_types_cast(ds, rng):
    expr, fn = rng.choice(_TYPES_CASTS)
    rows = sorted(ds["t"], key=lambda r: r["id"])
    expected = [[fn(r), r["id"]] for r in rows]
    sql = f"SELECT {expr} AS a, id FROM t ORDER BY id"
    return Query(f"types_cast_{expr.split(':')[0]}", sql, expected)


ALL_TEMPLATES = [
    q_where_order, q_order_limit, q_groupby, q_global_agg,
    q_sample, q_sample_fill, q_latest, q_asof,
    q_window_rows, q_window_rank, q_window_join, q_join,
    q_expr_cast, q_types_where, q_types_agg, q_types_cast, q_dml,
]

