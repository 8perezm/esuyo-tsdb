"""Independent reference implementation of the esuyo SQL surface.

Everything here is computed in pure Python from PostgreSQL / kdb+ semantics
as documented in ``docs/`` (PROTOCOL.md, USER-GUIDE.md, KDB-PARITY.md,
design/*.md).  This module deliberately has *no* dependency on the engine,
psycopg, or the harness -- it is the "independent reference" side of the
differential test.

Design notes
------------
* Timestamps are carried as integer nanoseconds since the Unix epoch and
  rendered as UTC ``YYYY-MM-DD HH:MM:SS.ffffff`` literals.
* NULL ordering follows PostgreSQL defaults: ASC => NULLS LAST,
  DESC => NULLS FIRST.
* ``sum``/``avg`` over integer types are exact ``Decimal`` (design 11.4);
  over floats they are binary floating point.
* Tie-breaking uses the unique insertion ``id``: the last-stored row of a
  partition is the one with the largest ``id``.
"""

from __future__ import annotations

import datetime as _dt
import math
from decimal import Decimal, ROUND_HALF_UP, localcontext
from typing import Any, Callable, Iterable, Sequence

NS_SEC = 1_000_000_000
NS_DAY = 86_400 * NS_SEC
EPOCH = _dt.datetime(1970, 1, 1)


# ---------------------------------------------------------------------------
# Timestamp helpers
# ---------------------------------------------------------------------------

def days_from_civil(y: int, m: int, d: int) -> int:
    y = y - 1 if m <= 2 else y
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    mp = m - 3 if m > 2 else m + 9
    doy = (153 * mp + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def civil_from_days(z: int) -> tuple[int, int, int]:
    z += 719468
    era = (z if z >= 0 else z - 146096) // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    y = yoe + era * 400
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    d = doy - (153 * mp + 2) // 5 + 1
    m = mp + 3 if mp < 10 else mp - 9
    return (y + 1 if m <= 2 else y, m, d)


def day_start(offset: int) -> int:
    return days_from_civil(2026, 1, 10) * NS_DAY + offset * NS_DAY


def fmt_ts(ns: int) -> str:
    days, rem = divmod(ns, NS_DAY)
    hour, rem = divmod(rem, 3600 * NS_SEC)
    minute, rem = divmod(rem, 60 * NS_SEC)
    sec, rem = divmod(rem, NS_SEC)
    micros = rem // 1000
    y, m, d = civil_from_days(days)
    return f"{y:04}-{m:02}-{d:02} {hour:02}:{minute:02}:{sec:02}.{micros:06}"


def fmt_date(offset: int) -> str:
    return fmt_ts(day_start(offset))[:10]


def parse_ts_to_ns(dt: _dt.datetime | str) -> int:
    if isinstance(dt, str):
        dt = _dt.datetime.fromisoformat(dt.replace(" ", "T"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(_dt.timezone.utc).replace(tzinfo=None)
    delta = dt - EPOCH
    return (delta.days * 86400 + delta.seconds) * NS_SEC + delta.microseconds * 1000


# ---------------------------------------------------------------------------
# Value comparison / normalization
# ---------------------------------------------------------------------------

class TS(int):
    """A timestamp value (integer nanoseconds).  Subclass lets the
    normalizer distinguish timestamps from plain integers."""


class Num(Decimal):
    """A numeric (Decimal) value with explicit type tag."""


def sql_cmp(a: Any, b: Any) -> int:
    """SQL ordering with NULLS LAST for ascending order.  Returns -1/0/1."""
    if a is None and b is None:
        return 0
    if a is None:
        return 1
    if b is None:
        return -1
    if isinstance(a, bool) or isinstance(b, bool):
        a, b = bool(a), bool(b)
        return (a > b) - (a < b)
    if isinstance(a, (int, float, Decimal)) and isinstance(b, (int, float, Decimal)):
        return (a > b) - (a < b)
    if isinstance(a, str) and isinstance(b, str):
        return (a > b) - (a < b)
    # Fall back to Python ordering for uuid/etc.
    return (a > b) - (a < b) if a is not None and b is not None else 0


def sort_key(value: Any, desc: bool = False):
    """Produce a key ordering values SQL-style (NULL last asc, first desc)."""
    # We use a wrapper class with a custom __lt__ that knows the direction.
    return _SortKey(value, desc)


class _SortKey:
    __slots__ = ("v", "desc")

    def __init__(self, v: Any, desc: bool):
        self.v = v
        self.desc = desc

    def __lt__(self, other: "_SortKey") -> bool:
        c = sql_cmp(self.v, other.v)
        return c > 0 if self.desc else c < 0

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _SortKey):
            return NotImplemented
        return sql_cmp(self.v, other.v) == 0


def cmp_rows(rows: list, specs: list[tuple, bool]) -> None:
    """Stable in-place sort of rows by (column key/index, descending) specs."""
    for idx, desc in reversed(specs):
        rows.sort(key=lambda r: _SortKey(r[idx], desc))


# ---------------------------------------------------------------------------
# Row model
# ---------------------------------------------------------------------------

COLUMNS = ["id", "ts", "sym", "b", "s", "i", "l", "r", "f", "n", "u"]

# Columns that are nullable (bool is not).
NULLABLE = ["ts", "sym", "s", "i", "l", "r", "f", "n", "u"]


def make_row(id_: int, ts: int, sym: str | None, b: bool, s: int | None,
             i: int | None, l: int | None, r: float | None, f: float | None,
             n: Decimal | None, u: str | None) -> dict[str, Any]:
    return dict(id=id_, ts=ts, sym=sym, b=b, s=s, i=i, l=l, r=r, f=f, n=n, u=u)


def row_sql(r: dict[str, Any]) -> str:
    """Render a row as a SQL VALUES tuple, honoring typed nulls."""
    sym = "NULL" if r["sym"] is None else _quote(r["sym"])
    b = "TRUE" if r["b"] else "FALSE"

    def int_or_null(v):
        return "NULL" if v is None else str(v)

    def float_or_null(v):
        if v is None:
            return "NULL"
        if isinstance(v, str):  # 'NaN' sentinel marker
            return "'NaN'::DOUBLE"
        return repr(v)

    def num_or_null(v):
        return "NULL" if v is None else f"'{v}'::NUMERIC(18,2)"

    def uuid_or_null(v):
        return "NULL" if v is None else f"'{v}'::UUID"

    ts = "NULL" if r["ts"] is None else f"'{fmt_ts(r['ts'])}'"
    return (
        f"({r['id']}, {ts}, {sym}, {b}, {int_or_null(r['s'])}, "
        f"{int_or_null(r['i'])}, {int_or_null(r['l'])}, "
        f"{float_or_null(r['r'])}, {float_or_null(r['f'])}, "
        f"{num_or_null(r['n'])}, {uuid_or_null(r['u'])})"
    )


def _quote(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


# ---------------------------------------------------------------------------
# 3-valued logic predicate evaluation
# ---------------------------------------------------------------------------

# A predicate evaluates to True / False / None(UNKNOWN).
def p_and(*preds) -> bool | None:
    unknown = False
    for p in preds:
        if p is False:
            return False
        if p is None:
            unknown = True
    return None if unknown else True


def p_or(*preds) -> bool | None:
    unknown = False
    for p in preds:
        if p is True:
            return True
        if p is None:
            unknown = True
    return None if unknown else False


def p_not(p):
    return None if p is None else not p


def predicate_sql_to_fn(pred) -> Callable[[dict[str, Any]], bool | None]:
    """pred is a tuple tree produced by the generator (see generate.py)."""
    tag = pred[0]

    if tag == "true":
        return lambda r: True
    if tag == "col_eq":
        _, col, val = pred
        return lambda r: None if r[col] is None else _eq(r[col], val)
    if tag == "col_ne":
        _, col, val = pred
        return lambda r: None if r[col] is None else not _eq(r[col], val)
    if tag == "col_cmp":
        _, col, op, val = pred
        return lambda r: None if r[col] is None else _cmp(r[col], op, val)
    if tag == "is_null":
        _, col = pred
        return lambda r: r[col] is None
    if tag == "is_not_null":
        _, col = pred
        return lambda r: r[col] is not None
    if tag == "in":
        _, col, vals = pred
        return lambda r: None if r[col] is None else any(_eq(r[col], v) for v in vals)
    if tag == "not_in":
        _, col, vals = pred
        return lambda r: None if r[col] is None else not any(_eq(r[col], v) for v in vals)
    if tag == "between":
        _, col, lo, hi = pred
        return lambda r: (None if r[col] is None
                          else _cmp(r[col], ">=", lo) and _cmp(r[col], "<=", hi))
    if tag == "and":
        subs = [predicate_sql_to_fn(p) for p in pred[1]]
        return lambda r: p_and(*(s(r) for s in subs))
    if tag == "or":
        subs = [predicate_sql_to_fn(p) for p in pred[1]]
        return lambda r: p_or(*(s(r) for s in subs))
    if tag == "not":
        sub = predicate_sql_to_fn(pred[1])
        return lambda r: p_not(sub(r))
    raise ValueError(f"unknown predicate {pred!r}")


def _eq(a, b) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return bool(a) == bool(b)
    return a == b


def _cmp(a, op: str, b) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        a, b = bool(a), bool(b)
    if op == "=":
        return a == b
    if op == "<>" or op == "!=":
        return a != b
    if op == "<":
        return a < b
    if op == "<=":
        return a <= b
    if op == ">":
        return a > b
    if op == ">=":
        return a >= b
    raise ValueError(op)


def predicate_sql(pred) -> str:
    tag = pred[0]
    if tag == "true":
        return "TRUE"
    if tag == "col_eq":
        _, col, v = pred
        return f"{col} = {sql_literal(v)}"
    if tag == "col_ne":
        _, col, v = pred
        return f"{col} <> {sql_literal(v)}"
    if tag == "col_cmp":
        _, col, op, v = pred
        return f"{col} {op} {sql_literal(v)}"
    if tag == "is_null":
        return f"{pred[1]} IS NULL"
    if tag == "is_not_null":
        return f"{pred[1]} IS NOT NULL"
    if tag == "in":
        _, col, vals = pred
        return f"{col} IN ({', '.join(sql_literal(v) for v in vals)})"
    if tag == "not_in":
        _, col, vals = pred
        return f"{col} NOT IN ({', '.join(sql_literal(v) for v in vals)})"
    if tag == "between":
        _, col, lo, hi = pred
        return f"{col} BETWEEN {sql_literal(lo)} AND {sql_literal(hi)}"
    if tag == "and":
        return " AND ".join(predicate_sql(p) for p in pred[1])
    if tag == "or":
        return "(" + " OR ".join(predicate_sql(p) for p in pred[1]) + ")"
    if tag == "not":
        return f"NOT ({predicate_sql(pred[1])})"
    raise ValueError(pred)


def sql_literal(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, TS):
        return f"'{fmt_ts(int(v))}'"
    if isinstance(v, Decimal):
        return f"'{v}'::NUMERIC(18,2)"
    if isinstance(v, str):
        return _quote(v)
    if isinstance(v, float):
        return repr(v)
    return str(v)


# ---------------------------------------------------------------------------
# Aggregates
# ---------------------------------------------------------------------------

INT_COLS = {"s", "i", "l", "id"}
FLOAT_COLS = {"r", "f"}


def select_div_scale(a: Decimal, b: Decimal) -> int:
    """PG `select_div_scale`: result scale giving >= 16 significant digits."""
    def weight_first(d: Decimal):
        if d == 0:
            return (0, 0)
        # All coefficient digits (integer + fractional), as the engine's
        # coeff_digits(): e.g. 1969.64 -> "196964" (6 digits).
        s = format(abs(d), "f").replace(".", "").lstrip("0") or "0"
        digits = len(s)
        scale = -d.as_tuple().exponent if d.as_tuple().exponent < 0 else 0
        exp10 = digits - scale - 1
        weight = exp10 // 3
        r = exp10 % 3
        take = r + 1
        first = int(s[:take]) if len(s) >= take else int(s.ljust(take, "0"))
        return (weight, first)

    w1, f1 = weight_first(a)
    w2, f2 = weight_first(b)
    qw = w1 - w2 - (1 if f1 <= f2 else 0)
    rscale = 16 - qw * 3
    rscale = max(rscale, -a.as_tuple().exponent, -b.as_tuple().exponent)
    return max(0, min(1000, rscale))


def agg_value(kind: str, col: str, vals: list[Any]) -> Any:
    """Compute one aggregate over a (possibly empty) value list."""
    if kind == "count_star":
        # count(*) is handled separately by the caller (needs row count).
        raise ValueError("count_star needs row count")
    if kind == "count":
        return sum(1 for v in vals if v is not None)
    nonnull = [v for v in vals if v is not None]
    if kind in ("sum", "avg", "min", "max") and not nonnull:
        return None
    if kind == "sum":
        if col in ("s", "i"):
            # sum(smallint|integer) is bigint (USER-GUIDE §Aggregates).
            return sum(int(v) for v in nonnull)
        if col in ("l", "id") or col == "n":
            # sum(bigint|numeric) is numeric.
            return Num(sum(Decimal(v) for v in nonnull))
        return sum(float(v) for v in nonnull)
    if kind == "avg":
        if col in INT_COLS or col == "n":
            with localcontext() as ctx:
                ctx.prec = 80
                total = sum(Decimal(v) for v in nonnull)
                divisor = Decimal(len(nonnull))
                rscale = select_div_scale(total, divisor)
                return Num((total / divisor).quantize(
                    Decimal(1).scaleb(-rscale), rounding=ROUND_HALF_UP))
        return sum(float(v) for v in nonnull) / len(nonnull)
    if kind == "min":
        return min(nonnull, key=lambda v: (v is None, v))
    if kind == "max":
        return max(nonnull, key=lambda v: (not (v is None), v))
    if kind == "first":
        return vals[0] if vals else None
    if kind == "last":
        return vals[-1] if vals else None
    raise ValueError(kind)


def agg_sql_expr(kind: str, col: str) -> str:
    if kind == "count_star":
        return "count(*)"
    return f"{kind}({col})"


# ---------------------------------------------------------------------------
# Result normalization (compare engine results to oracle results)
# ---------------------------------------------------------------------------

FLOAT_TOL = 1e-9


def normalize(v: Any) -> tuple[str, Any]:
    if v is None:
        return ("null", None)
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, TS):
        return ("ts", int(v))
    if isinstance(v, _dt.datetime):
        return ("ts", parse_ts_to_ns(v))
    if isinstance(v, Decimal):
        return ("num", v.normalize())
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, float):
        if math.isnan(v):
            return ("null", None)
        return ("float", v)
    if isinstance(v, str):
        return ("str", v)
    if hasattr(v, "hex"):  # uuid.UUID
        return ("uuid", str(v))
    return ("other", repr(v))


def values_equal(a: Any, b: Any) -> bool:
    ta, va = normalize(a)
    tb, vb = normalize(b)
    if ta == "null" and tb == "null":
        return True
    if ta != tb:
        # Allow numeric equivalence between int and Decimal where the engine
        # coerces; otherwise types must match.
        if ta in ("int", "num") and tb in ("int", "num"):
            return Decimal(va) == Decimal(vb)
        if ta in ("float", "num", "int") and tb in ("float", "num", "int"):
            return abs(float(va) - float(vb)) <= FLOAT_TOL * max(1.0, abs(float(va)))
        return False
    if ta == "float":
        return abs(va - vb) <= FLOAT_TOL * max(1.0, abs(va), abs(vb))
    if ta == "num":
        return va == vb
    return va == vb


def rows_equal(got: list[Sequence[Any]], want: list[Sequence[Any]]) -> bool:
    if len(got) != len(want):
        return False
    for a, b in zip(got, want):
        if len(a) != len(b):
            return False
        if not all(values_equal(x, y) for x, y in zip(a, b)):
            return False
    return True


def sort_rows(rows):
    """Canonical sort used for unordered query comparison."""
    def key(r):
        return tuple(repr(normalize(v)) for v in r)
    return sorted(rows, key=key)


def fmt_rows(rows: Iterable[Sequence[Any]]) -> str:
    out = []
    for r in rows:
        cells = []
        for v in r:
            if isinstance(v, TS):
                cells.append(fmt_ts(int(v)))
            elif isinstance(v, _dt.datetime):
                cells.append(fmt_ts(parse_ts_to_ns(v)))
            else:
                cells.append(str(v))
        out.append("\t".join(cells))
    return "\n".join(out) if out else "(empty)"
