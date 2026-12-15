"""Canonical result comparison and difference classification.

A single query is executed on both PostgreSQL (the oracle) and esuyo.  Each
side yields either a result (rows + per-column type OIDs) or an error with a
SQLSTATE.  ``classify`` reduces the pair to one of:

    A  wrong answer            (both succeed, values differ)
    B  we error, PG succeeds   (also: both error with a different class)
    C  we succeed, PG errors
    D  formatting / type / OID difference (values equal, rendering types differ)
    E  known unsupported by design (skipped, e.g. LATERAL / recursive / TLS)

SQLSTATEs are compared by *class* (first two characters), never by message.
"""

from __future__ import annotations

import datetime as dt
import math
import re
from decimal import Decimal
from typing import Any

FLOAT_REL = 1e-12


def sqlstate(exc: BaseException) -> str | None:
    s = getattr(exc, "sqlstate", None)
    if s:
        return str(s)
    m = re.search(r"SQLSTATE\s+([0-9A-Z]{5})", str(exc))
    return m.group(1) if m else None


def state_class(state: str | None) -> str:
    return (state or "??")[:2]


# ---------------------------------------------------------------------------
# Value normalization (type-aware canonical form)
# ---------------------------------------------------------------------------

def norm(v: Any):
    if v is None:
        return ("null",)
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, Decimal):
        # Do not normalize(): Decimal equality already ignores trailing zeros
        # and exponent on zero, while normalize() can preserve 0E-20 vs 0E-19.
        return ("num", v)
    if isinstance(v, float):
        if math.isnan(v):
            return ("nan",)
        if math.isinf(v):
            return ("inf", 1 if v > 0 else -1)
        return ("float", v)
    if isinstance(v, dt.datetime):
        # Normalize aware datetimes to UTC; ignore tzinfo identity.
        if v.tzinfo is not None:
            v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return ("timestamp", v.isoformat(sep=" "))
    if isinstance(v, dt.date):
        return ("date", v.isoformat())
    if isinstance(v, dt.time):
        return ("time", v.isoformat())
    if isinstance(v, dt.timedelta):
        return ("interval", round(v.total_seconds(), 6))
    if isinstance(v, (list, tuple)):
        return ("array", tuple(norm(x) for x in v))
    if isinstance(v, (bytes, bytearray, memoryview)):
        return ("bytes", bytes(v).hex())
    if hasattr(v, "hex") and not isinstance(v, (int, str)):  # uuid.UUID
        return ("uuid", str(v))
    return ("other", repr(v))


def value_equal(a: Any, b: Any) -> bool:
    na, nb = norm(a), norm(b)
    ta, tb = na[0], nb[0]
    if ta == "null" or tb == "null":
        return ta == tb
    if ta == "nan" or tb == "nan":
        return ta == tb
    if ta == "inf" or tb == "inf":
        return ta == tb
    if ta == "float" and tb == "float":
        x, y = na[1], nb[1]
        # -0.0 and +0.0 compare equal in SQL.
        if x == 0 and y == 0:
            return True
        return math.isclose(x, y, rel_tol=FLOAT_REL, abs_tol=FLOAT_REL)
    # numeric equivalence between int / Decimal / float
    if ta in ("int", "num", "float") and tb in ("int", "num", "float"):
        if ta == "float" or tb == "float":
            x, y = float(na[1]), float(nb[1])
            if x == 0 and y == 0:
                return True
            return math.isclose(x, y, rel_tol=FLOAT_REL, abs_tol=FLOAT_REL)
        return Decimal(na[1]) == Decimal(nb[1])  # exact, zero-exponent agnostic
    return na == nb


def row_equal(a, b) -> bool:
    return len(a) == len(b) and all(value_equal(x, y) for x, y in zip(a, b))


def rows_equal(got, want) -> bool:
    if len(got) != len(want):
        return False
    return all(row_equal(a, b) for a, b in zip(got, want))


def sort_key(row):
    # Deterministic canonical sort for queries with no ORDER BY.  +/-0.0 and
    # NaN are normalized so that equal SQL values sort identically.
    return tuple(
        (n[0], str(n[1:])) if n[0] not in ("float", "num", "int") else
        (n[0], float(n[1]) if n[0] == "float" else str(n[1]))
        for n in (norm(v) for v in row)
    )


def canon_rows(rows, ordered: bool):
    rows = [tuple(r) for r in rows]
    return rows if ordered else sorted(rows, key=sort_key)


# ---------------------------------------------------------------------------
# Type-OID comparison
# ---------------------------------------------------------------------------

# PG OIDs that esuyo reuses; values outside this set are compared by number.
TYPE_NAMES = {
    16: "bool", 20: "int8", 21: "int2", 23: "int4", 25: "text",
    700: "float8", 701: "float8", 1043: "varchar", 1082: "date",
    1114: "timestamp", 1184: "timestamptz", 1186: "interval",
    1700: "numeric", 1007: "int4[]", 1009: "text[]",
}


def type_diff(pg_oids, es_oids) -> list[str]:
    diffs = []
    for i, (a, b) in enumerate(zip(pg_oids, es_oids)):
        if a == b:
            continue
        diffs.append(f"col{i}: PG {a}({TYPE_NAMES.get(a, '?')}) "
                     f"vs esuyo {b}({TYPE_NAMES.get(b, '?')})")
    if len(pg_oids) != len(es_oids):
        diffs.append(f"column count PG {len(pg_oids)} vs esuyo {len(es_oids)}")
    return diffs


# ---------------------------------------------------------------------------
# Classification
# ---------------------------------------------------------------------------

def classify(pg: dict, es: dict, ordered: bool) -> dict:
    """pg/es are dicts: {'ok': bool, 'rows': [...], 'oids': [...], 'err': str|None,
    'state': str|None}.  Returns {'class': 'A'|'B'|'C'|'D'|'OK', 'detail': str}."""
    if pg["ok"] and es["ok"]:
        p = canon_rows(pg["rows"], ordered)
        e = canon_rows(es["rows"], ordered)
        if not rows_equal(p, e):
            return {"class": "A", "detail": "wrong answer", "pg_rows": p, "es_rows": e}
        td = type_diff(pg.get("oids", []), es.get("oids", []))
        if td:
            return {"class": "D", "detail": "; ".join(td), "pg_rows": p, "es_rows": e}
        return {"class": "OK", "detail": ""}
    if pg["ok"] and not es["ok"]:
        return {"class": "B", "detail": f"esuyo error {es.get('state')}: {es.get('err')}"}
    if not pg["ok"] and es["ok"]:
        if state_class(pg.get("state")) in ("42",):  # syntax/definition: both reject in PG
            return {"class": "C", "detail": f"PG error {pg.get('state')}: {pg.get('err')}"}
        return {"class": "C", "detail": f"PG error {pg.get('state')}: {pg.get('err')}"}
    # both error: compare SQLSTATE class only
    ps, es_ = state_class(pg.get("state")), state_class(es.get("state"))
    if ps != es_:
        return {"class": "B", "detail": f"SQLSTATE class PG {ps} vs esuyo {es_}"}
    return {"class": "OK", "detail": ""}
