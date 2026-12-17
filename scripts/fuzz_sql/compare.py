"""Canonical result comparison, classification and text-format compare.

Classes:
  A  wrong answer (both succeed, values differ beyond tolerance)
  B  esuyo errors where PG succeeds (incl. different SQLSTATE class)
  C  esuyo succeeds where PG errors (missing error)
  D  values equal but type OID and/or raw wire text differs
  OK canonical match
  CRASH esuyo connection/server died (not a SQL error)

Float comparison uses relative tolerance 1e-9 (statement in
docs/fuzz-sql.md): last-bit float drift from aggregate ordering is
benign, anything larger is a wrong answer.  Raw text comparison is
exact (after row sorting when the query order is unspecified).
"""

from __future__ import annotations

import datetime as dt
import math
import re
from decimal import Decimal
from typing import Any

FLOAT_REL = 1e-9

TYPE_NAMES = {
    16: "bool", 20: "int8", 21: "int2", 23: "int4", 25: "text",
    700: "float4", 701: "float8", 1043: "varchar", 1082: "date",
    1083: "time", 1114: "timestamp", 1184: "timestamptz", 1186: "interval",
    1700: "numeric", 2950: "uuid", 114: "json", 3802: "jsonb",
    1007: "int4[]", 1009: "text[]", 1016: "int8[]", 1021: "float4[]",
    1022: "float8[]", 1231: "numeric[]", 2951: "uuid[]", 3807: "jsonb[]",
    705: "unknown",
}

# Documented deviations (USER-GUIDE "Numeric and serial deviations" +
# OWN-DATA-ROUGH-EDGES).  A mismatch whose detail matches one of these
# patterns is tagged KNOWN:<area> instead of counting toward A/B/C/D,
# but it is still recorded and clustered in the report.
KNOWN_PATTERNS: list[tuple[str, re.Pattern]] = [
    ("text-varchar-oid", re.compile(r"PG 25\(text\) vs esuyo 1043\(varchar\)|"
                                    r"PG 1043\(varchar\) vs esuyo 25\(text\)")),
    ("stddev-var-type", re.compile(r"PG 1700\(numeric\) vs esuyo 701\(float8\)")),
    ("nan-as-null", re.compile(r"nan", re.I)),
]


def sqlstate(exc: BaseException) -> str | None:
    s = getattr(exc, "sqlstate", None)
    if s:
        return str(s)
    m = re.search(r"SQLSTATE\s+([0-9A-Z]{5})", str(exc))
    return m.group(1) if m else None


def state_class(state: str | None) -> str:
    return (state or "??")[:2]


def is_crash(exc: BaseException) -> bool:
    """A dead connection / closed socket, as opposed to a SQL error."""
    import psycopg
    if isinstance(exc, psycopg.errors.Error):
        return False
    name = type(exc).__name__
    if name in ("OperationalError", "InterfaceError"):
        msg = str(exc).lower()
        return any(k in msg for k in ("closed", "broken", "eof", "connection",
                                      "terminat", "reset"))
    return isinstance(exc, (ConnectionError, EOFError, OSError))


# ---------------------------------------------------------------------------
# Value normalization
# ---------------------------------------------------------------------------

def norm(v: Any):
    if v is None:
        return ("null",)
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, Decimal):
        return ("num", v)
    if isinstance(v, float):
        if math.isnan(v):
            return ("nan",)
        if math.isinf(v):
            return ("inf", 1 if v > 0 else -1)
        return ("float", v)
    if isinstance(v, dt.datetime):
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
    if isinstance(v, str):
        return ("text", v)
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
    if ta in ("int", "num", "float") and tb in ("int", "num", "float"):
        if ta == "float" or tb == "float":
            x, y = float(na[1]), float(nb[1])
            if x == 0 and y == 0:
                return True
            return math.isclose(x, y, rel_tol=FLOAT_REL, abs_tol=1e-12)
        return Decimal(na[1]) == Decimal(nb[1])
    return na == nb


def _row_sort_key(row):
    parts = []
    for v in row:
        n = norm(v)
        if n[0] in ("int", "num"):
            parts.append((n[0], float(n[1])))
        elif n[0] == "float":
            parts.append((n[0], n[1] + 0.0))  # -0.0 -> 0.0
        else:
            parts.append((n[0], str(n[1:])))
    return tuple(parts)


def canon_rows(rows, ordered: bool):
    rows = [tuple(r) for r in rows]
    if ordered:
        return rows
    return sorted(rows, key=_row_sort_key)


def rows_equal(got, want) -> bool:
    return len(got) == len(want) and all(
        len(a) == len(b) and all(value_equal(x, y) for x, y in zip(a, b))
        for a, b in zip(got, want))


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


def known_tag(detail: str, es_rows=None, pg_rows=None) -> str | None:
    for name, pat in KNOWN_PATTERNS:
        if pat.search(detail or ""):
            return name
    return None


def classify(pg: dict, es: dict, ordered: bool) -> dict:
    """pg/es: {'ok', 'rows', 'oids', 'err', 'state', 'crash'}"""
    if es.get("crash"):
        return {"class": "CRASH", "detail": f"esuyo crash: {es.get('err')}"}
    if pg["ok"] and es["ok"]:
        p = canon_rows(pg["rows"], ordered)
        e = canon_rows(es["rows"], ordered)
        if not rows_equal(p, e):
            return {"class": "A", "detail": "wrong answer",
                    "pg_rows": p, "es_rows": e}
        td = type_diff(pg.get("oids", []), es.get("oids", []))
        if td:
            return {"class": "D", "detail": "; ".join(td),
                    "pg_rows": p, "es_rows": e}
        return {"class": "OK", "detail": ""}
    if pg["ok"] and not es["ok"]:
        return {"class": "B",
                "detail": f"esuyo error {es.get('state')}: {es.get('err')}"}
    if not pg["ok"] and es["ok"]:
        return {"class": "C",
                "detail": f"PG error {pg.get('state')}: {pg.get('err')}"}
    ps, es_ = state_class(pg.get("state")), state_class(es.get("state"))
    if ps != es_:
        return {"class": "B",
                "detail": f"SQLSTATE class PG {ps} vs esuyo {es_}"}
    return {"class": "OK", "detail": ""}


def text_rows_equal(pg_rows, es_rows, ordered: bool) -> bool:
    """Exact raw-text comparison (rows of str|None)."""
    p = [tuple(r) for r in pg_rows]
    e = [tuple(r) for r in es_rows]
    if not ordered:
        kf = lambda r: tuple("" if v is None else v for v in r)  # noqa: E731
        p, e = sorted(p, key=kf), sorted(e, key=kf)
    return p == e


def first_diff_row(pg_rows, es_rows, ordered: bool) -> str:
    p = canon_rows(pg_rows, ordered)
    e = canon_rows(es_rows, ordered)
    for i in range(max(len(p), len(e))):
        a = p[i] if i < len(p) else "<missing>"
        b = e[i] if i < len(e) else "<missing>"
        if a == "<missing>" or b == "<missing>" or not _rows_eq1(a, b):
            return f"row{i}: PG={a!r} ES={b!r}"
    return ""


def _rows_eq1(a, b) -> bool:
    try:
        return len(a) == len(b) and all(value_equal(x, y) for x, y in zip(a, b))
    except Exception:
        return str(a) == str(b)
