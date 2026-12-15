"""Deterministic, identical schema + data for both servers.

Every literal is spelled so PostgreSQL and esuyo parse it the same way.  The
row set deliberately contains NULLs, ties, negative zero, NaN/infinity, empty
strings, unicode, SQL metacharacters and integer boundary values.
"""

from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

COLUMNS = ["id", "i", "bi", "d", "n", "s", "b", "dt", "ts", "tstz"]
SQL_TYPES = {
    "id": "INT", "i": "INT", "bi": "BIGINT", "d": "DOUBLE PRECISION",
    "n": "NUMERIC(18,4)", "s": "TEXT", "b": "BOOL", "dt": "DATE",
    "ts": "TIMESTAMP", "tstz": "TIMESTAMPTZ",
}

INT_VALS = [None, 0, 1, -1, 7, -7, 100, 2147483647]
BIG_VALS = [None, 0, 5, -5, 9223372036854775807]
DBL_VALS = [None, -0.0, 0.0, 1.5, -2.25, 10.0, math.nan, math.inf, -math.inf]
NUM_VALS = [None, Decimal("0.0000"), Decimal("-0.0100"),
            Decimal("12345.6789"), Decimal("99999999999999.9999")]
STR_VALS = [None, "", "abc", "a b c", "AAA", "%_", "café ☃", "日本", "O'Brien"]
DATE_VALS = [None, "1970-01-01", "2000-02-29", "2024-01-01", "2262-04-11"]
# esuyo treats the first TIMESTAMP column as a designated (non-NULL) timestamp,
# so ts is always present; NULL timestamp semantics are tested via expressions.
TS_VALS = ["1970-01-01 00:00:00", "2024-01-02 03:04:05",
           "2024-01-02 03:04:05.123456", "2024-01-02 03:04:05"]
TSTZ_VALS = [None, "2024-01-02 03:04:05+00", "2024-01-02 03:04:05+05:30"]


def _q(s: str | None) -> str:
    if s is None:
        return "NULL"
    return "'" + s.replace("'", "''") + "'"


def lit(v: Any, col: str) -> str:
    if v is None:
        return "NULL"
    if col == "bi":
        return f"'{v}'::bigint"
    if col == "i":
        if v == -2147483648:
            return "(-2147483647-1)"  # esuyo cannot parse '-2147483648'::int
        return f"'{v}'::int"
    if col == "id":
        return str(v)
    if col == "d":
        if isinstance(v, float) and math.isnan(v):
            return "'NaN'::double precision"
        if isinstance(v, float) and math.isinf(v):
            return "'%s'::double precision" % ("Infinity" if v > 0 else "-Infinity")
        return repr(v)
    if col == "n":
        return f"'{v}'::numeric(18,4)"
    if col == "s":
        return _q(v)
    if col == "b":
        return "TRUE" if v else "FALSE"
    if col in ("dt", "ts", "tstz"):
        return f"{_q(v)}::{SQL_TYPES[col]}"
    raise ValueError(col)


def row_sql(r: dict) -> str:
    return "(" + ", ".join(lit(r[c], c) for c in COLUMNS) + ")"


@dataclass
class Dataset:
    seed: int
    rows: list[dict] = field(default_factory=list)

    def clone(self) -> "Dataset":
        return Dataset(self.seed, [dict(r) for r in self.rows])


def gen_dataset(seed: int, nrows: int = 12) -> Dataset:
    rng = random.Random(seed * 0x9E3779B97F4A7C15 + 0x51ABCDEF12345678)
    # A fixed "interesting" prefix guarantees edge values in every case, then
    # random rows add ties and variety.
    specials = [
        dict(i=None,   bi=None,                   d=None,       n=None,                 s=None,    b=True,  dt=None,        ts="1970-01-01 00:00:00",    tstz=None),
        dict(i=0,      bi=0,                      d=-0.0,       n=Decimal("0.0000"),    s="",      b=False, dt="2000-02-29", ts="1970-01-01 00:00:00",   tstz="2024-01-02 03:04:05+00"),
        dict(i=1,      bi=5,                      d=math.nan,   n=Decimal("-0.0100"),   s="abc",   b=True,  dt="2024-01-01", ts="2024-01-02 03:04:05",   tstz="2024-01-02 03:04:05+05:30"),
        dict(i=-1,     bi=-5,                     d=math.inf,   n=Decimal("12345.6789"),s="café ☃", b=False, dt="1970-01-01", ts="2024-01-02 03:04:05",   tstz=None),
        dict(i=2147483647, bi=9223372036854775807, d=-math.inf, n=Decimal("99999999999999.9999"), s="日本", b=True, dt="2262-04-11", ts="2024-01-02 03:04:05.123456", tstz="2024-01-02 03:04:05+00"),
        dict(i=100, bi=1000, d=1.5, n=Decimal("0.0000"), s="%_", b=False, dt=None, ts="1970-01-01 00:00:00", tstz=None),
    ]
    rows = []
    for k, sp in enumerate(specials[: max(1, min(nrows, len(specials)))]):
        r = dict(id=k + 1, **sp)
        rows.append(r)
    while len(rows) < nrows:
        rows.append(dict(
            id=len(rows) + 1,
            i=rng.choice(INT_VALS),
            bi=rng.choice(BIG_VALS),
            d=rng.choice(DBL_VALS),
            n=rng.choice(NUM_VALS),
            s=rng.choice(STR_VALS),
            b=rng.choice([True, False]),
            dt=rng.choice(DATE_VALS),
            ts=rng.choice(TS_VALS),
            tstz=rng.choice(TSTZ_VALS),
        ))
    return Dataset(seed, rows)


DDL = ("CREATE TABLE t (id INT, i INT, bi BIGINT, d DOUBLE PRECISION, "
       "n NUMERIC(18,4), s TEXT, b BOOL, dt DATE, ts TIMESTAMP, "
       "tstz TIMESTAMPTZ)")


U_ROWS = [(1, 1, "x"), (2, None, "y"), (3, 2, None), (4, 1, "x"), (5, 9, "")]


def create_sql() -> list[str]:
    return ["DROP TABLE IF EXISTS t", DDL,
            "DROP TABLE IF EXISTS u",
            "CREATE TABLE u (id INT, k INT, s TEXT)",
            "INSERT INTO u VALUES " + ", ".join(
                f"({a},{b if b is not None else 'NULL'},{_q(c)})"
                for a, b, c in U_ROWS)]


def insert_sql(ds: Dataset, chunk: int = 16) -> list[str]:
    out = []
    vals = [row_sql(r) for r in ds.rows]
    for j in range(0, len(vals), chunk):
        out.append("INSERT INTO t VALUES " + ", ".join(vals[j:j + chunk]))
    return out


def ddl_dml() -> list[str]:
    return ["DROP TABLE IF EXISTS dml",
            "CREATE TABLE dml (id INT, v INT, s TEXT)",
            "INSERT INTO dml VALUES (1,10,'a'), (2,20,'b'), (3,30,'c')"]
