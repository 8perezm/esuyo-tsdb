"""Deterministic, identical small random tables for both servers.

The same DDL and the same INSERT statements are sent to PostgreSQL 18 and to
esuyo.  The data is deliberately tiny but adversarial: NULLs in every nullable
column, duplicate correlation keys, duplicate values, empty / single-row
tables, ties on every ORDER BY key, symbols, ints, text, timestamps,
timestamptz and numerics.

`tv` is a function of `ts` alone, so queries that ORDER BY `ts` with ties and
project `tv` have a well-defined answer on both engines (tie-breaking between
rows with equal `ts` cannot change the projected value).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

COLUMNS = ["id", "k", "k2", "ks", "v", "tv", "d", "n", "ts", "atz", "lo", "hi"]
SQL_TYPES = {
    "id": "INT", "k": "INT", "k2": "INT", "ks": "TEXT", "v": "INT", "tv": "INT",
    "d": "DOUBLE PRECISION", "n": "NUMERIC(18,4)", "ts": "TIMESTAMP",
    "atz": "TIMESTAMPTZ", "lo": "INT", "hi": "INT",
}

TS_VALUES = [
    "2024-01-01 00:00:00",
    "2024-01-01 01:00:00",
    "2024-01-01 01:00:00",   # deliberate tie
    "2024-01-01 02:00:00",
    "2024-01-01 03:00:00",
]
ATZ_VALUES = [
    "2024-01-01 00:00:00+00",
    "2024-01-01 01:00:00+00",
    "2024-01-01 01:00:00+00",
    "2024-01-01 03:00:00+00",
]
KS_OF_K = {None: None, 1: "a", 2: "b", 3: "c"}
K_VALUES = [None, 1, 1, 2, 3]
V_VALUES = [None, 1, 1, 5, 9, -3]
D_VALUES = [None, 1.5, 1.5, -2.0, 10.0]
N_VALUES = [None, Decimal("1.0000"), Decimal("5.0000"), Decimal("-2.5000")]
LOHI_VALUES = [1, 2, 3]


def tv_of(ts: str) -> int:
    return (TS_VALUES.index(ts) * 3 + 1) % 9


def lit(v: Any, col: str) -> str:
    if v is None:
        return "NULL"
    if col == "ks":
        return "'" + str(v).replace("'", "''") + "'"
    if col in ("ts", "atz"):
        return "'" + str(v) + "'"
    if col == "n":
        return str(v)
    if col == "d":
        return repr(float(v))
    return str(v)


def create_sql() -> list[str]:
    out = []
    for t in ("o", "i", "o2", "i2"):
        cols = ", ".join(f"{c} {SQL_TYPES[c]}" for c in COLUMNS)
        out.append(f"CREATE TABLE {t} ({cols})")
    return out


def drop_sql() -> list[str]:
    # Views must go first: PostgreSQL refuses to drop a table that a view
    # depends on (without CASCADE, which esuyo does not parse).
    return ["DROP VIEW IF EXISTS ov", "DROP VIEW IF EXISTS iv"] + [
        f"DROP TABLE IF EXISTS {t}" for t in ("o", "i", "o2", "i2")]


def views_sql() -> list[str]:
    return ["CREATE VIEW ov AS SELECT * FROM o", "CREATE VIEW iv AS SELECT * FROM i"]


@dataclass
class Dataset:
    seed: int
    tables: dict[str, list[dict]] = field(default_factory=dict)

    def clone(self) -> "Dataset":
        return Dataset(self.seed, {t: [dict(r) for r in rs] for t, rs in self.tables.items()})


def _row(rng: random.Random, rid: int) -> dict:
    k = rng.choice(K_VALUES)
    v = rng.choice(V_VALUES)
    ts = rng.choice(TS_VALUES)
    return dict(
        id=rid, k=k, k2=rng.choice([None, 100, 200, 300]),
        ks=KS_OF_K[k], v=v, tv=tv_of(ts),
        d=rng.choice(D_VALUES), n=rng.choice(N_VALUES), ts=ts,
        atz=rng.choice(ATZ_VALUES),
        lo=rng.choice(LOHI_VALUES), hi=rng.choice(LOHI_VALUES),
    )


def gen_dataset(seed: int, sizes: tuple[int, int, int, int] | None = None) -> Dataset:
    """Generate four tables o, i, o2, i2 with adversarial sizes."""
    rng = random.Random(seed * 0x9E3779B97F4A7C15 + 0x51ABCDEF12345678)
    if sizes is None:
        # First seeds force the interesting cardinalities.
        fixed = [
            (0, 0, 0, 0),   # all empty
            (1, 0, 0, 1),   # single outer, empty inner
            (0, 1, 1, 0),
            (1, 1, 1, 1),   # all single-row
            (2, 3, 4, 2),
            (5, 0, 0, 5),
        ]
        if seed < len(fixed):
            sizes = fixed[seed]
        else:
            sizes = tuple(rng.choice([0, 1, 2, 3, 5, 8, 12]) for _ in range(4))
    tabnames = ("o", "i", "o2", "i2")
    tables = {}
    for ti, t in enumerate(tabnames):
        n = sizes[ti]
        tables[t] = [_row(rng, j + 1) for j in range(n)]
    return Dataset(seed, tables)


def insert_sql(ds: Dataset, tables: tuple[str, ...] = ("o", "i", "o2", "i2")) -> list[str]:
    out = []
    for t in tables:
        rows = ds.tables[t]
        if not rows:
            continue
        vals = []
        for r in rows:
            vals.append("(" + ", ".join(lit(r[c], c) for c in COLUMNS) + ")")
        # Chunk to keep statements small enough for the wire protocol.
        for j in range(0, len(vals), 20):
            chunk = vals[j:j + 20]
            out.append(f"INSERT INTO {t} VALUES " + ", ".join(chunk))
    return out


def all_setup_sql(ds: Dataset) -> list[str]:
    return drop_sql() + create_sql() + views_sql() + insert_sql(ds)
