"""Deterministic random dataset + query generator.

A single case deterministic from its integer seed.  The generated dataset
covers: several day partitions (with a gap), few/many symbols, NULLs in every
nullable type, ties, negative and extreme values, shuffled vs sorted storage,
and the storage variants (clustered / sealed / compressed / updated / deleted /
in-memory) that the harness applies through SQL DDL/DML."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from . import oracle as O
from . import queries as Q

SYMS_SMALL = ["AAA", "BBB", "CCC", "DDD"]
SYMS_LARGE = [f"S{i:03d}" for i in range(24)]
FLOAT_CHOICES = [-100.0, -50.5, -1.0, 0.0, 2.5, 10.0, 10.5, 20.0, 25.5,
                 40.0, 100.0, 101.5, 200.0, 999.5]


@dataclass
class Dataset:
    seed: int
    t: list[dict[str, Any]]
    q: list[dict[str, Any]]
    tail_start: int
    qtail_start: int
    clustered: bool
    sealed: bool
    compressed: bool
    in_memory: bool
    storage: str  # 'mem' | 'disk'

    def clone(self) -> "Dataset":
        return Dataset(
            self.seed, [dict(r) for r in self.t], [dict(r) for r in self.q],
            self.tail_start, self.qtail_start, self.clustered, self.sealed,
            self.compressed, self.in_memory, self.storage,
        )

    def __getitem__(self, key: str):
        return getattr(self, key)

    def __setitem__(self, key: str, value):
        setattr(self, key, value)


def _uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128)))


def _maybe_null(rng, value_fn, pct_null=12):
    if rng.randrange(100) < pct_null:
        return None
    return value_fn()


def gen_rows(rng: random.Random, offsets: list[int], nmax: int,
             syms: list[str], mode: int, id_base: int = 1) -> list[dict]:
    rows = []
    for off in offsets:
        day_syms = [s for s in syms if rng.randrange(100) < 70]
        if not day_syms:
            day_syms = [rng.choice(syms)]
        n = rng.randrange(nmax + 1)
        for _ in range(n):
            if rng.randrange(100) < 45:
                secs = rng.randrange(121) * 300  # quantised -> ties
            else:
                secs = rng.randrange(86400)
            ts = O.day_start(off) + secs * O.NS_SEC
            sym = None if rng.randrange(100) < 10 else rng.choice(day_syms)
            b = rng.random() < 0.5
            s = _maybe_null(rng, lambda: rng.choice([-32767, -100, -1, 0, 1, 7, 100, 32767]), 12)
            i = _maybe_null(rng, lambda: rng.choice([-2147483647, -1000, -1, 0, 5, 1000, 2147483647]), 12)
            l = _maybe_null(rng, lambda: rng.choice([-(2**62), -100, -9, -1, 0, 1, 3, 7, 100, 2**62]), 12)
            r = _maybe_null(rng, lambda: rng.choice(FLOAT_CHOICES), 12)
            f = _maybe_null(rng, lambda: rng.choice(FLOAT_CHOICES), 10)
            n = _maybe_null(rng, lambda: Decimal(rng.randrange(-100000, 100001)) / 100, 12)
            u = _maybe_null(rng, lambda: _uuid(rng), 12)
            rows.append(O.make_row(id_base + len(rows), O.TS(ts), sym, b, s, i, l,
                                   r, f, n, u))
    if mode == 1:
        rows.sort(key=lambda x: x["ts"])
    elif mode == 2:
        rows.sort(key=lambda x: (O._SortKey(x["sym"], False), x["ts"]))
    else:
        rng.shuffle(rows)
    for idx, row in enumerate(rows):
        row["id"] = id_base + idx
    return rows


def gen_dataset(case: int) -> Dataset:
    rng = random.Random(case * 0x9E3779B97F4A7C15 + 0x51ABCDEF12345678)
    offsets = [0, 1, 3]
    if rng.randrange(100) < 30:
        offsets.append(2)
    many = rng.random() < 0.3
    syms = SYMS_LARGE if many else SYMS_SMALL
    mode = case % 4
    tmax = rng.choice([2, 6, 16, 32]) if not many else rng.choice([24, 60])
    qmax = max(0, tmax // 2)
    t = gen_rows(rng, offsets, tmax, syms, mode)
    q = gen_rows(rng, offsets, qmax, syms, mode, id_base=100000)
    # quotes only need ts/sym/px/qty/id; reuse r/l as px/qty.
    for row in q:
        row["px"] = row["f"]
        row["qty"] = row["l"]
    if case % 11 == 5:
        t = []  # empty table
    if case % 13 == 7:
        q = []
    tail_start = len(t) - rng.randrange(0, len(t) // 3 + 1) if t else 0
    qtail_start = len(q) - rng.randrange(0, len(q) // 3 + 1) if q else 0
    clustered = rng.random() < 0.5
    sealed = rng.random() < 0.6
    in_memory = rng.random() < 0.4
    compressed = (not in_memory) and clustered and sealed and rng.random() < 0.25
    return Dataset(case, t, q, tail_start, qtail_start, clustered, sealed,
                   compressed, in_memory, "mem" if in_memory else "disk")


def queries_for(ds: Dataset, count: int = 24) -> list[Q.Query]:
    rng = random.Random(ds.seed ^ 0xA5A5A5A5A5A5A5A5)
    out = []
    for tmpl in Q.ALL_TEMPLATES:
        out.append(tmpl(ds, rng))
    # Extra randomized samples so each template appears multiple times.
    # IMPORTANT: pass the *same* dataset object to every template so DML
    # mutations are reflected in the reference exactly as the engine applies
    # them in query order (cloning here would desynchronise the two sides).
    for _ in range(count - len(out)):
        tmpl = rng.choice(Q.ALL_TEMPLATES)
        out.append(tmpl(ds, rng))
    return out
