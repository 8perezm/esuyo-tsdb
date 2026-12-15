#!/usr/bin/env python3
"""Load the generated trades/quotes CSVs into esuyo-tsdb with psycopg COPY.

    PYTHONPATH=$HOME/bench/pyclient python3 examples/load_ticks.py \
        --dsn "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo" \
        --dir ./tickdata

Tables are recreated on each run (--replace is implicit). COPY is
all-or-nothing; both DELIMITER and NULL are spelled out because the server
only applies its CSV defaults when neither option is present.
"""
from __future__ import annotations

import argparse
import os
import time

import psycopg

DDL = {
    "trades": "CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    "quotes": "CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
}


def load(cur, name: str, path: str, chunk_bytes: int) -> int:
    cur.execute(f"DROP TABLE IF EXISTS {name}")
    cur.execute(DDL[name].format(t=name))
    n = 0
    t0 = time.monotonic()
    with open(path, "rb") as f, cur.copy(
        f"COPY {name} (ts, sym, px, qty) FROM STDIN WITH "
        "(FORMAT csv, HEADER true, DELIMITER ',', NULL '')"
    ) as copy:
        while True:
            block = f.read(chunk_bytes)
            if not block:
                break
            copy.write(block)
            n += block.count(b"\n")
    secs = time.monotonic() - t0
    cur.execute(f"SELECT count(*) FROM {name}")
    rows = cur.fetchone()[0]
    print(f"{name}: loaded {rows} rows from {os.path.basename(path)} in {secs:.2f}s "
          f"({rows / secs / 1000:,.0f}k rows/s)")
    return rows


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dsn", required=True)
    p.add_argument("--dir", default="./tickdata")
    p.add_argument("--chunk-bytes", type=int, default=1 << 20)
    a = p.parse_args()
    with psycopg.connect(a.dsn, autocommit=True) as conn:
        cur = conn.cursor()
        for name in ("trades", "quotes"):
            load(cur, name, os.path.join(a.dir, f"{name}.csv"), a.chunk_bytes)


if __name__ == "__main__":
    main()
