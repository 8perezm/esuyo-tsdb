#!/usr/bin/env python3
"""Run the product page's example queries against a live server and save the
real results to services/website/src/data/showcase.json.

Use a fresh throwaway server: the script creates the tables it needs.

    python3 scripts/gen_showcase.py --port 5432 --password <password>
"""
import argparse
import datetime as dt
import json
import math
import pathlib
import random

import psycopg

START = dt.datetime(2026, 12, 11, 9, 30)
INTERVALS = ["30s", "1m", "2m", "5m", "10m"]

BARS = """SELECT ts, first(price) AS open, max(price) AS high,
       min(price) AS low, last(price) AS close
FROM trades SAMPLE BY {} ORDER BY ts;"""

QUERIES = {
    "asof": """SELECT t.ts, t.price, q.ts AS quote_ts, q.bid, q.ask
FROM trades t
ASOF JOIN quotes q ON (t.symbol = q.symbol)
WHERE t.ts < '2026-12-11 09:30:45'
ORDER BY t.ts;""",
    "latest": """SELECT device, ts, temperature
FROM readings
LATEST ON ts PARTITION BY device
ORDER BY device;""",
    "moving": """SELECT ts, ms, avg(ms) OVER (
         ORDER BY ts
         ROWS BETWEEN 24 PRECEDING AND CURRENT ROW
       ) AS average
FROM requests ORDER BY ts;""",
}

# Drawn behind the results, so a picture shows the input as well as the answer.
INPUTS = {
    "ticks": "SELECT ts, price FROM trades ORDER BY ts",
    "quotes": "SELECT ts, bid, ask FROM quotes WHERE ts < '2026-12-11 09:30:45' ORDER BY ts",
    "readings": "SELECT ts, device, temperature FROM readings ORDER BY ts",
}


def insert(cur, table, rows):
    values = ",".join("(" + ",".join(f"'{v}'" if isinstance(v, (str, dt.datetime)) else str(v)
                                     for v in row) + ")" for row in rows)
    cur.execute(f"INSERT INTO {table} VALUES {values}")


def times(rng, seconds, low, high):
    at = rng.uniform(0, high)
    while at < seconds:
        yield at
        at += rng.uniform(low, high)


def generate(cur):
    rng = random.Random(5)
    cur.execute("CREATE TABLE trades (ts TIMESTAMP, symbol SYMBOL, price DOUBLE, size LONG)")
    cur.execute("CREATE TABLE quotes (ts TIMESTAMP, symbol SYMBOL, bid DOUBLE, ask DOUBLE)")
    cur.execute("CREATE TABLE readings (ts TIMESTAMP, device SYMBOL, temperature DOUBLE)")
    cur.execute("CREATE TABLE requests (ts TIMESTAMP, ms DOUBLE)")

    def at(seconds):
        return START + dt.timedelta(milliseconds=int(seconds * 1000))

    def level(s):  # a slow swing for the price to wander around
        return 100 + 2.6 * math.sin(s / 640) + 1.3 * math.sin(s / 210 + 1)

    noise, trades = 0.0, []
    for s in times(rng, 3600, 1, 6):
        noise = noise * 0.93 + rng.gauss(0, 0.13)
        trades.append((at(s), "ACME", round(level(s) + noise, 2), rng.randrange(1, 40) * 10))
    quotes = [(at(s), "ACME", round(level(s) - 0.05 + rng.gauss(0, 0.04), 2),
               round(level(s) + 0.05 + rng.gauss(0, 0.04), 2)) for s in times(rng, 3600, 2, 9)]
    readings = []
    for device, base, stop in (("boiler", 72, 3500), ("cellar", 11, 2700), ("freezer", -18, 3560),
                               ("greenhouse", 24, 3100), ("office", 21, 3400)):
        readings += [(at(s), device, round(base + rng.gauss(0, 0.6), 1)) for s in times(rng, stop, 90, 420)]
    requests = []
    for s in times(rng, 3600, 3, 9):
        bump = 70 * math.exp(-((s - 2100) / 260) ** 2)
        requests.append((at(s), round(38 + bump + rng.expovariate(1 / 14), 1)))
    for table, rows in (("trades", trades), ("quotes", quotes), ("readings", readings), ("requests", requests)):
        insert(cur, table, rows)


def seconds(value):
    return round((value - START).total_seconds(), 3)


def cell(value):
    if isinstance(value, dt.datetime):
        return seconds(value)  # times are stored as seconds after START
    if value is None or isinstance(value, str):
        return value
    return round(float(value), 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="esuyo")
    ap.add_argument("--password", default="")
    a = ap.parse_args()
    with psycopg.connect(host=a.host, port=a.port, user=a.user, password=a.password,
                         dbname="esuyo", autocommit=True) as conn:
        cur = conn.cursor()
        generate(cur)

        def run(name, sql):
            rows = [[cell(v) for v in row] for row in cur.execute(sql).fetchall()]
            if not rows:
                raise SystemExit(f"{name}: the query returned no rows")
            print(f"{name}: {len(rows)} rows, first {rows[0]}")
            return rows

        out = {
            "start": START.isoformat(),
            "bars": {i: run(f"bars {i}", BARS.format(i)) for i in INTERVALS},
            "queries": {k: {"sql": q, "rows": run(k, q)} for k, q in QUERIES.items()},
            "inputs": {k: run(k, q) for k, q in INPUTS.items()},
        }
    path = pathlib.Path(__file__).resolve().parents[1] / "services" / "website" / "src" / "data" / "showcase.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
