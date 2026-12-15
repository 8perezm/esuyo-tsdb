#!/usr/bin/env python3
"""Analytics query hunt harness (50M trades + 25M quotes).

Runs a fixed suite of 40 common time-series analytics queries over the trades/quotes
dataset through the real PostgreSQL wire protocol, records cold/warm timings
(median of N), a digest of the answer and the row count.

Usage (on the bench laptop):
    PYTHONPATH=~/bench/pyclient python3 scripts/perf_hunt.py \
        --port 28710 --repeat 5 --out /path/result.jsonl [--only Q01,Q02]

Digest = sha256 over a canonical rendering of every result row
(repr(column_value) joined by '\\x1f', rows joined by '\\x1e'). For huge
streaming results the digest is accumulated incrementally.

Mutating queries (INSERT/COPY TO/DELETE/UPDATE/VACUUM) are run once and
placed last so they cannot change the answer of a read query.
"""
import argparse
import hashlib
import json
import statistics
import sys
import time

import psycopg

D = "2026-01-07"        # full-data day (10M trades, 5M quotes)
SYMS5 = ",".join(f"'SYM{i:03d}'" for i in range(1, 6))
SYMS10 = ",".join(f"'SYM{i:03d}'" for i in range(1, 11))

SETUP = [
    "CREATE TABLE IF NOT EXISTS ph_ins (ts timestamp, sym symbol, price double, size long, exchange symbol)",
    "TRUNCATE ph_ins",
]

# name, sql, kind (read | stream | mutate | copy), description
QUERIES = [
    ("Q01", "SELECT sym, count(*) FROM trades GROUP BY sym ORDER BY sym", "read", "count by sym"),
    ("Q02", "SELECT sym, sum(size) FROM trades GROUP BY sym ORDER BY sym", "read", "sum by sym"),
    ("Q03", "SELECT sym, avg(price) FROM trades GROUP BY sym ORDER BY sym", "read", "avg by sym"),
    ("Q04", "SELECT sym, min(price), max(price) FROM trades GROUP BY sym ORDER BY sym", "read", "min/max by sym"),
    ("Q05", "SELECT date_trunc('hour', ts) h, count(*) FROM trades GROUP BY 1 ORDER BY 1", "read", "count by hour"),
    ("Q06", "SELECT date_trunc('hour', ts) h, sum(size) FROM trades GROUP BY 1 ORDER BY 1", "read", "sum by hour"),
    ("Q07", "SELECT date_trunc('minute', ts) m, count(*) FROM trades GROUP BY 1 ORDER BY 1", "read", "count by minute"),
    ("Q08", "SELECT date_trunc('minute', ts) m, avg(price) FROM trades GROUP BY 1 ORDER BY 1", "read", "avg by minute"),
    ("Q09", "SELECT count(*) FROM trades", "read", "count all"),
    ("Q10", "SELECT count(*), sum(size), avg(price), min(price), max(price) FROM trades", "read", "full-scan aggregates"),
    ("Q11", "SELECT sym, sum(size) v FROM trades GROUP BY sym ORDER BY v DESC, sym LIMIT 10", "read", "top-N by volume"),
    ("Q12", "SELECT sym, sum(price*size)/sum(size) FROM trades GROUP BY sym ORDER BY sym", "read", "VWAP by sym"),
    ("Q13", "SELECT sum(price*size)/sum(size) FROM trades", "read", "VWAP all"),
    ("Q14", "SELECT date_trunc('minute', ts) m, first(price), max(price), min(price), last(price) FROM trades GROUP BY 1 ORDER BY 1", "read", "OHLC by minute"),
    ("Q15", "SELECT ts, first(price), max(price), min(price), last(price), count(*) FROM trades SAMPLE BY 1s ORDER BY ts", "read", "OHLC SAMPLE BY ~117k buckets"),
    ("Q16", "SELECT date_trunc('minute', ts) m, sym, first(price), max(price), min(price), last(price) FROM trades GROUP BY 1, 2 ORDER BY 1, 2", "read", "OHLC minute per sym"),
    ("Q17", "SELECT sum(ma) FROM (SELECT avg(price) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM trades) x", "read", "moving avg 20 by sym"),
    ("Q18", "SELECT sum(cs) FROM (SELECT sum(size) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM trades) x", "read", "cumulative sum by sym"),
    ("Q19", "SELECT count(*), max(r) FROM (SELECT rank() OVER (PARTITION BY sym ORDER BY size DESC) AS r FROM trades) x", "read", "rank by sym"),
    ("Q20", "SELECT sym, ts, price, size FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym", "read", "LATEST ON"),
    ("Q21", f"SELECT count(*) n, count(q.bid) m, avg(t.price - q.bid) d FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) WHERE t.ts >= '{D}' AND t.ts < '2026-01-08'", "read", "ASOF full day"),
    ("Q22", f"SELECT t.ts, q.bid FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) WHERE t.sym = 'SYM042' AND t.ts >= '{D}' AND t.ts < '2026-01-08'", "stream", "ASOF one sym"),
    ("Q23", f"SELECT count(*) n, count(q.bid) m, avg(q.bid) d FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WHERE t.ts >= '{D}' AND t.ts < '2026-01-08'", "read", "WINDOW JOIN full day"),
    ("Q24", f"SELECT t.ts, count(*) n, avg(q.bid) d FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WHERE t.sym = 'SYM042' AND t.ts >= '{D}' AND t.ts < '2026-01-08'", "stream", "WINDOW JOIN one sym"),
    ("Q25", f"SELECT count(*), sum(price) FROM trades WHERE sym IN ({SYMS5}) AND ts >= '{D} 10:00:00' AND ts < '{D} 10:00:02'", "read", "sym IN point lookup"),
    ("Q26", f"SELECT * FROM trades WHERE sym = 'SYM042' AND ts >= '{D}' AND ts < '2026-01-08' ORDER BY ts", "stream", "SELECT * 100k rows streaming"),
    ("Q27", "SELECT sym, exchange, count(*), sum(size) FROM trades GROUP BY 1, 2 ORDER BY 1, 2", "read", "GROUP BY sym, exchange"),
    ("Q28", "SELECT count(distinct price) FROM trades", "read", "COUNT(DISTINCT)"),
    ("Q29", "SELECT percentile_cont(0.99) WITHIN GROUP (ORDER BY price) FROM trades", "read", "percentile"),
    ("Q30", "SELECT median(price) FROM trades", "read", "median"),
    ("Q31", "SELECT count(*) FROM trades WHERE sym LIKE 'SYM0%'", "read", "LIKE filter"),
    ("Q32", "SELECT DISTINCT sym FROM trades ORDER BY sym", "read", "SELECT DISTINCT sym"),
    ("Q33", "SELECT * FROM trades ORDER BY ts DESC LIMIT 100", "read", "ORDER BY ts DESC LIMIT 100"),
    ("Q34", "INSERT INTO ph_ins SELECT * FROM trades LIMIT 10000000", "mutate", "INSERT..SELECT 10M"),
    ("Q35", "COPY (SELECT * FROM trades LIMIT 10000000) TO STDOUT", "copy", "COPY TO 10M"),
    ("Q36", "DELETE FROM trades WHERE ts >= '2026-01-05' AND ts < '2026-01-06'", "mutate", "DELETE a day"),
    ("Q37", f"UPDATE trades SET price = price * 1.000001 WHERE sym IN ({SYMS10}) AND ts >= '{D}' AND ts < '2026-01-08'", "mutate", "UPDATE 1M rows"),
    ("Q38", "VACUUM", "mutate", "VACUUM"),
    ("Q39", f"SELECT sym, count(*), sum(size), avg(price) FROM trades WHERE ts >= '{D}' AND ts < '2026-01-08' GROUP BY sym ORDER BY sym", "read", "partition-scoped group by"),
    ("Q40", f"SELECT date_trunc('hour', ts) h, sym, count(*) FROM trades WHERE sym IN ({SYMS10}) GROUP BY 1, 2 ORDER BY 1, 2", "read", "group by hour, 10 syms"),
]


def digest_rows(rows):
    h = hashlib.sha256()
    for row in rows:
        h.update("\x1f".join(repr(v) for v in row).encode("utf-8", "replace"))
        h.update(b"\x1e")
    return h.hexdigest()


def run_once(cur, sql, kind):
    t = time.perf_counter()
    if kind == "copy":
        h = hashlib.sha256()
        n = 0
        with cur.copy(sql) as cp:
            while True:
                chunk = cp.read()
                if not chunk:
                    break
                n += len(chunk)
                h.update(chunk)
        return time.perf_counter() - t, h.hexdigest(), n
    cur.execute(sql)
    if cur.description is None:
        n = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        return time.perf_counter() - t, hashlib.sha256(str(n).encode()).hexdigest(), n
    h = hashlib.sha256()
    n = 0
    while True:
        batch = cur.fetchmany(50000)
        if not batch:
            break
        h.update(digest_rows(batch).encode("ascii"))
        n += len(batch)
    return time.perf_counter() - t, h.hexdigest(), n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--out", required=True)
    ap.add_argument("--only", default="")
    ap.add_argument("--label", default="run")
    ap.add_argument("--warmup", action="store_true")
    a = ap.parse_args()
    only = set(a.only.split(",")) if a.only else None

    conn = psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=postgres",
                           autocommit=True)
    cur = conn.cursor()
    for s in SETUP:
        try:
            cur.execute(s)
        except Exception as e:
            print("SETUP FAIL", s[:60], str(e).split("\n")[0], file=sys.stderr)
    out = open(a.out, "a", buffering=1)
    for name, sql, kind, desc in QUERIES:
        if only and name not in only:
            continue
        if a.warmup:
            try:
                run_once(cur, sql, kind)
            except Exception:
                pass
        times, digests, counts, errors = [], [], [], []
        reps = 1 if kind == "mutate" else a.repeat
        for i in range(reps):
            try:
                t, d, n = run_once(cur, sql, kind)
                times.append(round(t, 4)); digests.append(d); counts.append(n)
            except Exception as e:
                errors.append(str(e).split("\n")[0][:200])
                break
        rec = {"label": a.label, "name": name, "desc": desc, "kind": kind,
               "sql": sql, "reps": reps, "times": times,
               "median": round(statistics.median(times), 4) if times else None,
               "cold": times[0] if times else None,
               "nrows": counts[0] if counts else None,
               "digest": digests[0] if digests else None,
               "stable": len(set(digests)) == 1 if digests else None,
               "errors": errors}
        out.write(json.dumps(rec) + "\n")
        print(f"{name} {desc!r:38} median={rec['median']} rows={rec['nrows']} "
              f"stable={rec['stable']} err={errors[:1]}", flush=True)
        if kind == "copy":
            cur = conn.cursor()
    out.close()
    conn.close()


if __name__ == "__main__":
    main()
