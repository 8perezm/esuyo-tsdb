#!/usr/bin/env python3
"""50+ finance-style queries from main's finance acceptance scenarios.

Loads one deterministic small dataset into an esuyo server and records every
result in a canonical form, so two binaries (main vs branch) can be compared
byte for byte.  Covers SAMPLE BY with all FILL modes, LATEST ON, ASOF JOIN,
window VWAP, decimal sums, float sums, division by zero/NULL/NaN/Inf/-0.0.

Usage: finance5.py <bin> <port> <out>
"""
import math
import struct
import subprocess
import sys
import time

import psycopg

BIN, PORT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]

TRADES = [
    ("A", "2026-03-02 14:30:00", 100.0, 1000, "X", "B"),
    ("A", "2026-03-02 14:31:00", 101.0, 2000, "X", "S"),
    ("A", "2026-03-02 14:33:00", 103.0, 1500, "Y", "B"),
    ("A", "2026-03-02 14:34:00", 105.0, 500, "Y", "S"),
    ("B", "2026-03-02 14:30:00", 50.0, 100, "X", "B"),
    ("B", "2026-03-02 14:32:00", 52.0, 200, "Y", "S"),
    ("A", "2026-03-09 13:30:00", 110.0, 800, "X", "B"),
    ("A", "2026-03-09 13:31:00", 111.0, 900, "X", "S"),
]
QUOTES = [
    ("A", "2026-03-02 14:30:30", 99.5, 100.5, 10, 30),
    ("A", "2026-03-02 14:31:30", 100.5, 101.5, 3, 1),
    ("A", "2026-03-02 14:32:30", 101.5, 102.5, 0, 0),
    ("A", "2026-03-02 14:33:30", 102.5, 103.5, 7, 2),
    ("B", "2026-03-02 14:30:30", 49.5, 50.5, 5, 5),
]
PROBE = [
    ("2026-03-02 14:30", 100.0, 1),
    ("2026-03-02 14:32", 102.0, 2),
    ("2026-03-02 14:34", 104.0, 1),
]

QUERIES = [
    # A: plain aggregates / finance functions
    ("A01", "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"),
    ("A02", "SELECT sym, avg(px) FROM trades GROUP BY sym ORDER BY sym"),
    ("A03", "SELECT sym, vwap(px, qty) FROM trades GROUP BY sym ORDER BY sym"),
    ("A04", "SELECT sym, wavg(qty, px) FROM trades GROUP BY sym ORDER BY sym"),
    ("A05", "SELECT sym, weighted_sum(qty, px) FROM trades GROUP BY sym ORDER BY sym"),
    ("A06", "SELECT sym, min(px), max(px) FROM trades GROUP BY sym ORDER BY sym"),
    ("A07", "SELECT sym, stddev_samp(px), var_pop(px) FROM trades GROUP BY sym ORDER BY sym"),
    ("A08", "SELECT venue, side, count(*), sum(qty) FROM trades GROUP BY venue, side ORDER BY venue, side"),
    ("A09", "SELECT date_trunc('day', ts) AS d, count(*) FROM trades GROUP BY d ORDER BY d"),
    ("A10", "SELECT sym, count(DISTINCT venue) FROM trades GROUP BY sym ORDER BY sym"),
    ("A11", "SELECT count(*), sum(qty), avg(px) FROM trades"),
    ("A12", "SELECT sym, sum(px * qty), sum(qty) FROM trades GROUP BY sym ORDER BY sym"),
    # B: SAMPLE BY and FILL modes
    ("B01", "SELECT ts, sym, first(px), max(px), min(px), last(px), sum(qty), count(*) FROM trades SAMPLE BY 1m ORDER BY ts, sym"),
    ("B02", "SELECT ts, sum(qty) FROM trades SAMPLE BY 5m ORDER BY ts"),
    ("B03", "SELECT ts, vwap(px, qty) FROM trades SAMPLE BY 5m ORDER BY ts"),
    ("B04", "SELECT ts, avg(px), count(*) FROM probe_t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts"),
    ("B05", "SELECT ts, avg(px), count(*) FROM probe_t SAMPLE BY 1m FILL(NULL) ORDER BY ts"),
    ("B06", "SELECT ts, avg(px), count(*) FROM probe_t SAMPLE BY 1m FILL(PREV) ORDER BY ts"),
    ("B07", "SELECT ts, avg(px), count(*) FROM probe_t SAMPLE BY 1m FILL(CONST 0) ORDER BY ts"),
    ("B08", "SELECT ts, sym, avg(px) FROM trades SAMPLE BY 15m FILL(LINEAR) ORDER BY ts, sym"),
    ("B09", "SELECT ts, sum(px*qty)/sum(qty) FROM trades SAMPLE BY 1h ORDER BY ts"),
    ("B10", "SELECT ts, count(*) FROM trades SAMPLE BY 1h FILL(LINEAR) ORDER BY ts"),
    # C: LATEST ON
    ("C01", "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"),
    ("C02", "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym, venue ORDER BY sym, venue"),
    ("C03", "SELECT count(*) FROM trades LATEST ON ts PARTITION BY sym"),
    ("C04", "SELECT sym, first(px), last(px) FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"),
    # D: ASOF JOIN
    ("D01", "SELECT count(*) FROM trades ASOF JOIN quotes ON (trades.sym = quotes.sym)"),
    ("D02", "SELECT trades.sym, trades.ts, quotes.bid FROM trades ASOF JOIN quotes ON (trades.sym = quotes.sym) ORDER BY trades.ts, trades.sym"),
    ("D03", "SELECT count(quotes.bid) FROM trades ASOF JOIN quotes ON (trades.sym = quotes.sym)"),
    ("D04", "SELECT count(*) FROM trades ASOF JOIN quotes ON (trades.sym = quotes.sym) TOLERANCE 60s"),
    ("D05", "SELECT avg(quotes.bid) FROM trades ASOF JOIN quotes ON (trades.sym = quotes.sym)"),
    ("D06", "SELECT sym, avg(q.bid - q.ask) FROM trades ASOF JOIN quotes q ON (trades.sym = q.sym) GROUP BY sym ORDER BY sym"),
    # E: window VWAP / moving windows
    ("E01", "SELECT id, avg(px) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM trades ORDER BY ts"),
    ("E02", "SELECT sym, ts, sum(px*qty) OVER (PARTITION BY sym ORDER BY ts ROWS UNBOUNDED PRECEDING) FROM trades ORDER BY sym, ts"),
    ("E03", "SELECT sym, ts, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM trades ORDER BY sym, ts"),
    ("E04", "SELECT sym, ts, first_value(px) OVER (PARTITION BY sym ORDER BY ts) FROM trades ORDER BY sym, ts"),
    ("E05", "SELECT sym, ts, max(px) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) FROM trades ORDER BY sym, ts"),
    ("E06", "SELECT ts, sum(qty) OVER (ORDER BY ts) FROM trades ORDER BY ts"),
    # F: decimal arithmetic fast paths / numeric group keys
    ("F01", "SELECT sym, sum(qty * 1.0) FROM trades GROUP BY sym ORDER BY sym"),
    ("F02", "SELECT sym, avg(qty * 1.0 / 1000) FROM trades GROUP BY sym ORDER BY sym"),
    ("F03", "SELECT bsz * 1.0 / (bsz + asz) FROM quotes ORDER BY ts"),
    ("F04", "SELECT avg(bsz * CAST(1.0 AS double) / (bsz + asz)) FROM quotes"),
    ("F05", "SELECT bsz, asz, bsz * 1.0 / (bsz + asz) FROM quotes ORDER BY ts"),
    ("F06", "SELECT sum(qty), sum(qty::double), sum(qty * 1) FROM trades"),
    # G: division by zero / NULL / NaN / Inf / -0.0 in finance expressions
    ("G01", "SELECT bsz / asz FROM quotes ORDER BY ts"),
    ("G02", "SELECT asz / bsz FROM quotes ORDER BY ts"),
    ("G03", "SELECT count(*) FROM quotes WHERE bsz * 1.0 / (bsz + asz) > 0.1"),
    ("G04", "SELECT ts, bsz / 0 FROM quotes ORDER BY ts"),
    ("G05", "SELECT ts, bsz / 0.0 FROM quotes ORDER BY ts"),
    ("G06", "SELECT ts, bsz / 0.0::double FROM quotes ORDER BY ts"),
    ("G07", "SELECT ts, 'NaN'::double / 0.0::double FROM quotes ORDER BY ts"),
    ("G08", "SELECT sum(CASE WHEN asz = 0 THEN 0 ELSE bsz * 1.0 / asz END) FROM quotes"),
    ("G09", "SELECT ts, -0.0 / asz FROM quotes ORDER BY ts"),
    ("G10", "SELECT ts, 'Infinity'::double / asz FROM quotes ORDER BY ts"),
    # H: weighted aggregate empty groups / first-for-date / misc
    ("H01", "SELECT sym, weighted_sum(qty, px), vwap(px, qty) FROM trades WHERE ts > '2027-01-01' GROUP BY sym ORDER BY sym"),
    ("H02", "SELECT sym, sum(qty) FROM trades GROUP BY sym HAVING sum(qty) > 0 ORDER BY sym"),
    ("H03", "SELECT sym, first(px) FROM trades GROUP BY sym ORDER BY sym"),
    ("H04", "SELECT sym, ts, px FROM trades WHERE ts >= '2026-03-02' LATEST ON ts PARTITION BY sym ORDER BY sym"),
    ("H05", "SELECT count(*) FROM trades WHERE px > 0 AND qty > 0"),
    ("H06", "SELECT sym, px / 0.0::double FROM trades ORDER BY sym, ts"),
]


def enc(v):
    if v is None:
        return "N"
    if isinstance(v, bool):
        return "T" if v else "F"
    if isinstance(v, int):
        return "I" + str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Inf" if v > 0 else "-Inf"
        if v == 0.0 and math.copysign(1.0, v) < 0:
            return "-0"
        return "F" + struct.pack(">d", v).hex()
    return "S" + str(v)


def run(cur, sql):
    try:
        cur.execute(sql)
        rows = cur.fetchall()
        try:
            cur.execute("SELECT 1")
        except Exception:
            pass
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        try:
            cur.connection.rollback()
        except Exception:
            pass
        return "ERR:" + str(state)


def main():
    log = open("/dev/shm/fin-%d.log" % PORT, "ab")
    proc = subprocess.Popen(
        [BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % PORT,
         "--auth", "trust", "--user", "esuyo"],
        stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    try:
        conn = None
        for _ in range(300):
            try:
                conn = psycopg.connect(
                    "host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % PORT,
                    autocommit=True, connect_timeout=2)
                conn.cursor().execute("SELECT 1")
                break
            except Exception:
                time.sleep(0.2)
        if conn is None:
            raise RuntimeError("esuyo not ready")
        cur = conn.cursor()
        cur.execute("CREATE TABLE trades(sym symbol, ts timestamp, px float8, qty long, venue symbol, side symbol)")
        cur.execute("CREATE TABLE quotes(sym symbol, ts timestamp, bid float8, ask float8, bsz bigint, asz bigint)")
        cur.execute("CREATE TABLE probe_t(ts timestamp, px float8, n long)")
        cur.execute("INSERT INTO trades VALUES " + ",".join(
            "('%s','%s',%s,%s,'%s','%s')" % r for r in TRADES))
        cur.execute("INSERT INTO quotes VALUES " + ",".join(
            "('%s','%s',%s,%s,%s,%s)" % r for r in QUOTES))
        cur.execute("INSERT INTO probe_t VALUES " + ",".join(
            "('%s',%s,%s)" % r for r in PROBE))
        with open(OUT, "w") as f:
            for sig, sql in QUERIES:
                f.write("%s\t%s\n" % (sig, run(cur, sql)))
        print("WROTE %d -> %s" % (len(QUERIES), OUT))
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=10)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        log.close()


if __name__ == "__main__":
    main()
