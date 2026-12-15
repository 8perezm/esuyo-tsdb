#!/usr/bin/env python3
"""Syntax probe: create tiny trades/quotes and try every perf_hunt query once."""
import socket
import subprocess
import sys
import time

import psycopg

BIN = sys.argv[1]
s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
srv = subprocess.Popen([BIN, "--data-dir", ":memory:", "--auth", "trust",
                        "--listen", f"127.0.0.1:{port}"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
c = None
for _ in range(120):
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
                            autocommit=True)
        break
    except Exception:
        time.sleep(0.1)
if c is None:
    print("CONNECT FAIL"); srv.terminate(); sys.exit(1)

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from perf_hunt import QUERIES, SETUP

cur = c.cursor()
setup_sql = [
    "CREATE TABLE trades (ts timestamp, sym symbol, px double, qty long)",
    "CREATE TABLE quotes (ts timestamp, sym symbol, bid double, ask double, bsize long, asize long)",
] + SETUP
for q in setup_sql:
    try:
        cur.execute(q)
    except Exception as e:
        print("SETUP FAIL", q[:70], str(e).split("\n")[0])
for i in range(6):
    sym = f"S{i:04d}"
    cur.execute("INSERT INTO trades VALUES (%s,%s,%s,%s)",
                (f"2026-01-10 09:30:{i:02d}", sym, 100.0 + i, 10 + i))
    cur.execute("INSERT INTO quotes VALUES (%s,%s,%s,%s,%s,%s)",
                (f"2026-01-10 09:30:{i:02d}", sym, 99.0 + i, 101.0 + i, 5, 5))

for name, sql, kind, desc in QUERIES:
    if kind == "mutate" and name in ("Q34", "Q36", "Q37", "Q38"):
        # still probe syntax but on tiny data where possible
        pass
    try:
        if kind == "copy":
            with cur.copy(sql) as cp:
                cp.read()
            print("OK  ", name, desc)
            continue
        cur.execute(sql)
        if cur.description:
            rows = cur.fetchmany(2)
            sample = str(rows)[:60]
        else:
            sample = f"rowcount={cur.rowcount}"
        print("OK  ", name, desc, "|", sample)
    except Exception as e:
        print("FAIL", name, desc, "->", str(e).split("\n")[0][:160])
c.close(); srv.terminate(); srv.wait(timeout=10)
