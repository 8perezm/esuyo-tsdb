#!/usr/bin/env python3
"""Repro2: dense SAMPLE BY first/last vs serial when rows land in separate
COPY segments with symbol slices out of physical order."""
import subprocess, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh

BIN = sys.argv[1]; PORT = 19272; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    q = "SELECT ts, count(*), first(px), last(px), first(ts), last(ts) FROM {t} SAMPLE BY 1s"
    # segment1: CCC row late ts; segment2: AAA row early ts
    fresh(e, "fls", "CREATE TABLE fls (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("fls", "2024-03-01 00:00:00.900,CCC,333\n")
    e.copy("fls", "2024-03-01 00:00:00.100,AAA,111\n")
    print("seg CCC-then-AAA dense :", e.q(q.format(t="fls")))
    print("seg CCC-then-AAA serial:", e.q(q.format(t="fls").replace("FROM fls", "FROM fls WHERE 1=1")))
    # reversed segment order
    fresh(e, "flr", "CREATE TABLE flr (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("flr", "2024-03-01 00:00:00.100,AAA,111\n")
    e.copy("flr", "2024-03-01 00:00:00.900,CCC,333\n")
    print("seg AAA-then-CCC dense :", e.q(q.format(t="flr")))
    print("seg AAA-then-CCC serial:", e.q(q.format(t="flr").replace("FROM flr", "FROM flr WHERE 1=1")))
    # one COPY, CCC row physically first in file, AAA second (single segment)
    fresh(e, "flo", "CREATE TABLE flo (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("flo", "2024-03-01 00:00:00.900,CCC,333\n2024-03-01 00:00:00.100,AAA,111\n")
    print("one-copy CCC,AAA dense :", e.q(q.format(t="flo")))
    print("one-copy CCC,AAA serial:", e.q(q.format(t="flo").replace("FROM flo", "FROM flo WHERE 1=1")))
    # NULL sym slice ordering: NULL-sym row early ts in later segment
    fresh(e, "fln", "CREATE TABLE fln (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("fln", "2024-03-01 00:00:00.900,AAA,111\n")
    e.copy("fln", "2024-03-01 00:00:00.100,,222\n")
    print("seg AAA-then-NULL dense :", e.q(q.format(t="fln")))
    print("seg AAA-then-NULL serial:", e.q(q.format(t="fln").replace("FROM fln", "FROM fln WHERE 1=1")))
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
