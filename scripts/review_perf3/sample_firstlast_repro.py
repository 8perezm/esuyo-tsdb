#!/usr/bin/env python3
"""Minimal repro: dense keyless SAMPLE BY first()/last() visit order.

Two rows in the same 1s bucket, different symbol slices on a
CLUSTER BY (sym) table, inserted so storage order (sym-major) disagrees
with ts order:
  AAA row: ts=...00.900 px=111   (stored in AAA slice -> visited first in storage order)
  BBB row: ts=...00.100 px=222   (earlier ts, later slice)
Dense kernel visits storage order -> first(px)=111, last(px)=222.
Serial/generic kernel result is printed for comparison.
Also repeats on an unclustered table with shuffled insertion order.
"""
import subprocess, sys, os, time, socket
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh

BIN = sys.argv[1]
PORT = 19271
WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    fresh(e, "fl", "CREATE TABLE fl (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("fl", "2024-03-01 00:00:00.900,AAA,111\n2024-03-01 00:00:00.100,BBB,222\n")
    q = "SELECT ts, count(*), first(px), last(px), first(ts), last(ts) FROM fl SAMPLE BY 1s"
    qw = q.replace("FROM fl", "FROM fl WHERE 1=1")
    print("clustered dense :", e.q(q))
    print("clustered serial:", e.q(qw))
    # same rows, insertion order swapped (BBB first in file)
    fresh(e, "fl2", "CREATE TABLE fl2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    e.copy("fl2", "2024-03-01 00:00:00.100,BBB,222\n2024-03-01 00:00:00.900,AAA,111\n")
    q2 = q.replace("fl", "fl2"); qw2 = qw.replace("fl", "fl2")
    print("clustered2 dense :", e.q(q2))
    print("clustered2 serial:", e.q(qw2))
    # unclustered, shuffled storage
    fresh(e, "flu", "CREATE TABLE flu (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
    e.copy("flu", "2024-03-01 00:00:00.900,AAA,111\n2024-03-01 00:00:00.100,BBB,222\n")
    qu = q.replace("fl", "flu"); qwu = qw.replace("fl", "flu")
    print("unclustered dense :", e.q(qu))
    print("unclustered serial:", e.q(qwu))
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
