#!/usr/bin/env python3
"""Bounded measurement of the global POSIX-zone registry growth (F10).

Feeds N distinct POSIX zone spellings on one connection and records RSS and
elapsed time per batch, for both esuyo and PG18.  RSS that rises with each
batch and per-batch time that grows with the registry size confirm the
O(n^2) interning / unbounded Vec described in F10.

Usage: python3 registry_growth.py [es_port] [batch] [batches]
"""
import sys, os, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *

ES_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19784
BATCH = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
BATCHES = int(sys.argv[3]) if len(sys.argv) > 3 else 6

def rss(pid):
    for line in open("/proc/%d/status" % pid):
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return -1

def run_batches(cur, tag, dsn_pid, label):
    r0 = rss(dsn_pid) if dsn_pid else -1
    print("%s %s RSS0=%d KB" % (tag, label, r0), flush=True)
    counter = [0]
    for b in range(BATCHES):
        t0 = time.time()
        cur.execute("SET TIME ZONE 'UTC'")
        for _ in range(BATCH):
            counter[0] += 1
            z = "<Z%d>-05" % counter[0]
            cur.execute("SET TIME ZONE '%s'" % z)
            cur.execute("SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text" % z)
            cur.fetchall()
        dt = time.time() - t0
        r1 = rss(dsn_pid) if dsn_pid else -1
        print("%s %s batch=%d zones=%d elapsed=%.2fs RSS=%d KB (+%d)" %
              (tag, label, b + 1, counter[0], dt, r1, r1 - r0), flush=True)

s = Server(ES_PORT, "growth").start()
run_batches(s.cur, "ES", s.p.pid, "esuyo")
s.stop()

pg = pgconn()
run_batches(pg.cursor(), "PG", None, "pg18")
pg.close()
