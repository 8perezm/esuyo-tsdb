#!/usr/bin/env python3
"""Stress the global POSIX-zone registry with many distinct SET TIME ZONE
values on 16 connections, checking for leaks/deadlocks and bounded memory.

Usage: python3 concurrency.py [es_port] [count]
"""
import os, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *

ES_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19762
COUNT = int(sys.argv[2]) if len(sys.argv) > 2 else 200000
THREADS = 16

s = Server(ES_PORT, "conc").start()
pg = pgconn()

def rss(pid):
    try:
        for line in open("/proc/%d/status" % pid):
            if line.startswith("VmRSS:"): return int(line.split()[1])
    except Exception: pass
    return -1

def stress(cx, label, maker, count):
    cx.execute("SET TIME ZONE 'UTC'")
    errs = []
    barrier = threading.Barrier(THREADS)
    counter = [0]
    lock = threading.Lock()
    def worker(tid):
        try:
            conn = (cx if False else None)
            # One connection per thread (cx is the shared template DSN/callable)
            conn = maker()
            cur = conn.cursor()
            barrier.wait(timeout=60)
            for _ in range(count // THREADS):
                with lock:
                    counter[0] += 1
                    n = counter[0]
                cur.execute("SET TIME ZONE '%s'" % maker.zone(n))
                cur.execute("SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE '%s')::text" % maker.zone(n))
                cur.fetchall()
            conn.close()
        except Exception as e:
            errs.append((tid, repr(e)))
    ts = [threading.Thread(target=worker, args=(i,)) for i in range(THREADS)]
    t0 = time.time()
    for t in ts: t.start()
    for t in ts: t.join(timeout=300)
    alive = sum(1 for t in ts if t.is_alive())
    print("%s threads=%d count=%d elapsed=%.1fs alive=%d errs=%d %s" %
          (label, THREADS, count, time.time() - t0, alive, len(errs), errs[:3]), flush=True)
    return alive, errs

class ZoneMaker:
    def __init__(self, base): self.base = base
    def zone(self, n): return self.base % n
    def __call__(self):
        return psycopg.connect(host="127.0.0.1", port=ES_PORT, user="esuyo",
                               password=PWD, dbname="esuyo", autocommit=True)
esmaker = ZoneMaker("<Z%d>-05")
es_rss0 = rss(s.p.pid)
print("ES RSS start", es_rss0, "KB", flush=True)
alive, errs = stress(s.cur, "ES", esmaker, COUNT)
es_rss1 = rss(s.p.pid)
print("ES RSS end", es_rss1, "KB growth", es_rss1 - es_rss0, "KB", flush=True)

# PG baseline (smaller count; PG does not intern zone names)
class PGMaker:
    def __init__(self): self.dsn = PG_DSN
    def zone(self, n): return "<Z%d>-05" % n
    def __call__(self): return psycopg.connect(PG_DSN, autocommit=True)
pgmaker = PGMaker()
stress(pg.cursor(), "PG", pgmaker, min(COUNT, 20000))

s.stop(); pg.close()
