#!/usr/bin/env python3
"""Explicit-transaction flush_deferred path: LimitOverride install/leak.

Usage: PYTHONPATH=$HOME/bench/pyclient python3 explicit_tx_probe.py DSN LABEL
"""
import sys
import time
import psycopg

DSN, LABEL = sys.argv[1], sys.argv[2]


def say(*a):
    print(f"[{LABEL}]", *a, flush=True)


def probe(cur, name, sql, params=None, expect=None):
    t = time.time()
    try:
        if params is not None:
            cur.execute(sql, params)
        else:
            cur.execute(sql)
        try:
            cur.fetchall()
        except psycopg.ProgrammingError:
            pass
        say(f"{name}: OK {time.time()-t:.3f}s EXPECT={expect}")
    except Exception as e:
        say(f"{name}: ERR {getattr(e,'sqlstate',None)} "
            f"{str(e).strip()[:120]} {time.time()-t:.3f}s EXPECT={expect}")


c = psycopg.connect(DSN, autocommit=True)
cur = c.cursor()
cur.execute("DROP TABLE IF EXISTS et")
cur.execute("CREATE TABLE et (id LONG, v SYMBOL, pad SYMBOL)")
cur.execute("SET esuyo_query_memory_limit = '1048576'")
n = 20000
ph = ",".join(["(%s,%s,%s)"] * n)
p = tuple(v for i in range(n) for v in (i, "T", "x" * 120))
rows = [(i, "T", "x" * 120) for i in range(n)]

# coalescing is disabled inside an explicit tx -> sequential fallback (line 7800)
probe(cur, "begin", "BEGIN", expect="OK")
probe(cur, "tx-big-bind-1MiB", "INSERT INTO et VALUES " + ph, p, expect="53200")
probe(cur, "tx-small-insert", "INSERT INTO et VALUES (1,'S','s')", expect="OK")
probe(cur, "tx-count", "SELECT count(*) FROM et", expect="OK")
probe(cur, "rollback", "ROLLBACK", expect="OK")
probe(cur, "post-rollback-small", "INSERT INTO et VALUES (2,'S','s')", expect="OK")
probe(cur, "post-rollback-big", "INSERT INTO et VALUES " + ",".join(f"({i},'L','{i}.0')" for i in range(20000)),
      expect="53200")
cur.execute("SHOW esuyo_query_memory_limit")
say("show after tx", cur.fetchone()[0])
c.close()
say("EXPLICIT_TX_DONE")
