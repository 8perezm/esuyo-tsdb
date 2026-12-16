#!/usr/bin/env python3
"""Repro: kill -9 during ALTER MATERIALIZED VIEW ... RENAME; after restart the
pg_matviews record for the new name exists but the new name is unreadable."""
import os, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lib2 import Engine

for attempt in range(12):
    e = Engine("rencrash_%d" % attempt, fresh=True)
    try:
        c = e.c
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        c.execute("INSERT INTO t (ts,sym,qty) VALUES ('2026-12-11 10:00:00','AAA',5)")
        c.execute("CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
        th = threading.Thread(target=lambda: (lambda cc: cc.execute("ALTER MATERIALIZED VIEW mv RENAME TO mv2"))(e.conn()), daemon=True)
        th.start()
        time.sleep(0.004 + attempt * 0.003)
        e.srv.kill9()
        th.join(timeout=5)
        e.srv.start()
        c = e.c
        try:
            rows = c.execute("SELECT matviewname FROM pg_matviews").fetchall()
        except Exception as ex:
            print("REPRO attempt=%d pg_matviews ERR %s" % (attempt, str(ex)[:100]), flush=True)
            continue
        outcome = {}
        for name in ("mv", "mv2"):
            try:
                outcome[name] = ("OK", c.execute("SELECT * FROM %s" % name).fetchall())
            except Exception as ex:
                outcome[name] = ("ERR", str(ex)[:100])
        if any(v[0] == "ERR" for v in outcome.values()) and rows:
            print("REPRO attempt=%d pg_matviews=%s outcome=%s" % (attempt, rows, outcome), flush=True)
            break
        print("attempt=%d pg_matviews=%s outcome=%s" % (attempt, rows, outcome), flush=True)
    finally:
        e.stop()
