#!/usr/bin/env python3
"""Probe whether matview reads after CREATE/REFRESH fail with stale handle."""
import sys, os, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "review_matviews"))
from lib import Server, q, try_sql

def main():
    s = Server("probe_stale")
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5),('2026-12-11 11:05:00','BBB',7)")
        for ddl in [
            "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h",
            "SELECT * FROM t",
            "SELECT sym, date_trunc('hour', ts) AS b, SUM(qty) AS s FROM t GROUP BY sym, date_trunc('hour', ts)",
        ]:
            try:
                try_sql(c, "DROP MATERIALIZED VIEW IF EXISTS mv")
            except Exception:
                pass
            ok, e = try_sql(c, "CREATE MATERIALIZED VIEW mv AS " + ddl)
            print("CREATE", ddl[:40], ok, e, flush=True)
            for i in range(20):
                ok, e = try_sql(c, "SELECT * FROM mv")
                print("  read %d: %s %s" % (i, ok, str(e)[:100]), flush=True)
                if ok:
                    print("  rows:", q(c, "SELECT * FROM mv"), flush=True)
                    break
                time.sleep(0.05)
            ok, e = try_sql(c, "REFRESH MATERIALIZED VIEW mv")
            print("REFRESH", ok, str(e)[:100], flush=True)
            for i in range(20):
                ok, e = try_sql(c, "SELECT * FROM mv")
                print("  reread %d: %s %s" % (i, ok, str(e)[:100]), flush=True)
                if ok:
                    print("  rows:", q(c, "SELECT * FROM mv"), flush=True)
                    break
                time.sleep(0.05)
            try:
                c2 = s.conn()
                ok, e = try_sql(c2, "SELECT * FROM mv")
                print("  freshconn:", ok, str(e)[:100], flush=True)
                c2.close()
            except Exception as ex:
                print("  freshconn ERR", ex, flush=True)
    finally:
        s.stop()

if __name__ == "__main__":
    main()
