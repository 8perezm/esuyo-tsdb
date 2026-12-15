#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def main():
    s = Server("tz")
    try:
        c = s.conn()
        c2 = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMPTZ, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-03-08 06:30:00+00','AAA',5),('2026-03-08 07:30:00+00','AAA',7),('2026-11-01 05:30:00+00','AAA',1),('2026-11-01 06:30:00+00','AAA',2)")
        Q = "SELECT date_trunc('hour', ts) AS b, SUM(qty), COUNT(*) FROM t GROUP BY date_trunc('hour', ts)"
        # session zone Kolkata (+05:30)
        q(c, "SET TIME ZONE 'Asia/Kolkata'")
        q(c2, "SET TIME ZONE 'Asia/Kolkata'")
        print("create", try_sql(c, f"CREATE MATERIALIZED VIEW mv AS {Q}"), flush=True)
        def cmp(tag):
            live = rows_sorted(c, Q)
            mv = rows_sorted(c, "SELECT * FROM mv")
            print(tag, "MATCH" if live==mv else "DIVERGED", flush=True)
            if live != mv: print("  live:", live, "\n  mv:", mv, flush=True)
            else: print("  rows:", live[:8], flush=True)
        cmp("initial kolkata")
        # append late row into existing bucket and new bucket; refresh on Kolkata conn
        q(c, "INSERT INTO t VALUES ('2026-03-08 06:45:00+00','BBB',11),('2026-03-08 05:15:00+00','CCC',13),('2026-11-01 06:15:00+00','DDD',17)")
        ok, r = try_sql(c, "REFRESH MATERIALIZED VIEW mv")
        print("refresh1", ok, r, flush=True)
        cmp("after append kolkata")

        # refresh on a UTC connection (no SET) changes results?
        ok, r = try_sql(c2, "REFRESH MATERIALIZED VIEW mv")
        print("refresh on UTC conn", ok, r, flush=True)
        live_utc = rows_sorted(c2, Q)
        mv_after_utc = rows_sorted(c, "SELECT * FROM mv")
        print("UTC refresh stored:", mv_after_utc, flush=True)
        print("live run on Kolkata conn:", rows_sorted(c, Q), flush=True)
        print("live run on UTC conn:", live_utc, flush=True)

        # DST NY append then refresh in NY
        c3 = s.conn(); c3.execute("SET TIME ZONE 'America/New_York'")
        q(c3, "DROP MATERIALIZED VIEW mv")
        q(c3, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        q(c3, "INSERT INTO t VALUES ('2026-03-08 06:10:00+00','AAA',100),('2026-11-01 05:10:00+00','BBB',200),('2026-11-01 06:10:00+00','CCC',300)")
        ok, r = try_sql(c3, "REFRESH MATERIALIZED VIEW mv")
        live = rows_sorted(c3, Q); mvr = rows_sorted(c3, "SELECT * FROM mv")
        print("NY dst", "MATCH" if live==mvr else "DIVERGED", flush=True)
        if live != mvr: print("  live:", live, "\n  mv:", mvr, flush=True)
    finally:
        s.stop()

if __name__ == "__main__":
    main()
