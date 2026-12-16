#!/usr/bin/env python3
"""Probe matview readability across CREATE / REFRESH / restart boundaries."""
import os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lib2 import Engine, pg_conn


def show(tag, c):
    for sql in ["SELECT * FROM mv", "SELECT count(*) FROM mv"]:
        try:
            r = c.execute(sql).fetchall()
            print(tag, sql[:22], "OK", r[:4], flush=True)
        except Exception as e:
            print(tag, sql[:22], "ERR", str(e)[:110], flush=True)


def main():
    e = Engine("probe_rst", fresh=True)
    try:
        c = e.c
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        c.execute("INSERT INTO t VALUES ('2026-12-11 10:05:00','AAA',5)")
        c.execute("CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        show("after-create", c)
        e.restart(); c = e.c
        show("restart-after-create", c)
        c.execute("REFRESH MATERIALIZED VIEW mv")
        show("after-refresh", c)
        e.restart(); c = e.c
        show("restart-after-refresh", c)
        for i in range(6):
            time.sleep(0.2)
            show("retry%d" % i, c)
    finally:
        e.stop()


if __name__ == "__main__":
    main()
