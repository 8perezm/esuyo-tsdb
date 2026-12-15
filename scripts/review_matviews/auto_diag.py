#!/usr/bin/env python3
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql
s = Server("autodiag", extra_args=["--log-queries"])
try:
    c = s.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {Q}")
    q(c, "ALTER TABLE t DROP COLUMN qty")
    time.sleep(1.2)
    p = s.dir/".matviews"/"amv.meta"
    for i in range(8):
        ok, r = try_sql(c, "SELECT 1")
        meta = p.read_text()
        inv = [ln for ln in meta.splitlines() if ln.startswith("last_refresh") or ln.startswith("auto_refresh") or ln.startswith("invalid") or ln.startswith("name")]
        time.sleep(0.1)
        print(f"i={i} meta={inv}", flush=True)
    time.sleep(0.2)
    lines = s.log.read_text(errors="replace").splitlines()
    print("LOG lines total:", len(lines), flush=True)
    for l in lines[-40:]:
        print("  LOG:", l[:200], flush=True)
finally:
    s.stop()
