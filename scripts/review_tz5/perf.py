#!/usr/bin/env python3
"""Per-row AT TIME ZONE / extract / to_char timing on one engine.
Usage: python3 perf.py <port> <label> [rows]
Build is done outside; run under ~/bench/run/quiet for measurement.
"""
import os, sys, time, subprocess
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *

PORT = int(sys.argv[1]); LABEL = sys.argv[2]
ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 1000000
s = Server(PORT, "perf" + LABEL).start()
c = s.cur
run(c, "SET TIME ZONE 'America/New_York'")
run(c, "DROP TABLE IF EXISTS ptz")
run(c, "CREATE TABLE ptz(ts TIMESTAMPTZ, v DOUBLE)")
t0 = time.time()
run(c, "INSERT INTO ptz SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' + (i * interval '1 second'), i FROM generate_series(1,%d) i" % ROWS)
print("%s load %.2fs" % (LABEL, time.time()-t0), flush=True)
QUERIES = [
 ("atz", "SELECT count(atz) FROM (SELECT ts AT TIME ZONE 'America/New_York' AS atz FROM ptz) q"),
 ("extract", "SELECT sum(extract(hour FROM ts)) FROM ptz"),
 ("tochar", "SELECT count(to_char(ts,'YYYY-MM-DD HH24:MI:SS')) FROM ptz"),
 ("plain", "SELECT sum(v) FROM ptz"),
]
for name, q in QUERIES:
    run(c, q)  # warm
    t0 = time.time(); r, e = run(c, q); dt = time.time()-t0
    print("%s %s %.3fs rows=%d err=%s result=%s" % (LABEL, name, dt, ROWS, e, str(r)[:80]), flush=True)
s.stop()
