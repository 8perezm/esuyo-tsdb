#!/usr/bin/env python3
import re, statistics, sys
lines = open(sys.argv[1]).read().splitlines()
d = {}
for l in lines:
    m = re.match(r"WORKLOAD (r3-p(\d+)-(new|old)) (\S+) ([0-9.]+)", l)
    if m:
        d.setdefault(m.group(4), {}).setdefault(m.group(3), []).append(float(m.group(5)))
order = ["like_scan", "insert100k", "agg5m", "copy5m", "window", "window2",
         "agg50m", "groupby_float", "sampleby", "asof", "lateston", "orderby_float"]
print("%-16s %10s %10s %9s" % ("shape", "old_med", "new_med", "pct"))
pcts = {}
for shape in order:
    o = statistics.median(d[shape]["old"]); n = statistics.median(d[shape]["new"])
    p = (n / o - 1) * 100
    pcts[shape] = round(p, 1)
    print("%-16s %10.4f %10.4f %+8.1f%%" % (shape, o, n, p))
print("EXCEED_3PCT:", [k for k, v in pcts.items() if v > 3.0])
