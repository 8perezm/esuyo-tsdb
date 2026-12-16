#!/usr/bin/env python3
import re, sys, statistics, collections
fn = sys.argv[1]
d = collections.defaultdict(lambda: {"new": [], "old": []})
for line in open(fn, errors="replace"):
    m = re.search(r"WORKLOAD (\S+) (\S+) ([0-9.]+) (\S+)", line)
    if not m: continue
    tag, name, dt, res = m.groups()
    side = "old" if "-old" in tag else "new"
    d[name][side].append(float(dt))
print(f"{'shape':18s} {'old_med':>10s} {'new_med':>10s} {'pct':>8s}  n")
for name in sorted(d):
    o, n = d[name]["old"], d[name]["new"]
    if not o or not n: continue
    om, nm = statistics.median(o), statistics.median(n)
    pct = (nm / om - 1) * 100
    flag = " ***" if pct > 3 else ""
    print(f"{name:18s} {om:10.4f} {nm:10.4f} {pct:+7.1f}%  {len(o)}/{len(n)}{flag}")
