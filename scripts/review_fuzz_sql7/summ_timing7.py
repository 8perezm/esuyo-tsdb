#!/usr/bin/env python3
import os
import re
import statistics
from collections import defaultdict

W = os.path.expanduser("~/bench/wt-review-fuzz-sql7")
d = defaultdict(list)
for fn in ("timing-r1-3.txt", "timing-r4-6.txt", "timing-r7-9.txt"):
    for line in open(os.path.join(W, fn)):
        m = re.search(r"WORKLOAD r(\d+)-(\w+) (\w+) median=([\d.]+)", line)
        if m:
            d[(m.group(3), m.group(2))].append(float(m.group(4)))

shapes = ["window", "window2", "groupby_float", "orderby_float", "agg5m"]
bins = ["int14", "main", "prev", "final"]
print("%-16s %8s %8s %8s %8s | %8s %8s %8s" %
      ("shape", "int14", "main", "prev", "final", "f/main", "f/prev", "p/main"))
for s in shapes:
    med = {b: statistics.median(d[(s, b)]) for b in bins}
    fmt = lambda b: "%.4f" % med[b]
    print("%-16s %8s %8s %8s %8s | %+7.1f%% %+7.1f%% %+7.1f%%" %
          (s, fmt("int14"), fmt("main"), fmt("prev"), fmt("final"),
           (med["final"] / med["main"] - 1) * 100,
           (med["final"] / med["prev"] - 1) * 100,
           (med["prev"] / med["main"] - 1) * 100))
