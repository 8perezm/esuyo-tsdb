#!/usr/bin/env python3
"""Sum env-gated UNIQUE phase timings from a server log."""
import re
import sys

text = open(sys.argv[1]).read()
pairs = re.findall(r"land unique: ([0-9.]+)(ms|µs)", text)
total = sum(float(v) * (1 if u == "ms" else 0.001) for v, u in pairs)
print("n=%d total_land_ms=%.1f" % (len(pairs), total))
for m in re.findall(r"commit unique check: ([0-9.]+)(ms|µs)", text):
    print("commit:", m)
