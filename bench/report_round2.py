#!/usr/bin/env python3
"""Print the slowest queries from a perf_hunt.py jsonl result file."""
import json
import sys

path = sys.argv[1]
rows = [json.loads(line) for line in open(path)]
rows = [r for r in rows if r.get("median") is not None]
rows.sort(key=lambda r: -r["median"])
for r in rows[:20]:
    print("%4s %8.4fs  %s" % (r["name"], r["median"], r["desc"]))
