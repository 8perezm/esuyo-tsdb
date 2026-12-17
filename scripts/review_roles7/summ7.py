#!/usr/bin/env python3
"""Print SECURITY rows + severity counts for a harness JSON result."""
import json, sys
from collections import Counter
for path in sys.argv[1:]:
    rows = json.load(open(path))
    print(path, dict(Counter(r["severity"] for r in rows)), "total", len(rows))
    for r in rows:
        if r["severity"] == "SECURITY":
            print(" SEC", r["label"], "|", r.get("note", "")[:160],
                  "| PG=", r["pg"], "| ES=", r["es"])
