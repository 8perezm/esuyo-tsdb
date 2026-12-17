#!/usr/bin/env python3
"""Summarise A/B/A/B perf_roles4.py JSON runs (old vs new, superuser/role)."""
import json, statistics, sys

files = sys.argv[1:]
data = [json.load(open(f)) for f in files]
for d in data:
    print(d["tag"], "rows", d.get("loaded_rows"), "load_ms", round(d.get("copy_load_ms", 0), 1))
    for k in ("agg_superuser_ms", "agg_role_ms", "point_superuser_ms", "point_role_ms",
              "ins_point_superuser_ms", "ins_point_role_ms"):
        if k in d:
            print("  ", k, "median", round(d[k]["median"], 4), "best", round(d[k]["best"], 4))
    if "inserts_ms" in d:
        print("   inserts_ms", round(d["inserts_ms"], 1), "rate", round(d["inserts_per_sec"], 1))
    if "role_setup_error" in d:
        print("   role_setup_error", d["role_setup_error"][:100])

by = {}
for d in data:
    prefix = "old" if d["binary"].endswith("review-int14/esuyo-server") else "new"
    by.setdefault(prefix, []).append(d)

def med(prefix, key):
    vals = [d[key]["median"] for d in by.get(prefix, []) if key in d]
    return statistics.median(vals) if vals else None

print("\n=== medians across runs ===")
for k in ("agg_superuser_ms", "agg_role_ms", "point_superuser_ms", "point_role_ms",
          "ins_point_superuser_ms", "ins_point_role_ms"):
    print(k, "old", med("old", k), "new", med("new", k))
print("inserts_ms old", statistics.median([d["inserts_ms"] for d in by.get("old", [])]) if by.get("old") else None,
      "new", statistics.median([d["inserts_ms"] for d in by.get("new", [])]) if by.get("new") else None)
