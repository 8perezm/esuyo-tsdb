#!/usr/bin/env python3
"""Compare div campaign outputs by signature and print differences."""
import os
import sys

W = os.path.expanduser("~/bench/wt-review-fuzz-sql6-srv/results")

def load(name, cols):
    d = {}
    for line in open(os.path.join(W, name)):
        parts = line.rstrip("\n").split("\t")
        if len(parts) < cols:
            continue
        d[parts[0]] = parts[-1]
    return d

def cmp(a_name, b_name, cols, label, show=True):
    a, b = load(a_name, cols), load(b_name, cols)
    keys = sorted(set(a) | set(b))
    diffs = [(k, a.get(k), b.get(k)) for k in keys if a.get(k) != b.get(k)]
    print(f"=== {label}: {len(diffs)} diffs of {len(keys)} ({a_name} vs {b_name})")
    if show:
        for k, av, bv in diffs:
            print(f"  {k}: A={av} B={bv}")
    return diffs

if __name__ == "__main__":
    # 59-shape (2 cols: tag, result)
    cmp("final-dz59.txt", "pg-dz59.txt", 2, "FINAL vs PG (59)", show=True)
    cmp("final-dz59.txt", "main-dz59.txt", 2, "FINAL vs MAIN (59)", show=True)
    cmp("prev-dz59.txt", "pg-dz59.txt", 2, "PREV vs PG (59)", show=False)
    cmp("final-dz59.txt", "prev-dz59.txt", 2, "FINAL vs PREV (59)", show=True)
    # 392 (3 cols: sig, sql, result)
    cmp("final-dz392.txt", "pg-dz392.txt", 3, "FINAL vs PG (392)", show=True)
    cmp("final-dz392.txt", "main-dz392.txt", 3, "FINAL vs MAIN (392)", show=True)
    cmp("final-dz392.txt", "prev-dz392.txt", 3, "FINAL vs PREV (392)", show=False)
