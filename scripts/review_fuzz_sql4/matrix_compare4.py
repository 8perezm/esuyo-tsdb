#!/usr/bin/env python3
"""Compare mismatch sets between two matrix reports (main vs branch)."""
import json, sys, collections

def load(fn):
    r = json.load(open(fn))
    bad = {}
    for m in r["mismatches"]:
        bad[m["sql"]] = m["class"]
    return r["counts"], bad

if __name__ == "__main__":
    a, b = sys.argv[1], sys.argv[2]
    ca, ba = load(a)
    cb, bb = load(b)
    print("MAIN counts ", ca)
    print("BRANCH counts", cb)
    reg = set(bb) - set(ba)
    fix = set(ba) - set(bb)
    print("BRANCH-ONLY mismatches (regressions):", len(reg))
    for sql in sorted(reg):
        print("  +", bb[sql], sql[:240])
    print("MAIN-ONLY mismatches (fixed):", len(fix))
    for sql in sorted(fix):
        print("  -", ba[sql], sql[:200])
