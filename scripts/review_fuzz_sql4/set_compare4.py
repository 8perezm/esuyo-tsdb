#!/usr/bin/env python3
"""Compare the SET of mismatching queries between two campaign reports.
Usage: set_compare4.py <main.json> <branch.json> ...
"""
import json, sys, collections, re


def norm(sql):
    sql = re.sub(r"\s+", " ", sql).strip()
    return sql


def load(fn):
    r = json.load(open(fn))
    c = r["counts"]
    bad = set()
    detail = {}
    for f in r["findings"]:
        if f["class"] in ("A", "B", "C", "D", "CRASH"):
            k = (f["class"], f["category"], norm(f["es_sql"]))
            bad.add(k)
            detail[k] = f
    return c, bad, detail


if __name__ == "__main__":
    a_fn, b_fn = sys.argv[1], sys.argv[2]
    ca, ba, da = load(a_fn)
    cb, bb, db = load(b_fn)
    keys = ("queries", "A", "B", "C", "D", "CRASH", "OK", "KNOWN")
    print("MAIN  ", {k: ca.get(k, 0) for k in keys})
    print("BRANCH", {k: cb.get(k, 0) for k in keys})
    print("SET main  =", len(ba), " SET branch =", len(bb))
    # regressions: mismatching on branch but not on main
    reg = bb - ba
    fixed = ba - bb
    print("REGRESSIONS (branch-only mismatches):", len(reg))
    for k in sorted(reg):
        f = db[k]
        print(f"  + [{k[0]}] {k[1]}: {k[2][:240]}")
        print(f"     PG={f['pg'][:150]!r} ES={f['es'][:150]!r}")
    print("FIXED (main-only mismatches):", len(fixed))
    for k in sorted(fixed):
        f = da[k]
        print(f"  - [{k[0]}] {k[1]}: {k[2][:200]}")
