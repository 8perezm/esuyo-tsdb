#!/usr/bin/env python3
import os
from collections import Counter

W = os.path.expanduser("~/bench/wt-review-fuzz-sql6-srv/results")


def load(name):
    d = {}
    for line in open(os.path.join(W, name)):
        p = line.rstrip("\n").split()
        if len(p) < 3:
            continue
        d[" ".join(p[1:6])] = " ".join(p[6:])
    return d


def categorize(av, bv):
    if av.startswith("ERR") != bv.startswith("ERR"):
        return "error-vs-value"
    if av.startswith("ERR"):
        return "error-state"
    ta, tb = av.replace("F", "F"), bv
    # normalise finite bits to a coarse class
    def cls(v):
        if v == "NaN": return "NaN"
        if v == "N": return "NULL"
        if v == "-0": return "-0"
        if v.startswith("F000000000000000") or v == "0": return "+0"
        if v.startswith("F"): return "finite"
        return v[:8]
    ca, cb = cls(av), cls(bv)
    if ca != cb:
        if {ca, cb} <= {"-0", "+0"}: return "signed-zero"
        if "NaN" in (ca, cb) or "NULL" in (ca, cb): return "nan-vs-null"
        return "class:" + ca + "->" + cb
    if av != bv:
        return "finite-ulp" if ca == "finite" else "text"
    return "same"


def cmp(a_name, b_name, label, show=10):
    a, b = load(a_name), load(b_name)
    keys = sorted(set(a) | set(b))
    diffs = [(k, a.get(k), b.get(k)) for k in keys if a.get(k) != b.get(k)]
    cats = Counter(categorize(x[1] or "", x[2] or "") for x in diffs)
    print("=== %s: %d diffs / %d keys; cats=%s" % (label, len(diffs), len(keys), dict(cats)))
    form = Counter(x[0].split()[-1] for x in diffs)
    print("    forms:", dict(form.most_common()))
    for k, av, bv in diffs[:show]:
        print("    %s A=%s B=%s" % (k, av[:90], bv[:90]))
    return diffs


if __name__ == "__main__":
    cmp("gm-final-777.txt", "gm-pg-777.txt", "FINAL vs PG (seed 777123)")
    cmp("gm-main-777.txt", "gm-pg-777.txt", "MAIN vs PG (seed 777123)", show=5)
    cmp("gm-final-fresh.txt", "gm-pg-fresh.txt", "FINAL vs PG (fresh seed)", show=10)
    cmp("gm-final-777.txt", "gm-main-777.txt", "FINAL vs MAIN (seed 777123)", show=5)
