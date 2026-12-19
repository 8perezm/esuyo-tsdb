#!/usr/bin/env python3
import os
from collections import Counter

W = os.path.expanduser("~/bench/wt-review-fuzz-sql6-srv/results")


def load_tsv(name):
    d = {}
    for line in open(os.path.join(W, name)):
        p = line.rstrip("\n").split("\t")
        if len(p) >= 2:
            d[p[0]] = p[1]
    return d


def load_arith(name):
    d = {}
    for line in open(os.path.join(W, name)):
        p = line.rstrip("\n").split()
        if len(p) >= 2:
            # key = tag + op (A0 +, B3 /, ...)
            d[(p[0], p[1])] = " ".join(p[2:])
    return d


print("=== FINANCE: FINAL vs MAIN ===")
a, b = load_tsv("final-fin.txt"), load_tsv("main-fin.txt")
diffs = [(k, a.get(k), b.get(k)) for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)]
print("diffs=%d of %d" % (len(diffs), len(a)))
for k, av, bv in diffs:
    print("  %s: final=%s main=%s" % (k, av[:130], bv[:130]))

print()
for label, x, y in (("FINAL vs PG", "final-arith.txt", "pg-arith.txt"),
                    ("MAIN vs PG", "main-arith.txt", "pg-arith.txt"),
                    ("FINAL vs MAIN", "final-arith.txt", "main-arith.txt")):
    a, b = load_arith(x), load_arith(y)
    keys = sorted(set(a) | set(b))
    diffs = [(k, a.get(k), b.get(k)) for k in keys if a.get(k) != b.get(k)]
    cats = Counter()
    for (tag, op), av, bv in diffs:
        if av is None or bv is None: cats["missing"] += 1
        elif "ERR" in (av or "") or "ERR" in (bv or ""): cats["error"] += 1
        elif op == "%": cats["mod"] += 1
        elif op == "/": cats["div"] += 1
        else: cats["other-" + op] += 1
    print("ARITH %s: %d diffs / %d keys; %s" % (label, len(diffs), len(keys), dict(cats)))
    for (tag, op), av, bv in diffs[:12]:
        print("   %s %s: A=%s B=%s" % (tag, op, str(av)[:90], str(bv)[:90]))
