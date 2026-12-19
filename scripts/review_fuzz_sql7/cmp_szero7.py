#!/usr/bin/env python3
import os

W = os.path.expanduser("~/bench/wt-review-fuzz-sql6-srv/results")
ES_ONLY = {"join.es_asof", "lit.underflow"}


def load(name):
    d = {}
    for line in open(os.path.join(W, name)):
        p = line.rstrip("\n").split("\t")
        if len(p) < 3:
            continue
        v = p[2]
        if v.startswith("ERR:"):
            v = "ERR:" + v.split(":")[1]
        d[p[0]] = v
    return d


def cmp(a, b, label, skip=ES_ONLY):
    a, b = load(a), load(b)
    keys = sorted(set(a) | set(b))
    diffs = [(k, a.get(k, "<none>"), b.get(k, "<none>")) for k in keys
             if k not in skip and a.get(k) != b.get(k)]
    print("=== %s: %d diffs / %d" % (label, len(diffs), len(keys)))
    for k, av, bv in diffs:
        print("  %-24s A=%s B=%s" % (k, av[:120], bv[:120]))
    return diffs


if __name__ == "__main__":
    cmp("final-szero.txt", "pg-szero.txt", "FINAL vs PG")
    cmp("main-szero.txt", "pg-szero.txt", "MAIN vs PG")
    cmp("final-szero.txt", "main-szero.txt", "FINAL vs MAIN")
