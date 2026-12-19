#!/usr/bin/env python3
import os

W = os.path.expanduser("~/bench/wt-review-fuzz-sql6-srv/results")
ES_ONLY = {"es.sample_guard", "es.sample_all"}


def load(name):
    d = {}
    for line in open(os.path.join(W, name)):
        p = line.rstrip("\n").split("\t")
        if len(p) < 3:
            continue
        v = p[2]
        if v.startswith("ERR:"):
            v = "ERR:" + v.split(":")[1]         # SQLSTATE only
        d[p[0]] = v
    return d


def cmp(a, b, label, skip=()):
    a, b = load(a), load(b)
    keys = sorted(set(a) | set(b))
    diffs = [(k, a.get(k, "<missing>"), b.get(k, "<missing>")) for k in keys
             if k not in skip and a.get(k) != b.get(k)]
    print("=== %s: %d diffs of %d" % (label, len(diffs), len(keys)))
    for k, av, bv in diffs:
        print("  %-28s A=%s  B=%s" % (k, av[:100], bv[:100]))
    return diffs


if __name__ == "__main__":
    skip = ES_ONLY
    cmp("final-attack.txt", "pg-attack.txt", "FINAL vs PG", skip)
    cmp("main-attack.txt", "pg-attack.txt", "MAIN vs PG", skip)
    cmp("prev-attack.txt", "pg-attack.txt", "PREV vs PG", skip)
    cmp("final-attack.txt", "main-attack.txt", "FINAL vs MAIN", skip)
    cmp("final-attack.txt", "prev-attack.txt", "FINAL vs PREV", skip)
