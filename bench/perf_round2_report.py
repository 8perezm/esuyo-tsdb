#!/usr/bin/env python3
"""Compare two perf_hunt.py jsonl runs: 3-run min/median and digest check.

Usage: perf_round2_report.py before.jsonl after.jsonl
"""
import json
import statistics
import sys


def load(path):
    out = {}
    for line in open(path):
        r = json.loads(line)
        if r.get("times"):
            out[r["name"]] = r
    return out


before, after = load(sys.argv[1]), load(sys.argv[2])
print("| # | Query | before min | before med | after min | after med | speedup(med) | digest |")
print("|---|-------|-----------:|-----------:|----------:|----------:|-------------:|:------:|")
for name in sorted(set(before) & set(after)):
    b, a = before[name], after[name]
    bmin, amin = min(b["times"]), min(a["times"])
    bmed, amed = statistics.median(b["times"]), statistics.median(a["times"])
    ok = b["digest"] == a["digest"]
    print("| %s | %s | %.4f | %.4f | %.4f | %.4f | %.2fx | %s |" % (
        name, b["desc"], bmin, bmed, amin, amed, bmed / amed if amed else 0,
        "equal" if ok else "DIFFERENT"))
