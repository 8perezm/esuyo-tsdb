#!/usr/bin/env python3
"""Summarise fixed-count speed records from speed10.jsonl.
THRU% uses median seconds/unit = 1/(units/sec); adj% subtracts control drift.
"""
import json, os, statistics, sys
P = os.environ.get("SPEED_OUT", os.path.expanduser("~/bench/wt-review-tz10-lap/speed10.jsonl"))
recs = [json.loads(l) for l in open(P) if l.strip()]
groups = {}
for r in recs: groups.setdefault(r["workload"], []).append(r)
print("workload | n(b/m/c) | main med s | branch med s | raw% | ctrl% | adj% | thru adj% | maxload | verdict")
for w, rs in groups.items():
    b = [r for r in rs if r["label"] == "branch"]
    m = [r for r in rs if r["label"] == "main"]
    c = [r for r in rs if r["label"] == "mainctl"]
    if not b or not m:
        print("%s | MISSING b=%d m=%d" % (w, len(b), len(m))); continue
    mb = statistics.median(r["seconds"] for r in b)
    mm = statistics.median(r["seconds"] for r in m)
    raw = (mb - mm) / mm * 100
    ctrl = ((statistics.median(r["seconds"] for r in c) - mm) / mm * 100) if c else 0.0
    adj = raw - ctrl
    tb = statistics.median(1 / r["units_per_sec"] for r in b)
    tm = statistics.median(1 / r["units_per_sec"] for r in m)
    thru = (tb - tm) / tm * 100
    ct = ((statistics.median(1 / r["units_per_sec"] for r in c) - tm) / tm * 100) if c else 0.0
    verdict = "BLOCKER" if adj > 3 or thru - ct > 3 else ("FINDING" if adj > 2 or thru - ct > 2 else "clean")
    print("%-16s | %d/%d/%d | %.3f | %.3f | %+.2f | %+.2f | %+.2f | %+.2f | %.2f | %s" %
          (w, len(b), len(m), len(c), mm, mb, raw, ctrl, adj, thru - ct,
           max(r["load_start"] for r in rs), verdict))
    print("   branch s:", [r["seconds"] for r in b])
    print("   main   s:", [r["seconds"] for r in m])
    if c: print("   ctrl   s:", [r["seconds"] for r in c])
