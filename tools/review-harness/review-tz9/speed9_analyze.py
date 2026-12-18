#!/usr/bin/env python3
"""Summarise speed9_results.jsonl via THROUGHPUT (units/sec).

The timed loop stops after >=RUN_SECS, so `seconds` is ~constant for small
workloads; the discriminator is units completed.  We compare the median
per-unit time (seconds/units) for main vs branch, with a main/main control.
Also prints the raw seconds medians for reference.
"""
import json, os, statistics
P = os.environ.get("SPEED_OUT", os.path.expanduser("~/bench/wt-review-tz9-lap/speed9_results.jsonl"))
rows = []
for l in open(P):
    try:
        r = json.loads(l)
    except Exception:
        continue
    if "seconds" not in r or r.get("abort"):
        print("SKIP", r); continue
    rows.append(r)
by = {}
for r in rows:
    by.setdefault(r["workload"], []).append(r)
print("workload    | main/med s | branch/med s | raw_s% | sec/unit main | sec/unit branch | THRU% | ctrl% | adj% | max_load | n(m/b/c)")
for w, rs in by.items():
    main = [r for r in rs if r["label"] == "main" and r["seq"] <= 7]
    branch = [r for r in rs if r["label"] == "branch"]
    ctl = sorted([r for r in rs if r["label"] == "main" and r["seq"] >= 8], key=lambda r: r["seq"])
    if not main or not branch or len(ctl) < 2:
        print("%-12s INCOMPLETE main=%d branch=%d ctl=%d" % (w, len(main), len(branch), len(ctl)))
        continue
    def put(r): return r["seconds"] / max(r["units"], 1)
    mm_s, bm_s = statistics.median([r["seconds"] for r in main]), statistics.median([r["seconds"] for r in branch])
    mm, bm = statistics.median([put(r) for r in main]), statistics.median([put(r) for r in branch])
    cm = statistics.median([put(r) for r in ctl])
    thru = (bm / mm - 1) * 100          # +ve = branch slower
    ctrl = (cm / mm - 1) * 100
    print("%-12s | %10.3f | %12.3f | %+6.2f | %.9f | %.9f | %+6.2f | %+5.2f | %+5.2f | %.2f | %d/%d/%d" %
          (w, mm_s, bm_s, (bm_s/mm_s-1)*100, mm, bm, thru, ctrl, thru-ctrl,
           max(r["load_start"] for r in rs), len(main), len(branch), len(ctl)))
