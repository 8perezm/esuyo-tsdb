#!/usr/bin/env python3
"""Summarize review-tz9 speed JSONL: medians, control drift, control-adjusted delta."""
import json, os, statistics, sys
from collections import defaultdict

OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/wt-review-tz8-lap/speed_results.jsonl")
by = defaultdict(list)
for line in open(OUT):
    try:
        r = json.loads(line)
    except Exception:
        continue
    if "abort" in r or "seconds" not in r:
        print("ABORT", r)
        continue
    by[r["workload"]].append(r)

print("workload | main_med_s | branch_med_s | delta% | control% | adj_delta% | runs_main/branch/ctl | max_load")
for w, rs in by.items():
    main = [r["seconds"] for r in rs if r["label"] == "main" and r["seq"] < 7]
    branch = [r["seconds"] for r in rs if r["label"] == "branch"]
    ctl = sorted([r for r in rs if r["seq"] >= 7], key=lambda r: r["seq"])
    if not main or not branch:
        print(w, "INCOMPLETE", len(main), len(branch), len(ctl)); continue
    mm, bm = statistics.median(main), statistics.median(branch)
    d = (bm / mm - 1) * 100
    c = (ctl[1]["seconds"] / ctl[0]["seconds"] - 1) * 100 if len(ctl) >= 2 else float("nan")
    adj = d - c if len(ctl) >= 2 else float("nan")
    ml = max(r["load_start"] for r in rs)
    flag = " <<< NO-GO >+3%" if adj > 3 else (" finding >+2%" if adj > 2 else "")
    print("%-13s | %9.3f | %11.3f | %+6.2f | %+7.2f | %+9.2f | %d/%d/%d | %.2f%s" % (
        w, mm, bm, d, c, adj, len(main), len(branch), len(ctl), ml, flag))
