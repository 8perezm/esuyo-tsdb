#!/usr/bin/env python3
"""Combine review-cc3 speed JSONL into per-workload A/B + control table.

argv: <jsonl> [threshold_pct]
Prints a markdown table: per-workload mean stmts/s for main and fix across all
A/B rounds, the fix-vs-main delta %, the main/main control delta % (noise
floor), and a REGRESSION flag when fix is slower than main beyond both the
threshold and the control noise.
"""
import json
import statistics
import sys

path = sys.argv[1]
thr = float(sys.argv[2]) if len(sys.argv) > 2 else 2.0
recs = [json.loads(l) for l in open(path) if l.strip()]
ab = [r for r in recs if r["tag"] in ("main", "fix")]
ctl = [r for r in recs if r["tag"] == "control"]
workloads = list(ab[0]["workloads"])


def mean_stmts(rows, w):
    return statistics.mean(r["workloads"][w]["stmts"] for r in rows)


mains = [r for r in ab if r["tag"] == "main"]
fixes = [r for r in ab if r["tag"] == "fix"]
print(f"# rounds: main={len(mains)} fix={len(fixes)} control={len(ctl)}")
print(f"# loads: " + ", ".join(f"r{r['round']}{r['tag'][0]}={r['load']:.2f}" for r in ab))
print()
print("| workload | main st/s | fix st/s | fix-main % | ctl % | flag |")
print("|---|---:|---:|---:|---:|---|")
flags = []
for w in workloads:
    m = mean_stmts(mains, w)
    f = mean_stmts(fixes, w)
    d = (f - m) / m * 100.0
    if len(ctl) >= 2:
        c0 = ctl[0]["workloads"][w]["stmts"]
        c1 = ctl[1]["workloads"][w]["stmts"]
        cnoise = abs(c1 - c0) / c0 * 100.0
    else:
        cnoise = float("nan")
    flag = "REGRESS" if d < -thr and (-d) > (cnoise + thr) else ""
    if flag:
        flags.append((w, d, cnoise))
    print(f"| {w} | {m:.2f} | {f:.2f} | {d:+.1f} | {cnoise:.1f} | {flag} |")
print()
if flags:
    print("REGRESSIONS:", ", ".join(f"{w}({d:+.1f}% vs ctl {c:.1f}%)" for w, d, c in flags))
else:
    print(f"NO REGRESSIONS beyond -{thr}% and control noise")
