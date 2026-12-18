#!/usr/bin/env python3
"""Combine per-round speed lines from split chunks into N-round medians + deltas.
Usage: speed_combine.py <glob-of-round-logs> ...
Parses lines: 'round N main|fix: w=v w2=v2 ...'
"""
import glob, re, statistics, sys

WORKLOADS = ["insert", "multirow", "executemany", "copy", "tx1000pk",
             "txupdate", "pointsel", "sampleby", "scan_hot", "scan_cold"]

files = sys.argv[1:]
data = {"main": {w: [] for w in WORKLOADS}, "fix": {w: [] for w in WORKLOADS}}
rounds = set()
for pat in files:
    for fn in glob.glob(pat):
        for line in open(fn):
            m = re.match(r"round (\d+) (main|fix): (.*)", line.strip())
            if not m:
                continue
            rnd, tag, rest = int(m.group(1)), m.group(2), m.group(3)
            rounds.add(rnd)
            for kv in rest.split():
                k, v = kv.split("=")
                if k in data[tag]:
                    data[tag][k].append(float(v))

print(f"rounds seen: {sorted(rounds)} (N={len(rounds)})")
print(f"{'workload':<12}{'main_med':>12}{'fix_med':>12}{'delta%':>9}{'n_m':>4}{'n_f':>4}")
for w in WORKLOADS:
    mm, ff = data["main"][w], data["fix"][w]
    if not mm or not ff:
        continue
    a, b = statistics.median(mm), statistics.median(ff)
    print(f"{w:<12}{a:>12.1f}{b:>12.1f}{(b-a)/a*100:>+9.2f}{len(mm):>4}{len(ff):>4}")
