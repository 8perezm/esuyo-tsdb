#!/usr/bin/env python3
"""Reviewer cat9 speed analyzer: usage analyze9r.py <tsv> [tsv...]"""
import sys, statistics
rows = []
for p in sys.argv[1:]:
    for line in open(p):
        f = line.rstrip("\n").split("\t")
        if len(f) < 5: continue
        label, w = f[0], f[1]
        el, ops, rate = float(f[2]), int(f[3]), float(f[4])
        rnd = int(label.split("/r")[1]); lab = label.split("/")[0]
        rows.append((w, rnd, lab, el, ops, rate))
ws = sorted(set(r[0] for r in rows))
print(f"{'workload':22} {'main':>9} {'branch':>9} {'main2':>9} {'br_vs_main':>11} {'ctl(main2)':>11} {'signs':>10}")
for w in ws:
    med = {}
    for lab in ("main", "branch", "main2"):
        vals = [r[5] if not (w.startswith("fixed_") or w.startswith("catalog_fixed_")) else r[3]
                for r in rows if r[0] == w and r[2] == lab]
        if vals: med[lab] = statistics.median(vals)
    rounds = sorted(set(r[1] for r in rows if r[0] == w))
    signs = []
    for rnd in rounds:
        d = {r[2]: r for r in rows if r[0] == w and r[1] == rnd}
        if "main" in d and "branch" in d and "main2" in d:
            fixed = w.startswith("fixed_") or w.startswith("catalog_fixed_")
            f = (lambda x: x[3]) if fixed else (lambda x: x[5])
            signs.append("+" if f(d["branch"]) > f(d["main"]) else "-" if f(d["branch"]) < f(d["main"]) else "0")
    m, b, c = med.get("main", 0), med.get("branch", 0), med.get("main2", 0)
    if w.startswith("fixed_") or w.startswith("catalog_fixed_"):
        # positive delta = branch slower (more seconds)
        bd = (b / m - 1) * 100 if m else 0
        cd = (c / m - 1) * 100 if m else 0
        text = f"time+slower%"
    else:
        bd = (b / m - 1) * 100 if m else 0
        cd = (c / m - 1) * 100 if m else 0
        text = "ops%"
    print(f"{w:22} {m:9.2f} {b:9.2f} {c:9.2f} {bd:+10.2f}% {cd:+10.2f}% {''.join(signs):>10} {text}")
