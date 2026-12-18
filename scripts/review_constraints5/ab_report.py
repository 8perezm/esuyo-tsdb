#!/usr/bin/env python3
"""Final A/B analysis for review-constraints4.

Reads all ab5-*.json produced by bench_ab5.py (via ab5_driver.sh) and prints
a per-series table: median old vs new, median/mean delta, per-round deltas,
and the two old/old control medians. A series is 'complete' only when it has
>=7 old and >=7 new measurements, matching the exit-gate requirement.
"""
import glob
import json
import os
import re
import statistics
import sys

D = os.path.expanduser("~/bench/wt-review-constraints4/ab")


def collect(workload, table):
    rows = {}
    for f in glob.glob(os.path.join(D, f"ab5-{workload}-{table}-*.json")):
        try:
            d = json.load(open(f))
        except Exception:
            continue
        tag = d.get("tag", "")
        v = d.get("per_batch_s")
        if v is None:
            continue
        rows[tag] = v
    return rows


def rnum(tag):
    m = re.search(r"r(\d+)", tag)
    return int(m.group(1)) if m else 0


def med(xs):
    return statistics.median(xs) if xs else float("nan")


SERIES = [
    ("ins", "plain"), ("execmany", "plain"), ("copy", "plain"),
    ("select", "plain"), ("multi", "plain"), ("tx", "plain"),
    ("ins", "pk"), ("upsert", "pk"),
]

print("series       old(n)   med_old   med_new  med_delta  mean_delta  old/old_ctrl  rounds(min..max%)  complete")
for w, t in SERIES:
    rows = collect(w, t)
    old = [v for k, v in rows.items() if re.search(rf"-r\d+-old$", k)]
    new = [v for k, v in rows.items() if re.search(rf"-r\d+-new$", k)]
    ctrl = [v for k, v in rows.items() if "ctrl" in k]
    if not old and not new:
        continue
    mo, mn = med(old), med(new)
    md = (mn / mo - 1) * 100 if old and new else float("nan")
    mean_d = ((statistics.mean(new) / statistics.mean(old)) - 1) * 100 if old and new else float("nan")
    rounds = []
    for i in range(1, 8):
        o, n = rows.get(f"ab5-{w}-{t}-r{i}-old"), rows.get(f"ab5-{w}-{t}-r{i}-new")
        if o is not None and n is not None:
            rounds.append((n / o - 1) * 100)
    rng = f"{min(rounds):+.1f}..{max(rounds):+.1f}" if rounds else "n/a"
    complete = "YES" if len(old) >= 7 and len(new) >= 7 else "no"
    cs = "/".join(f"{x:.3f}" for x in sorted(ctrl)) if ctrl else "-"
    print(f"{w:9s}/{t:5s}  {len(old)}({len(new)})  {mo:7.3f}  {mn:7.3f}  {md:+8.2f}%  "
          f"{mean_d:+9.2f}%  {cs:15s}  {rng:16s}  {complete}")

# Per-round detail for any series whose median delta exceeds +/-3% (NO-GO check)
print("\n--- per-round detail for |med_delta| > 3% (reproducibility check) ---")
for w, t in SERIES:
    rows = collect(w, t)
    old = [v for k, v in rows.items() if re.search(rf"-r\d+-old$", k)]
    new = [v for k, v in rows.items() if re.search(rf"-r\d+-new$", k)]
    if not old or not new:
        continue
    md = (med(new) / med(old) - 1) * 100
    if abs(md) <= 3.0:
        continue
    print(f"\n{w}/{t} median {md:+.2f}%:")
    for i in range(1, 8):
        o, n = rows.get(f"ab5-{w}-{t}-r{i}-old"), rows.get(f"ab5-{w}-{t}-r{i}-new")
        if o is not None and n is not None:
            print(f"  r{i}: old={o:.3f} new={n:.3f} delta={(n/o-1)*100:+.2f}%")
