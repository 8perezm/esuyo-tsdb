#!/usr/bin/env python3
"""Compare set_oracle_all.py output: target vs PG (and optional main).

Usage: python3 analyze_oracle.py TARGET.jsonl PG.jsonl [MAIN.jsonl]
"""
import json
import sys
from collections import Counter


def load(p):
    d = {}
    for l in open(p):
        r = json.loads(l)
        d[(r["name"], r["form"])] = r
    return d


t = load(sys.argv[1])
p = load(sys.argv[2])
m = load(sys.argv[3]) if len(sys.argv) > 3 else {}

print("=== BLOCKER: PG accepts (not 42704) but TARGET returns 42704 ===")
n = 0
for k, pg in p.items():
    tv = t.get(k)
    if not tv or k[1] != "default":
        continue
    pg_ok = pg["ok"] or pg["sqlstate"] != "42704"
    if pg_ok and tv["sqlstate"] == "42704":
        print(f"  {k[0]:42s} PG={pg['sqlstate']} TARGET=42704")
        n += 1
print(f"  total blockers: {n}")

print("=== special forms (form == 'special') TARGET vs PG ===")
for k, tv in t.items():
    if k[1] != "special":
        continue
    pg = p.get(k)
    mn = m.get(k)
    print(f"  {k[0]:28s} T ok={tv['ok']} state={tv['sqlstate']} "
          f"msg={tv['msg'][:55]!r} | PG ok={pg['ok'] if pg else 'NA'} "
          f"state={pg['sqlstate'] if pg else 'NA'}"
          + (f" | MAIN state={mn['sqlstate'] if mn else 'NA'}" if mn else ""))

print("=== TARGET failures by form ===")
c = Counter()
for k, tv in t.items():
    if not tv["ok"]:
        c[k[1]] += 1
print(" ", dict(c))
print("ANALYZE_ORACLE_DONE")
