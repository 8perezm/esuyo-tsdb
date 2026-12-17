#!/usr/bin/env python3
"""Compare an oracle pg_settings dump to tests/pg_user_settable.txt.

Usage: python3 diff_settings.py oracle.jsonl pg_user_settable.txt
Prints names present in each side only (case-insensitive, since SET folds
identifiers to lower case), plus counts. Any oracle user/superuser name
missing from the shipped list that is not covered by a special form is a
candidate compatibility gap.
"""
import json
import sys

oracle = {}
for line in open(sys.argv[1]):
    r = json.loads(line)
    oracle[r["name"].lower()] = r

listed = set()
for line in open(sys.argv[2]):
    s = line.strip()
    if s:
        listed.add(s.lower())

o = set(oracle)
print(f"oracle user/superuser names: {len(o)}")
print(f"tests/pg_user_settable.txt names: {len(listed)}")
print("=== in oracle, NOT in shipped list ===")
for n in sorted(o - listed):
    print(f"  {n:42s} context={oracle[n]['context']} vartype={oracle[n]['vartype']}")
print("=== in shipped list, NOT in oracle ===")
for n in sorted(listed - o):
    print(f"  {n}")
print("DIFF_DONE")
