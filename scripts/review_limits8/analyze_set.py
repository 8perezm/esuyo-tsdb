#!/usr/bin/env python3
"""Compare SET matrix results: esuyo-fixed vs PostgreSQL 18.7."""
import json
import sys

fx = {}
pg = {}
for line in open(sys.argv[1]):
    r = json.loads(line)
    fx[(r["name"], r["form"])] = r
for line in open(sys.argv[2]):
    r = json.loads(line)
    pg[(r["name"], r["form"])] = r

print("=== names where PG accepts SET name=value but esuyo refuses with 42704 ===")
for (name, form), p in pg.items():
    if form != "eq":
        continue
    f = fx.get((name, form))
    if not f:
        continue
    if p["ok"] and not f["ok"] and f["sqlstate"] == "42704":
        print(f"  {name:40s} pg=OK  esuyo=42704  {f['msg']}")

print("=== names where PG refuses but esuyo accepts (informational) ===")
for (name, form), p in pg.items():
    if form != "eq":
        continue
    f = fx.get((name, form))
    if not f:
        continue
    if not p["ok"] and f["ok"]:
        print(f"  {name:40s} pg={p['sqlstate']}  esuyo=OK")

print("=== form-level: esuyo failures by form (any name) ===")
from collections import Counter
c = Counter()
for (name, form), f in fx.items():
    if not f["ok"]:
        c[form] += 1
print(" ", dict(c))

print("=== special forms ===")
for (name, form), f in fx.items():
    if form in ("time_zone", "names", "session_char", "set_config",
                "set_config_unknown", "quoted", "quoted_mixed", "alter_role",
                "alter_role_unknown", "set_role", "set_session_auth",
                "show_unknown", "show_known"):
        p = pg.get((name, form))
        print(f"  {form:20s} esuyo ok={f['ok']} state={f['sqlstate']} "
              f"msg={f['msg'][:80]!r} | pg ok={p['ok'] if p else 'NA'} "
              f"state={p['sqlstate'] if p else 'NA'}")

print("=== all eq-form sqlstates (esuyo) ===")
for (name, form), f in fx.items():
    if form == "eq":
        print(f"  {name:40s} {str(f['sqlstate']):6s} {f['msg'][:70]}")
