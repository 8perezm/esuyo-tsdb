#!/usr/bin/env python3
"""Round-6 concurrency: race100-style standalone + CONNECTION LIMIT racing
logins + logins during DDL storm. Prints JSON summary to stdout."""
import sys, os, json, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *
import psycopg

ROUNDS = int(os.environ.get("ROUNDS", "25"))
NW = 20
out = {"rounds": [], "connlimit": {}}

def worker_create(i, errs, done, prefix):
    try:
        c = esconn(user="esuyo")
        for k in range(3):
            try: run(c, f"CREATE ROLE {prefix}{i}_{k} LOGIN PASSWORD 'Role7!Passw0rd1'")
            except Exception as e: errs.append(str(e)[:120])
        c.close(); done.append(i)
    except Exception as e: errs.append("conn:" + str(e)[:120])

def worker_revoke(i, errs, prefix):
    try:
        c = esconn(user="esuyo")
        run(c, f"REVOKE SELECT ON t6 FROM {prefix}0_0")
        c.close()
    except Exception as e: errs.append("rev:" + str(e)[:120])

t0 = time.time()
for rd in range(ROUNDS):
    errs, done = [], []
    prefix = f"rc{rd}_"
    ths = [threading.Thread(target=worker_create, args=(i, errs, done, prefix)) for i in range(NW)]
    rts = [threading.Thread(target=worker_revoke, args=(i, errs, prefix)) for i in range(10)]
    s = time.time()
    for t in ths + rts: t.start()
    for t in ths + rts: t.join(timeout=60)
    alive = sum(t.is_alive() for t in ths + rts)
    lat = time.time() - s
    c = esconn(user="esuyo")
    o = run(c, "SELECT rolname FROM pg_roles")
    names = set(r[0] for r in o[1]) if o[0] == "ok" else set()
    missing = [f"{prefix}{i}_{k}" for i in range(NW) for k in range(3) if f"{prefix}{i}_{k}" not in names]
    # login during DDL storm
    def login_loop():
        ok = 0; bad = 0
        for _ in range(30):
            try: esconn(user="esuyo").close(); ok += 1
            except Exception: bad += 1
        return ok, bad
    lt = threading.Thread(target=login_loop); dth = []
    for i in range(3):
        tt = threading.Thread(target=lambda i=i: (lambda c: (run(c, f"GRANT SELECT ON t6 TO {prefix}{i}_0"), c.close()))(esconn(user="esuyo"))); dth.append(tt); tt.start()
    lt.start(); lt.join(timeout=60); [t.join(timeout=60) for t in dth]
    out["rounds"].append(dict(rd=rd, lat=round(lat, 2), errs=len(errs), missing=missing[:5], nmiss=len(missing), alive=alive))
    print(f"round {rd} lat={lat:.1f}s errs={len(errs)} miss={len(missing)} alive={alive}", flush=True)
    if alive or len(missing) > 0:
        print("FIRST-FAIL errs:", errs[:3]); break
print("race elapsed", round(time.time() - t0, 1))
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "race6.json"), "w") as f:
    json.dump(out, f, indent=1)
