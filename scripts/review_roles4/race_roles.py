#!/usr/bin/env python3
"""Concurrent role-catalog mutation race (round 4).

mutate_catalog() snapshots the catalog, computes a new copy, then
install_role_catalog() overwrites the whole catalog with no serialization.
Concurrent CREATE ROLE / GRANT / REVOKE can therefore lose updates.
"""
import json, threading, time, traceback
import psycopg

HOST, PORT = "127.0.0.1", 19911  # esuyo trust (bootstrap superuser esuyo)


def conn(user="esuyo"):
    return psycopg.connect(host=HOST, port=PORT, user=user, dbname="esuyo",
                           autocommit=True, connect_timeout=5)


def main():
    out = {}
    c = conn()
    c.execute("DROP TABLE IF EXISTS race_t")
    c.execute("CREATE TABLE race_t (a LONG)")
    c.execute("DROP ROLE IF EXISTS race_r")
    c.execute("CREATE ROLE race_r LOGIN")
    c.execute("GRANT SELECT ON race_t TO race_r")

    # 1. 60 concurrent CREATE ROLE
    n = 60
    names = [f"race_c_{int(time.time())}_{i}" for i in range(n)]
    for nm in names:
        try: c.execute(f"DROP ROLE IF EXISTS {nm}")
        except Exception: pass
    barrier = threading.Barrier(n)
    errs = []
    def creator(nm):
        try:
            cc = conn()
            barrier.wait()
            cc.execute(f"CREATE ROLE {nm} LOGIN")
            cc.close()
        except Exception as e:
            errs.append((nm, str(e)[:120]))
    ts = [threading.Thread(target=creator, args=(nm,)) for nm in names]
    for t in ts: t.start()
    for t in ts: t.join()
    present = c.execute("SELECT rolname FROM pg_roles WHERE rolname LIKE %s",
                        (f"race_c_{int(time.time())}%",)).fetchall()
    # time changed; query all names explicitly
    present = set(r[0] for r in c.execute("SELECT rolname FROM pg_roles").fetchall())
    missing = [nm for nm in names if nm not in present]
    out["concurrent_create_role"] = dict(
        attempted=n, errors=len(errs), missing=len(missing),
        missing_sample=missing[:10], error_sample=errs[:5])

    # 2. REVOKE lost under concurrent catalog mutation
    lost = 0
    rounds = 120
    sample = None
    for i in range(rounds):
        # reset: ensure race_r has SELECT
        try: c.execute("GRANT SELECT ON race_t TO race_r")
        except Exception: pass
        # ensure r can select before race
        try:
            rc = conn("race_r")
            before = rc.execute("SELECT count(*) FROM race_t").fetchone()[0]
            rc.close()
        except Exception:
            before = None
        b = threading.Barrier(2)
        def revoker():
            try:
                cc = conn()
                b.wait()
                cc.execute("REVOKE SELECT ON race_t FROM race_r")
                cc.close()
            except Exception:
                pass
        dummy = f"race_d_{i}"
        try: c.execute(f"DROP ROLE IF EXISTS {dummy}")
        except Exception: pass
        def mutator():
            try:
                cc = conn()
                b.wait()
                cc.execute(f"CREATE ROLE {dummy} LOGIN")
                cc.close()
            except Exception:
                pass
        t1 = threading.Thread(target=revoker)
        t2 = threading.Thread(target=mutator)
        t1.start(); t2.start(); t1.join(); t2.join()
        try:
            rc = conn("race_r")
            after = rc.execute("SELECT count(*) FROM race_t").fetchone()[0]
            rc.close()
        except Exception as e:
            after = None  # denied = revoke took effect
        if before is not None and after is not None:
            lost += 1
            if sample is None:
                sample = (i, before, after)
    out["revoke_lost_race"] = dict(rounds=rounds, revoke_lost=lost, sample=sample)
    print(json.dumps(out, indent=1))
    json.dump(out, open("race_roles.json", "w"), indent=1)


if __name__ == "__main__":
    main()
