#!/usr/bin/env python3
"""Negative control for the F2 WARNING/recap check: apply the ES assertion
to a server WITHOUT the fix (PG 18.7 rolls back silently).  The check MUST
fail there; it passes on ES (see probe_f2_11.py).  N = 1 block / 2 notices."""
import os
import psycopg

def notices(c):
    out = []
    old = getattr(c, "_n", None)
    return out

def run(port, user, pw, db, label):
    c = psycopg.connect(f"host=127.0.0.1 port={port} user={user} password={pw} "
                        f"dbname={db} connect_timeout=5", autocommit=True)
    seen = []
    c.add_notice_handler(lambda d: seen.append((d.severity or "") + ": " + (d.message_primary or "")))
    name = "negf2" + str(os.getpid())
    for sql in [f"DROP ROLE IF EXISTS {name}", "BEGIN",
                f"CREATE ROLE {name} LOGIN PASSWORD 'F2!Passw0rd1'", "ROLLBACK"]:
        c.cursor().execute(sql)
    warn = [s for s in seen if "not covered" in s]
    recap = [s for s in seen if "remain applied" in s]
    ok = bool(warn and recap)
    print(f"NEGCTL|{label}|{'PASS(check-failed-as-expected)' if not ok else 'BAD(check-passed)'}"
          f"|warn={len(warn)} recap={len(recap)} N=1", flush=True)
    c.close()
    return ok

if __name__ == "__main__":
    run(22351, "miguel", "PgMiguel!Passw0rd1", "postgres", "pg_no_fix")
    run(22352, "esuyo", "bootpw", "esuyo", "es_fixed")
