#!/usr/bin/env python3
"""Startup options / prepared / extended / transaction-SET probe.

Usage: python3 startup_probe8.py PORT LABEL DBNAME USER
"""
import sys
import psycopg

PORT, LABEL, DB, USER = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
BASE = f"host=127.0.0.1 port={PORT} dbname={DB} user={USER}"
for opts in ("-c work_mem=4096 -c synchronous_commit=off",
             "-c application_name=gpu -c datestyle=ISO",
             "-c nosuchparam_xyz=1",
             "-c search_path=public -c default_transaction_read_only=off"):
    dsn = BASE + " options='" + opts + "'"
    try:
        c = psycopg.connect(dsn, autocommit=True, connect_timeout=3)
        c.close()
        print(f"{LABEL} options={opts!r}: CONNECT_OK")
    except Exception as e:
        print(f"{LABEL} options={opts!r}: {type(e).__name__}: {str(e).strip()[:150]}")
c = psycopg.connect(BASE, autocommit=True)
cur = c.cursor()
for sql in ("PREPARE pp AS SELECT $1", "EXECUTE pp(1)",
            "SET datestyle = 'ISO'", "SET LOCAL work_mem = '4MB'",
            "BEGIN", "SET LOCAL work_mem = '4MB'", "COMMIT",
            "BEGIN", "SET LOCAL nosuchparam_xyz = '1'", "ROLLBACK"):
    try:
        cur.execute(sql)
        print(f"{LABEL} {sql[:44]!r}: OK")
    except Exception as e:
        print(f"{LABEL} {sql[:44]!r}: {getattr(e,'sqlstate',None)} {str(e).strip()[:100]}")
# extended protocol parameter binding through real client
try:
    cur.execute("SELECT %s, %s::text, %s::text[]", (1, "x" * 200, ["a" * 50] * 10))
    print(f"{LABEL} extended-protocol-bind: OK")
except Exception as e:
    print(f"{LABEL} extended-protocol-bind: {getattr(e,'sqlstate',None)} {str(e).strip()[:100]}")
c.close()
print("STARTUP8_DONE", LABEL)
