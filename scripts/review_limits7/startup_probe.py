#!/usr/bin/env python3
import sys
import psycopg
LABEL = sys.argv[1]
BASE = "host=127.0.0.1 port={port} dbname=esuyo user=esuyo"
for port in (21300, 21301):
    label = "fixed" if port == 21300 else "main"
    for opts in ("-c work_mem=4096 -c synchronous_commit=off",
                 "-c application_name=gpu -c datestyle=ISO",
                 "-c nosuchparam_xyz=1"):
        dsn = BASE.format(port=port) + " options='" + opts + "'"
        try:
            c = psycopg.connect(dsn, autocommit=True, connect_timeout=3)
            c.close()
            print(f"{label} options={opts!r}: CONNECT_OK")
        except Exception as e:
            print(f"{label} options={opts!r}: {type(e).__name__}: {str(e).strip()[:150]}")
    c = psycopg.connect(BASE.format(port=port), autocommit=True)
    cur = c.cursor()
    for sql in ("PREPARE pp AS SELECT 1", "EXECUTE pp",
                "SET datestyle = 'ISO'", "BEGIN; SET LOCAL work_mem = '4MB'; COMMIT"):
        try:
            cur.execute(sql)
            print(f"{label} {sql[:40]!r}: OK")
        except Exception as e:
            print(f"{label} {sql[:40]!r}: {getattr(e,'sqlstate',None)} {str(e).strip()[:100]}")
    c.close()
