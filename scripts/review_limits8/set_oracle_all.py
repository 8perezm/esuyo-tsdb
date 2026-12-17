#!/usr/bin/env python3
"""For every oracle user/superuser GUC, SET it and record the SQLSTATE.

Usage:
  PYTHONPATH=$HOME/bench/pyclient python3 set_oracle_all.py DSN OUT LABEL ORACLE.jsonl

Runs two forms per name: `SET <name> TO DEFAULT` (valid value for every
GUC) and `SET <name> = <sample>` where sample comes from pg_settings.
A name PG accepts but the target refuses with 42704 is a blocker.
"""
import json
import sys
import psycopg

DSN, OUT, LABEL, ORACLE = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
names = [json.loads(l) for l in open(ORACLE)]

conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
out = open(OUT, "w", buffering=1)


def probe(name, form, sql):
    try:
        cur.execute(sql)
        out.write(json.dumps({"label": LABEL, "name": name, "form": form,
                              "sql": sql, "ok": True, "sqlstate": None, "msg": ""}) + "\n")
    except Exception as e:
        out.write(json.dumps({"label": LABEL, "name": name, "form": form,
                              "sql": sql, "ok": False,
                              "sqlstate": getattr(e, "sqlstate", None),
                              "msg": str(e).strip()[:180]}) + "\n")


for r in names:
    n = r["name"]
    probe(n, "default", f"SET {n} TO DEFAULT")
    sample = r.get("sample")
    if sample is not None:
        s = str(sample).replace("'", "''")
        probe(n, "value", f"SET {n} = '{s}'")

# special syntaxes / forms not expressible as a bare GUC name
extra = [
    ("names", "SET NAMES 'UTF8'"),
    ("role", "SET ROLE esuyo"),
    ("session_authorization", "SET SESSION AUTHORIZATION esuyo"),
    ("authorization", "SET SESSION AUTHORIZATION esuyo"),
    ("session_authorization_eq", "SET SESSION AUTHORIZATION = 'esuyo'"),
    ("reset_all", "RESET ALL"),
    ("reset_bare", "RESET"),
    ("reset_work_mem", "RESET work_mem"),
    ("set_time_zone", "SET TIME ZONE 'UTC'"),
    ("session_char", "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"),
    ("quoted_mixed", 'SET "DateStyle" TO ISO'),
    ("quoted_encoding", 'SET "client_encoding" TO UTF8'),
    ("prepared", "PREPARE pp AS SELECT $1"),
    ("execute_prep", "EXECUTE pp(1)"),
    ("set_config", "SELECT set_config('work_mem','4096',false)"),
]
for name, sql in extra:
    probe(name, "special", sql)

out.close()
conn.close()
print("SET_ORACLE_ALL_DONE", LABEL, OUT)
