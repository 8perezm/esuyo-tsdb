#!/usr/bin/env python3
"""Dump user/superuser-settable pg_settings names and a sample valid value.

Usage: PYTHONPATH=$HOME/bench/pyclient python3 pg_settings_dump.py "dsn" out.jsonl
"""
import json
import sys
import psycopg

DSN, OUT = sys.argv[1], sys.argv[2]
conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
cur.execute("""
    SELECT name, context, vartype, setting, boot_val,
           COALESCE(enumvals[1], setting) AS sample
    FROM pg_settings
    WHERE context IN ('user','superuser')
    ORDER BY name
""")
rows = cur.fetchall()
def dec(x):
    return x.decode() if isinstance(x, bytes) else x


with open(OUT, "w") as f:
    for name, context, vartype, setting, boot, sample in rows:
        f.write(json.dumps({
            "name": dec(name), "context": dec(context), "vartype": dec(vartype),
            "setting": dec(setting), "boot_val": dec(boot), "sample": dec(sample),
        }) + "\n")
print("PG_SETTINGS_DUMP", len(rows), OUT)
conn.close()
