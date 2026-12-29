#!/usr/bin/env python3
"""Verification helper: run one arbitrary SQL statement, unbuffered.

Usage: python3 _lifecycle_probe.py LABEL "SQL"
Use @ in place of a single quote so shell quoting stays simple, e.g.
  python3 _lifecycle_probe.py seal "SEAL TABLE trades FOR DATE @2026-01-05@"
This is the helper used to verify the maintenance statements in
the operations documentation; it is not part of the dataset example.
"""
import sys
import psycopg

c = psycopg.connect(
    "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo password=owner-pw",
    autocommit=True,
)
cur = c.cursor()
label, sql = sys.argv[1], sys.argv[2].replace("@", "'")
print(f"START {label}: {sql}", flush=True)
try:
    cur.execute(sql)
    print("OK ->", cur.fetchall() if cur.description else "", flush=True)
except Exception as e:
    print("ERR ->", type(e).__name__, str(e)[:300].replace("\n", " "), flush=True)
