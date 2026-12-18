#!/usr/bin/env python3
"""Run one SQL statement against the guide scratch server and print exact output."""
import sys
import psycopg

sql = sys.argv[1]
with psycopg.connect(
    "host=127.0.0.1 port=22640 user=esuyo dbname=esuyo "
    "password=GuidePassw0rd! connect_timeout=5",
    autocommit=True,
) as c:
    try:
        with c.cursor() as cur:
            cur.execute(sql)
            if cur.description:
                rows = cur.fetchall()
                print(" | ".join(d.name for d in cur.description))
                print("-" * 40)
                for r in rows:
                    print(" | ".join("NULL" if v is None else str(v) for v in r))
                print(f"({len(rows)} rows)")
            else:
                print(f"OK tag={cur.statusmessage} rows={cur.rowcount}")
    except psycopg.Error as e:
        code = getattr(e, "sqlstate", None) or ""
        print(f"ERROR {code}: {str(e).strip().splitlines()[0]}")
