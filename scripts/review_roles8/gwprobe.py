#!/usr/bin/env python3
import psycopg
for port, user, pw in [(22014,"esuyo","bootpw"), (22016,"esuyo","bootpw")]:
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={port} user={user} password={pw} dbname=esuyo connect_timeout=4", autocommit=True)
        cur = c.cursor(); cur.execute("SELECT 1"); print(port, "OK", cur.fetchall()); c.close()
    except Exception as e:
        print(port, "FAIL", type(e).__name__, str(e)[:200])
