#!/usr/bin/env python3
import psycopg
c = psycopg.connect("host=127.0.0.1 port=21310 dbname=postgres user=esuyo", autocommit=True)
cur = c.cursor()
cur.execute("SHOW application_name"); print("default:", repr(cur.fetchone()[0]))
cur.execute("SET application_name='myapp'")
cur.execute("SHOW application_name"); print("after SET:", repr(cur.fetchone()[0]))
cur.execute("DISCARD ALL")
cur.execute("SHOW application_name"); print("after DISCARD ALL:", repr(cur.fetchone()[0]))
c.close()
