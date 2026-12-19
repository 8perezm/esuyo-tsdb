#!/usr/bin/env python3
import sys, time
import psycopg

DSN, LABEL = sys.argv[1], sys.argv[2]
conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS lv")
cur.execute("CREATE TABLE lv (id LONG, v SYMBOL)")
cur.execute("INSERT INTO lv SELECT i, 'x' FROM generate_series(1,50000) i")


def t(label, sql):
    s = time.time()
    try:
        cur.execute(sql)
        cur.fetchall()
        print(f"{LABEL} {label}: OK {time.time()-s:.2f}s")
    except Exception as e:
        print(f"{LABEL} {label}: ERR {getattr(e,'sqlstate',None)} {str(e).strip()[:100]}")


for v in ["'1048576'", "'abc'", "'-1'", "'0'"]:
    cur.execute(f"SET esuyo_query_memory_limit = {v}")
    t(f"orderby-50k-after-{v}", "SELECT id FROM lv ORDER BY v")
conn.close()
print("DONE", LABEL)
