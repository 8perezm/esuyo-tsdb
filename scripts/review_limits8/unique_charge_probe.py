#!/usr/bin/env python3
import sys, time
import psycopg
DSN, LABEL = sys.argv[1], sys.argv[2]
c = psycopg.connect(DSN, autocommit=True); cur = c.cursor()
cur.execute("SET esuyo_query_memory_limit = 0")
cur.execute("DROP TABLE IF EXISTS uc")
cur.execute("CREATE TABLE uc (id LONG, sym SYMBOL)")
cur.execute("INSERT INTO uc VALUES " + ",".join(f"({i},'S')" for i in range(20000)))
cur.execute("SET esuyo_query_memory_limit = '1048576'")
t = time.time()
try:
    cur.execute("CREATE UNIQUE INDEX uc_id ON uc(id)")
    print(f"{LABEL} unique_index_20k_1MiB: OK {time.time()-t:.2f}s")
except Exception as e:
    print(f"{LABEL} unique_index_20k_1MiB: ERR {getattr(e,'sqlstate',None)} "
          f"{str(e).strip()[:150]} {time.time()-t:.2f}s")
c.close()
print("DONE", LABEL)
