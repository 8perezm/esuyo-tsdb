#!/usr/bin/env python3
import time
import psycopg

S = str(int(time.time()))[-5:]
def c(u="esuyo", p="bootpw"):
    return psycopg.connect(host="127.0.0.1", port=19901, user=u, password=p,
                           dbname="esuyo", connect_timeout=3, autocommit=True)

b = c()
b.execute(f"CREATE ROLE own_{S} LOGIN PASSWORD 'pw'")
o = c(f"own_{S}", "pw")
o.execute(f"CREATE TABLE t_{S} (a LONG)")
o.execute(f"INSERT INTO t_{S} VALUES (7)")
o.execute(f"GRANT SELECT ON t_{S} TO PUBLIC")
o.close()
print("drop:", b.execute(f"DROP ROLE own_{S}").statusmessage)
b.execute(f"CREATE ROLE own_{S} LOGIN PASSWORD 'pw'")
n = c(f"own_{S}", "pw")
try:
    print("recreated owner reads:", n.execute(f"SELECT * FROM t_{S}").fetchall())
except Exception as e:
    print("recreated owner read err:", str(e).splitlines()[0][:100])
p = c(f"own_{S}_x") if False else None
b.execute(f"CREATE ROLE plain_{S} LOGIN PASSWORD 'pw'")
pl = c(f"plain_{S}", "pw")
try:
    print("plain reads via PUBLIC:", pl.execute(f"SELECT * FROM t_{S}").fetchall())
except Exception as e:
    print("plain read err:", str(e).splitlines()[0][:100])
