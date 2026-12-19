#!/usr/bin/env python3
"""Extended-protocol and limit-value edge probes."""
import sys, time
import psycopg

DSN = sys.argv[1]
conn = psycopg.connect(DSN, autocommit=True)
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS ep")
cur.execute("CREATE TABLE ep (id LONG, v SYMBOL, pad SYMBOL)")


def show(label):
    cur.execute("SHOW esuyo_query_memory_limit")
    print(f"{label}: SHOW esuyo_query_memory_limit = {cur.fetchone()[0]!r}")


def try_sql(label, sql, params=None):
    t = time.time()
    try:
        cur.execute(sql, params) if params is not None else cur.execute(sql)
        print(f"{label}: OK {time.time()-t:.2f}s")
    except Exception as e:
        print(f"{label}: ERR {getattr(e,'sqlstate',None)} {str(e).strip()[:140]} {time.time()-t:.2f}s")


# Single Bind with 100k placeholder params: literals are in the Bind message,
# not in the SQL text. Does fast_insert_estimate see them?
cur.execute("SET esuyo_query_memory_limit = '1048576'")
show("limit-1MiB")
n = 100000
placeholders = ",".join(["(%s,%s,%s)"] * n)
params = []
for i in range(n):
    params.extend((i, "B", "x" * 120))
try_sql(f"bind-insert-{n}x3-120B-1MiB", "INSERT INTO ep VALUES " + placeholders, tuple(params))

# A smaller one for comparison
n2 = 20000
ph2 = ",".join(["(%s,%s,%s)"] * n2)
p2 = []
for i in range(n2):
    p2.extend((i, "B", "x" * 120))
try_sql(f"bind-insert-{n2}x3-120B-1MiB", "INSERT INTO ep VALUES " + ph2, tuple(p2))

# Non-numeric / negative / huge values: what is stored and does the guard survive?
for v in ["abc", "-1", "999999999999999999999999999", "'-5mb'", "NULL", "'0'"]:
    cur.execute(f"SET esuyo_query_memory_limit = {v}")
    show(f"after SET {v}")
    try_sql(f"  big-values-after-{v}", "INSERT INTO ep VALUES " +
            ",".join(f"({i},'Z','y')" for i in range(50000)))

conn.close()
print("EXTENDED_PROBE_DONE")
