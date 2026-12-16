import os, sys, time
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result

T = int(os.environ.get("RN_PORT", "19811"))

with conn(port=T) as c:
    for s in ("DROP TABLE IF EXISTS z_a", "CREATE TABLE z_a(id LONG, v DOUBLE)",
              "INSERT INTO z_a VALUES (1,10),(2,20)"):
        sql(c, s)

q = "SELECT CAST('x'||CAST(id AS VARCHAR) AS LONG) FROM z_a FOR UPDATE"
with conn(port=T) as c:
    pid = sql(c, "SELECT pg_backend_pid()")[0][0]
    try:
        sql(c, q)
        out = "no-error"
    except Exception as e:
        out = code(e) or str(e)[:80]
print("error outcome:", out, "pid:", pid, flush=True)

with conn(port=T) as w:
    print("pg_locks:", sql(w, "SELECT pid,relation,mode,granted FROM pg_locks"), flush=True)
    try:
        rows = sql(w, "SELECT * FROM z_a FOR UPDATE NOWAIT")
        print("NOWAIT after error: OK rows=", len(rows), flush=True)
    except Exception as e:
        print("NOWAIT after error:", code(e) or str(e)[:80], flush=True)

# Also: explicit tx, error, then check lock from other session
a = conn(port=T, autocommit=False)
sql(a, "BEGIN")
sql(a, "SELECT * FROM z_a FOR UPDATE")
try:
    sql(a, q)
except Exception as e:
    print("tx error:", code(e) or str(e)[:80], flush=True)
with conn(port=T) as w:
    print("pg_locks (tx aborted):", sql(w, "SELECT pid,relation,mode FROM pg_locks"), flush=True)
    try:
        sql(w, "SELECT * FROM z_a FOR UPDATE NOWAIT")
        print("NOWAIT after tx error: OK", flush=True)
    except Exception as e:
        print("NOWAIT after tx error:", code(e) or str(e)[:80], flush=True)
sql(a, "ROLLBACK")
a.close()
