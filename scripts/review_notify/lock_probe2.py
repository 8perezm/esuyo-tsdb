"""Focused lock probes: multi-table joins, runtime-error leaks, DDL, PG18 oracle."""
import os
import sys
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT, PG18_PORT

T = int(os.environ.get("RN_PORT", ESUYO_PORT))
O = PG18_PORT


def locks(port=T):
    with conn(port=port, autocommit=True) as c:
        return [(str(r[0]), str(r[1]), str(r[2])) for r in sql(c, "SELECT pid,relation,mode FROM pg_locks")]


def setup(port=T):
    with conn(port=port) as c:
        for s in ("DROP TABLE IF EXISTS p_a", "DROP TABLE IF EXISTS p_b",
                  "CREATE TABLE p_a(ts TIMESTAMP, id LONG, v DOUBLE)",
                  "CREATE TABLE p_b(ts TIMESTAMP, id LONG, v DOUBLE)",
                  "INSERT INTO p_a VALUES ('2026-01-01',1,10),('2026-01-02',2,20)",
                  "INSERT INTO p_b VALUES ('2026-01-01',1,30),('2026-01-02',2,40)"):
            sql(c, s)


def t_join_locks():
    setup()
    a = conn(port=T, autocommit=False)
    sql(a, "BEGIN")
    out = {}
    for label, q in [
        ("join-no-of", "SELECT * FROM p_a, p_b FOR UPDATE"),
        ("join-of-a", "SELECT * FROM p_a, p_b FOR UPDATE OF p_a"),
        ("join-of-b-nowait", "SELECT * FROM p_a, p_b FOR UPDATE OF p_b NOWAIT"),
    ]:
        try:
            rows = sql(a, q)
            out[label] = f"ok rows={len(rows)}"
        except Exception as e:
            out[label] = code(e) or str(e)[:50]
    lk = locks()
    print("   join locks:", lk, flush=True)
    result("join locking clause", True, "informational", out, "INFO")
    sql(a, "ROLLBACK")
    a.close()


def t_runtime_error_leak():
    """Try several runtime errors in a SELECT ... FOR UPDATE (autocommit)."""
    cands = [
        "SELECT 1/0 FROM p_a FOR UPDATE",
        "SELECT CASE WHEN id=1 THEN CAST('x' AS LONG) ELSE v END FROM p_a FOR UPDATE",
        "SELECT pg_notify('c', repeat('x',8001)) FROM p_a FOR UPDATE",
        "SELECT CAST(v AS SYMBOL) FROM p_a FOR UPDATE",
        "SELECT ln(NULL) FROM p_a FOR UPDATE",
    ]
    for q in cands:
        before = locks()
        with conn(port=T) as c:
            try:
                sql(c, q)
                err = "no-error"
            except Exception as e:
                err = code(e) or type(e).__name__
        after = locks()
        extra = [x for x in after if x not in before]
        result(f"runtime error releases lock: {q[:48]}", not extra,
               "no new lock", f"err={err}, new={extra}", "HIGH")


def t_ddl_short():
    setup()
    a = conn(port=T, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM p_a FOR UPDATE")
    for name, stmt in [("VACUUM", "VACUUM p_a"), ("ALTER", "ALTER TABLE p_a ADD COLUMN extra LONG"),
                       ("TRUNCATE", "TRUNCATE TABLE p_a"), ("DROP", "DROP TABLE p_a")]:
        t0 = time.time()
        outcome = "?"
        try:
            with conn(port=T) as x:
                sql(x, stmt)
            outcome = "ok"
        except Exception as e:
            outcome = code(e) or type(e).__name__
        result(f"DDL {name} with held lock", True, "informational",
               f"{outcome} in {time.time()-t0:.2f}s", "INFO")
    result("locks after DDL", not locks(), "empty", locks(), "MEDIUM")
    sql(a, "ROLLBACK")
    a.close()


def t_pg18_error_releases():
    """PG18 oracle: an error inside a tx releases the row lock immediately."""
    setup(O)
    a = conn(port=O, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM p_a FOR UPDATE")
    try:
        sql(a, "SELECT * FROM no_such_xyz")
    except Exception:
        pass
    lk = locks(O)
    result("PG18: locks after error in tx", not lk, "pg_locks empty", lk, "ORACLE")
    sql(a, "ROLLBACK")
    a.close()


def t_pg18_deadlock():
    setup(O)
    a = conn(port=O, autocommit=False)
    b = conn(port=O, autocommit=False)
    sql(a, "BEGIN"); sql(b, "BEGIN")
    sql(a, "SELECT * FROM p_a FOR UPDATE")
    sql(b, "SELECT * FROM p_b FOR UPDATE")
    got = {}

    def waiter(k, q):
        try:
            sql({"a": a, "b": b}[k], q)
            got[k] = "ok"
        except Exception as e:
            got[k] = code(e) or type(e).__name__

    ta = threading.Thread(target=waiter, args=("a", "SELECT * FROM p_b FOR UPDATE"), daemon=True)
    ta.start(); time.sleep(0.4)
    tb = threading.Thread(target=waiter, args=("b", "SELECT * FROM p_a FOR UPDATE"), daemon=True)
    tb.start()
    ta.join(timeout=8); tb.join(timeout=8)
    result("PG18: 2-session deadlock", "40P01" in got.values(), "one 40P01", got, "ORACLE")
    result("PG18: co-waiter proceeds after victim", got.get("a") == "ok", "A ok", got, "ORACLE")
    for c in (a, b):
        try: sql(c, "ROLLBACK")
        except Exception: pass
        c.close()


def main():
    for t in [t_join_locks, t_runtime_error_leak, t_ddl_short, t_pg18_error_releases, t_pg18_deadlock]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE lock_probe2 ===", flush=True)


if __name__ == "__main__":
    main()
