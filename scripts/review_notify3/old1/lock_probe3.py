"""Probe: is FOR UPDATE lock taken before runtime expression errors? PG18 oracle."""
import os
import sys
import threading
import time
import traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT, PG18_PORT

T = int(os.environ.get("RN_PORT", ESUYO_PORT))
O = PG18_PORT


def locks(port=T, user="esuyo", db="esuyo"):
    with conn(port=port, user=user, dbname=db) as c:
        return [(str(r[0]), str(r[1]), str(r[2])) for r in sql(c, "SELECT pid,relation,mode FROM pg_locks")]


def setup(port, user="esuyo", db="esuyo"):
    with conn(port=port, user=user, dbname=db) as c:
        for s in ("DROP TABLE IF EXISTS q_a", "CREATE TABLE q_a(id LONG, v DOUBLE)",
                  "INSERT INTO q_a VALUES (1,10),(2,20)"):
            sql(c, s)


def t_order_of_lock_vs_error():
    setup(T)
    holder = conn(port=T, autocommit=False)
    sql(holder, "BEGIN")
    sql(holder, "SELECT * FROM q_a FOR UPDATE")
    q = "SELECT CAST('x'||CAST(id AS VARCHAR) AS LONG) FROM q_a FOR UPDATE NOWAIT"
    with conn(port=T) as other:
        try:
            sql(other, q)
            out = "no-error"
        except Exception as e:
            out = code(e) or type(e).__name__
    result("NOWAIT beats runtime cast error (lock first)", out == "55P03", "55P03", out, "HIGH")
    sql(holder, "ROLLBACK")
    holder.close()


def t_runtime_error_leak2():
    setup(T)
    cands = [
        "SELECT CAST('x'||CAST(id AS VARCHAR) AS LONG) FROM q_a FOR UPDATE",
        "SELECT CAST(id AS LONG)/CASE WHEN id=1 THEN 0 ELSE 1 END FROM q_a FOR UPDATE",
        "SELECT CAST('z'||CAST(v AS VARCHAR) AS DOUBLE) FROM q_a FOR UPDATE",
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
        result(f"runtime err {q[:46]}", not extra, "no new lock",
               f"err={err}, new={extra}", "HIGH")


def t_pg18_error_releases():
    setup(O, "postgres", "postgres")
    a = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM q_a FOR UPDATE")
    try:
        sql(a, "SELECT * FROM no_such_xyz")
    except Exception:
        pass
    lk = locks(O, "postgres", "postgres")
    result("PG18: locks after error in tx", not lk, "pg_locks empty", lk, "ORACLE")
    sql(a, "ROLLBACK")
    a.close()


def t_pg18_deadlock():
    setup(O, "postgres", "postgres")
    a = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    b = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    sql(a, "BEGIN"); sql(b, "BEGIN")
    sql(a, "SELECT * FROM q_a FOR UPDATE")
    bq = "SELECT * FROM q_a FOR UPDATE"
    got = {}

    def waiter(k, q):
        try:
            sql({"a": a, "b": b}[k], q)
            got[k] = "ok"
        except Exception as e:
            got[k] = code(e) or type(e).__name__
    ta = threading.Thread(target=waiter, args=("a", bq), daemon=True)
    ta.start(); time.sleep(0.4)
    tb = threading.Thread(target=waiter, args=("b", bq), daemon=True)
    tb.start()
    ta.join(timeout=8); tb.join(timeout=8)
    result("PG18: deadlock 40P01", "40P01" in got.values(), "one 40P01", got, "ORACLE")
    for c in (a, b):
        try: sql(c, "ROLLBACK")
        except Exception: pass
        c.close()


def t_self_cancel_wait():
    setup(T)
    a = conn(port=T, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM q_a FOR UPDATE")
    got = {}
    def waiter():
        with conn(port=T) as b:
            sql(b, "SET statement_timeout=300")
            try:
                sql(b, "SELECT pg_cancel_backend(pg_backend_pid()); SELECT * FROM q_a FOR UPDATE")
                got["v"] = "ok"
            except Exception as e:
                got["v"] = code(e) or type(e).__name__
    th = threading.Thread(target=waiter, daemon=True)
    th.start(); th.join(timeout=8)
    result("self-cancel during lock wait 57014", got.get("v") in ("57014", None),
           "57014", got, "MEDIUM")
    sql(a, "ROLLBACK"); a.close()


def main():
    for t in [t_order_of_lock_vs_error, t_runtime_error_leak2, t_pg18_error_releases,
              t_pg18_deadlock, t_self_cancel_wait]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE lock_probe3 ===", flush=True)


if __name__ == "__main__":
    main()
