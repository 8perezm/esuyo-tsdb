"""PG18 oracle: lock release on error, deadlock victim, notification wire order."""
import os, sys, threading, time, traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, RawConn, parse_error, PG18_PORT

O = PG18_PORT


def locks():
    with conn(port=O, user="postgres", dbname="postgres") as c:
        return [(str(r[0]), str(r[1]), str(r[2])) for r in sql(c, "SELECT pid,relation::text,mode FROM pg_locks WHERE locktype='tuple'")]


def setup():
    with conn(port=O, user="postgres", dbname="postgres") as c:
        for s in ("DROP TABLE IF EXISTS oa", "DROP TABLE IF EXISTS ob",
                  "CREATE TABLE oa(id BIGINT, v DOUBLE PRECISION)",
                  "CREATE TABLE ob(id BIGINT, v DOUBLE PRECISION)",
                  "INSERT INTO oa VALUES (1,10),(2,20)", "INSERT INTO ob VALUES (1,30),(2,40)"):
            sql(c, s)


def t_error_releases():
    setup()
    a = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM oa FOR UPDATE")
    try:
        sql(a, "SELECT * FROM no_such_xyz")
    except Exception:
        pass
    lk = locks()
    result("PG18 locks after error in tx", not lk, "empty", lk, "ORACLE")
    with conn(port=O, user="postgres", dbname="postgres") as w:
        try:
            sql(w, "SELECT * FROM oa FOR UPDATE NOWAIT")
            out = "ok"
        except Exception as e:
            out = code(e) or str(e)[:50]
    result("PG18 NOWAIT after errored tx", out == "ok", "ok", out, "ORACLE")
    sql(a, "ROLLBACK"); a.close()


def t_deadlock():
    setup()
    a = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    b = conn(port=O, autocommit=False, user="postgres", dbname="postgres")
    sql(a, "BEGIN"); sql(b, "BEGIN")
    sql(a, "SELECT * FROM oa FOR UPDATE")
    sql(b, "SELECT * FROM ob FOR UPDATE")
    got = {}
    def waiter(k, q):
        try:
            sql({"a": a, "b": b}[k], q)
            got[k] = "ok"
        except Exception as e:
            got[k] = code(e) or type(e).__name__
    ta = threading.Thread(target=waiter, args=("a", "SELECT * FROM ob FOR UPDATE"), daemon=True)
    ta.start(); time.sleep(0.5)
    tb = threading.Thread(target=waiter, args=("b", "SELECT * FROM oa FOR UPDATE"), daemon=True)
    tb.start()
    ta.join(timeout=8); tb.join(timeout=8)
    result("PG18 2-session deadlock", "40P01" in got.values(), "one 40P01", got, "ORACLE")
    result("PG18 co-waiter proceeds", "ok" in got.values(), "one ok", got, "ORACLE")
    for c in (a, b):
        try: sql(c, "ROLLBACK")
        except Exception: pass
        c.close()


def t_notify_wire_order():
    """PG18: where does 'A' appear relative to 'Z' for a self-NOTIFY?"""
    r = RawConn(port=O, user="postgres", dbname="postgres")
    msgs = r.simple("LISTEN ch")
    print("   LISTEN msgs:", [m[0] for m in msgs], flush=True)
    msgs = r.simple("NOTIFY ch, 'self'")
    print("   NOTIFY msgs:", [m[0] for m in msgs], flush=True)
    # drain any A after Z
    extra = r.drain_for(b"A", 0.3)
    print("   extra after Z:", [(k, len(p)) for k, p in extra], flush=True)
    r.close()


def main():
    for t in [t_error_releases, t_deadlock, t_notify_wire_order]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE oracle_probe ===", flush=True)


if __name__ == "__main__":
    main()
