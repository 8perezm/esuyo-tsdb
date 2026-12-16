"""3-way deadlock, NOWAIT leak ordering, terminate/wait, cancel wait."""
import os, sys, threading, time, traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT

T = int(os.environ.get("RN_PORT", ESUYO_PORT))


def locks():
    with conn(port=T) as c:
        return [(str(r[0]), str(r[1])) for r in sql(c, "SELECT pid,relation FROM pg_locks")]


def setup():
    with conn(port=T) as c:
        for s in ("DROP TABLE IF EXISTS d1", "DROP TABLE IF EXISTS d2", "DROP TABLE IF EXISTS d3",
                  "CREATE TABLE d1(id LONG)", "CREATE TABLE d2(id LONG)", "CREATE TABLE d3(id LONG)",
                  "INSERT INTO d1 VALUES (1)", "INSERT INTO d2 VALUES (1)", "INSERT INTO d3 VALUES (1)"):
            sql(c, s)


def t_nowait_order():
    setup()
    for locked, query in [("d1", "SELECT * FROM d2, d1 FOR UPDATE NOWAIT"),
                          ("d2", "SELECT * FROM d1, d2 FOR UPDATE NOWAIT")]:
        holder = conn(port=T, autocommit=False)
        sql(holder, "BEGIN")
        sql(holder, f"SELECT * FROM {locked} FOR UPDATE")
        with conn(port=T) as other:
            try:
                sql(other, query)
                out = "ok"
            except Exception as e:
                out = code(e) or str(e)[:40]
        lk = locks()
        result(f"NOWAIT order locked={locked}", True, "informational", f"out={out}, locks={lk}", "INFO")
        sql(holder, "ROLLBACK"); holder.close()


def t_three_way():
    setup()
    cs = [conn(port=T, autocommit=False) for _ in range(3)]
    for c in cs:
        sql(c, "BEGIN")
    sql(cs[0], "SELECT * FROM d1 FOR UPDATE")
    sql(cs[1], "SELECT * FROM d2 FOR UPDATE")
    sql(cs[2], "SELECT * FROM d3 FOR UPDATE")
    got = {}
    def wait(i, q):
        try:
            sql(cs[i], q); got[i] = "ok"
        except Exception as e:
            got[i] = code(e) or str(e)[:40]
    ths = []
    for i, q in [(0, "SELECT * FROM d2 FOR UPDATE"),
                 (1, "SELECT * FROM d3 FOR UPDATE"),
                 (2, "SELECT * FROM d1 FOR UPDATE")]:
        th = threading.Thread(target=wait, args=(i, q), daemon=True)
        th.start(); ths.append(th)
        time.sleep(0.3)
    for th in ths:
        th.join(timeout=8)
    result("3-way deadlock detected", sum(1 for v in got.values() if v == "40P01") >= 1,
           "at least one 40P01", got, "HIGH")
    for c in cs:
        try: sql(c, "ROLLBACK")
        except Exception: pass
        c.close()


def t_terminate_wait():
    setup()
    holder = conn(port=T, autocommit=False)
    sql(holder, "BEGIN")
    sql(holder, "SELECT * FROM d1 FOR UPDATE")
    got = {}
    def wait():
        w = conn(port=T)
        pid = int(sql(w, "SELECT pg_backend_pid()")[0][0])
        got["pid"] = pid
        def killer():
            time.sleep(0.3)
            with conn(port=T) as k:
                sql(k, f"SELECT pg_terminate_backend({pid})")
        threading.Thread(target=killer, daemon=True).start()
        try:
            sql(w, "SELECT * FROM d1 FOR UPDATE")
            got["v"] = "ok"
        except Exception as e:
            got["v"] = code(e) or str(e)[:60]
        w.close()
    th = threading.Thread(target=wait, daemon=True)
    th.start(); th.join(timeout=8)
    result("terminate backend unblocks wait", got.get("v") in ("57014", "ok"),
           "57014 or ok", got, "MEDIUM")
    time.sleep(0.3)
    lk = locks()
    result("no leftover lock after terminate", not any("d1" in str(x) for x in lk),
           "empty", lk, "MEDIUM")
    sql(holder, "ROLLBACK"); holder.close()


def main():
    for t in [t_nowait_order, t_three_way, t_terminate_wait]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE deadlock_more ===", flush=True)


if __name__ == "__main__":
    main()
