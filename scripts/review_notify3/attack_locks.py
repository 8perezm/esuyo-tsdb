"""Deadlocks, lock-wait cancellation, NOWAIT/SKIP LOCKED, disconnect, 200 sessions."""
import sys, os, socket, struct, threading, time
sys.path.insert(0, os.path.dirname(__file__))
from rn3 import (NEW_PORT, Raw, conn, sql, code, err_code, ready_status,
                 kinds, rows, wait_until)

NEW = NEW_PORT


def err_of(fn):
    try:
        fn(); return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:120]


def setup():
    with conn(NEW) as c:
        for t in ("la", "lb", "lc", "ld"):
            sql(c, f"DROP TABLE IF EXISTS {t}")
            sql(c, f"CREATE TABLE {t} (ts TIMESTAMP, id LONG, v DOUBLE)")
            sql(c, f"INSERT INTO {t} VALUES ('2026-12-11 10:00:00',1,10)")
        sql(c, "DROP TABLE IF EXISTS prog")


def nowait(port, table, mode="UPDATE"):
    o = Raw(port)
    try:
        m = o.simple(f"SELECT * FROM {table} FOR {mode} NOWAIT")
        return err_code(m) or "ok"
    finally:
        o.close()


def t_deadlock():
    print("=== opposite-order deadlock ===", flush=True)
    setup()
    a = conn(NEW); b = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    sql(b, "BEGIN"); sql(b, "SELECT * FROM lb FOR UPDATE")
    out = {}
    def wait_a():
        out["a"] = err_of(lambda: sql(a, "SELECT * FROM lb FOR UPDATE"))
    th = threading.Thread(target=wait_a, daemon=True)
    th.start()
    time.sleep(0.2)
    t0 = time.time()
    out["b"] = err_of(lambda: sql(b, "SELECT * FROM la FOR UPDATE"))
    th.join(timeout=5)
    dur = time.time() - t0
    print(f"  a={out.get('a')} b={out.get('b')} dur={dur:.2f}s hung={th.is_alive()}", flush=True)
    # victim should be aborted; co-waiter lock available after victim rollback/auto release
    # check lives
    for name, cx in (("a", a), ("b", b)):
        try: sql(cx, "ROLLBACK")
        except Exception: pass
    print(f"  after rollbacks NOWAIT la={nowait(NEW,'la')} lb={nowait(NEW,'lb')}", flush=True)
    a.close(); b.close()


def t_ddl_deadlock():
    print("=== DDL deadlock (ALTER vs FOR UPDATE chain) ===", flush=True)
    setup()
    a = conn(NEW); b = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    out = {}
    def run_alter():
        out["b"] = err_of(lambda: sql(b, "ALTER TABLE lb ADD COLUMN z LONG"))
    sql(b, "BEGIN")
    # b locks lb? ALTER takes AE on lb; a will request lb -> cycle only if b waits on la
    # Instead: a holds la, requests lb; b holds lb via ALTER? Simpler cycle:
    th = threading.Thread(target=run_alter, daemon=True)
    th.start()
    time.sleep(0.1)
    out["a"] = err_of(lambda: sql(a, "SELECT * FROM la FOR UPDATE"))
    th.join(timeout=3)
    print(f"  simple alter no-cycle: a={out.get('a')} b={out.get('b')}", flush=True)
    try: sql(a, "ROLLBACK")
    except Exception: pass
    try: sql(b, "ROLLBACK")
    except Exception: pass
    a.close(); b.close()


def t_timeout_abort_release():
    print("=== statement_timeout during lock wait in explicit tx ===", flush=True)
    setup()
    a = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    b = Raw(NEW)
    b.simple("SET statement_timeout = '300ms'")
    b.simple("BEGIN")
    b.simple("SELECT * FROM lb FOR UPDATE")
    t0 = time.time()
    m = b.simple("SELECT * FROM la FOR UPDATE")
    dur = time.time() - t0
    st = ready_status(m)
    ec = err_code(m)
    other = nowait(NEW, "lb")
    print(f"  timeout err={ec} status={st} dur={dur:.2f}s nowait_lb={other}", flush=True)
    b.simple("ROLLBACK")
    b.close()
    sql(a, "ROLLBACK")
    a.close()


def t_nowait_aborts_tx():
    print("=== NOWAIT failure inside explicit tx / savepoint ===", flush=True)
    setup()
    a = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    b = Raw(NEW)
    b.simple("BEGIN")
    m1 = b.simple("SELECT * FROM lb FOR UPDATE")
    m2 = b.simple("SELECT * FROM la FOR UPDATE NOWAIT")
    print(f"  b nowait: code={err_code(m2)} status={ready_status(m2)}; b lb lock now={nowait(NEW,'lb')}", flush=True)
    m3 = b.simple("ROLLBACK TO SAVEPOINT nope")
    b.simple("ROLLBACK")
    b.close()
    # savepoint case
    b = Raw(NEW)
    b.simple("BEGIN")
    b.simple("SELECT * FROM lb FOR UPDATE")
    b.simple("SAVEPOINT s1")
    m = b.simple("SELECT * FROM la FOR UPDATE NOWAIT")
    print(f"  savepoint nowait code={err_code(m)} status={ready_status(m)} lb_after_error={nowait(NEW,'lb')}", flush=True)
    b.simple("ROLLBACK")
    b.close()
    sql(a, "ROLLBACK"); a.close()


def t_cancel_backend():
    print("=== pg_cancel_backend / pg_terminate_backend on lock wait ===", flush=True)
    setup()
    a = conn(NEW)
    sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    waiter = Raw(NEW)
    wpid = int(rows(writer := waiter.simple("SELECT pg_backend_pid()"))[0][0])
    out = {}
    def wait():
        out["m"] = waiter.simple("SELECT * FROM la FOR UPDATE", timeout=15)
    th = threading.Thread(target=wait, daemon=True)
    th.start()
    time.sleep(0.2)
    cadmin = conn(NEW)
    print("  pg_cancel_backend ->", sql(cadmin, "SELECT pg_cancel_backend(%s)", (wpid,)), flush=True)
    th.join(timeout=5)
    m = out.get("m", [])
    print(f"  waiter after cancel: code={err_code(m)} status={ready_status(m)} hung={th.is_alive()}", flush=True)
    waiter.close()
    sql(a, "ROLLBACK"); a.close()

    # terminate while waiting
    setup()
    a = conn(NEW); sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    waiter = Raw(NEW)
    wpid = int(rows(waiter.simple("SELECT pg_backend_pid()"))[0][0])
    out = {}
    def wait2():
        try:
            out["m"] = waiter.simple("SELECT * FROM la FOR UPDATE", timeout=15)
        except Exception as e:
            out["e"] = repr(e)
    th = threading.Thread(target=wait2, daemon=True)
    th.start()
    time.sleep(0.2)
    print("  pg_terminate_backend ->", sql(cadmin, "SELECT pg_terminate_backend(%s)", (wpid,)), flush=True)
    th.join(timeout=5)
    print(f"  waiter after terminate: m_kinds={kinds(out.get('m', []))} e={out.get('e')} hung={th.is_alive()}", flush=True)
    waiter.close(); sql(a, "ROLLBACK"); a.close(); cadmin.close()


def t_disconnect():
    print("=== disconnect mid-wait and while holding lock ===", flush=True)
    setup()
    a = conn(NEW); sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    # waiter connects raw, starts waiting in another socket via simple query without reading response
    w = Raw(NEW)
    w.send_raw(w.frame(b"Q", w.cstr("SELECT * FROM la FOR UPDATE")))
    time.sleep(0.2)
    w.sock.close()
    time.sleep(0.2)
    print("  after waiter disconnect: la holder still blocks nowait?", nowait(NEW, "la"), flush=True)
    sql(a, "ROLLBACK"); a.close()
    print("  after holder rollback nowait la:", nowait(NEW, "la"), flush=True)

    # holder disconnects mid-transaction: lock must release
    h = Raw(NEW)
    h.simple("BEGIN")
    h.simple("SELECT * FROM la FOR UPDATE")
    print("  holder lock held:", nowait(NEW, "la"), flush=True)
    h.sock.close()
    time.sleep(0.3)
    print("  after holder socket close:", nowait(NEW, "la"), flush=True)


def t_skip_locked():
    print("=== NOWAIT/SKIP LOCKED matrix ===", flush=True)
    setup()
    a = conn(NEW); sql(a, "BEGIN"); sql(a, "SELECT * FROM la FOR UPDATE")
    b = Raw(NEW)
    b.simple("BEGIN")
    m = b.simple("SELECT * FROM la FOR UPDATE SKIP LOCKED")
    print(f"  skip locked rows={len(rows(m))} status={ready_status(m)} code={err_code(m)}", flush=True)
    m2 = b.simple("SELECT 1")
    print(f"  after skip tx usable: code={err_code(m2)} status={ready_status(m2)}", flush=True)
    b.simple("ROLLBACK")
    sql(a, "ROLLBACK")
    b.close(); a.close()


def t_200_sessions():
    print("=== 200 sessions stress ===", flush=True)
    setup()
    n = 200
    listener_conns = []
    ok = 0
    errs = {}
    lock = threading.Lock()

    def one(i):
        nonlocal ok
        try:
            c = conn(NEW)
            sql(c, "LISTEN stress_ch")
            sql(c, "SELECT * FROM la FOR UPDATE NOWAIT")
            with lock:
                listener_conns.append(c)
        except Exception as e:
            with lock:
                ec = code(e) or str(e)[:40]
                errs[ec] = errs.get(ec, 0) + 1

    ths = [threading.Thread(target=one, args=(i,), daemon=True) for i in range(n)]
    for t in ths: t.start()
    for t in ths: t.join(timeout=30)
    ok = len(listener_conns)
    with conn(NEW) as s:
        sql(s, "NOTIFY stress_ch, 'hello200'")
    got = 0
    def drain(c):
        with c.cursor() as cur:
            cur.execute("SELECT 1")
        # psycopg notifies may need fetch; use raw? just check via psycopg notifies
    # count raw-ish: use one helper connection with LISTEN also to sanity
    print(f"  200 sessions connected+listened+locked: ok={ok} errors={errs} hung={any(t.is_alive() for t in ths)}", flush=True)
    # check notifies on raw listener
    for c in listener_conns[:5]:
        c.close()
    for c in listener_conns[5:]:
        c.close()


if __name__ == "__main__":
    which = sys.argv[1:] or ["all"]
    tests = [("deadlock", t_deadlock), ("timeout", t_timeout_abort_release),
             ("nowait", t_nowait_aborts_tx), ("cancel", t_cancel_backend),
             ("disconnect", t_disconnect), ("skip", t_skip_locked),
             ("stress", t_200_sessions)]
    for name, fn in tests:
        if "all" in which or name in which:
            try:
                fn()
            except Exception:
                import traceback; traceback.print_exc()
