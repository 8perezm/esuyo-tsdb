"""Adversarial lock-manager tests against the build under review (and PG18)."""
import os
import sys
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT, PG18_PORT

TARGET = int(os.environ.get("RN_PORT", ESUYO_PORT))


def locks(port=TARGET):
    with conn(port=port) as c:
        return [(str(r[0]), str(r[1]), str(r[2]), str(r[3]))
                for r in sql(c, "SELECT pid, relation, mode, granted FROM pg_locks")]


def setup(c):
    for s in (
        "DROP TABLE IF EXISTS rn_a", "DROP TABLE IF EXISTS rn_b",
        "CREATE TABLE rn_a(ts TIMESTAMP, id LONG, v DOUBLE)",
        "CREATE TABLE rn_b(ts TIMESTAMP, id LONG, v DOUBLE)",
        "INSERT INTO rn_a VALUES ('2026-01-01 00:00:00',1,10),('2026-01-01 00:01:00',2,20)",
        "INSERT INTO rn_b VALUES ('2026-01-01 00:00:00',1,30),('2026-01-01 00:01:00',2,40)",
    ):
        try:
            sql(c, s)
        except Exception as e:
            print("setup:", s, e, flush=True)


def t_error_leak():
    """A runtime error inside SELECT ... FOR UPDATE (autocommit) must release."""
    with conn(port=TARGET) as c:
        setup(c)
    before = locks()
    with conn(port=TARGET) as c:
        try:
            sql(c, "SELECT pg_notify(NULL,'boom') FROM rn_a FOR UPDATE")
            outcome = "no-error"
        except Exception as e:
            outcome = code(e) or type(e).__name__
    after = locks()
    result("autocommit FOR UPDATE error releases lock", not after,
           "pg_locks empty", f"error={outcome}, locks={after}", "HIGH")


def t_nowait_second_table_leak():
    """NOWAIT conflict on the 2nd table must not leak the 1st table's lock."""
    with conn(port=TARGET) as c:
        sql(c, "DROP TABLE IF EXISTS rn_a")
        sql(c, "DROP TABLE IF EXISTS rn_b")
        sql(c, "CREATE TABLE rn_a(ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "CREATE TABLE rn_b(ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "INSERT INTO rn_a VALUES ('2026-01-01',1,10)")
        sql(c, "INSERT INTO rn_b VALUES ('2026-01-01',1,30)")
    holder = conn(port=TARGET, autocommit=False)
    sql(holder, "BEGIN")
    sql(holder, "SELECT * FROM rn_b FOR UPDATE")
    before = locks()
    with conn(port=TARGET) as other:
        try:
            sql(other, "SELECT * FROM rn_a, rn_b FOR UPDATE NOWAIT")
            out = "no-error"
        except Exception as e:
            out = code(e) or type(e).__name__
    after = locks()
    result("NOWAIT 2nd-table conflict leaks first lock", not any("rn_a" in r[1] for r in after),
           "no stray rn_a lock", f"error={out}, locks_before={before}, locks_after={after}", "HIGH")
    sql(holder, "ROLLBACK")
    holder.close()


def t_disconnect_releases():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    held = locks()
    a.close()
    time.sleep(0.2)
    after = locks()
    result("disconnect inside tx releases locks", not after, "pg_locks empty",
           f"held={held}, after={after}", "HIGH")


def t_savepoint_releases():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SAVEPOINT s1")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    held = locks()
    sql(a, "ROLLBACK TO SAVEPOINT s1")
    after = locks()
    result("ROLLBACK TO SAVEPOINT releases lock", not after, "pg_locks empty",
           f"held={held}, after={after}", "MEDIUM")
    sql(a, "ROLLBACK")
    a.close()


def t_aborted_tx_release():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    try:
        sql(a, "SELECT * FROM no_such_table_x")
    except Exception:
        pass
    aborted = locks()
    sql(a, "COMMIT")  # COMMIT of failed block = rollback
    after = locks()
    result("aborted tx COMMIT releases locks", not after, "pg_locks empty",
           f"aborted={aborted}, after={after}", "HIGH")
    a.close()


def t_plain_and_writer():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    # plain read + insert must not block
    ok_plain = True
    with conn(port=TARGET) as other:
        try:
            sql(other, "SELECT count(*) FROM rn_a")
            sql(other, "INSERT INTO rn_a VALUES ('2026-01-02',99,1)")
        except Exception as e:
            ok_plain = False
    result("plain SELECT/INSERT not blocked by FOR UPDATE", ok_plain, "both succeed",
           f"ok={ok_plain}", "INFO")
    # UPDATE must block
    upd_done = threading.Event()
    upd_err = [None]

    def upd():
        try:
            with conn(port=TARGET) as w:
                sql(w, "UPDATE rn_a SET v=999 WHERE id=1")
        except Exception as e:
            upd_err[0] = e
        finally:
            upd_done.set()

    th = threading.Thread(target=upd, daemon=True)
    th.start()
    time.sleep(0.4)
    blocked = not upd_done.is_set()
    sql(a, "ROLLBACK")
    th.join(timeout=10)
    result("UPDATE blocked by FOR UPDATE until rollback", blocked and upd_err[0] is None,
           "blocks then completes", f"blocked={blocked}, err={upd_err[0]}", "HIGH")
    a.close()


def t_nowait_skip():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    with conn(port=TARGET) as other:
        try:
            sql(other, "SELECT * FROM rn_a FOR UPDATE NOWAIT")
            nw = "no-error"
        except Exception as e:
            nw = code(e) or type(e).__name__
        skip = sql(other, "SELECT * FROM rn_a FOR UPDATE SKIP LOCKED")
    result("NOWAIT 55P03", nw == "55P03", "55P03", nw, "MEDIUM")
    result("SKIP LOCKED empty", len(skip) == 0, "0 rows", len(skip), "MEDIUM")
    sql(a, "ROLLBACK")
    a.close()


def t_deadlock_two():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    b = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(b, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    sql(b, "SELECT * FROM rn_b FOR UPDATE")
    got = {}

    def waiter(which, q):
        try:
            sql({"a": a, "b": b}[which], q)
            got[which] = "ok"
        except Exception as e:
            got[which] = code(e) or type(e).__name__

    ta = threading.Thread(target=waiter, args=("a", "SELECT * FROM rn_b FOR UPDATE"), daemon=True)
    ta.start()
    time.sleep(0.3)
    tb = threading.Thread(target=waiter, args=("b", "SELECT * FROM rn_a FOR UPDATE"), daemon=True)
    tb.start()
    ta.join(timeout=8)
    tb.join(timeout=8)
    result("2-session deadlock detected", "40P01" in got.values(),
           "one 40P01", got, "HIGH")
    # A was waiting on B's lock; if B was the victim, A must now proceed.
    result("deadlock victim releases co-waiter", got.get("a") == "ok",
           "A proceeds", got, "HIGH")
    for c in (a, b):
        try:
            sql(c, "ROLLBACK")
        except Exception:
            pass
        c.close()


def t_ddl_with_lock():
    with conn(port=TARGET) as c:
        setup(c)
    a = conn(port=TARGET, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM rn_a FOR UPDATE")
    outcomes = {}
    for name, stmt in [
        ("VACUUM", "VACUUM rn_a"),
        ("ALTER", "ALTER TABLE rn_a ADD COLUMN extra LONG"),
        ("TRUNCATE", "TRUNCATE TABLE rn_a"),
        ("DROP", "DROP TABLE rn_a"),
    ]:
        try:
            with conn(port=TARGET) as x:
                sql(x, stmt)
            outcomes[name] = "succeeded"
        except Exception as e:
            outcomes[name] = code(e) or type(e).__name__
    result("DDL with held FOR UPDATE", True, "informational", outcomes, "INFO")
    after = locks()
    result("no orphan lock after DDL", not after, "pg_locks empty",
           f"outcomes={outcomes}, locks={after}", "MEDIUM")
    sql(a, "ROLLBACK")
    a.close()


def main():
    tests = [
        t_error_leak, t_nowait_second_table_leak, t_disconnect_releases,
        t_savepoint_releases, t_aborted_tx_release, t_plain_and_writer,
        t_nowait_skip, t_deadlock_two, t_ddl_with_lock,
    ]
    for t in tests:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE lock_tests ===", flush=True)


if __name__ == "__main__":
    main()
