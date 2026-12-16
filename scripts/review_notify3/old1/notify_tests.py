"""Adversarial LISTEN/NOTIFY tests, wire-level and semantic."""
import os
import sys
import time
import traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import (conn, sql, code, result, RawConn, PG18_PORT, ESUYO_PORT)

T = int(os.environ.get("RN_PORT", ESUYO_PORT))


def t_wire_order():
    for name, port, user, db in [("esuyo", T, "esuyo", "esuyo"), ("pg18", PG18_PORT, "postgres", "postgres")]:
        r = RawConn(port=port, user=user, dbname=db)
        r.simple("LISTEN ch")
        msgs = r.simple("NOTIFY ch, 'self'")
        kinds = [m[0].decode() for m in msgs]
        result(f"{name}: self-NOTIFY wire order", "A" in kinds and kinds.index("A") < kinds.index("Z"),
               "A before Z", kinds, "HIGH" if name == "esuyo" else "ORACLE")
        r.close()


def t_commit_pid():
    listener = RawConn(port=T)
    listener.simple("LISTEN pidch")
    sender = conn(port=T)
    mypid = int(sql(sender, "SELECT pg_backend_pid()")[0][0])
    with sender.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("NOTIFY pidch, 'in-tx'")
        cur.execute("COMMIT")
    pid, ch, pay = listener.notification(timeout=5)
    result("NOTIFY committed in tx reports notifier pid", pid == mypid,
           f"pid={mypid}", f"got pid={pid}, ch={ch}, payload={pay}", "MEDIUM")
    sender.close(); listener.close()


def t_aborted_tx():
    listener = RawConn(port=T)
    listener.simple("LISTEN abch")
    sender = conn(port=T)
    with sender.cursor() as cur:
        cur.execute("BEGIN")
        try:
            cur.execute("SELECT * FROM no_such_table_zzz")
        except Exception:
            pass
        try:
            cur.execute("NOTIFY abch, 'in-aborted'")
            out = "no-error"
        except Exception as e:
            out = code(e) or str(e)[:60]
    result("NOTIFY inside aborted tx rejected", out == "25P02", "25P02", out, "MEDIUM")
    sender.close(); listener.close()


def t_savepoint_notify():
    listener = RawConn(port=T)
    listener.simple("LISTEN spch")
    sender = conn(port=T)
    with sender.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("NOTIFY spch, 'before'")
        cur.execute("SAVEPOINT s1")
        cur.execute("NOTIFY spch, 'after'")
        cur.execute("ROLLBACK TO SAVEPOINT s1")
        cur.execute("COMMIT")
    got = []
    try:
        got.append(listener.notification(timeout=1.5))
    except Exception:
        pass
    try:
        got.append(listener.notification(timeout=0.4))
    except Exception:
        pass
    result("ROLLBACK TO SAVEPOINT drops staged NOTIFY", [g[2] for g in got] == ["before"],
           "['before']", [g[2] for g in got], "MEDIUM")
    listener.close(); sender.close()


def t_savepoint_listen():
    listener = RawConn(port=T)
    sender = conn(port=T)
    with sender.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("SAVEPOINT s1")
        cur.execute("LISTEN splisten")
        cur.execute("ROLLBACK TO SAVEPOINT s1")
        cur.execute("COMMIT")
    with conn(port=T) as other:
        sql(other, "NOTIFY splisten, 'should-not-arrive'")
    msgs = listener.drain_for(b"A", 0.5)
    result("LISTEN rolled back at savepoint", not any(m[0] == b"A" for m in msgs),
           "no notification", [(m[0], len(m[1])) for m in msgs], "MEDIUM")
    listener.close(); sender.close()


def t_channel_rules():
    listener = RawConn(port=T)
    listener.simple('LISTEN lower')
    listener.simple('LISTEN "Mixed"')
    with conn(port=T) as s:
        sql(s, "NOTIFY LOWER, 'fold'")
        sql(s, 'NOTIFY "Mixed", \'quoted\'')
        sql(s, "NOTIFY lower, 'plain'")
    got = []
    for _ in range(3):
        try:
            got.append(listener.notification(timeout=1.5))
        except Exception:
            break
    channels = [g[1] for g in got]
    result("identifier folding + quoted case", sorted(channels) == ["Mixed", "fold" if False else "lower", "lower"],
           "['Mixed','lower','lower']", channels, "MEDIUM")
    # 63-byte truncation: unquoted long identifier folded+truncated
    long_ch = "a" * 70
    with conn(port=T) as s:
        try:
            sql(s, f"LISTEN {long_ch}")
            trunc_err = None
        except Exception as e:
            trunc_err = code(e) or str(e)[:50]
    result("long channel accepted (truncated)", trunc_err is None, "no error", trunc_err, "LOW")
    listener.close()


def t_null_and_limits():
    with conn(port=T) as s:
        cases = [
            ("pg_notify(NULL,'x')", "42804"),
            ("pg_notify('', 'x')", "42804"),
            ("pg_notify('c', repeat('x',8001))", "54000"),
            ("pg_notify('c', repeat('x',8000))", None),
            ("pg_notify('c', NULL)", None),
        ]
        for expr, want in cases:
            try:
                sql(s, f"SELECT {expr}")
                got = None
            except Exception as e:
                got = code(e) or str(e)[:50]
            result(f"pg_notify {expr[:34]}", got == want, want, got, "MEDIUM")


def t_queue_usage():
    listener = RawConn(port=T)
    listener.simple("LISTEN qch")
    with conn(port=T) as s:
        u0 = float(sql(s, "SELECT pg_notification_queue_usage()")[0][0])
        for i in range(50):
            sql(s, f"NOTIFY qch, 'p{i}'")
        u1 = float(sql(s, "SELECT pg_notification_queue_usage()")[0][0])
    result("queue usage rises with pending", u1 > u0, f"> {u0}", u1, "LOW")
    listener.close()


def t_extended_protocol():
    listener = RawConn(port=T)
    listener.simple("LISTEN extch")
    with conn(port=T) as s:
        sql(s, "SELECT pg_notify('extch','via-ext')")
    got = listener.notification(timeout=3)
    result("pg_notify via extended protocol delivers", got[2] == "via-ext", "via-ext", got, "MEDIUM")
    listener.close()


def t_discard_all():
    listener = RawConn(port=T)
    listener.simple("LISTEN dch")
    listener.simple("DISCARD ALL")
    with conn(port=T) as s:
        sql(s, "NOTIFY dch, 'after-discard'")
    msgs = listener.drain_for(b"A", 0.5)
    result("DISCARD ALL drops subscriptions", not msgs, "no notification",
           [(m[0], len(m[1])) for m in msgs], "MEDIUM")
    listener.close()


def main():
    tests = [t_wire_order, t_commit_pid, t_aborted_tx, t_savepoint_notify,
             t_savepoint_listen, t_channel_rules, t_null_and_limits, t_queue_usage,
             t_extended_protocol, t_discard_all]
    for t in tests:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE notify_tests ===", flush=True)


if __name__ == "__main__":
    main()
