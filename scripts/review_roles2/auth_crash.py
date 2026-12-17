#!/usr/bin/env python3
"""Auth parity + .roles durability checks for roles2 review (esuyo only)."""
import os
import random
import subprocess
import time
import traceback

import psycopg

HOST = "127.0.0.1"
PORT = 19901
BIN = os.path.expanduser("~/bench/wt-review-roles2-srv/target/debug/esuyo-server")
W = os.path.expanduser("~/bench/roles2-lab")
LOG = os.path.join(W, "logs", "esuyo_crash.log")
SUF = str(int(time.time()))[-5:]
out = []


def conn(user, pw, port=PORT):
    return psycopg.connect(host=HOST, port=port, user=user, password=pw,
                           dbname="esuyo", connect_timeout=3, autocommit=True)


def boot():
    return conn("esuyo", "bootpw")


def attempt(label, user, pw, port=PORT):
    try:
        c = conn(user, pw, port)
        c.close()
        out.append((label, "OK", ""))
    except psycopg.Error as e:
        out.append((label, "ERR", f"{e.sqlstate} {str(e).splitlines()[0][:110]}"))
    except Exception as e:
        out.append((label, "ERR", f"{type(e).__name__}: {str(e)[:110]}"))


def auth_checks():
    b = boot()
    for u, opts in [(f"auser_{SUF}", "LOGIN PASSWORD 'right'"),
                    (f"nologin_{SUF}", "NOLOGIN PASSWORD 'right'"),
                    (f"expired_{SUF}", "LOGIN PASSWORD 'right' VALID UNTIL '2000-01-01'"),
                    (f"nopw_{SUF}", "LOGIN"),
                    (f"emptypw_{SUF}", "LOGIN PASSWORD ''"),
                    (f"limit_{SUF}", "LOGIN PASSWORD 'right' CONNECTION LIMIT 1")]:
        b.execute(f"CREATE ROLE {u} {opts}")
    attempt("correct password", f"auser_{SUF}", "right")
    attempt("wrong password (existing role)", f"auser_{SUF}", "wrong")
    attempt("unknown role", f"ghost_{SUF}", "right")
    attempt("NOLOGIN role", f"nologin_{SUF}", "right")
    attempt("expired VALID UNTIL", f"expired_{SUF}", "right")
    attempt("no-password role, any pw", f"nopw_{SUF}", "x")
    attempt("no-password role, empty pw", f"nopw_{SUF}", "")
    attempt("empty-password role, empty pw", f"emptypw_{SUF}", "")
    c1 = conn(f"limit_{SUF}", "right")
    attempt("connection limit 2nd conn", f"limit_{SUF}", "right")
    c1.close()
    attempt("connection limit after close", f"limit_{SUF}", "right")
    b.close()


def start_crash(data, port):
    env = dict(os.environ, ESUYO_PASSWORD="bootpw")
    log = open(LOG, "a")
    p = subprocess.Popen([BIN, "--data-dir", data, "--listen", f"{HOST}:{port}",
                          "--auth", "scram", "--max-connections", "20"],
                         stdout=log, stderr=subprocess.STDOUT, env=env)
    for _ in range(80):
        time.sleep(0.1)
        try:
            c = conn("esuyo", "bootpw", port)
            return p, c
        except Exception:
            if p.poll() is not None:
                return p, None
    return p, None


def crash_round(i, mode, delay_ms):
    data = os.path.join(W, "data", f"crash{i}")
    port = 19910 + i
    p, c = start_crash(data, port)
    if c is None:
        out.append((f"crash{i} initial start", "FAIL", "server did not start"))
        return
    c.execute("CREATE ROLE cr LOGIN PASSWORD 'pw'")
    c.execute("CREATE TABLE ct (a LONG)")
    c.execute("INSERT INTO ct VALUES (5)")
    if mode == "grant":
        import threading
        th = threading.Thread(target=lambda: _grant(c))
        th.start()
        time.sleep(delay_ms / 1000.0)
        p.kill()
        th.join(timeout=5)
    else:  # role
        import threading
        th = threading.Thread(target=lambda: _role(c))
        th.start()
        time.sleep(delay_ms / 1000.0)
        p.kill()
        th.join(timeout=5)
    p.wait()
    p2, c2 = start_crash(data, port)
    if c2 is None:
        out.append((f"crash{i} restart after kill", "FAIL", "did not restart"))
        return
    # catalog loaded; probe state
    import json
    try:
        rows = c2.execute(
            "SELECT rolname FROM pg_roles WHERE rolname LIKE 'cr%'").fetchall()
        out.append((f"crash{i} roles after restart", "INFO", str(rows)))
        attempt(f"crash{i} login cr/pw", "cr", "pw", port)
        attempt(f"crash{i} login cr/WRONG", "cr", "bad", port)
        try:
            cc = conn("cr", "pw", port)
            r = cc.execute("SELECT * FROM ct").fetchall()
            out.append((f"crash{i} select ct", "INFO", f"rows={r}"))
            cc.close()
        except Exception as e:
            out.append((f"crash{i} select ct", "INFO", f"denied/err {str(e).splitlines()[0][:80]}"))
    except Exception:
        out.append((f"crash{i} probe", "CRASH", traceback.format_exc()[-200:]))
    finally:
        c2.close()
        p2.terminate()
        p2.wait(timeout=10)


def _grant(c):
    try:
        c.execute("GRANT SELECT ON ct TO cr")
    except Exception:
        pass


def _role(c):
    try:
        c.execute("ALTER ROLE cr PASSWORD 'newpw'")
    except Exception:
        pass


def main():
    random.seed(7)
    auth_checks()
    for i, (mode, delay) in enumerate([("grant", 0), ("grant", 3), ("role", 0), ("role", 2)]):
        crash_round(i, mode, delay)
    for label, st, msg in out:
        print(f"{st:4} {label:42} {msg}")


if __name__ == "__main__":
    main()
