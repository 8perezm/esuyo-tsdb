#!/usr/bin/env python3
"""Minimal repro / threshold probe for the VALUES-fold stack overflow.
Spawns a fresh trust server per attempt (restarting after a crash)."""
import os, signal, socket, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN = sys.argv[1]
RUN = "/dev/shm/wf2/run/valuesprobe"
os.makedirs(RUN, exist_ok=True)

def start():
    log = open("/tmp/wf2-values.log", "wb")
    p = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19220",
                          "--auth", "trust", "--max-connections", "50",
                          "--statement-timeout-ms", "60000", "--max-message-bytes", "67108864",
                          "--repl-listen", "off"],
                         stdout=log, stderr=log, start_new_session=True)
    for _ in range(60):
        try:
            s = socket.create_connection(("127.0.0.1", 19220), timeout=1); s.close(); break
        except OSError:
            time.sleep(0.25)
    return p

def stop(p):
    try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception: pass
    try: p.wait(timeout=5)
    except Exception:
        try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception: pass

def q(sql, timeout=30):
    c = W.pg_connect("127.0.0.1", 19220, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs]

def trial(label, sql):
    p = start()
    try:
        codes, tags = q(sql)
        alive = p.poll() is None
        # confirm still answering
        if alive:
            try: q("SELECT 1", timeout=10)
            except Exception: alive = False
        print(f"{label}: codes={codes} tags={tags[:6]} alive={alive} rc={p.poll()}", flush=True)
        return alive
    except Exception as e:
        time.sleep(0.5)
        print(f"{label}: EXC {e!r} alive={p.poll() is None}", flush=True)
        return p.poll() is None
    finally:
        stop(p)

shapes = [
    ("from-values", lambda n: "SELECT * FROM (VALUES " + ",".join(["(1)"]*n) + ") AS v(a)"),
    ("standalone-values", lambda n: "VALUES " + ",".join(["(1)"]*n)),
    ("cte-values", lambda n: "WITH v(a) AS (VALUES " + ",".join(["(1)"]*n) + ") SELECT count(*) FROM v"),
    ("values-union-operand", lambda n: "SELECT 1 UNION ALL VALUES " + ",".join(["(2)"]*n)),
    ("insert-values", lambda n: "CREATE TABLE t (ts TIMESTAMP, x LONG); INSERT INTO t VALUES " + ",".join(["('2026-12-11 10:00:00',1)"]*n)),
]
for label, mk in shapes:
    lo_ok, hi_crash = None, None
    for n in [100, 500, 129, 1000, 5000, 10000, 50000, 100000]:
        alive = trial(f"{label}-{n}", mk(n))
        if alive: lo_ok = n
        else: hi_crash = n; break
    print(f"RESULT {label}: last-ok={lo_ok} first-crash={hi_crash}", flush=True)
