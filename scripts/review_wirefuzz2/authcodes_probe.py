#!/usr/bin/env python3
"""Error-code/message identity for md5+cleartext unknown-vs-wrong."""
import os, signal, socket, subprocess, sys, time, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN = sys.argv[1]
RUN = "/dev/shm/wf2/run/authcodes"
os.makedirs(RUN, exist_ok=True)
open(RUN + "/pw.txt", "w").write("WireFuzzPW!42\n")

def start(port, mode):
    log = open(f"/tmp/wf2-authcodes-{mode}.log", "wb")
    p = subprocess.Popen([BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
                          "--auth", mode, "--password-file", RUN + "/pw.txt",
                          "--repl-listen", "off",
                          "--max-connections", "20"],
                         stdout=log, stderr=log, start_new_session=True,
                         env={**os.environ, "ESUYO_AUTH_THROTTLE": "off"})
    for _ in range(60):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); break
        except OSError: time.sleep(0.25)
    return p

def stop(p):
    try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception: pass
    try: p.wait(timeout=5)
    except Exception:
        try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception: pass

for mode, port in [("md5", 19235), ("cleartext", 19236)]:
    p = start(port, mode)
    try:
        for user, pw, label in [("ghost_user", "wrong-password", "unknown"),
                                 ("esuyo", "wrong-password", "wrong"),
                                 ("esuyo", "WireFuzzPW!42", "right")]:
            el, summ, ok = W.auth_attempt("127.0.0.1", port, user, pw, mode)
            print(json.dumps({"mode": mode, "label": label, "ok": ok,
                              "elapsed_ms": round(el * 1000, 3), "summary": summ[:220]}), flush=True)
    finally:
        stop(p)
print("AUTHCODES DONE", flush=True)
