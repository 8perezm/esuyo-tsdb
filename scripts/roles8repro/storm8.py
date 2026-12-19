#!/usr/bin/env python3
"""R8: crafted SCAM verifier storm. Roles are created (or refused)
with hostile stored verifiers; a login attempt per role is timed
with a hard client timeout, and the server must stay responsive
after each (fresh superuser SELECT 1). Iterations=4294967295 last:
the abandoned auth thread may keep burning one core server-side -
that is the bounded-blast-radius fact being measured."""
import base64, os, threading, time
import psycopg

PORT = 21852
def sup():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo password=bootpw dbname=esuyo connect_timeout=5", autocommit=True)

def run(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        if cur.description:
            return ("ok", [tuple(str(x) for x in r) for r in cur.fetchall()])
        return ("ok", cur.statusmessage or "")
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None) or type(e).__name__, str(e).split("\n")[0][:140])

def attempt_login(user, pw, timeout=6):
    out = {}
    def go():
        t0 = time.time()
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} user={user} password={pw} dbname=esuyo connect_timeout=3", autocommit=True)
            cur = c.cursor(); cur.execute("SELECT 1")
            cur.fetchall(); c.close()
            out["r"] = ("ok-connected", round(time.time() - t0, 2))
        except Exception as e:
            out["r"] = ("err", round(time.time() - t0, 2), getattr(e, "sqlstate", None) or type(e).__name__)
    th = threading.Thread(target=go, daemon=True)
    th.start(); th.join(timeout)
    if th.is_alive():
        return ("client-timeout(still blocked)", timeout)
    return out.get("r", ("no-result", timeout))

def responsive():
    t0 = time.time()
    try:
        c = sup(); cur = c.cursor(); cur.execute("SELECT 1"); cur.fetchall(); c.close()
        return round(time.time() - t0, 2)
    except Exception as e:
        return f"UNRESPONSIVE {e}"[:120]

salt16 = base64.b64encode(b"salt1234salt1234").decode()
key32 = base64.b64encode(b"k" * 32).decode()
hugesalt = base64.b64encode(os.urandom(1 << 20)).decode()
cases = [
    ("iter0", f"SCRAM-SHA-256$0:{salt16}${key32}:{key32}"),
    ("iter1", f"SCRAM-SHA-256$1:{salt16}${key32}:{key32}"),
    ("iter4096", f"SCRAM-SHA-256$4096:{salt16}${key32}:{key32}"),
    ("badb64salt", f"SCRAM-SHA-256$4096:!!!notb64!!!${key32}:{key32}"),
    ("badb64key", f"SCRAM-SHA-256$4096:{salt16}$@@@:{key32}"),
    ("hugesalt", f"SCRAM-SHA-256$4096:{hugesalt}${key32}:{key32}"),
    ("shortkey", f"SCRAM-SHA-256$4096:{salt16}$AAAA:AAAA"),
    ("iterhuge", f"SCRAM-SHA-256$4294967295:{salt16}${key32}:{key32}"),
]
c = sup()
for name, verifier in cases:
    role = f"storm_{name}"
    run(c, f"DROP ROLE IF EXISTS {role}")
    # verifier contains $ and : but no quote; safe inside '' literal
    r = run(c, f"CREATE ROLE {role} LOGIN PASSWORD '{verifier}'")
    print(f"CASE {name} create={r}", flush=True)
    if r[0] == "ok":
        res = attempt_login(role, "Whatever1!Passw0rd")
        print(f"CASE {name} login={res} responsive_after={responsive()}s", flush=True)
    else:
        print(f"CASE {name} login=skipped responsive_after={responsive()}s", flush=True)
c.close()
print("STORM DONE")
