#!/usr/bin/env python3
"""Raw SCRAM wire probes against the gateway: unknown vs wrong-password
indistinguishability (salt length / iteration count / error bytes / latency)."""
import socket, struct, time, os, sys, base64, hashlib, hmac, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
GWPORT = 22016

def msg(t, payload):
    return t + struct.pack("!I", len(payload)+4) + payload

def startup(user, db="esuyo"):
    b = b"user\0" + user.encode() + b"\0database\0" + db.encode() + b"\0\0"
    return struct.pack("!II", 8+len(b), 196608) + b

def recv_exact(s, n):
    out = b""
    while len(out) < n:
        ch = s.recv(n-len(out))
        if not ch: raise EOFError("closed")
        out += ch
    return out

def recv_msg(s):
    t = recv_exact(s, 1)
    ln = struct.unpack("!I", recv_exact(s, 4))[0]
    return t, recv_exact(s, ln-4)

def probe_login(port, user, password, scram_user=None, early_drop=False):
    t0 = time.time()
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.settimeout(5)
    try:
        s.sendall(startup(user))
        nonce = base64.b64encode(os.urandom(18)).decode()
        bare = f"n={scram_user if scram_user is not None else user},r={nonce}"
        init = b"n,," + bare.encode()
        server_first = None
        for _ in range(10):
            t, p = recv_msg(s)
            if t == b'R':
                code = struct.unpack("!I", p[:4])[0]
                if code == 10:  # SASL: send initial response
                    s.sendall(msg(b'p', b"SCRAM-SHA-256\0" + struct.pack("!I", len(init)) + init))
                elif code == 11:  # SASLContinue
                    server_first = p[4:]
                    break
                elif code == 0:
                    return dict(kind="ok", elapsed=time.time()-t0)
                else:
                    return dict(kind=f"R{code}", elapsed=time.time()-t0)
            elif t == b'E':
                return dict(kind="error", err=p, elapsed=time.time()-t0)
        if server_first is None:
            return dict(kind="no_sasl", elapsed=time.time()-t0)
        txt = server_first.decode(errors="replace")
        attrs = dict(x.split("=",1) for x in txt.split(",") if "=" in x)
        salt = base64.b64decode(attrs.get("s",""))
        iters = int(attrs.get("i","0"))
        salt_len = len(salt)
        # compute proof with the presented password (wrong for all cases)
        salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, min(iters, 100000), 32)
        ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
        stored = hashlib.sha256(ckey).digest()
        full_nonce = attrs.get("r","")
        wo = f"c=biws,r={full_nonce}"
        auth = f"{bare},{txt},{wo}"
        sig = hmac.new(stored, auth.encode(), hashlib.sha256).digest()
        proof = bytes(a^b for a,b in zip(ckey, sig))
        final = (wo + ",p=" + base64.b64encode(proof).decode()).encode()
        s.sendall(msg(b'p', final))
        err = None
        for _ in range(6):
            t, p = recv_msg(s)
            if t == b'E':
                err = p; break
            if t == b'R' and struct.unpack("!I", p[:4])[0] == 0:
                return dict(kind="ok", server_first=txt, salt_len=salt_len, iters=iters,
                            elapsed=time.time()-t0)
        return dict(kind="error" if err else "noerr", err=err, server_first=txt,
                    salt_len=salt_len, iters=iters, elapsed=time.time()-t0)
    except Exception as e:
        return dict(kind="EXC", exc=type(e).__name__+":"+str(e)[:100], elapsed=time.time()-t0)
    finally:
        try: s.close()
        except Exception: pass

def sqlstate(e):
    if not e: return None
    parts = e.split(b"\0")
    for i in range(len(parts)-1):
        if parts[i] == b'C': return parts[i+1].decode(errors="replace")
    return None
def errmsg(e):
    if not e: return None
    parts = e.split(b"\0")
    for i in range(len(parts)-1):
        if parts[i] == b'M': return parts[i+1].decode(errors="replace")
    return None

e = psycopg.connect("host=127.0.0.1 port=22014 user=esuyo password=bootpw dbname=esuyo connect_timeout=4", autocommit=True)
for st in ("DROP ROLE IF EXISTS gw_ghost", "DROP ROLE IF EXISTS gw_bad",
           "DROP ROLE IF EXISTS gw_nologin", "DROP ROLE IF EXISTS gw_nopw",
           "CREATE ROLE gw_bad LOGIN PASSWORD 'Role7!Passw0rd1'",
           "CREATE ROLE gw_nologin NOLOGIN PASSWORD 'Role7!Passw0rd1'",
           "CREATE ROLE gw_nopw LOGIN PASSWORD NULL"):
    run(e, st)
e.close()

cases = [
    ("unknown", "gw_ghost", "whatever1", None),
    ("wrongpw", "gw_bad", "WrongPw!123456", None),
    ("nologin", "gw_nologin", "Role7!Passw0rd1", None),
    ("passwordless", "gw_nopw", "anything1", None),
    ("scram_mismatch", "gw_bad", "Role7!Passw0rd1", "gw_ghost"),
]
results = {}
for label, user, pw, su in cases:
    r = probe_login(GWPORT, user, pw, su)
    results[label] = r
    R.info("gwlogin", label, dict(kind=r.get("kind"), salt_len=r.get("salt_len"),
          iters=r.get("iters"), state=sqlstate(r.get("err")), msg=errmsg(r.get("err")),
          elapsed=round(r.get("elapsed",0),3), sf=r.get("server_first")))

for name, fn in (("salt_len", lambda v:v.get("salt_len")),
                 ("iterations", lambda v:v.get("iters")),
                 ("sqlstate", lambda v:sqlstate(v.get("err"))),
                 ("errmsg", lambda v:errmsg(v.get("err")))):
    d = {k: fn(v) for k,v in results.items()}
    uniq = set(str(x) for x in d.values() if x is not None)
    R.fact("gwlogin", "indistinguishable_"+name, ("ok", sorted(uniq)), "ok", str(d))

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gw_wire.json"))
