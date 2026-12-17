#!/usr/bin/env python3
"""Round-3 auth probes: throttle bursts, SCRAM salt/text/timing, frame starvation.
Self-starts loopback servers on 19430-19439. Kills only its own PIDs.
Usage: wf3_auth.py <esuyo-server> <esuyo-gateway> [throttle|scram|starve|all]
"""
import base64, hashlib, hmac, json, os, signal, socket, struct, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN, GW = sys.argv[1], sys.argv[2]
MODE = sys.argv[3] if len(sys.argv) > 3 else "all"
RUN = "/dev/shm/wf3/results"
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "auth.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []

def rec(case, ok, detail=""):
    row = {"phase": "wf3-auth", "case": case, "ok": bool(ok), "detail": str(detail)[:1600]}
    with open(OUT, "a") as fh: fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row

def waitp(port):
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); return True
        except OSError: time.sleep(0.2)
    return False

def start(argv, name):
    log = open(os.path.join(RUN, f"{name}.log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p)
    return p

def stopall():
    for p in procs:
        try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception: pass
    for p in procs:
        try: p.wait(timeout=5)
        except Exception:
            try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception: pass
    procs.clear()

def pwfile(port):
    f = os.path.join(RUN, f"pw-{port}")
    open(f, "w").write(PW + "\n")
    return f

def pg_server(port, listen="127.0.0.1", auth="scram", extra=None, name=None):
    argv = [BIN, "--data-dir", ":memory:", "--listen", f"{listen}:{port}",
            "--auth", auth, "--max-connections", "700", "--repl-listen", "off"]
    if auth == "scram": argv += ["--password-file", pwfile(port)]
    if extra: argv += extra
    p = start(argv, name or f"srv-{port}")
    waitp(port)
    return p

def scram_attempt(host, port, user, password, timeout=12, want_salt=False):
    """One SCRAM attempt; returns (elapsed, summary, authed, salt)."""
    t0 = time.time()
    try:
        c = W.PgConn(host, port, timeout)
        c.send(W.startup_packet({"user": user, "database": "postgres"}))
        first = c.read_msg(timeout)
        if first is None:
            c.close(); return time.time()-t0, "EOF-before-auth", False, None
        if first[0] == "E":
            s = W.err_summary([first]); c.close()
            return time.time()-t0, s, False, None
        if first[0] != "R":
            s = f"unexpected {first[0]}"; c.close(); return time.time()-t0, s, False, None
        (atype,) = struct.unpack(">i", first[1][:4])
        if atype != 10:
            s = f"atype={atype}"; c.close(); return time.time()-t0, s, False, None
        nonce = base64.b64encode(os.urandom(18)).decode()
        bare = f"n={user},r={nonce}"
        initial = f"n,,{bare}".encode()
        payload = W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial
        c.send(W.frame("p", payload))
        cont = c.read_msg(timeout)
        if cont is None or cont[0] != "R":
            s = W.err_summary([cont]) if cont else "EOF"
            c.close(); return time.time()-t0, f"first:{s}", False, None
        (atype2,) = struct.unpack(">i", cont[1][:4])
        if atype2 != 11:
            s = W.err_summary([cont]); c.close()
            return time.time()-t0, f"continue-atype={atype2} {s}", False, None
        fields = {}
        for piece in cont[1][4:].decode().split(","):
            k, _, v = piece.partition("="); fields[k] = v
        salt = fields.get("s")
        if want_salt:
            c.close(); return time.time()-t0, "salt-only", False, salt
        final, _ = W.scram_final(password, bare, cont[1][4:], nonce)
        c.send(W.frame("p", final))
        msgs = c.read_until_ready(timeout)
        s = W.err_summary(msgs)
        authed = W._is_authed(msgs)
        c.close()
        return time.time()-t0, s, authed, salt
    except Exception as e:
        return time.time()-t0, f"EXC {e!r}", False, None

def med(xs):
    xs = sorted(xs); n = len(xs)
    return xs[n//2] if n else 0

def throttle():
    pg_server(19430, listen="0.0.0.0", name="throttle-pg")
    # reset throttle by waiting is not possible; use fresh server per burst.
    for N in (40, 400):
        stopall(); pg_server(19430, listen="0.0.0.0", name=f"throttle-pg-{N}")
        def one(i): return scram_attempt("127.0.0.1", 19430, "esuyo", "wrong")
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=N) as ex:
            res = list(ex.map(one, range(N)))
        wall = time.time()-t0
        els = [r[0] for r in res]
        authed = sum(1 for r in res if r[2])
        rec(f"burst-{N}", True,
            f"wall={wall:.2f}s min={min(els):.3f} med={med(els):.3f} max={max(els):.3f} authed={authed}")
    # empty + unknown usernames, 8 sequential attempts each (fresh server)
    for user in ("", "ghost_user"):
        stopall(); pg_server(19430, listen="0.0.0.0", name=f"throttle-user-{user or 'empty'}")
        els = [scram_attempt("127.0.0.1", 19430, user, "wrong")[0] for _ in range(8)]
        rec(f"user-{user or 'empty'}-flood", True,
            f"times={[round(x,3) for x in els]}")
    # same-IP collateral: flood then correct password from 127.0.0.1 vs 127.0.0.2
    stopall(); pg_server(19430, listen="0.0.0.0", name="throttle-collateral")
    for _ in range(6):
        scram_attempt("127.0.0.1", 19430, "esuyo", "wrong")
    el1, s1, ok1, _ = scram_attempt("127.0.0.1", 19430, "esuyo", PW)
    el2, s2, ok2, _ = scram_attempt("127.0.0.2", 19430, "esuyo", PW)
    rec("collateral-correct-password", True,
        f"same-ip el={el1:.2f}s ok={ok1} {s1[:80]!r}; other-ip el={el2:.2f}s ok={ok2}")
    # gateway burst
    stopall()
    sf = os.path.join(RUN, "cluster.secret"); open(sf, "w").write(SECRET)
    be = start([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19431", "--auth", "trust",
                "--role", "leader", "--repl-listen", "127.0.0.1:19432",
                "--cluster-secret-file", sf, "--max-connections", "700"], "throttle-be")
    waitp(19432)
    gw = start([GW, "--listen", "127.0.0.1:19433", "--node", "127.0.0.1:19431@127.0.0.1:19432",
                "--auth", "scram", "--password-file", pwfile(19433), "--backend-auth", "trust",
                "--cluster-secret-file", sf, "--max-connections", "700"], "throttle-gw")
    waitp(19433)
    def g(i): return scram_attempt("127.0.0.1", 19433, "esuyo", "wrong")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=40) as ex: res = list(ex.map(g, range(40)))
    wall = time.time()-t0; els = [r[0] for r in res]
    rec("gateway-burst-40", True, f"wall={wall:.2f}s min={min(els):.3f} med={med(els):.3f} max={max(els):.3f}")
    # repl handshake wrong-proof throttle
    stopall()
    sf = os.path.join(RUN, "cluster.secret"); open(sf, "w").write(SECRET)
    rp = start([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19434", "--auth", "trust",
                "--role", "leader", "--repl-listen", "127.0.0.1:19435",
                "--cluster-secret-file", sf, "--max-connections", "100"], "throttle-repl")
    waitp(19435)
    times = []
    for _ in range(9):
        t0 = time.time()
        try:
            W.repl_handshake("127.0.0.1", 19435, secret=SECRET, proof_override=b"\x00"*32)
            outcome = "ACCEPTED"
            try: s.close()
            except Exception: pass
        except PermissionError: outcome = "refused"
        except Exception as e: outcome = type(e).__name__
        times.append((round(time.time()-t0, 3), outcome))
    rec("repl-wrong-proof-times", True, f"{times}")

def scram():
    pg_server(19436, name="scram-pg")
    known = []
    for _ in range(6):
        _, s, ok, salt = scram_attempt("127.0.0.1", 19436, "esuyo", "wrong", want_salt=True)
        known.append(salt)
    unknown = []
    for _ in range(6):
        _, s, ok, salt = scram_attempt("127.0.0.1", 19436, "ghost_user", "wrong", want_salt=True)
        unknown.append(salt)
    rec("salt-known", True, f"salts={known} distinct={len(set(known))}/6")
    rec("salt-unknown", True, f"salts={unknown} distinct={len(set(unknown))}/6")
    rec("salt-indistinguishable", len(set(known)) == len(set(unknown)) and len(set(known)) > 1,
        f"known-distinct={len(set(known))} unknown-distinct={len(set(unknown))}")
    # error text + timing: known-wrong vs unknown(any) over 6 each, interleaved
    rows = []
    for i in range(6):
        for user in ("esuyo", "ghost_user"):
            el, s, ok, _ = scram_attempt("127.0.0.1", 19436, user, "wrong")
            rows.append((user, round(el, 4), s[:200]))
    for user in ("esuyo", "ghost_user"):
        sub = [r for r in rows if r[0] == user]
        rec(f"error-{user}", True, f"n={len(sub)} texts={set(x[2] for x in sub)} times={[x[1] for x in sub]}")
    texts = set(x[2] for x in rows)
    rec("error-text-identical", len(texts) == 1, f"distinct-texts={len(texts)}: {list(texts)[:2]}")

def stall_frame(port, n=4):
    socks = []
    for _ in range(n):
        s = socket.create_connection(("127.0.0.1", port), timeout=5)
        s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
        s.settimeout(2)
        data = b""
        try:
            while b"Z" not in data:
                ch = s.recv(4096)
                if not ch: break
                data += ch
        except OSError: pass
        s.sendall(b"B" + struct.pack(">i", 64 * 1024 * 1024))
        socks.append(s)
    return socks

def q(port, sql, timeout=10):
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    return [W.parse_error(b).get("C") for t, b in msgs if t == "E"], [t for t, _ in msgs]

def starve():
    for extra, label in [([], "default"), (["--idle-timeout-secs", "3"], "idle3")]:
        stopall(); pg_server(19437, auth="trust", extra=extra, name=f"starve-{label}")
        socks = stall_frame(19437, 4)
        time.sleep(1.5)
        try:
            codes, tags = q(19437, "SELECT 1", 10)
            rec(f"starve-{label}-during", "54000" in codes, f"codes={codes} tags={tags[:4]}")
        except Exception as e:
            rec(f"starve-{label}-during", False, f"EXC {e!r}")
        if label == "idle3":
            time.sleep(6)
        open_ct = 0
        for s in socks:
            s.settimeout(0.4)
            try: open_ct += (s.recv(64) != b"")
            except (socket.timeout, TimeoutError): open_ct += 1
            except OSError: pass
        try:
            codes, tags = q(19437, "SELECT 1", 10)
            rec(f"starve-{label}-after", "54000" not in codes,
                f"codes={codes} tags={tags[:4]} stalls-open={open_ct}/4")
        except Exception as e:
            rec(f"starve-{label}-after", False, f"EXC {e!r}")
        for s in socks:
            try: s.close()
            except Exception: pass

try:
    if MODE in ("throttle", "all"): throttle()
    if MODE in ("scram", "all"): scram()
    if MODE in ("starve", "all"): starve()
finally:
    stopall()
print("WF3_AUTH_DONE", flush=True)
