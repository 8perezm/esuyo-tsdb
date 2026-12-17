#!/usr/bin/env python3
"""Round-3 corrected probes: clean SCRAM salt/text/timing, psycopg prepared,
valid deep nesting, parallel repl burst, gateway frame starvation, defaults.
Self-starts loopback servers 19450-19459. Kills only its own PIDs.
Usage: wf3_extra.py <server> <gateway> [scram|psycopg|deep|repl|gwstarve|all]
"""
import base64, json, os, signal, socket, struct, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN, GW = sys.argv[1], sys.argv[2]
MODE = sys.argv[3] if len(sys.argv) > 3 else "all"
RUN = "/dev/shm/wf3/results"; os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "extra.jsonl")
PW = "WireFuzzPW!42"; SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []

def rec(case, ok, detail=""):
    row = {"phase": "wf3-extra", "case": case, "ok": bool(ok), "detail": str(detail)[:1400]}
    with open(OUT, "a") as fh: fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)

def waitp(port):
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); return True
        except OSError: time.sleep(0.2)
    return False

def start(argv, name):
    log = open(os.path.join(RUN, name + ".log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p); return p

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
    f = os.path.join(RUN, f"pw2-{port}"); open(f, "w").write(PW + "\n"); return f

def pg(port, auth="scram", extra=None, secret=False, name=None):
    argv = [BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", auth, "--max-connections", "700", "--repl-listen", "off"]
    if auth == "scram": argv += ["--password-file", pwfile(port)]
    if secret:
        sf = os.path.join(RUN, "secret2"); open(sf, "w").write(SECRET)
        argv += ["--role", "leader", "--cluster-secret-file", sf,
                 "--repl-listen", f"127.0.0.1:{port+1}"]
    if extra: argv += extra
    p = start(argv, name or f"pg-{port}"); waitp(port); return p

def scram_first(port, user, want_salt=True, password="wrong", timeout=10):
    """Return (elapsed, error_text_or_summary, salt, raw_messages)."""
    raw = []
    try:
        c = W.PgConn("127.0.0.1", port, timeout)
        c.send(W.startup_packet({"user": user, "database": "postgres"}))
        first = c.read_msg(timeout)
        if first is None: c.close(); return 0, "EOF", None, raw
        raw.append(first)
        if first[0] == "E": c.close(); return 0, W.err_summary([first]), None, raw
        (atype,) = struct.unpack(">i", first[1][:4])
        if atype != 10: c.close(); return 0, f"atype={atype}", None, raw
        nonce = base64.b64encode(os.urandom(18)).decode()
        bare = f"n={user},r={nonce}"; initial = f"n,,{bare}".encode()
        c.send(W.frame("p", W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial))
        cont = c.read_msg(timeout)
        if cont is None: c.close(); return 0, "EOF-cont", None, raw
        raw.append(cont)
        if cont[0] != "R": c.close(); return 0, W.err_summary([cont]), None, raw
        (a2,) = struct.unpack(">i", cont[1][:4])
        if a2 != 11: c.close(); return 0, f"atype2={a2}", None, raw
        fields = {}
        for piece in cont[1][4:].decode().split(","):
            k, _, v = piece.partition("="); fields[k] = v
        salt = fields.get("s")
        if want_salt:
            c.close(); return 0, "salt-only", salt, raw
        final, _ = W.scram_final(password, bare, cont[1][4:], nonce)
        c.send(W.frame("p", final))
        msgs = c.read_until_ready(timeout); raw += msgs
        summary = W.err_summary([m for m in msgs if m[0] == "E"])
        c.close()
        return 0, summary, salt, raw
    except Exception as e:
        return 0, f"EXC {e!r}", None, raw

def salt_full(port, user, password="wrong"):
    t0 = time.time()
    el, s, salt, raw = scram_first(port, user, want_salt=False, password=password)
    return time.time()-t0, s, salt, raw

def scram_clean():
    # fresh server PER attempt so throttle never accumulates
    known, unknown = [], []
    for _ in range(6):
        stopall(); pg(19450)
        _, _, salt, _ = scram_first(19450, "esuyo"); known.append(salt)
    for _ in range(6):
        stopall(); pg(19450)
        _, _, salt, _ = scram_first(19450, "ghost_user"); unknown.append(salt)
    rec("salt-known-clean", True, f"salts={known} distinct={len(set(known))}/6")
    rec("salt-unknown-clean", True, f"salts={unknown} distinct={len(set(unknown))}/6")
    # error text + timing: fresh server per pair (known-wrong, unknown-wrong)
    pairs = []
    for _ in range(6):
        stopall(); pg(19450)
        e1, s1, _, _ = salt_full(19450, "esuyo")
        e2, s2, _, _ = salt_full(19450, "ghost_user")
        pairs.append((e1, s1, e2, s2))
    texts = set()
    for e1, s1, e2, s2 in pairs: texts.add(s1); texts.add(s2)
    rec("error-text-clean", len(texts) == 1, f"distinct={len(texts)} texts={list(texts)[:2]}")
    es = [p[0] for p in pairs]; gs = [p[2] for p in pairs]
    med = lambda x: sorted(x)[len(x)//2]
    rec("error-timing-clean", True,
        f"known med={med(es):.4f}s vals={[round(x,4) for x in es]}; "
        f"unknown med={med(gs):.4f}s vals={[round(x,4) for x in gs]}")

def psycopg_prep():
    try:
        import psycopg
    except ImportError as e:
        rec("psycopg-import", False, repr(e)); return
    for n in (1000000, 1000001):
        stopall(); pg(19451, auth="trust")
        try:
            dsn = "host=127.0.0.1 port=19451 dbname=postgres user=esuyo"
            with psycopg.connect(dsn, autocommit=True, prepare_threshold=0) as conn:
                cur = conn.cursor()
                sql = "SELECT count(*) FROM (VALUES " + ",".join(["(1)"] * n) + ") AS v(a)"
                t0 = time.time()
                cur.execute(sql); val1 = cur.fetchone()
                cur.execute(sql); val2 = cur.fetchone()   # reuse prepared statement
                el = time.time()-t0
            rec(f"psycopg-prepared-{n}", True,
                f"val1={val1} val2={val2} t={el:.2f}s alive={procs[-1].poll() if procs else '?'}")
        except Exception as e:
            rec(f"psycopg-prepared-{n}", True, f"EXC {type(e).__name__}: {str(e)[:200]}")

def q(port, sql, timeout=90):
    c = W.pg_connect("127.0.0.1", port, timeout=min(timeout, 30)); c.read_until_ready(30)
    c.send(W.frame("Q", W.cstr(sql))); msgs = c.read_until_ready(timeout); c.close()
    return [W.parse_error(b).get("C") for t, b in msgs if t == "E"], [t for t, _ in msgs]

def deep_valid():
    def subq(d):
        s = "SELECT 1"
        for _ in range(d): s = "SELECT * FROM (" + s + ") x"
        return s
    def case(d):
        return "SELECT " + "CASE WHEN true THEN "*d + "1" + " END"*d
    def paren(d):
        return "SELECT " + "("*d + "1" + ")"*d
    def array(d):
        return "SELECT " + "ARRAY["*d + "1" + "]"*d
    def jsonarr(d):
        s = "1"
        for _ in range(d): s = "[" + s + "]"
        return "SELECT '" + s + "'::json"
    kinds = {"subquery": subq, "case": case, "paren": paren, "array": array, "json": jsonarr}
    for name, mk in kinds.items():
        for d in (128, 255, 256, 1000, 5000):
            stopall(); p = pg(19452, auth="trust", name=f"deep-{name}-{d}")
            try:
                codes, tags = q(19452, mk(d), timeout=60)
                rec(f"deep-{name}-{d}", p.poll() is None,
                    f"codes={codes} tags={tags[:4]} alive={p.poll() is None}")
            except Exception as e:
                rec(f"deep-{name}-{d}", p.poll() is None, f"EXC {e!r}")

def repl_burst():
    sf = os.path.join(RUN, "secret2"); open(sf, "w").write(SECRET)
    def one(i):
        t0 = time.time()
        try:
            W.repl_handshake("127.0.0.1", 19454, secret=SECRET, proof_override=b"\x00"*32)
            r = "ACCEPTED"
        except PermissionError: r = "refused"
        except Exception as e: r = type(e).__name__
        return time.time()-t0, r
    stopall()
    start([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19453", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:19454",
           "--cluster-secret-file", sf, "--max-connections", "700"], "repl-burst")
    waitp(19454)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=40) as ex: res = list(ex.map(one, range(40)))
    wall = time.time()-t0
    els = [r[0] for r in res]
    rec("repl-burst-40", True,
        f"wall={wall:.2f}s min={min(els):.3f} med={sorted(els)[20]:.3f} max={max(els):.3f} "
        f"outcomes={set(r[1] for r in res)}")

def gw_starve():
    sf = os.path.join(RUN, "secret2"); open(sf, "w").write(SECRET)
    stopall()
    start([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19455", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:19456",
           "--cluster-secret-file", sf, "--max-connections", "100"], "gws-be")
    waitp(19456)
    gwp = start([GW, "--listen", "127.0.0.1:19457", "--node", "127.0.0.1:19455@127.0.0.1:19456",
                 "--auth", "trust", "--backend-auth", "trust",
                 "--cluster-secret-file", sf, "--max-connections", "100"], "gws-gw")
    waitp(19457)
    rec("gw-before", True, f"codes={q(19457, 'SELECT 1')[0]}")
    socks = []
    for _ in range(4):
        s = socket.create_connection(("127.0.0.1", 19457), timeout=5)
        s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
        s.settimeout(2); data = b""
        try:
            while b"Z" not in data:
                ch = s.recv(4096)
                if not ch: break
                data += ch
        except OSError: pass
        s.sendall(b"B" + struct.pack(">i", 64*1024*1024)); socks.append(s)
    time.sleep(1.5)
    rec("gw-starve-during", True, f"codes={q(19457, 'SELECT 1')[0]}")
    for s in socks:
        try: s.close()
        except Exception: pass
    time.sleep(1)
    rec("gw-starve-after-release", True, f"codes={q(19457, 'SELECT 1')[0]}")

def defaults():
    try:
        r = subprocess.run([BIN, "--help"], capture_output=True, text=True, timeout=10)
        lines = [l for l in (r.stdout + r.stderr).splitlines() if "idle" in l.lower()]
        rec("idle-timeout-default", True, f"{lines[:4]}")
    except Exception as e:
        rec("idle-timeout-default", False, repr(e))

try:
    if MODE in ("scram", "all"): scram_clean()
    if MODE in ("psycopg", "all"): psycopg_prep()
    if MODE in ("deep", "all"): deep_valid()
    if MODE in ("repl", "all"): repl_burst()
    if MODE in ("gwstarve", "all"): gw_starve()
    if MODE in ("defaults", "all"): defaults()
finally:
    stopall()
print("WF3_EXTRA_DONE", flush=True)
