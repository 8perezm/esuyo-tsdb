#!/usr/bin/env python3
"""Round-2 probes for the wirefuzz fixes (H-1, M-1..M-5 break attempts).

Run on the Linux bench host (loopback only). Servers are spawned by this
script (own PIDs only, killed at exit). Results are JSONL on stdout / --out.

Phases: config, depth, salt, timing, throttle, memory, repl, gwdepth
"""
import argparse, base64, hashlib, hmac as hmac_mod, json, os, resource, signal
import socket, statistics, struct, subprocess, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W  # noqa: E402

OUT = None
def record(phase, case, ok, detail=""):
    row = {"phase": phase, "case": case, "ok": bool(ok), "detail": str(detail)[:2000]}
    line = json.dumps(row)
    print(line, flush=True)
    if OUT:
        with open(OUT, "a") as fh:
            fh.write(line + "\n")
    return row

class Server:
    def __init__(self, name, argv, env_extra=None, cwd=None):
        self.name = name
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)
        self.log = open(f"/tmp/wf2-{name}.log", "wb")
        self.p = subprocess.Popen(argv, stdout=self.log, stderr=self.log,
                                  env=env, cwd=cwd, start_new_session=True)
        self.pid = self.p.pid
    def poll(self):
        return self.p.poll()
    def stop(self):
        try:
            os.killpg(os.getpgid(self.p.pid), signal.SIGTERM)
        except Exception:
            pass
        try:
            self.p.wait(timeout=6)
        except Exception:
            try: os.killpg(os.getpgid(self.p.pid), signal.SIGKILL)
            except Exception: pass
        try: self.log.close()
        except Exception: pass

def wait_port(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1)
            s.close(); return True
        except OSError:
            time.sleep(0.2)
    return False

def alive(pid, port, label):
    proc_dead = bool(pid) and not os.path.exists(f"/proc/{pid}")
    if proc_dead:
        return False, f"process {pid} gone"
    ok, det = health2(port, timeout=8)
    return ok, det

def q1(port, sql, timeout=15):
    """Run one simple Query on a fresh trust conn; return (msgs, errcodes).
    Startup messages are drained first (their Z would otherwise be
    mistaken for the query's)."""
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)  # startup Z
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = []
    for t, b in msgs:
        if t == "E":
            codes.append(W.parse_error(b).get("C", "?"))
    return msgs, codes

def health2(port, timeout=8):
    try:
        msgs, codes = q1(port, "SELECT 1", timeout=timeout)
        ok = (not codes) and any(t == "T" or t == "D" for t, _ in msgs)
        return ok, f"codes={codes} tags={[t for t,_ in msgs]}"
    except Exception as e:
        return False, f"exc {e!r}"

# ---------------------------------------------------------------- config
def phase_config(binpath, run):
    def run_bin(args, label):
        try:
            r = subprocess.run([binpath]+args, capture_output=True, text=True, timeout=60)
            record("config", label, True, f"exit={r.returncode} out={(r.stdout+r.stderr)[:600]!r}")
        except subprocess.TimeoutExpired:
            record("config", label, False, "TIMED OUT (started and kept running)")
    dd = os.path.join(run, "cfgdata")
    os.makedirs(dd, exist_ok=True)
    # no secret, loopback repl-listen, NO flag -> must refuse
    run_bin(["--data-dir", dd, "--listen", "127.0.0.1:19241", "--auth", "trust",
             "--role", "leader", "--repl-listen", "127.0.0.1:19242"], "nosecret-loopback-noflag")
    # no secret, non-loopback, WITH flag -> must still refuse
    run_bin(["--data-dir", dd, "--listen", "127.0.0.1:19241", "--auth", "trust",
             "--role", "leader", "--repl-listen", "0.0.0.0:19242",
             "--repl-insecure-loopback"], "nosecret-nonloopback-withflag")
    # no secret WITH flag loopback -> should START (probe by timeout)
    run_bin(["--data-dir", dd+"2", "--listen", "127.0.0.1:19241", "--auth", "trust",
             "--role", "leader", "--repl-listen", "127.0.0.1:19242",
             "--repl-insecure-loopback"], "nosecret-loopback-withflag-starts")
    # --follow without secret, no flag -> must refuse
    run_bin(["--data-dir", dd+"3", "--listen", "127.0.0.1:19241", "--auth", "trust",
             "--follow", "127.0.0.1:19242"], "nosecret-follow-noflag")
    # standalone (no repl listen/follow): default leader repl-listen? role standalone default repl off.
    run_bin(["--data-dir", dd+"4", "--listen", "127.0.0.1:19241", "--auth", "trust"],
             "standalone-nosecret")

# ---------------------------------------------------------------- depth
def chain(n, term, sep):
    return sep.join([term]*n)

def depth_cases():
    cases = []
    for n in (127, 128, 129, 200, 1000, 10000, 100000):
        cases.append((f"union-flat-{n}", "SELECT 1" + " UNION ALL SELECT 1"*(n-1)))
    # nested-paren left spine: each paren frame sees <=1 UNION
    for d in (129, 300, 1000, 10000):
        sql = "SELECT 1"
        for _ in range(d):
            sql = f"({sql}) UNION ALL SELECT 1"
        cases.append((f"union-parenleft-{d}", sql))
    # union legs inside nested parens on the right spine
    for d in (200, 2000, 100000):
        cases.append((f"parens-{d}", "SELECT " + "("*d + "1" + ")"*d))
    cases.append(("parens-1m", "SELECT " + "("*1000000 + "1" + ")"*1000000))
    for n in (2000, 100000):
        cases.append((f"and-{n}", "SELECT x FROM t WHERE " + chain(n, "x=1", " AND ")))
        cases.append((f"or-{n}", "SELECT x FROM t WHERE " + chain(n, "x=1", " OR ")))
        cases.append((f"plus-{n}", "SELECT " + chain(n, "1", " + ")))
        cases.append((f"concat-{n}", "SELECT " + chain(n, "'a'", " || ")))
        cases.append((f"case-{n}", "SELECT " + "CASE WHEN x=1 THEN "*0 + ""))
    # rebuild case properly below (skip malformed above)
    cases = [c for c in cases if c[0] not in ("case-2000", "case-100000")]
    for n in (1000, 100000):
        cases.append((f"case-{n}", "SELECT " + "CASE WHEN true THEN "*n + "1" + " END"*n))
    cases.append(("func-nest-100k", "SELECT " + "abs("*100000 + "1" + ")"*100000))
    cases.append(("cast-100k", "SELECT 1" + "::bigint"*100000))
    cases.append(("cast-255", "SELECT 1" + "::bigint"*255))
    cases.append(("cast-256", "SELECT 1" + "::bigint"*256))
    cases.append(("not-100k", "SELECT x FROM t WHERE " + "NOT ("*50000 + "x=1" + ")"*50000))
    cases.append(("neg-100k", "SELECT " + "-"*100000 + "1"))
    cases.append(("subscript-100k", "SELECT ARRAY[1,2,3]" + "[1]"*100000))
    cases.append(("jsonop-100k", "SELECT '{\"a\":{\"a\":1}}'::json" + " -> 'a'"*100000))
    cases.append(("array-nest-100k", "SELECT " + "ARRAY["*100000 + "1" + "]"*100000))
    cases.append(("row-nest-100k", "SELECT " + "ROW("*100000 + "1" + ")"*100000))
    cases.append(("scalar-subq-10000", "SELECT " + "(SELECT "*10000 + "1" + ")"*10000))
    cases.append(("from-subq-10000", "SELECT * FROM " + "(SELECT * FROM "*10000 + "t" + ")"*10000))
    cases.append(("exists-nest-10000", "SELECT x FROM t WHERE " + "EXISTS (SELECT 1 FROM t WHERE "*10000 + "x=1" + ")"*10000))
    cases.append(("in-subq-nest-5000", "SELECT x FROM t WHERE x IN (SELECT x FROM t WHERE x IN (SELECT x FROM t WHERE " + "x IN (SELECT x FROM t WHERE "*5000 + "x=1" + ")"*5000 + ")"*3))
    cases.append(("in-list-1m", "SELECT x FROM t WHERE x IN (" + ",".join(["1"]*1000000) + ")"))
    # values-100k moved to end of phase_depth (it crashes the unfixed server)
    # JOIN chains
    for n in (255, 256, 257, 1000, 10000):
        s = "SELECT a0.x FROM t a0"
        for i in range(1, n):
            s += f" JOIN t a{i} ON a{i}.x=a{i}.x"
        cases.append((f"join-{n}", s))
    # comma joins
    s = "SELECT * FROM " + ", ".join([f"t a{i}" for i in range(1000)])
    cases.append(("comma-join-1000", s))
    # CTE chain
    for n in (1000, 100000):
        ctes = ", ".join([f"c{i} AS (SELECT {'1 AS x' if i==0 else f'x FROM c{i-1}'})" for i in range(n)])
        cases.append((f"cte-chain-{n}", f"WITH {ctes} SELECT * FROM c{n-1}"))
    # window spec nested funcs
    cases.append(("window-100k", "SELECT sum(x) OVER (ORDER BY " + "abs("*100000 + "x" + ")"*100000 + ") FROM t"))
    cases.append(("coalesce-100k", "SELECT " + "coalesce("*100000 + "1" + ",2)"*100000))
    cases.append(("extract-nest", "SELECT " + "abs("*50000 + "extract(epoch from ts)" + ")"*50000 + " FROM t"))
    return cases

def phase_depth(port, pid, gwport=None):
    try:
        q1(port, "CREATE TABLE IF NOT EXISTS t (ts TIMESTAMP, x LONG)")
        q1(port, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
    except Exception as e:
        record("depth", "setup", False, repr(e)); return
    for label, sql in depth_cases():
        try:
            msgs, codes = q1(port, sql, timeout=30)
            ok_alive, det = alive(pid, port, label)
            tag = "CRASH" if not ok_alive else ("54001" if "54001" in codes else ("ERR:"+",".join(codes) if codes else "OK"))
            record("depth", label, ok_alive, f"result={tag} alive={ok_alive} {det} servlogtail={tail_log()[-300:]}")
            if not ok_alive:
                record("depth", label+"-FATAL", False, "server died; aborting depth phase")
                return
        except Exception as e:
            ok_alive, det = alive(pid, port, label)
            record("depth", label, ok_alive, f"exc={e!r} alive={ok_alive} {det}")
            if not ok_alive:
                return
    # entry points for a few shapes
    deep_union = "SELECT 1" + " UNION ALL SELECT 1"*99999
    deep_paren = "SELECT " + "("*100000 + "1" + ")"*100000
    for label, sql in [("ext-union100k", deep_union), ("ext-paren100k", deep_paren)]:
        try:
            c = W.pg_connect("127.0.0.1", port, timeout=30)
            c.read_until_ready(30)
            c.send(W.parse_msg("s1", sql)); c.send(W.bind_msg("", "s1")); c.send(W.exec_msg(""))
            c.send(W.frame("S", b""))
            msgs = c.read_until_ready(30); c.close()
            codes = [W.parse_error(b).get("C") for t,b in msgs if t=="E"]
            ok_alive, det = alive(pid, port, label)
            record("depth-ext", label, ok_alive, f"codes={codes} alive={ok_alive} {det}")
        except Exception as e:
            ok_alive, det = alive(pid, port, label)
            record("depth-ext", label, ok_alive, f"exc={e!r} alive={ok_alive}")
    for label, sql in [("explain-union100k", "EXPLAIN " + deep_union),
                       ("copy-select-union100k", "COPY (" + deep_union + ") TO STDOUT"),
                       ("prepare-union100k", "PREPARE p1 AS " + deep_union)]:
        try:
            msgs, codes = q1(port, sql, timeout=30)
            ok_alive, det = alive(pid, port, label)
            record("depth-entry", label, ok_alive, f"codes={codes} alive={ok_alive} {det} {W.err_summary(msgs)[:200]}")
        except Exception as e:
            ok_alive, det = alive(pid, port, label)
            record("depth-entry", label, ok_alive, f"exc={e!r} alive={ok_alive}")
    # PREPARE then EXECUTE of a boundary union (127 legs ok, 129 refused at prepare?)
    # view recursion + generated/check deep (DDL entry points)
    ddl = [
        ("view-selfref-create", "CREATE OR REPLACE VIEW vv AS SELECT * FROM vv"),
        ("view-selfref-select", "SELECT * FROM vv"),
        ("check-deep-create", "CREATE TABLE ck (ts TIMESTAMP, x LONG, CHECK (" + "abs("*50000 + "x" + ")"*50000 + " > 0))"),
        ("gen-deep-create", "CREATE TABLE gg (ts TIMESTAMP, x LONG, y LONG GENERATED ALWAYS AS (" + "abs("*50000 + "x" + ")"*50000 + "))"),
        ("gen-deep-insert", "INSERT INTO gg VALUES ('2026-12-11 10:00:00', 1, 2)"),
        ("gen-deep-select", "SELECT y FROM gg"),
    ]
    for label, sql in ddl:
        try:
            msgs, codes = q1(port, sql, timeout=20)
            ok_alive, det = alive(pid, port, label)
            record("depth-ddl", label, ok_alive, f"codes={codes} alive={ok_alive} {W.err_summary(msgs)[:300]}")
            if not ok_alive: return
        except Exception as e:
            ok_alive, det = alive(pid, port, label)
            record("depth-ddl", label, ok_alive, f"exc={e!r} alive={ok_alive}")
            if not ok_alive: return
    # view chain expansion recursion
    try:
        prev = None
        for i in range(3000):
            src = "t" if i == 0 else f"vc{i-1}"
            msgs, codes = q1(port, f"CREATE OR REPLACE VIEW vc{i} AS SELECT * FROM {src}", timeout=20)
            if codes:
                record("depth-ddl", f"viewchain-create-{i}", True, f"codes={codes} {W.err_summary(msgs)[:200]}")
                break
        else:
            msgs, codes = q1(port, "SELECT * FROM vc2999 LIMIT 1", timeout=20)
            ok_alive, det = alive(pid, port, "viewchain")
            record("depth-ddl", "viewchain-select-3000", ok_alive, f"codes={codes} alive={ok_alive} {W.err_summary(msgs)[:200]}")
    except Exception as e:
        ok_alive, det = alive(pid, port, "viewchain")
        record("depth-ddl", "viewchain", ok_alive, f"exc={e!r} alive={ok_alive}")
    # VALUES-fold crash probe LAST (known unfixed shape, see values_probe.py)
    try:
        msgs, codes = q1(port, "SELECT * FROM (VALUES " + ",".join(["(1)"]*100000) + ") AS v(a)", timeout=30)
        ok_alive, det = alive(pid, port, "values-100k")
        record("depth", "values-100k", ok_alive, f"codes={codes} alive={ok_alive} tags={[t for t,_ in msgs][:6]}")
    except Exception as e:
        ok_alive, det = alive(pid, port, "values-100k")
        record("depth", "values-100k", ok_alive, f"exc={e!r} alive={ok_alive} {det}")
    if gwport:
        for label, sql in [("gw-union100k", deep_union), ("gw-paren100k", deep_paren), ("gw-union129", "SELECT 1"+" UNION ALL SELECT 1"*128)]:
            try:
                msgs, codes = q1(gwport, sql, timeout=30)
                ok_alive, det = alive(pid, port, label)
                record("depth-gw", label, ok_alive, f"codes={codes} alive={ok_alive}")
            except Exception as e:
                ok_alive, det = alive(pid, port, label)
                record("depth-gw", label, ok_alive, f"exc={e!r} alive={ok_alive}")

def tail_log():
    try:
        with open("/tmp/wf2-a.log", errors="replace") as fh:
            return "".join(fh.readlines()[-5:])
    except OSError:
        return ""

def phase_viewchain(port, pid):
    q1(port, "CREATE TABLE IF NOT EXISTS t (ts TIMESTAMP, x LONG)")
    q1(port, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
    # self-referencing view first (properly consumed replies)
    for label, sql in [("selfref-create", "CREATE OR REPLACE VIEW vv AS SELECT * FROM vv"),
                       ("selfref-select", "SELECT * FROM vv"),
                       ("selfref-select2", "SELECT * FROM vv")]:
        try:
            msgs, codes = q1(port, sql, timeout=20)
            ok_alive, det = alive(pid, port, label)
            record("viewchain", label, ok_alive, f"codes={codes} alive={ok_alive} {W.err_summary(msgs)[:250]}")
            if not ok_alive: return
        except Exception as e:
            ok_alive, det = alive(pid, port, label)
            record("viewchain", label, ok_alive, f"exc={e!r} alive={ok_alive}")
            if not ok_alive: return
    # incremental chain: create vc0..vcN, probing SELECT at milestones
    N = 5000
    for i in range(N):
        src = "t" if i == 0 else f"vc{i-1}"
        try:
            msgs, codes = q1(port, f"CREATE OR REPLACE VIEW vc{i} AS SELECT * FROM {src}", timeout=20)
        except Exception as e:
            ok_alive, det = alive(pid, port, f"vc{i}")
            record("viewchain", f"create-vc{i}", ok_alive, f"exc={e!r} alive={ok_alive} {det}")
            return
        if codes:
            record("viewchain", f"create-vc{i}", True, f"codes={codes} (creation refused; stopping)")
            break
        if (i+1) % 100 == 0 or i < 5:
            try:
                msgs, codes = q1(port, f"SELECT * FROM vc{i} LIMIT 1", timeout=20)
                ok_alive, det = alive(pid, port, f"sel{i}")
                record("viewchain", f"select-vc{i}", ok_alive, f"codes={codes} alive={ok_alive}")
                if not ok_alive:
                    record("viewchain", "CRASH-AT", False, f"create/select around vc{i} (last good milestone before this)")
                    return
            except Exception as e:
                ok_alive, det = alive(pid, port, f"sel{i}")
                record("viewchain", f"select-vc{i}", ok_alive, f"exc={e!r} alive={ok_alive}")
                if not ok_alive: return
    record("viewchain", "completed", True, f"chain built to {N} without crash")

# ---------------------------------------------------------------- salt / scram raw
def scram_attempt(port, user, password="wrong-password", src_ip=None, timeout=8):
    """Full raw SCRAM exchange with a wrong (or given) proof. Returns dict."""
    s = socket.socket()
    if src_ip:
        s.bind((src_ip, 0))
    s.settimeout(timeout)
    s.connect(("127.0.0.1", port))
    c = W.PgConn.__new__(W.PgConn)
    c.sock = s; c.backend_pid = None; c.backend_secret = None; c.buf = b""
    t0 = time.time()
    c.send(W.startup_packet({"user": user, "database": "postgres"}))
    first = c.read_msg(timeout)
    out = {"elapsed": None, "salt": None, "iters": None, "code": None, "msg": None, "atype": None}
    if first is None or first[0] != "R":
        out["elapsed"] = time.time()-t0; out["msg"] = f"first={first}"; c.close(); return out
    (atype,) = struct.unpack(">i", first[1][:4]); out["atype"] = atype
    if atype != 10:
        # maybe error directly
        m2 = c.read_until_ready(timeout)
        out["elapsed"] = time.time()-t0
        for t,b in m2:
            if t=="E": f=W.parse_error(b); out["code"]=f.get("C"); out["msg"]=f.get("M")
        c.close(); return out
    nonce = base64.b64encode(os.urandom(18)).decode()
    bare = f"n={user},r={nonce}"
    initial = f"n,,{bare}".encode()
    c.send(W.frame("p", W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial))
    cont = c.read_msg(timeout)
    if cont is None or cont[0] != "R":
        out["elapsed"]=time.time()-t0; out["msg"]=f"cont={cont}"; c.close(); return out
    server_first = cont[1][4:].decode()
    parts = dict(p.split("=",1) for p in server_first.split(",") if "=" in p)
    out["salt"] = parts.get("s"); out["iters"] = parts.get("i")
    final, _ = W.scram_final(password, bare, cont[1][4:], nonce)
    c.send(W.frame("p", final))
    msgs = c.read_until_ready(timeout)
    out["elapsed"] = time.time()-t0
    for t,b in msgs:
        if t=="E":
            f=W.parse_error(b); out["code"]=f.get("C"); out["msg"]=f.get("M")
        if t=="R" and len(b)>=4 and struct.unpack(">i", b[:4])[0]==0:
            out["code"]="AUTHOK"
    c.close(); return out

def phase_salt(port, password):
    known_salts, ghost_salts = [], []
    for i in range(6):
        r = scram_attempt(port, "esuyo"); known_salts.append(r["salt"])
        r = scram_attempt(port, "ghost_user"); ghost_salts.append(r["salt"])
    record("salt", "known-user-salt-stability", True,
           f"salts={known_salts} distinct={len(set(known_salts))} iters-sample-known={r['iters']}")
    record("salt", "unknown-user-salt-stability", True,
           f"salts={ghost_salts} distinct={len(set(ghost_salts))}")
    record("salt", "salt-oracle", len(set(known_salts))!=len(set(ghost_salts)),
           f"known distinct={len(set(known_salts))}/6 ghost distinct={len(set(ghost_salts))}/6 "
           f"(distinct counts differ => 2-conn distinguisher)")

def stats(name, xs):
    xs = sorted(xs)
    n = len(xs)
    def pct(p): return xs[min(n-1, int(p*n))]
    return {"n": n, "mean_ms": statistics.mean(xs)*1000, "median_ms": statistics.median(xs)*1000,
            "p10_ms": pct(0.10)*1000, "p90_ms": pct(0.90)*1000, "min_ms": xs[0]*1000, "max_ms": xs[-1]*1000}

def mannwhitney(a, b):
    # simple rank-sum z approx
    both = sorted([(v,0) for v in a]+[(v,1) for v in b])
    ranks = {}
    i=0
    rank_of = [0]*len(both)
    while i < len(both):
        j=i
        while j < len(both) and both[j][0]==both[i][0]: j+=1
        avg = (i+1+j)/2
        for k in range(i,j): rank_of[k]=avg
        i=j
    ra = sum(r for r,(_,g) in zip(rank_of,both) if g==0)
    na, nb = len(a), len(b)
    u = ra - na*(na+1)/2
    mu = na*nb/2
    sigma = (na*nb*(na+nb+1)/12)**0.5 or 1
    z = (u-mu)/sigma
    return {"U_a": u, "z_a_minus_b": z, "P_a_gt_b": u/(na*nb)}

def phase_timing(port, mode, password, n=2000, gwport=None):
    # throttle must be OFF on this server (env set by caller); interleaved pairs
    t_unknown, t_wrong, t_right = [], [], []
    code_counts = {}
    for i in range(n):
        if mode == "scram":
            r = scram_attempt(port, "ghost_user"); t_unknown.append(r["elapsed"])
            code_counts[("unknown", r["code"], (r["msg"] or "").replace("ghost_user","U"))] = code_counts.get(("unknown", r["code"], (r["msg"] or "").replace("ghost_user","U")),0)+1
            r = scram_attempt(port, "esuyo"); t_wrong.append(r["elapsed"])
            code_counts[("wrong", r["code"], (r["msg"] or "").replace("esuyo","U"))] = code_counts.get(("wrong", r["code"], (r["msg"] or "").replace("esuyo","U")),0)+1
            if i % 10 == 0:
                r = scram_attempt(port, "esuyo", password); t_right.append(r["elapsed"])
        else:
            el, summ, ok = W.auth_attempt("127.0.0.1", port, "ghost_user", "wrong-password", mode)
            t_unknown.append(el)
            el, summ, ok = W.auth_attempt("127.0.0.1", port, "esuyo", "wrong-password", mode)
            t_wrong.append(el)
            if i % 10 == 0:
                el, summ, ok = W.auth_attempt("127.0.0.1", port, "esuyo", password, mode)
                t_right.append(el)
        if i % 500 == 499:
            print(f"timing {mode} progress {i+1}/{n}", flush=True)
    for label, xs in [("unknown", t_unknown), ("wrongpw", t_wrong), ("rightpw(x0.1)", t_right)]:
        record("timing", f"{mode}-{label}", True, json.dumps(stats(label, xs)))
    record("timing", f"{mode}-unknown-vs-wrong", True, json.dumps(mannwhitney(t_unknown, t_wrong)))
    record("timing", f"{mode}-codes", True, json.dumps({str(k):v for k,v in code_counts.items()}))

# ---------------------------------------------------------------- throttle (cleartext raw w/ src ip)
def cleartext_attempt(port, user, password, src_ip=None, timeout=40):
    s = socket.socket()
    if src_ip: s.bind((src_ip, 0))
    s.settimeout(timeout); s.connect(("127.0.0.1", port))
    c = W.PgConn.__new__(W.PgConn); c.sock=s; c.backend_pid=None; c.backend_secret=None; c.buf=b""
    t0=time.time()
    c.send(W.startup_packet({"user": user, "database": "postgres"}))
    first = c.read_msg(timeout)
    if first is None or first[0] != "R":
        el=time.time()-t0; c.close(); return el, False, f"first={first}"
    (atype,) = struct.unpack(">i", first[1][:4])
    if atype == 3:
        c.send(W.frame("p", W.cstr(password)))
        msgs = c.read_until_ready(timeout)
        el=time.time()-t0
        ok = W._is_authed(msgs); c.close()
        return el, ok, W.err_summary(msgs)[:160]
    if atype == 10:  # scram via gateway etc - bail to scram helper timing
        c.close(); return time.time()-t0, False, "scram-not-supported-here"
    el=time.time()-t0; c.close(); return el, False, f"atype={atype}"

def phase_throttle(port, password):
    # sequential wrong attempts from 127.0.0.10 as esuyo (cleartext server)
    src = "127.0.0.10"
    times=[]
    for i in range(9):
        el, ok, det = cleartext_attempt(port, "esuyo", "wrong", src)
        times.append(round(el,3))
    record("throttle", "sequential-wrong-sameip-sameuser", True, f"times_s={times}")
    # correct password from SAME ip now (delay expected) - timeout generous
    el, ok, det = cleartext_attempt(port, "esuyo", password, src, timeout=45)
    record("throttle", "correct-sameip-after-failures", ok, f"elapsed={el:.2f}s ok={ok} {det}")
    # correct from different ip 127.0.0.11 (user soft cap <=2s expected; note success above may have reset user)
    el, ok, det = cleartext_attempt(port, "esuyo", password, "127.0.0.11")
    record("throttle", "correct-otherip-after-reset", ok, f"elapsed={el:.3f}s ok={ok}")
    # attacker flood as esuyo from .12, victim correct from .11
    for i in range(12):
        cleartext_attempt(port, "esuyo", "wrong", "127.0.0.12")
    el, ok, det = cleartext_attempt(port, "esuyo", password, "127.0.0.11")
    record("throttle", "correct-otherip-during-attacker-flood", ok, f"elapsed={el:.3f}s ok={ok} {det}")
    ela, oka, deta = cleartext_attempt(port, "esuyo", "wrong", "127.0.0.12")
    record("throttle", "attacker-next-attempt-delay", True, f"elapsed={ela:.3f}s")
    # parallel burst: fresh ip .13, 40 concurrent wrong attempts (race check-then-record?)
    results=[]
    def worker():
        el, ok, det = cleartext_attempt(port, "esuyo", "wrong", "127.0.0.13", timeout=60)
        results.append(el)
    ths=[threading.Thread(target=worker) for _ in range(40)]
    t0=time.time()
    for t in ths: t.start()
    for t in ths: t.join()
    wall=time.time()-t0
    results.sort()
    record("throttle", "parallel-burst-40-after-threshold", True,
           f"wall={wall:.2f}s min={results[0]:.3f} median={results[len(results)//2]:.3f} max={results[-1]:.3f} "
           f"(fast ones = raced past delay_for before failures recorded)")
    # empty-user startup flood (delay gate requires non-empty user?)
    times=[]
    for i in range(8):
        el, ok, det = cleartext_attempt(port, "", "wrong", "127.0.0.14")
        times.append(round(el,3))
    record("throttle", "empty-user-flood", True, f"times_s={times}")

def phase_throttle_gw(gwport, password):
    # gateway speaks PG wire; cleartext mode expected at gateway in our config.
    # Flood as many ghost users from 127.0.0.20, then legit esuyo from same/diff IP.
    for i in range(10):
        cleartext_attempt(gwport, f"ghost{i}", "wrong", "127.0.0.20")
    el, ok, det = cleartext_attempt(gwport, "esuyo", password, "127.0.0.20", timeout=45)
    record("throttle-gw", "legit-sameip-after-ghost-flood", ok, f"elapsed={el:.2f}s ok={ok} {det}")
    el2, ok2, det2 = cleartext_attempt(gwport, "esuyo", password, "127.0.0.21")
    record("throttle-gw", "legit-otherip-after-ghost-flood", ok2, f"elapsed={el2:.3f}s ok={ok2} {det2}")
    # flood AS esuyo (wrong) from .22 then legit .21
    for i in range(12):
        cleartext_attempt(gwport, "esuyo", "wrong", "127.0.0.22")
    el3, ok3, det3 = cleartext_attempt(gwport, "esuyo", password, "127.0.0.21")
    record("throttle-gw", "legit-otherip-during-esuyo-flood", ok3, f"elapsed={el3:.3f}s ok={ok3} {det3}")

# ---------------------------------------------------------------- memory
def rss_kb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:") or line.startswith("VmSize:"):
                yield line.strip()
    except OSError:
        yield "gone"

def phase_memory(port, pid, gwport=None, gw_pid=None):
    base = list(rss_kb(pid))
    record("memory", "baseline", True, f"{base} fds={len(os.listdir(f'/proc/{pid}/fd')) if pid else '?'}")
    # 200 conns (trust server) each declare 64MiB Bind and stall
    socks=[]
    bind_hdr = b"B" + struct.pack(">i", 64*1024*1024)  # len==limit exactly (scanner: len<=limit)
    for i in range(200):
        s = socket.create_connection(("127.0.0.1", port), timeout=5)
        s.sendall(W.startup_packet({"user":"esuyo","database":"postgres"}))
        s.settimeout(2)
        try:
            data=b""
            while b"Z" not in data:
                chunk=s.recv(4096)
                if not chunk: break
                data+=chunk
        except OSError: pass
        s.sendall(bind_hdr)
        socks.append(s)
    time.sleep(2)
    open_ct = 0
    for s in socks[:20]:
        s.settimeout(0.3)
        try:
            got = s.recv(64)
            if got: open_ct += 0  # server sent something (unexpected)
            else: pass            # EOF: closed
        except (socket.timeout, TimeoutError):
            open_ct += 1          # still open & stalled (charge held)
        except OSError:
            pass
    record("memory", "after-200x64MiB-stalled-bind", True, f"{list(rss_kb(pid))} still-open(sample20)={open_ct}")
    ok, det = alive(pid, port, "after-bind-stall")
    record("memory", "legit-select-after-bind-stall", ok, det)
    for s in socks: s.close()
    time.sleep(1)
    record("memory", "after-release", True, f"{list(rss_kb(pid))}")
    # budget starvation: 4 stalls fill 256MiB, then new conn SELECT + new conn auth
    socks=[]
    for i in range(4):
        s = socket.create_connection(("127.0.0.1", port), timeout=5)
        s.sendall(W.startup_packet({"user":"esuyo","database":"postgres"}))
        s.settimeout(2)
        try:
            data=b""
            while b"Z" not in data:
                chunk=s.recv(4096)
                if not chunk: break
                data+=chunk
        except OSError: pass
        s.sendall(bind_hdr); socks.append(s)
    time.sleep(1)
    ok, det = alive(pid, port, "budget-starved")
    record("memory", "budget-starvation-legit-select", ok, det)
    # also try ordinary auth on cleartext server? (same process budget) -- port is trust; legit new conn above covers it
    for s in socks: s.close()
    time.sleep(1)
    ok, det = alive(pid, port, "after-starve-release")
    record("memory", "legit-after-starve-release", ok, det)
    # 1000 half-open logins: partial startup packets
    socks=[]
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(hard[0], 8192), hard[1]))
    for i in range(1000):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=5)
            s.sendall(struct.pack(">i", 100) + b"\x00\x03")  # partial startup
            socks.append(s)
        except OSError as e:
            record("memory", "halfopen-open-failed", False, f"at {i}: {e!r}"); break
    time.sleep(2)
    record("memory", "after-1000-halfopen", True, f"{list(rss_kb(pid))} fds={len(os.listdir(f'/proc/{pid}/fd'))}")
    ok, det = alive(pid, port, "after-halfopen")
    record("memory", "legit-after-halfopen", ok, det)
    for s in socks: s.close()
    if gwport and gw_pid:
        record("memory-gw", "baseline", True, f"{list(rss_kb(gw_pid))}")
        socks=[]
        for i in range(60):
            s = socket.create_connection(("127.0.0.1", gwport), timeout=5)
            s.sendall(b"B" + struct.pack(">i", 64*1024*1024))
            socks.append(s)
        time.sleep(2)
        record("memory-gw", "after-60x64MiB-stall", True, f"{list(rss_kb(gw_pid))}")
        ok, det = health2(gwport, timeout=8)
        record("memory-gw", "legit-via-gw-after-stall", ok, det)
        for s in socks: s.close()

# ---------------------------------------------------------------- repl
MSG_SUBSCRIBE, MSG_ENTRIES, MSG_HEARTBEAT = 4, 5, 6
MSG_SNAPSHOT_MANIFEST, MSG_ADMIN_REQUEST = 8, 12

def repl_admin(port, secret, op, arg="", alive_port=None, pid=None):
    s, c2s, s2c, _ = W.repl_handshake("127.0.0.1", port, secret=secret)
    s.sendall(W.repl_secure_frame(c2s, 0, MSG_ADMIN_REQUEST, W.w_str(op) + W.w_str(arg)))
    try:
        ty, payload = W.repl_read_secure(s, s2c, 0, timeout=4)
        r = W.ReplReader(payload)
        try: txt = r.string()
        except Exception: txt = repr(payload[:200])
        out = f"type={ty} text={txt[:300]!r}"
    except Exception as e:
        out = f"no-reply {e!r}"
    s.close()
    return out

def phase_repl(secret_port, secret, insecure_port, pid_secret, pid_insec):
    def hs(port, secret_arg, label, expect_ok):
        try:
            s, c2s, s2c, _ = W.repl_handshake("127.0.0.1", port, secret=secret_arg)
            record("repl", label, expect_ok, "handshake OK")
            return s, c2s, s2c
        except Exception as e:
            record("repl", label, not expect_ok, f"refused/exc {e!r}")
            return None
    hs(secret_port, secret, "secret-server-good-secret", True)
    hs(secret_port, b"wrong-secret-value", "secret-server-wrong-secret", False)
    hs(secret_port, None, "secret-server-nosecret-peer", False)
    hs(secret_port, secret, "secret-server-good-again", True)
    # insecure loopback: by-design open, mutating ops must refuse
    hs(insecure_port, None, "insecure-server-nosecret-peer", True)
    for op, arg in [("status",""), ("promote",""), ("demote",""), ("compact",""), ("add-node","127.0.0.1:19999"), ("remove-node","x"), ("bogusop","")]:
        try:
            record("repl-insecure", f"admin-{op}", True, repl_admin(insecure_port, None, op, arg))
        except Exception as e:
            record("repl-insecure", f"admin-{op}", False, f"exc {e!r}")
    try:
        record("repl-secret", "admin-status", True, repl_admin(secret_port, secret, "status"))
    except Exception as e:
        record("repl-secret", "admin-status", False, f"exc {e!r}")
    # forged valid-MAC hostile frames on the secret server
    def forged(label, fn):
        try:
            sess = W.repl_handshake("127.0.0.1", secret_port, secret=secret)
            detail = fn(sess)
            try: sess[0].close()
            except Exception: pass
            ok_alive, det = alive(pid_secret, 19200, label)
            record("repl-forged", label, ok_alive, f"{detail} server-alive={ok_alive}")
        except Exception as e:
            ok_alive, det = alive(pid_secret, 19200, label)
            record("repl-forged", label, ok_alive, f"exc {e!r} server-alive={ok_alive}")
    forged("unknown-type-99-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, 99, b"hello")), "sent")[1])
    forged("empty-admin-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, MSG_ADMIN_REQUEST, b"")), "sent-empty")[1])
    forged("manifest-hugecount-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, MSG_SNAPSHOT_MANIFEST, W.w_u64(1)+W.w_u64(1)+W.w_u32(0xffffffff))), "sent-count-4b")[1])
    forged("raft-append-garbage-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, 20, b"not json at all {{{")), "sent")[1])
    forged("raft-append-deepjson-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, 20, b"["*500000 + b"]"*500000)), "sent-1mb-brackets")[1])
    forged("subscribe-maxseq-validmac", lambda sess: (sess[0].sendall(W.repl_secure_frame(sess[1], 0, MSG_SUBSCRIBE, W.w_u64(1)+W.w_u64(2**64-1)+b"\x00"+W.w_str("x"))), "sent")[1])
    def wrong_seq(sess):
        sess[0].sendall(W.repl_secure_frame(sess[1], 5, MSG_ADMIN_REQUEST, W.w_str("status")+W.w_str("")))
        return "sent seq=5"
    forged("wrong-seq-validmac", wrong_seq)
    def bad_mac(sess):
        sess[0].sendall(W.repl_secure_frame(b"\x07"*32, 0, MSG_ADMIN_REQUEST, W.w_str("status")+W.w_str("")))
        return "sent badmac"
    forged("bad-mac", bad_mac)
    def smalltype_huge_decl(sess):
        # heartbeat (small cap 1MiB) declaring 10MiB, header+type only, then stall
        length = 10*1024*1024 + 41
        sess[0].sendall(struct.pack("<I", length) + struct.pack("<Q", 0) + bytes([MSG_HEARTBEAT]))
        time.sleep(1.5)
        sess[0].settimeout(2)
        try:
            got = sess[0].recv(4096)
            return f"after-1.5s recv={got[:80]!r} (empty=closed by cap check)"
        except (socket.timeout, TimeoutError):
            return "after-1.5s conn still open (NOT closed)"
        except OSError as e:
            return f"after-1.5s closed: {e!r}"
    forged("heartbeat-declares-10mib-stall", smalltype_huge_decl)
    def entries_stall(sess):
        before = list(rss_kb(pid_secret))
        length = 256*1024*1024
        sess[0].sendall(struct.pack("<I", length) + struct.pack("<Q", 0) + bytes([MSG_ENTRIES]))
        sess[0].sendall(b"A"*1024*1024)  # 1 MiB actually sent
        time.sleep(1.5)
        during = list(rss_kb(pid_secret))
        return f"before={before} during={during} (1MiB sent of 256MiB declared)"
    forged("entries-declares-256mib-1mib-sent-stall", entries_stall)
    # repl handshake throttle: wrong proofs then correct (same IP/node)
    times=[]
    for i in range(8):
        t0=time.time()
        try:
            W.repl_handshake("127.0.0.1", secret_port, secret=b"wrong-secret-value")
        except Exception:
            pass
        times.append(round(time.time()-t0,3))
    record("repl-throttle", "wrong-proof-handshake-times", True, f"times_s={times}")
    t0=time.time()
    try:
        s,_,_,_ = W.repl_handshake("127.0.0.1", secret_port, secret=secret); s.close()
        record("repl-throttle", "correct-after-wrongproofs-sameip", True, f"elapsed={time.time()-t0:.3f}s")
    except Exception as e:
        record("repl-throttle", "correct-after-wrongproofs-sameip", False, f"elapsed={time.time()-t0:.3f}s exc={e!r}")
    t0=time.time()
    try:
        s,_,_,_ = W.repl_handshake("127.0.0.1", secret_port, secret=secret); s.close()
        record("repl-throttle", "correct-immediately-after", True, f"elapsed={time.time()-t0:.3f}s")
    except Exception as e:
        record("repl-throttle", "correct-immediately-after", False, f"elapsed={time.time()-t0:.3f}s exc={e!r}")

# ---------------------------------------------------------------- main
def main():
    global OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--gw-bin", default=None)
    ap.add_argument("--phase", required=True)
    ap.add_argument("--out", default=None)
    ap.add_argument("--timing-n", type=int, default=2000)
    args = ap.parse_args()
    OUT = args.out
    run = os.environ.get("WF2_RUN", "/tmp/wf2run")
    os.makedirs(run, exist_ok=True)
    pwfile = os.path.join(run, "client.password")
    open(pwfile, "w").write("WireFuzzPW!42\n")
    secretfile = os.path.join(run, "cluster.secret")
    open(secretfile, "w").write("wirefuzz-cluster-secret-7f3a")
    secret = b"wirefuzz-cluster-secret-7f3a"
    servers = []
    def cleanup():
        for s in servers: s.stop()
    try:
        if args.phase == "config":
            phase_config(args.bin, run); return
        # Server A: trust, secret repl, big messages (depth/memory)
        a = Server("a", [args.bin, "--data-dir", os.path.join(run,"data-a"), "--listen", "127.0.0.1:19200",
                         "--auth", "trust", "--max-connections", "1200", "--statement-timeout-ms", "20000",
                         "--max-message-bytes", "67108864", "--idle-timeout-secs", "0",
                         "--role", "leader", "--repl-listen", "127.0.0.1:19204",
                         "--cluster-secret-file", secretfile])
        servers.append(a)
        # real pid (bin is direct child, Popen pid == server pid)
        wait_port(19200); wait_port(19204)
        gw = gwport = None
        if args.phase in ("depth", "memory", "repl", "viewchain") and args.gw_bin:
            gw = Server("gw", [args.gw_bin, "--listen", "127.0.0.1:19207",
                               "--node", "127.0.0.1:19200@127.0.0.1:19204",
                               "--auth", "trust", "--backend-auth", "trust",
                               "--cluster-secret-file", secretfile, "--max-connections", "300"])
            servers.append(gw); gwport = 19207 if wait_port(19207) else None
        if args.phase == "depth":
            phase_depth(19200, a.pid, gwport)
        elif args.phase == "viewchain":
            phase_viewchain(19200, a.pid)
        elif args.phase == "salt":
            sc = Server("scram", [args.bin, "--data-dir", ":memory:", "--listen", "127.0.0.1:19201",
                                  "--auth", "scram", "--password-file", pwfile, "--max-connections", "200",
                                  "--repl-listen", "off"],
                        env_extra={"ESUYO_AUTH_THROTTLE": "off"})
            servers.append(sc); wait_port(19201)
            phase_salt(19201, "WireFuzzPW!42")
            # restart stability: stop, start again same pw, ghost salt compare needs phase_salt rerun capture
            sc.stop(); servers.remove(sc)
            sc2 = Server("scram2", [args.bin, "--data-dir", ":memory:", "--listen", "127.0.0.1:19201",
                                    "--auth", "scram", "--password-file", pwfile, "--max-connections", "200",
                                    "--repl-listen", "off"],
                         env_extra={"ESUYO_AUTH_THROTTLE": "off"})
            servers.append(sc2); wait_port(19201)
            r = scram_attempt(19201, "ghost_user")
            record("salt", "ghost-after-restart", True, f"salt={r['salt']} (compare pre-restart in previous record)")
        elif args.phase == "timing":
            for mode, port in [("scram", 19201), ("md5", 19202), ("cleartext", 19203)]:
                srv = Server(mode, [args.bin, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
                                    "--auth", mode, "--password-file", pwfile, "--max-connections", "200",
                                    "--repl-listen", "off"],
                             env_extra={"ESUYO_AUTH_THROTTLE": "off"})
                servers.append(srv); wait_port(port)
                phase_timing(port, mode, "WireFuzzPW!42", n=args.timing_n)
                srv.stop(); servers.remove(srv)
            # gateway scram (cleartext backend trust server A is running)
            if args.gw_bin:
                gws = Server("gwscram", [args.gw_bin, "--listen", "127.0.0.1:19208",
                                         "--node", "127.0.0.1:19200@127.0.0.1:19204",
                                         "--auth", "scram", "--password-file", pwfile,
                                         "--backend-auth", "trust",
                                         "--cluster-secret-file", secretfile, "--max-connections", "200"],
                             env_extra={"ESUYO_AUTH_THROTTLE": "off"})
                servers.append(gws)
                if wait_port(19208):
                    phase_timing(19208, "scram", "WireFuzzPW!42", n=args.timing_n)
                else:
                    record("timing", "gateway-scram-start", False, open("/tmp/wf2-gwscram.log",errors="replace").read()[-500:])
        elif args.phase == "throttle":
            srv = Server("clear", [args.bin, "--data-dir", ":memory:", "--listen", "127.0.0.1:19203",
                                   "--auth", "cleartext", "--password-file", pwfile, "--max-connections", "300",
                                   "--repl-listen", "off"])
            servers.append(srv); wait_port(19203)
            phase_throttle(19203, "WireFuzzPW!42")
            if args.gw_bin:
                gwt = Server("gwclear", [args.gw_bin, "--listen", "127.0.0.1:19209",
                                         "--node", "127.0.0.1:19200@127.0.0.1:19204",
                                         "--auth", "cleartext", "--password-file", pwfile,
                                         "--backend-auth", "trust",
                                         "--cluster-secret-file", secretfile, "--max-connections", "300"])
                servers.append(gwt)
                if wait_port(19209):
                    phase_throttle_gw(19209, "WireFuzzPW!42")
                else:
                    record("throttle-gw", "start", False, open("/tmp/wf2-gwclear.log",errors="replace").read()[-500:])
        elif args.phase == "memory":
            phase_memory(19200, a.pid, gwport, gw.pid if gw else None)
        elif args.phase == "repl":
            b = Server("b", [args.bin, "--data-dir", os.path.join(run,"data-b"), "--listen", "127.0.0.1:19211",
                             "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:19212",
                             "--repl-insecure-loopback", "--max-connections", "50"])
            servers.append(b); wait_port(19212)
            phase_repl(19204, secret, 19212, a.pid, b.pid)
    finally:
        cleanup()

if __name__ == "__main__":
    main()
