#!/usr/bin/env python3
"""Round-6 adversarial probes for fix/wirefuzz5 auth throttling.

Usage: wf6.py <server-bin> <gateway-bin> <mode>
Modes: correct cap conn pawn bypass resource env time brute all
Servers loopback only on ports 20500-20549, started under timeout and
killed by their own process group.
"""
import base64
import hashlib
import hmac as hmac_mod
import json
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_wirefuzz"))
import wirefuzz as W

NB, GW = sys.argv[1], sys.argv[2]
MODE = sys.argv[3] if len(sys.argv) > 3 else "all"
RUN = os.environ.get("WF6_RUN", os.path.expanduser("~/bench/wf6probe"))
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "wf6.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []


def emit(case, ok, detail=""):
    row = {"case": case, "ok": bool(ok), "detail": str(detail)[:4000]}
    with open(OUT, "a") as fh:
        fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row


def waitp(port, secs=20, host="127.0.0.1"):
    for _ in range(int(secs * 10)):
        try:
            s = socket.create_connection((host, port), timeout=0.5)
            s.close()
            return True
        except OSError:
            time.sleep(0.1)
    return False


def start(argv, name, timeout=900, env=None):
    e = dict(os.environ)
    if env:
        e.update(env)
    log = open(os.path.join(RUN, name + ".log"), "wb")
    p = subprocess.Popen(["timeout", str(timeout)] + argv, stdout=log, stderr=log,
                         start_new_session=True, env=e)
    procs.append(p)
    return p


def stopall():
    for p in procs:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            pass
    for p in procs:
        try:
            p.wait(timeout=5)
        except Exception:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception:
                pass
    procs.clear()
    time.sleep(0.2)


def srvpid(wrapper):
    try:
        for line in open(f"/proc/{wrapper.pid}/task/{wrapper.pid}/children"):
            for token in line.split():
                try:
                    cmd = open(f"/proc/{token}/cmdline", "rb").read()
                except Exception:
                    continue
                if b"esuyo" in cmd:
                    return int(token)
    except Exception:
        pass
    return wrapper.pid


def proc_stat(pid):
    out = {"rss_kb": -1, "threads": -1, "fds": -1, "peak_kb": -1}
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                out["rss_kb"] = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                out["peak_kb"] = int(line.split()[1])
            elif line.startswith("Threads:"):
                out["threads"] = int(line.split()[1])
        out["fds"] = len(os.listdir(f"/proc/{pid}/fd"))
    except Exception:
        pass
    return out


def pwfile():
    f = os.path.join(RUN, "client.password")
    open(f, "w").write(PW + "\n")
    return f


def secretfile():
    f = os.path.join(RUN, "cluster.secret")
    open(f, "w").write(SECRET)
    return f


def ip_for(i):
    # 127.(1 + high).(mid).(low), never 127.0.0.1
    v = i + 1
    return "127.%d.%d.%d" % (1 + (v >> 16) % 200, (v >> 8) & 255, v & 255)


def new_conn(src, port, timeout=10.0, host="127.0.0.1"):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    if src:
        s.bind((src, 0))
    s.connect((host, port))
    c = W.PgConn.__new__(W.PgConn)
    c.sock = s
    c.backend_pid = None
    c.backend_secret = None
    c.buf = b""
    return c


def code_of(summary):
    m = re.search(r"C=([0-9A-Za-z]{5})", summary)
    return m.group(1) if m else ""


def auth_src(port, user, password, mode="cleartext", src=None, scram_user=None,
             proto=196608, startup_params=None, timeout=20.0, host="127.0.0.1",
             close_after_send=False):
    """Raw PG auth attempt with optional source bind / SCRAM user / proto."""
    t0 = time.time()
    try:
        c = new_conn(src, port, timeout=timeout, host=host)
        params = {"user": user, "database": "postgres"}
        if startup_params:
            params = dict(startup_params)
        c.send(W.startup_packet(params, code=proto))
        if mode == "trust":
            msgs = c.read_until_ready(timeout)
            el = time.time() - t0
            ok = W._is_authed(msgs)
            s = W.err_summary(msgs)
            c.close()
            return el, s, ok
        first = c.read_msg(timeout)
        if first is None:
            c.close()
            return time.time() - t0, "EOF-before-auth", False
        tag, body = first
        if tag == "E":
            s = W.err_summary([first])
            c.close()
            return time.time() - t0, s, False
        if tag != "R" or len(body) < 4:
            c.close()
            return time.time() - t0, f"unexpected {tag} {body[:30]!r}", False
        (atype,) = struct.unpack(">i", body[:4])
        if mode == "cleartext" and atype == 3:
            c.send(W.frame("p", W.cstr(password)))
        elif mode == "md5" and atype == 5:
            salt = body[4:8]
            stage = hashlib.md5((password + user).encode()).hexdigest()
            resp = "md5" + hashlib.md5(stage.encode() + salt).hexdigest()
            c.send(W.frame("p", W.cstr(resp)))
        elif mode == "scram" and atype == 10:
            nonce = base64.b64encode(os.urandom(18)).decode()
            suser = user if scram_user is None else scram_user
            bare = f"n={suser},r={nonce}"
            initial = f"n,,{bare}".encode()
            payload = W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial
            c.send(W.frame("p", payload))
            cont = c.read_msg(timeout)
            if cont is None or cont[0] != "R":
                s = W.err_summary([cont]) if cont else "EOF"
                c.close()
                return time.time() - t0, f"scram-server-first: {s}", False
            (atype2,) = struct.unpack(">i", cont[1][:4])
            if atype2 != 11:
                c.close()
                return time.time() - t0, f"scram expected continue got R{atype2}", False
            final, _ = W.scram_final(password, bare, cont[1][4:], nonce)
            c.send(W.frame("p", final))
            if close_after_send:
                el = time.time() - t0
                c.close()
                return el, "closed-after-final", False
        else:
            c.close()
            return time.time() - t0, f"mode {mode} vs auth type {atype}", False
        msgs = c.read_until_ready(timeout)
        el = time.time() - t0
        s = W.err_summary(msgs)
        ok = W._is_authed(msgs)
        c.close()
        return el, s, ok
    except Exception as exc:
        return time.time() - t0, f"EXC {type(exc).__name__}: {exc}"[:180], False


def pg_server(port, auth="cleartext", maxconn=700, extra=None, env=None, timeout=900):
    argv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", auth, "--max-connections", str(maxconn), "--repl-listen", "off"]
    if auth != "trust":
        argv += ["--password-file", pwfile()]
    if extra:
        argv += extra
    p = start(argv, f"pg{port}", timeout=timeout, env=env)
    if not waitp(port):
        raise RuntimeError(f"server port {port} not up")
    return p


def gw_pair(base, auth="scram", maxconn=100, extra_srv=None, extra_gw=None, env=None,
            timeout=900):
    bp, rp, gp = base, base + 1, base + 2
    sf = secretfile()
    sargv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{bp}", "--auth", "trust",
             "--role", "leader", "--repl-listen", f"127.0.0.1:{rp}",
             "--cluster-secret-file", sf, "--max-connections", str(max(maxconn, 200))]
    if extra_srv:
        sargv += extra_srv
    be = start(sargv, f"gwbe{base}", timeout=timeout, env=env)
    gargv = [GW, "--listen", f"127.0.0.1:{gp}", "--node", f"127.0.0.1:{bp}@127.0.0.1:{rp}",
             "--auth", auth, "--password-file", pwfile(), "--backend-auth", "trust",
             "--cluster-secret-file", sf, "--max-connections", str(maxconn)]
    if extra_gw:
        gargv += extra_gw
    gw = start(gargv, f"gw{base}", timeout=timeout, env=env)
    if not (waitp(rp) and waitp(gp)):
        raise RuntimeError(f"gateway {gp} not up")
    return be, gw, gp


def repl_server(port, maxconn=700, extra=None, env=None, timeout=900):
    sf = secretfile()
    argv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", "trust", "--role", "leader", "--repl-listen", f"127.0.0.1:{port+1}",
            "--cluster-secret-file", sf, "--max-connections", str(maxconn)]
    if extra:
        argv += extra
    p = start(argv, f"repl{port}", timeout=timeout, env=env)
    if not waitp(port + 1):
        raise RuntimeError(f"repl port {port+1} not up")
    return p, port + 1


# ------------------------------------------------------------------ modes

def run_correct():
    # Flood one user from 100 source addresses and simultaneously do correct
    # logins on all four doors.
    def flood_and_login(label, port, mode, n=150, subsection=None):
        def wrong(i):
            return auth_src(port, "esuyo", f"wrong-{i}", mode=mode, src=ip_for(i),
                            scram_user="esuyo", timeout=40)
        forms = {}
        lats = []

        def legit(k):
            time.sleep(0.2 + k * 0.4)
            return auth_src(port, "esuyo", PW, mode=mode, src="127.0.0.1",
                            scram_user="esuyo", timeout=40)

        with ThreadPoolExecutor(max_workers=64) as ex:
            futs = [ex.submit(wrong, i) for i in range(n)]
            time.sleep(0.8)
            with ThreadPoolExecutor(max_workers=3) as lex:
                lgs = [lex.submit(legit, k).result() for k in range(3)]
            for el, s, ok in lgs:
                lats.append(el)
            res = [f.result() for f in futs]
        for el, s, _ in res:
            c = code_of(s)
            forms[c or "empty/timeout"] = forms.get(c or "empty/timeout", 0) + 1
        emit(f"correct-{label}", all(x[2] for x in lgs) and max(lats) < 0.5,
             f"legit_lat={[round(x[0],4) for x in lgs]} ok={[x[2] for x in lgs]} "
             f"legit_summary={[x[1][:60] for x in lgs]} "
             f"flood_codes={forms} elapsed_max={max(x[0] for x in res):.2f}s")

    pg_server(20510, "cleartext", maxconn=400)
    flood_and_login("pg-cleartext", 20510, "cleartext")
    stopall()

    pg_server(20511, "scram", maxconn=400)
    flood_and_login("pg-scram", 20511, "scram", n=80)
    stopall()

    be, gw, gp = gw_pair(20512, "scram", maxconn=400)
    flood_and_login("gw-scram", gp, "scram", n=80)
    stopall()

    # Replication: wrong HMAC from many IPs, correct handshake while flood.
    p, rport = repl_server(20515, maxconn=400)
    def wrong_repl(i):
        try:
            s = W.connect_raw("127.0.0.1", rport, timeout=40)
            ty, payload = W.repl_read_plain(s, 40)
            r = W.ReplReader(payload)
            r.u32(); ns = r.take(32); ts = r.u64(); nd = r.string()
            nc = os.urandom(32)
            tr = W.repl_transcript(5, ns, nc, ts, 0, nd, "forged")
            hello = W.W_u32(5) if hasattr(W, "W_u32") else W.w_u32(5)
            hello += nc + W.w_u64(0) + W.w_str("forged") + W.w_bytes(b"\x00" * 32)
            W.repl_write_plain(s, 2, hello)
            W.repl_read_plain(s, 40)
            s.close()
        except Exception:
            pass
    def legit_repl():
        t0 = time.time()
        try:
            s, _, _, _ = W.repl_handshake("127.0.0.1", rport, secret=SECRET.encode(),
                                          node_id="forged")
            s.close()
            return time.time() - t0, True
        except Exception as e:
            return time.time() - t0, False
    with ThreadPoolExecutor(max_workers=32) as ex:
        fs = [ex.submit(wrong_repl, i) for i in range(80)]
        time.sleep(0.8)
        lgs = [ex.submit(legit_repl).result() for _ in range(3)]
        [f.result() for f in fs]
    emit("correct-repl", all(ok for _, ok in lgs) and max(t for t, _ in lgs) < 0.5,
         f"legit={[(round(t,4),ok) for t,ok in lgs]}")
    stopall()

    # Full global queue (64 sleepers) for one username: 128 distinct IPs,
    # defaults; correct login must not be refused or delayed.
    pg_server(20516, "cleartext", maxconn=400)
    def wrong_q(i):
        return auth_src(20516, "esuyo", f"bad{i}", "cleartext", src=ip_for(i), timeout=30)
    def legit_q(k):
        time.sleep(0.5 + k * 0.3)
        return auth_src(20516, "esuyo", PW, "cleartext", src="127.0.0.1", timeout=30)
    with ThreadPoolExecutor(max_workers=160) as ex:
        fs = [ex.submit(wrong_q, i) for i in range(128)]
        time.sleep(0.6)
        lgs = [ex.submit(legit_q, k).result() for k in range(3)]
        res = [f.result() for f in fs]
    codes = Counter(code_of(s) for _, s, _ in res)
    emit("correct-full-global-queue", all(x[2] for x in lgs) and max(x[0] for x in lgs) < 0.5,
         f"flood_codes={dict(codes)} legit={[(round(x[0],4), x[2], x[1][:60]) for x in lgs]}")
    stopall()


def run_cap():
    # cap fill with base 0 (no sleep): distinct username per attempt so no
    # GCRA wait; 100 source IPs. Measure latency histogram and RSS.
    N = int(os.environ.get("WF6_CAP_N", "12000"))
    env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "0", "ESUYO_AUTH_THROTTLE_MAX_MS": "0"}
    p = pg_server(20520, "cleartext", maxconn=400, env=env, timeout=900)
    pid = srvpid(p)
    before = proc_stat(pid)
    lats = []
    lock = threading.Lock()

    def hit(i):
        ip = ip_for(i % 100)
        t0 = time.time()
        el, s, ok = auth_src(20520, f"capuser{i}", "wrong", "cleartext", src=ip, timeout=30)
        with lock:
            lats.append((i, time.time() - t0, code_of(s)))
        return el, s, ok

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=32) as ex:
        res = list(ex.map(hit, range(N)))
    wall = time.time() - t0
    mid = proc_stat(pid)
    lats.sort(key=lambda x: x[1])
    total = len(lats)
    def pct(q):
        return round(lats[min(total - 1, int(total * q))][1], 4) if total else -1
    emit("cap-fill", p.poll() is None,
         f"N={N} elapsed={wall:.2f}s rss={before['rss_kb']}->{mid['rss_kb']}kB "
         f"peak={mid['peak_kb']}kB threads={mid['threads']} fds={mid['fds']} "
         f"lat_p50={pct(0.5)} p99={pct(0.99)} max={round(lats[-1][1],4)} "
         f"last100_max={round(max(x[1] for x in lats[-100:]),4)}s")
    # Sequential request latency at the current map size (no client
    # concurrency queueing): isolated prune/evict cost.
    seq_wrong = []
    for i in range(10):
        el, s, _ = auth_src(20520, f"seq{i}_{N}", "wrong", "cleartext",
                            src="127.0.0.1", timeout=20)
        seq_wrong.append(round(el, 4))
    seq_good = []
    for i in range(5):
        el, s, ok = auth_src(20520, "esuyo", PW, "cleartext", src="127.0.0.1", timeout=20)
        seq_good.append((round(el, 4), ok))
    emit("cap-sequential-at-size", True,
         f"N={N} wrong_lat={seq_wrong} good_lat_ok={seq_good} rss={proc_stat(pid)['rss_kb']}kB")

    # Correct login latency while flood continues at cap.
    stop = threading.Event()
    stopfails = {"n": 0, "codes": Counter()}
    def cont(i):
        k = i
        while not stop.is_set():
            el, s, ok = auth_src(20520, f"flood{i}_{k}", "wrong", "cleartext",
                                 src=ip_for(i % 100), timeout=30)
            stopfails["n"] += 1
            stopfails["codes"][code_of(s)] += 1
            k += 1000
            if stopfails["n"] > 4000:
                return

    legit = []
    with ThreadPoolExecutor(max_workers=33) as ex:
        futs = [ex.submit(cont, i) for i in range(32)]
        time.sleep(0.3)
        for k in range(20):
            el, s, ok = auth_src(20520, "esuyo", PW, "cleartext", src="127.0.0.1", timeout=30)
            legit.append((round(el, 4), ok, s[:60]))
            time.sleep(0.05)
        stop.set()
        [f.result() for f in futs]
    emit("cap-correct-under-flood",
         all(ok for _, ok, _ in legit) and max(x[0] for x in legit) < 0.5,
         f"legit_lat={[x[0] for x in legit]} ok={all(x[1] for x in legit)} "
         f"max={max(x[0] for x in legit):.3f}s flood={stopfails['n']} "
         f"flood_codes={dict(stopfails['codes'])} rss={proc_stat(pid)}")
    stopall()


def run_conn():
    # Default max_connections=100. Flood failures from 20 source IPs with
    # 8 workers each; all accepted connections become sleeping failures.
    pg_server(20525, "cleartext", maxconn=100, timeout=120)
    pid = srvpid(procs[-1])
    base_ok = auth_src(20525, "esuyo", PW, "cleartext", timeout=10)[2]
    stop = threading.Event()
    stats = {"attempts": 0, "codes": Counter(), "errors": 0}
    lock = threading.Lock()

    def worker(ip):
        uname = "u" + ip.rsplit(".", 1)[-1] + "_" + ip.split(".")[-3]
        while not stop.is_set():
            el, s, ok = auth_src(20525, uname, "wrong", "cleartext", src=ip, timeout=40)
            with lock:
                stats["attempts"] += 1
                stats["codes"][code_of(s) or s[:20]] += 1

    ips = [ip_for(i) for i in range(20)]
    threads = [threading.Thread(target=worker, args=(ip,), daemon=True) for ip in ips for _ in range(8)]
    for t in threads:
        t.start()
    timeline = []
    for k in range(12):
        time.sleep(0.8)
        lats = []
        oks = 0
        codes = Counter()
        for _ in range(3):
            el, s, ok = auth_src(20525, "esuyo", PW, "cleartext", timeout=10)
            lats.append(round(el, 4))
            oks += int(ok)
            codes[code_of(s) or s[:20]] += 1
        timeline.append((round(k * 0.8 + 0.8, 1), oks, lats, dict(codes)))
    ps = proc_stat(pid)
    stop.set()
    time.sleep(0.3)
    emit("conn-exhaust-default100", base_ok,
         f"baseline_ok={base_ok} flood_attempts={stats['attempts']} flood_codes={dict(stats['codes'])} "
         f"proc={ps} correct_login_timeline={timeline}")
    stopall()

    # Gateway default max_connections=100, cleartext.
    be, gw, gp = gw_pair(20526, "cleartext", maxconn=100, timeout=120)
    pid = srvpid(gw)
    base_ok = auth_src(gp, "esuyo", PW, "cleartext", timeout=10)[2] if False else None
    # gateway configured user is esuyo from password file (default user esuyo)
    base_ok = auth_src(gp, "esuyo", PW, "cleartext", timeout=10)[2]
    stop2 = threading.Event()
    stats2 = {"attempts": 0, "codes": Counter()}
    lock2 = threading.Lock()

    def gwworker(ip):
        uname = "u" + str(abs(hash(ip)) % 10000)
        while not stop2.is_set():
            el, s, ok = auth_src(gp, uname, "wrong", "cleartext", src=ip, timeout=40)
            with lock2:
                stats2["attempts"] += 1
                stats2["codes"][code_of(s) or s[:20]] += 1

    threads = [threading.Thread(target=gwworker, args=(ip,), daemon=True) for ip in ips for _ in range(8)]
    for t in threads:
        t.start()
    timeline = []
    for k in range(10):
        time.sleep(0.8)
        lats = []
        oks = 0
        codes = Counter()
        for _ in range(3):
            el, s, ok = auth_src(gp, "esuyo", PW, "cleartext", timeout=10)
            lats.append(round(el, 4))
            oks += int(ok)
            codes[code_of(s) or s[:20]] += 1
        timeline.append((round(k * 0.8 + 0.8, 1), oks, lats, dict(codes)))
    ps = proc_stat(pid)
    stop2.set()
    time.sleep(0.3)
    emit("conn-exhaust-gateway-default100", base_ok,
         f"baseline_ok={base_ok} flood_attempts={stats2['attempts']} flood_codes={dict(stats2['codes'])} "
         f"proc={ps} correct_login_timeline={timeline}")
    stopall()


def run_pawn():
    # F3: interleave one valid low-priv login (esuyo) with single wrong
    # guesses against distinct victim usernames from the same IP. With
    # defaults every failure should be delayed after 5; if the success
    # zeroes the halved IP counter, every cycle is immediate.
    pg_server(20530, "cleartext", maxconn=50)
    def cycle(i, do_success):
        el1, s1, _ = auth_src(20530, f"victim{i}", "wrong", "cleartext", src="127.0.0.1", timeout=20)
        el2 = 0.0
        ok2 = True
        if do_success:
            el2, s2, ok2 = auth_src(20530, "esuyo", PW, "cleartext", src="127.0.0.1", timeout=20)
        return round(el1, 4), round(el2, 4), ok2, code_of(s1)

    with_success = [cycle(i, True) for i in range(10)]
    emit("pawn-valid-account-interleave", True, f"cycles={with_success}")

    # Control: 8 failures to the SAME victim without success: 6th+ delayed.
    # Use base 50ms so it finishes quickly but the shape is default-relative.
    stopall()
    env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "50", "ESUYO_AUTH_THROTTLE_MAX_MS": "500",
           "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "100"}
    pg_server(20531, "cleartext", maxconn=50, env=env)
    ctrl = []
    for i in range(8):
        el, s, _ = auth_src(20531, "victim", "wrong", "cleartext", src="127.0.0.1", timeout=20)
        ctrl.append(round(el, 3))
    emit("pawn-control-same-victim", True, f"lat={ctrl}")
    stopall()


def run_bypass():
    # Username spelling variants on PG cleartext: correct password for the
    # configured user must only accept exact "esuyo"; mock path otherwise.
    pg_server(20535, "cleartext", maxconn=100)
    variants = ["esuyo", "ESUYO", "Esuyo", "esuyo ", " esuyo",
                "\u0435suyo", "\uff45suyo", "esuyo\u200b"]
    rows = []
    for u in variants:
        el, s, ok = auth_src(20535, u, PW, "cleartext", timeout=10)
        rows.append((u, ok, code_of(s), round(el, 4)))
    emit("bypass-username-variants-pg", all(not ok for u, ok, _, _ in rows if u != "esuyo") and rows[0][1],
         f"rows={rows}")

    # Startup parameter key case / missing user.
    el, s, ok = auth_src(20535, "", PW, "cleartext",
                         startup_params={"User": "esuyo", "database": "postgres"}, timeout=10)
    emit("bypass-startup-param-User-case", True, f"ok={ok} code={code_of(s)} detail={s[:120]}")
    stopall()

    # SCRAM n= vs startup user, PG and gateway, correct password.
    pg_server(20536, "scram", maxconn=100)
    combos = [
        ("pg", "esuyo", "esuyo"),
        ("pg", "esuyo", "other"),
        ("pg", "other", "esuyo"),
        ("pg", "esuyo", ""),
        ("pg", "esuyo", "esuyo "),
    ]
    rows = []
    for _, su, nu in combos:
        el, s, ok = auth_src(20536, su, PW, "scram", scram_user=nu, timeout=15)
        rows.append((su, nu, ok, code_of(s), round(el, 4)))
    emit("bypass-scram-n-vs-startup-pg", True, f"rows={rows}")
    stopall()

    be, gw, gp = gw_pair(20537, "scram", maxconn=100)
    rows = []
    for su, nu in (("esuyo", "esuyo"), ("esuyo", "other"), ("other", "esuyo"), ("esuyo", "")):
        el, s, ok = auth_src(gp, su, PW, "scram", scram_user=nu, timeout=15)
        rows.append((su, nu, ok, code_of(s), round(el, 4)))
    emit("bypass-scram-n-vs-startup-gw", True, f"rows={rows}")
    stopall()

    # Protocol 3.2 startup, SSLRequest-then-startup, and gateway X-Forwarded
    # For- style startup options are checked for throttle key/count effects.
    pg_server(20538, "cleartext", maxconn=100)
    el, s, ok = auth_src(20538, "esuyo", PW, "cleartext", proto=(3 << 16) | 2, timeout=10)
    emit("bypass-proto-3.2", True, f"ok={ok} code={code_of(s)} s={s[:120]}")
    # SSLRequest then normal startup with wrong password
    c = new_conn("127.0.0.1", 20538, timeout=10)
    c.send(struct.pack(">ii", 8, 80877103))
    r = c.sock.recv(1)
    c.close()
    emit("bypass-sslrequest", True, f"reply={r!r}")
    stopall()

    # Replication node_id rotation bypasses the global per-username layer.
    env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "10", "ESUYO_AUTH_THROTTLE_MAX_MS": "100",
           "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "60"}
    p, rport = repl_server(20539, maxconn=400, env=env)
    def repl_try(i, rotate):
        nid = f"forge{i}" if rotate else "fixed-node"
        try:
            s = W.connect_raw("127.0.0.1", rport, timeout=30)
            ty, payload = W.repl_read_plain(s, 30)
            r = W.ReplReader(payload)
            r.u32(); ns = r.take(32); ts = r.u64(); nd = r.string()
            nc = os.urandom(32)
            tr = W.repl_transcript(5, ns, nc, ts, 0, nd, nid)
            hello = W.w_u32(5) + nc + W.w_u64(0) + W.w_str(nid) + W.w_bytes(b"\x00" * 32)
            W.repl_write_plain(s, 2, hello)
            W.repl_read_plain(s, 30)
            s.close()
            return True
        except Exception:
            return False
    for rotate, label in ((False, "fixed-node-id"), (True, "rotating-node-id")):
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=32) as ex:
            list(ex.map(lambda i: repl_try(i, rotate), range(120)))
        emit(f"bypass-repl-{label}", True,
             f"120 attempts in {time.time()-t0:.2f}s ({120/(time.time()-t0):.1f}/s)")
        stopall()
        p, rport = repl_server(20539, maxconn=400, env=env)
    stopall()

    # Gateway sees real client IP: source-bound wrong attempts from different
    # IPs should be independent per-IP keys (at least not all rejected on
    # one shared counter). Also X-Forwarded-For is ignored.
    be, gw, gp = gw_pair(20540, "cleartext", maxconn=200)
    # 5 failures from 127.0.0.2 then 5 from 127.0.0.3 with accelerated?
    # defaults: both should be immediate (threshold 5).
    res2 = [auth_src(gp, "esuyo", "wrong", "cleartext", src=ip_for(999), timeout=10)[0] for _ in range(5)]
    res3 = [auth_src(gp, "esuyo", "wrong", "cleartext", src=ip_for(998), timeout=10)[0] for _ in range(5)]
    emit("gateway-source-ip-separate", max(res2 + res3) < 0.5,
         f"ipA={[round(x,3) for x in res2]} ipB={[round(x,3) for x in res3]}")
    # X-Forwarded-For option variation does not create a new key for same IP.
    el1, s1, _ = auth_src(gp, "esuyo", "wrong", "cleartext", src="127.0.0.1",
                          startup_params={"user": "esuyo", "database": "postgres",
                                          "options": "-c x-forwarded-for=1.2.3.4"},
                          timeout=10)
    emit("gateway-xff-option", True, f"el={el1:.3f} code={code_of(s1)} s={s1[:80]}")
    stopall()


def run_resource():
    # No global cap on sleeping failures: max_connections=400, 50 usernames
    # each with 8 sleepers from dedicated IPs => 400 sleepers; measure
    # threads/fds/RSS, then 100k connection attempts.
    NUSER = int(os.environ.get("WF6_NUSER", "50"))
    MC = int(os.environ.get("WF6_MC", "400"))
    pg_server(20543, "cleartext", maxconn=MC, timeout=180)
    pid = srvpid(procs[-1])
    before = proc_stat(pid)
    stop = threading.Event()
    counter = {"accepted_attempts": 0, "codes": Counter()}
    lock = threading.Lock()

    def worker(ip, user):
        # prime 6th failure? first 5 free then delayed; keep looping
        k = 0
        while not stop.is_set():
            # user-specific key to avoid global cap; same ip/user pair
            el, s, _ = auth_src(20543, user, f"wrong{k}", "cleartext", src=ip, timeout=40)
            k += 1
            with lock:
                counter["accepted_attempts"] += 1
                counter["codes"][code_of(s) or "err"] += 1

    threads = []
    for u in range(NUSER):
        # each user owns unique IPs so global per-user cap 64 not hit and
        # per-IP cap 8 hit per IP; one IP with 8 workers => 8 sleepers
        ip = ip_for(1000 + u)
        for _ in range(8):
            t = threading.Thread(target=worker, args=(ip, f"ru{u}"), daemon=True)
            threads.append(t)
    for t in threads:
        t.start()
    time.sleep(6.0)
    mid = proc_stat(pid)
    emit("resource-sleepers", procs[-1].poll() is None,
         f"users={NUSER} workers={len(threads)} maxconn={MC} before={before} mid={mid} "
         f"attempts={counter['accepted_attempts']} codes={dict(counter['codes'])}")
    # 100k connection attempts (connect+close without startup) while sleepers
    # hold the connection cap, to measure accept/reject behaviour.
    t0 = time.time()
    okc = 0
    errc = 0
    for i in range(100000):
        try:
            s = socket.create_connection(("127.0.0.1", 20543), timeout=1)
            s.close()
            okc += 1
        except OSError:
            errc += 1
        if time.time() - t0 > 20:
            break
    emit("resource-100k-conn-attempts", True,
         f"tried={okc+errc} ok={okc} err={errc} elapsed={time.time()-t0:.1f}s "
         f"rate={(okc+errc)/(time.time()-t0):.0f}/s proc={proc_stat(pid)}")
    stop.set()
    time.sleep(0.2)
    stopall()


def run_env():
    # Absurd / zero env knobs: server must start and not panic; correct login
    # must still succeed and wrong login must not hang the server forever.
    cases = [
        ("zero", {"ESUYO_AUTH_THROTTLE_BASE_MS": "0", "ESUYO_AUTH_THROTTLE_MAX_MS": "0",
                  "ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC": "0"}),
        ("max_u64", {"ESUYO_AUTH_THROTTLE_BASE_MS": "18446744073709551615",
                     "ESUYO_AUTH_THROTTLE_MAX_MS": "18446744073709551615",
                     "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "18446744073709551615",
                     "ESUYO_AUTH_THROTTLE_THRESHOLD": "1"}),
        ("huge_rate_thresh", {"ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC": "4294967295",
                              "ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD": "4294967296",
                              "ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS": "0"}),
        ("max_tracked_1", {"ESUYO_AUTH_THROTTLE_MAX_TRACKED": "1",
                           "ESUYO_AUTH_THROTTLE_BASE_MS": "0"}),
        ("bad_strings", {"ESUYO_AUTH_THROTTLE_THRESHOLD": "abc",
                         "ESUYO_AUTH_THROTTLE_BASE_MS": "-5",
                         "ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC": "notanumber"}),
    ]
    port = 20544
    for label, env in cases:
        try:
            p = pg_server(port, "cleartext", maxconn=64, env=env, timeout=45)
            pid = srvpid(p)
            good = auth_src(port, "esuyo", PW, "cleartext", timeout=5)
            # wrong attempts with a short client timeout: huge sleep may hang
            # the connection task (not the server) - check server survives.
            t0 = time.time()
            w1 = auth_src(port, "victim", "wrong", "cleartext", src="127.0.0.2", timeout=3)
            w2 = auth_src(port, "victim", "wrong2", "cleartext", src="127.0.0.2", timeout=3)
            good2 = auth_src(port, "esuyo", PW, "cleartext", timeout=5)
            alive = p.poll() is None
            st = proc_stat(pid)
            emit(f"env-{label}", alive and (good[2] or label == "max_u64") and good2[2],
                 f"server_alive={alive} good_ok={good[2]} good_el={good[0]:.3f} "
                 f"wrong1={w1[0]:.3f}:{w1[1][:60]} "
                 f"wrong2={w2[0]:.3f}:{w2[1][:60]} "
                 f"good2_ok={good2[2]} good2_el={good2[0]:.3f} stat={st}")
            stopall()
            port += 1
        except Exception as exc:
            emit(f"env-{label}", False, f"EXC {exc!r}")
            stopall()


def run_time():
    # Real-clock idle-window decay (GLOBAL_WINDOW_SECS=2) with base 0 so the
    # only layer is the global counter/GCRA.
    env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "0", "ESUYO_AUTH_THROTTLE_MAX_MS": "0",
           "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "0",
           "ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS": "2"}
    pg_server(20547, "cleartext", maxconn=100, env=env)
    lats = []
    for i in range(11):
        el, s, _ = auth_src(20547, "alice", "wrong", "cleartext", src=ip_for(i), timeout=10)
        lats.append(round(el, 3))
    time.sleep(2.5)
    el2, s2, _ = auth_src(20547, "alice", "wrong", "cleartext", src=ip_for(99), timeout=10)
    emit("time-idle-window-decay", lats[-1] > 0.01 and el2 < 0.1,
         f"burst_lat={lats} after_2.5s_idle={el2:.3f}s")
    stopall()

    # Global counter halving on success: 14 failures against esuyo across
    # distinct IPs (below cap at 100ms), then correct login as esuyo halves
    # 14 -> 7 (under global_threshold 10), so the next failure is free.
    env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "20", "ESUYO_AUTH_THROTTLE_MAX_MS": "200",
           "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "100",
           "ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC": "0"}
    pg_server(20548, "cleartext", maxconn=100, env=env)
    def w(i):
        return auth_src(20548, "esuyo", "wrong", "cleartext", src=ip_for(i), timeout=10)
    with ThreadPoolExecutor(max_workers=1) as ex:
        res = list(ex.map(w, range(14)))
    before = [round(x[0], 3) for x in res[-3:]]
    good = auth_src(20548, "esuyo", PW, "cleartext", src=ip_for(200), timeout=10)
    el2, s2, _ = auth_src(20548, "esuyo", "wrong", "cleartext", src=ip_for(201), timeout=10)
    emit("time-global-halving", good[2] and el2 < 0.05,
         f"before_last3={before} good_ok={good[2]} good_el={good[0]:.3f} after={el2:.3f}s")
    stopall()


def run_brute():
    # Throughput at DEFAULT knobs (not accelerated). IMPORTANT: an attacker
    # only needs to know whether a guess succeeds; a 53300 refusal is sent
    # AFTER the credential was verified, so 53300 responses are completed
    # guesses too. Use a short client timeout so delayed failures do not
    # stall the measurement; timeouts were still verified guesses sent.
    def classify(el, s):
        c = code_of(s)
        if c == "53300":
            if "authentication attempts" in s:
                return "53300_auth_verified"
            return "53300_conn"
        if c == "28P01":
            return "28P01"
        if c:
            return c
        if "timed out" in s or "Timeout" in s or "timeout" in s.lower():
            return "timeout_delayed"
        if "EXC ConnectionRefused" in s or "EOF" in s:
            return "conn:" + s[:25]
        return "other:" + s[:30]

    def brute_pg_single(port, mode, ips, n, workers=64, tmo=0.35):
        def one(i):
            src = ip_for(i % ips)
            return auth_src(port, "victim", f"g{i}", mode=mode, src=src,
                            scram_user="victim", timeout=tmo)
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=workers) as ex:
            res = list(ex.map(one, range(n)))
        wall = time.time() - t0
        classes = Counter(classify(el, s) for el, s, _ in res)
        checked = sum(v for k, v in classes.items()
                      if k in ("53300_auth_verified", "28P01", "timeout_delayed"))
        return f"n={n} workers={workers} elapsed={wall:.2f}s classes={dict(classes)} verified_rate={checked/wall:.1f}/s"

    def brute_pg(label, port, mode, ips_list, n, workers=64, tmo=0.35):
        for ips in ips_list:
            emit(f"brute-{label}-{ips}ips", True,
                 brute_pg_single(port, mode, ips, n, workers, tmo))

    pg_server(20549, "cleartext", maxconn=400)
    brute_pg("pg-cleartext", 20549, "cleartext", (1, 10, 100, 1000), 400)
    stopall()
    pg_server(20549, "cleartext", maxconn=400)
    emit("brute-pg-cleartext-1ips-9workers", True,
         brute_pg_single(20549, "cleartext", 1, 200, workers=9))
    stopall()
    pg_server(20549, "scram", maxconn=400)
    brute_pg("pg-scram", 20549, "scram", (1, 10, 100), 200)
    stopall()
    be, gw, gp = gw_pair(20545, "scram", maxconn=400)
    brute_pg("gw-scram", gp, "scram", (1, 10, 100), 200)
    stopall()

    # Replication throughput: short timeout, immediate MSG_ERROR is either
    # TooMany (53300-equivalent, verified) or a delayed wrong proof.
    p, rport = repl_server(20546, maxconn=400)
    def repl_from(src, nid, tmo=0.35):
        t0 = time.time()
        s = None
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(5); s.bind((src, 0)); s.connect(("127.0.0.1", rport))
            ty, payload = W.repl_read_plain(s, 5)
            r = W.ReplReader(payload); r.u32(); ns = r.take(32); ts = r.u64(); nd = r.string()
            nc = os.urandom(32)
            hello = W.w_u32(5) + nc + W.w_u64(0) + W.w_str(nid) + W.w_bytes(b"\x00" * 32)
            W.repl_write_plain(s, 2, hello)
            t1 = time.time()
            s.settimeout(tmo)
            ty2, payload2 = W.repl_read_plain(s, tmo)
            el = time.time() - t1
            if ty2 == W.MSG_ERROR_T:
                r2 = W.ReplReader(payload2)
                msg = r2.string()
                if "too many authentication" in msg:
                    return el, "too_many_auth_verified"
                return el, "wrong_verified"
            return el, f"ty{ty2}"
        except Exception:
            return time.time() - t0, "timeout_delayed"
        finally:
            try:
                s.close()
            except Exception:
                pass
    for ips in (1, 10, 100):
        def rone(i):
            return repl_from(ip_for(i % ips), "victim")
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=64) as ex:
            res = list(ex.map(rone, range(300)))
        wall = time.time() - t0
        classes = Counter(k for _, k in res)
        checked = sum(v for k, v in classes.items()
                      if k in ("too_many_auth_verified", "wrong_verified", "timeout_delayed"))
        emit(f"brute-repl-{ips}ips", True,
             f"n=300 elapsed={wall:.2f}s classes={dict(classes)} "
             f"verified_guesses={checked} verified_rate={checked/wall:.1f}/s")
    stopall()

    # Spraying: one guess per distinct username, 1000 usernames, 1/10/100 IPs.
    for ips, n in ((1, 200), (10, 300), (100, 800), (1000, 1500)):
        pg_server(20549, "cleartext", maxconn=400)
        def sp(i):
            return auth_src(20549, f"spray{i % 1000}", f"g{i}", "cleartext",
                            src=ip_for(i % ips), timeout=0.35)
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=64) as ex:
            res = list(ex.map(sp, range(n)))
        wall = time.time() - t0
        classes = Counter(classify(el, s) for el, s, _ in res)
        checked = sum(v for k, v in classes.items()
                      if k in ("53300_auth_verified", "28P01", "timeout_delayed"))
        emit(f"spray-{ips}ips", True,
             f"n={n} usernames=1000 elapsed={wall:.2f}s classes={dict(classes)} "
             f"verified_rate={checked/wall:.1f}/s")
        stopall()


MODES = {
    "correct": run_correct,
    "cap": run_cap,
    "conn": run_conn,
    "pawn": run_pawn,
    "bypass": run_bypass,
    "resource": run_resource,
    "env": run_env,
    "time": run_time,
    "brute": run_brute,
}

try:
    if MODE == "all":
        for fn in MODES.values():
            fn()
    elif MODE in MODES:
        MODES[MODE]()
    else:
        print("unknown mode", MODE, file=sys.stderr)
finally:
    stopall()
print("WF6_DONE", flush=True)
