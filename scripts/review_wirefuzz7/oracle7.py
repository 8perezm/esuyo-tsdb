#!/usr/bin/env python3
"""Round-7 EARLY-DISCONNECT ORACLE measurement.

An attacker sends a guess, reads for N ms looking ONLY for an immediate
success (AuthenticationOk / replication WELCOME), and disconnects at once
otherwise.  Because a correct credential is never parked, absence of an
immediate success means "wrong".  This harness measures how many wrong
guesses such an attacker can make per second, per username, on each door.

Usage:
  oracle7.py <server-bin> <gateway-bin> <scenario> [label]

Scenarios (parameters from env ORACLE_*):
  matrix    : doors x ip-counts x worker-counts at one N (default 20 ms)
  nsweep    : pg-cleartext, 1 ip, 64 workers, N sweep
  steady    : pg-cleartext, 1 ip, 64 workers, long run with 5 s rate samples
  control   : correct password latency on each door at each N (during no flood)
  proxy     : pg-cleartext via a local sleep proxy at simulated RTT

Every case is emitted as one JSON line to <RUN>/oracle7.jsonl and stdout.
Servers are loopback only, started under `timeout`, killed by process group.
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

NB, GW, SCEN = sys.argv[1], sys.argv[2], sys.argv[3]
LABEL = sys.argv[4] if len(sys.argv) > 4 else SCEN
RUN = os.environ.get("WF7_RUN", os.path.expanduser("~/bench/wf7probe"))
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "oracle7.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []


def emit(case, detail, ok=True):
    row = {"scenario": LABEL, "case": case, "ok": bool(ok), "detail": str(detail)[:5000]}
    with open(OUT, "a") as fh:
        fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row


def envint(name, default):
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def envlist(name, default):
    return [x.strip() for x in os.environ.get(name, default).split(",") if x.strip()]


def waitp(port, secs=20, host="127.0.0.1"):
    for _ in range(int(secs * 10)):
        try:
            s = socket.create_connection((host, port), timeout=0.4)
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
    time.sleep(0.15)


def srvpid(wrapper):
    try:
        for line in open(f"/proc/{wrapper.pid}/task/{wrapper.pid}/children"):
            for tok in line.split():
                try:
                    cmd = open(f"/proc/{tok}/cmdline", "rb").read()
                except Exception:
                    continue
                if b"esuyo" in cmd:
                    return int(tok)
    except Exception:
        pass
    return wrapper.pid


def proc_stat(pid):
    out = {"rss_kb": -1, "threads": -1, "fds": -1}
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                out["rss_kb"] = int(line.split()[1])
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
    """Deterministic distinct loopback source addresses (up to ~32000)."""
    v = i + 1
    a = 1 + (v // 65536) % 200
    b = (v // 256) % 256
    c = v % 256
    if b == 0:
        b = 1
    if c == 0:
        c = 1
    return f"127.{a}.{b}.{c}"


def new_conn(src, port, timeout=2.0, host="127.0.0.1"):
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


def auth_type(body):
    if len(body) < 4:
        return -1
    return struct.unpack(">i", body[:4])[0]


# ---- door-specific one-attempt functions. Return (elapsed, class, success).

def pg_guess(port, mode, user, password, src, n_ms, host="127.0.0.1", proxy=None):
    """Send one PG guess; read for n_ms; classify success vs wrong."""
    t0 = time.time()
    s = None
    try:
        if proxy:
            s = proxy.connect(src)
            s.settimeout(2.0)
            c = W.PgConn.__new__(W.PgConn)
            c.sock = s
            c.backend_pid = None
            c.backend_secret = None
            c.buf = b""
        else:
            c = new_conn(src, port, timeout=2.0, host=host)
        c.send(W.startup_packet({"user": user, "database": "postgres"}))
        first = c.read_msg(2.0)
        if first is None:
            return time.time() - t0, "eof-startup", False
        if first[0] == "E":
            return time.time() - t0, "error-startup", False
        if first[0] != "R":
            return time.time() - t0, f"unexpected-{first[0]}", False
        at = auth_type(first[1])
        if mode == "cleartext":
            if at != 3:
                return time.time() - t0, f"authtype-{at}", False
            c.send(W.frame("p", W.cstr(password)))
        elif mode == "scram":
            if at != 10:
                return time.time() - t0, f"authtype-{at}", False
            nonce = base64.b64encode(os.urandom(18)).decode()
            bare = f"n={user},r={nonce}"
            initial = f"n,,{bare}".encode()
            payload = W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(initial)) + initial
            c.send(W.frame("p", payload))
            cont = c.read_msg(2.0)
            if cont is None or cont[0] != "R" or auth_type(cont[1]) != 11:
                return time.time() - t0, "scram-server-first-fail", False
            final, _ = W.scram_final(password, bare, cont[1][4:], nonce)
            c.send(W.frame("p", final))
        else:
            return time.time() - t0, "bad-mode", False
        # Early-disconnect read window: look ONLY for AuthenticationOk (R/0).
        deadline = time.time() + n_ms / 1000.0
        cls = "wrong-no-success"
        ok = False
        while time.time() < deadline:
            left = max(0.001, deadline - time.time())
            try:
                m = c.read_msg(left)
            except (socket.timeout, TimeoutError):
                cls = "timeout"
                break
            except Exception:
                cls = "exc-read"
                break
            if m is None:
                cls = "eof"
                break
            if m[0] == "R" and auth_type(m[1]) == 0:
                ok = True
                cls = "ok"
                break
            if m[0] == "E":
                cls = "error-immediate"
                break
            if m[0] == "Z":
                break
        c.close()
        return time.time() - t0, cls, ok
    except Exception as exc:
        try:
            if s:
                s.close()
        except Exception:
            pass
        return time.time() - t0, f"exc-{type(exc).__name__}", False


def repl_guess(port, src, n_ms, wrong=True, secret=SECRET.encode()):
    """One replication HELLO; read n_ms for WELCOME. wrong=False uses real secret."""
    t0 = time.time()
    s = None
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(3)
        s.bind((src, 0))
        s.connect(("127.0.0.1", port))
        ty, payload = W.repl_read_plain(s, 3)
        r = W.ReplReader(payload)
        r.u32(); ns = r.take(32); ts = r.u64(); nd = r.string()
        nc = os.urandom(32)
        nid = "oracle-peer"
        transcript = W.repl_transcript(5, ns, nc, ts, 0, nd, nid)
        if wrong:
            proof = b"\x00" * 32
        else:
            proof = hmac_mod.new(secret, W.REPL_LABEL_CLIENT_PROOF + transcript,
                                 hashlib.sha256).digest()
        hello = W.w_u32(5) + nc + W.w_u64(0) + W.w_str(nid) + W.w_bytes(proof)
        W.repl_write_plain(s, W.MSG_HELLO, hello)
        deadline = time.time() + n_ms / 1000.0
        cls = "wrong-no-success"
        ok = False
        s.settimeout(3)
        while time.time() < deadline:
            left = max(0.001, deadline - time.time())
            try:
                ty2, payload2 = W.repl_read_plain(s, left)
            except Exception:
                cls = "timeout"
                break
            if ty2 == W.MSG_WELCOME:
                ok = True
                cls = "ok"
                break
            if ty2 == W.MSG_ERROR_T:
                cls = "error-immediate"
                break
            cls = f"ty{ty2}"
            break
        s.close()
        return time.time() - t0, cls, ok
    except Exception as exc:
        try:
            if s:
                s.close()
        except Exception:
            pass
        return time.time() - t0, f"exc-{type(exc).__name__}", False


# ---- servers

def pg_server(port, auth="cleartext", maxconn=400, env=None, timeout=900):
    argv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", auth, "--max-connections", str(maxconn), "--repl-listen", "off"]
    if auth != "trust":
        argv += ["--password-file", pwfile()]
    p = start(argv, f"pg{port}", timeout=timeout, env=env)
    if not waitp(port):
        raise RuntimeError(f"pg server {port} not up")
    return p


def gw_pair(base, auth="scram", maxconn=200, timeout=900):
    bp, rp, gp = base, base + 1, base + 2
    sf = secretfile()
    sargv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{bp}", "--auth", "trust",
             "--role", "leader", "--repl-listen", f"127.0.0.1:{rp}",
             "--cluster-secret-file", sf, "--max-connections", str(max(maxconn, 200))]
    be = start(sargv, f"gwbe{base}", timeout=timeout)
    gargv = [GW, "--listen", f"127.0.0.1:{gp}", "--node", f"127.0.0.1:{bp}@127.0.0.1:{rp}",
             "--auth", auth, "--password-file", pwfile(), "--backend-auth", "trust",
             "--cluster-secret-file", sf, "--max-connections", str(maxconn)]
    gw = start(gargv, f"gw{base}", timeout=timeout)
    if not (waitp(rp) and waitp(gp)):
        raise RuntimeError(f"gateway {gp} not up")
    return be, gw, gp


def repl_server(port, maxconn=200, timeout=900):
    sf = secretfile()
    argv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", "trust", "--role", "leader", "--repl-listen", f"127.0.0.1:{port+1}",
            "--cluster-secret-file", sf, "--max-connections", str(maxconn)]
    p = start(argv, f"repl{port}", timeout=timeout)
    if not waitp(port + 1):
        raise RuntimeError(f"repl {port+1} not up")
    return p, port + 1


# ---- measurement core

def measure(label, fn, n_ips, workers, n_ms, duration, max_attempts, control=False):
    """Run a burst of wrong guesses with early disconnect; report rate."""
    stop = threading.Event()
    count = [0]
    classes = Counter()
    lock = threading.Lock()
    samples = []
    password = PW if control else "definitely-wrong-password"

    def worker(wid):
        i = 0
        while not stop.is_set() and count[0] < max_attempts:
            src = ip_for((wid * 7919 + i) % n_ips)
            el, cls, ok = fn(src, n_ms, password)
            with lock:
                count[0] += 1
                classes[cls] += 1
            i += 1

    t0 = time.time()
    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(workers)]
    for t in ths:
        t.start()
    # periodic samples
    nexts = 5.0
    while time.time() - t0 < duration and count[0] < max_attempts:
        time.sleep(0.2)
        el = time.time() - t0
        if el >= nexts:
            samples.append(round(count[0] / el, 1))
            nexts += 5.0
    stop.set()
    for t in ths:
        t.join(timeout=4)
    wall = time.time() - t0
    rate = count[0] / wall if wall else 0
    detail = (f"ips={n_ips} workers={workers} N_ms={n_ms} attempts={count[0]} "
              f"wall={wall:.2f}s rate={rate:.1f}/s classes={dict(classes)} "
              f"samples_per_5s={samples}")
    emit(label, detail)
    return rate


DOORS = {
    "pgclear": lambda: ("pg", "cleartext"),
    "pgscram": lambda: ("pg", "scram"),
    "gwscram": lambda: ("gw", "scram"),
    "repl": lambda: ("repl", None),
}


def run_matrix():
    doors = envlist("ORACLE_DOORS", "pgclear,pgscram,gwscram,repl")
    ips_list = [int(x) for x in envlist("ORACLE_IPS", "1,10,100,1000")]
    workers_list = [int(x) for x in envlist("ORACLE_WORKERS", "8,64,512")]
    n_ms = envint("ORACLE_N", 20)
    duration = float(os.environ.get("ORACLE_DURATION", "2.0"))
    maxa = envint("ORACLE_MAX", 6000)
    def start_door(door, port):
        stopall()
        if door == "pgclear":
            pg_server(port, "cleartext")
            return (lambda src, n, pw: pg_guess(port, "cleartext", "victim", pw, src, n)), srvpid(procs[-1])
        if door == "pgscram":
            pg_server(port, "scram")
            return (lambda src, n, pw: pg_guess(port, "scram", "victim", pw, src, n)), srvpid(procs[-1])
        if door == "gwscram":
            be, gw, gp = gw_pair(port, "scram")
            return (lambda src, n, pw: pg_guess(gp, "scram", "victim", pw, src, n)), srvpid(gw)
        if door == "repl":
            p, rport = repl_server(port)
            return (lambda src, n, pw: repl_guess(rport, src, n)), srvpid(procs[-1])
        return None, None

    for door in doors:
        port = 20850 + DOORS_KEYS.index(door) * 5
        try:
            for w in workers_list:
                for ips in ips_list:
                    # Fresh throttle state per case so the variable is isolated.
                    mk, pid = start_door(door, port)
                    if mk is None:
                        continue
                    measure(f"oracle-{door}-{ips}ips-{w}w", mk, ips, w, n_ms,
                            duration, maxa)
                    emit(f"oracle-{door}-{ips}ips-{w}w-proc", proc_stat(pid))
        except Exception as exc:
            emit(f"oracle-{door}-ERR", repr(exc), ok=False)
        finally:
            stopall()


DOORS_KEYS = ["pgclear", "pgscram", "gwscram", "repl"]


class SleepProxy:
    """Minimal loopback TCP proxy that sleeps delay_ms/2 per direction.

    Used because `tc netem` needs root (unavailable here); it simulates RTT
    without changing any system setting.  The server sees the proxy's source
    address, so this scenario intentionally varies only concurrency/RTT.
    """

    def __init__(self, lport, tport, delay_ms):
        try:
            import resource
            resource.setrlimit(resource.RLIMIT_NOFILE, (65536, 65536))
        except Exception:
            pass
        self.tport = tport
        self.half = max(0.0, delay_ms / 2000.0)
        self.running = True
        self.ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.ls.bind(("127.0.0.1", lport))
        self.ls.listen(2048)
        self.ls.settimeout(0.5)
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while self.running:
            try:
                c, _ = self.ls.accept()
            except socket.timeout:
                continue
            except OSError:
                time.sleep(0.01)
                continue
            try:
                s = socket.create_connection(("127.0.0.1", self.tport), timeout=3)
            except OSError:
                c.close()
                continue
            threading.Thread(target=self._pipe, args=(c, s), daemon=True).start()
            threading.Thread(target=self._pipe, args=(s, c), daemon=True).start()

    def _pipe(self, a, b):
        while self.running:
            try:
                data = a.recv(65536)
            except OSError:
                break
            if not data:
                break
            if self.half:
                time.sleep(self.half)
            try:
                b.sendall(data)
            except OSError:
                break
        try:
            a.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def connect(self, src=None):
        s = socket.create_connection(("127.0.0.1", self.ls.getsockname()[1]), timeout=3)
        s.settimeout(3)
        return s

    def close(self):
        self.running = False
        try:
            self.ls.close()
        except OSError:
            pass


def run_proxy():
    port = 20876
    pg_server(port, "cleartext")
    px = SleepProxy(20887, port, 1)
    for rtt in envlist("ORACLE_RTT_MS", "1,10,50"):
        px.half = max(0.0, int(rtt) / 2000.0)
        mk = lambda src, n, pw, _px=px: pg_guess(0, "cleartext", "victim", pw, src, n,
                                                 proxy=_px)
        measure(f"proxy-rtt{rtt}ms-1ips-64w", mk, 1, 64, envint("ORACLE_N", 20),
                float(os.environ.get("ORACLE_DURATION", "3.0")), 4000)
        # Correct-password control through the same proxy (oracle still works).
        el, cls, ok = pg_guess(0, "cleartext", "esuyo", PW, "127.0.0.2",
                              envint("ORACLE_N", 20), proxy=px)
        emit(f"proxy-rtt{rtt}ms-control", f"correct_el={el:.4f}s class={cls} success={ok}")
    px.close()
    stopall()


def run_nsweep():
    port = 20870
    pg_server(port, "cleartext")
    mk = lambda src, n, pw: pg_guess(port, "cleartext", "victim", pw, src, n)
    pid = srvpid(procs[-1])
    for n in envlist("ORACLE_NLIST", "1,3,5,10,20,50,100,350"):
        stopall()
        pg_server(port, "cleartext")
        mk = lambda src, n, pw: pg_guess(port, "cleartext", "victim", pw, src, n)
        measure(f"nsweep-N{n}-1ips-64w", mk, 1, 64, int(n), 2.0, 6000)
    emit("nsweep-proc", proc_stat(pid))
    stopall()


def run_steady():
    port = 20872
    pg_server(port, "cleartext")
    mk = lambda src, n, pw: pg_guess(port, "cleartext", "victim", pw, src, n)
    pid = srvpid(procs[-1])
    duration = float(os.environ.get("ORACLE_STEADY_SEC", "45"))
    measure(f"steady-1ips-64w-N{envint('ORACLE_N',20)}", mk, 1, 64,
            envint("ORACLE_N", 20), duration, 100000)
    emit("steady-proc", proc_stat(pid))
    stopall()


def run_control():
    """Correct password / real secret must succeed immediately (the oracle)."""
    n_ms = envint("ORACLE_N", 20)
    for door in DOORS_KEYS:
        stopall()
        try:
            port = 20874 + DOORS_KEYS.index(door) * 4
            if door in ("pgclear", "pgscram"):
                mode = "cleartext" if door == "pgclear" else "scram"
                pg_server(port, mode)
                el, cls, ok = pg_guess(port, mode, "esuyo", PW, "127.0.0.2", n_ms)
            elif door == "gwscram":
                be, gw, gp = gw_pair(port, "scram")
                el, cls, ok = pg_guess(gp, "scram", "esuyo", PW, "127.0.0.2", n_ms)
            else:
                p, rport = repl_server(port)
                el, cls, ok = repl_guess(rport, "127.0.0.2", n_ms, wrong=False)
            emit(f"control-{door}", f"correct_el={el:.4f}s class={cls} success={ok} "
                 f"(N={n_ms}ms; an attacker reads ONLY for a success in this window)")
        except Exception as exc:
            emit(f"control-{door}-ERR", repr(exc), ok=False)
        finally:
            stopall()


SCENARIOS = {
    "matrix": run_matrix,
    "nsweep": run_nsweep,
    "steady": run_steady,
    "control": run_control,
    "proxy": run_proxy,
}

try:
    if SCEN in SCENARIOS:
        SCENARIOS[SCEN]()
    else:
        print("unknown scenario", SCEN, file=sys.stderr)
finally:
    stopall()
print("ORACLE7_DONE", flush=True)
