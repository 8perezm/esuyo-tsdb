#!/usr/bin/env python3
"""Round-5 independent probes: throttle security, VALUES memory, reset.

Usage: wf5_probe.py <new-bin> <new-gw> <mode> [extra-bin ...]
Modes: correct brute enum mem held reset vals all
All servers are loopback, ports 20100-20149, self-started with an explicit
timeout and killed only by their own process group.
"""
import json
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_wirefuzz"))
import wirefuzz as W

NB, GW = sys.argv[1], sys.argv[2]
MODE = os.environ.get("WF5_MODE", sys.argv[3] if len(sys.argv) > 3 else "all")
EXTRA = sys.argv[4:]
RUN = os.environ.get("WF5_RUN", "/dev/shm/wf5probe")
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "probe.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []


def emit(case, ok, detail=""):
    row = {"case": case, "ok": bool(ok), "detail": str(detail)[:3000]}
    with open(OUT, "a") as fh:
        fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row


def waitp(port, secs=20):
    for _ in range(int(secs * 5)):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1)
            s.close()
            return True
        except OSError:
            time.sleep(0.2)
    return False


def start(argv, name, timeout=900):
    log = open(os.path.join(RUN, name + ".log"), "wb")
    p = subprocess.Popen(["timeout", str(timeout)] + argv, stdout=log, stderr=log,
                         start_new_session=True)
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
    time.sleep(0.25)


def pwfile(tag):
    f = os.path.join(RUN, "pw-" + tag)
    open(f, "w").write(PW + "\n")
    return f


def secretfile():
    f = os.path.join(RUN, "cluster.secret")
    open(f, "w").write(SECRET)
    return f


def srvpid(wrapper):
    """PID of the esuyo child of a `timeout` wrapper process."""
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


def rss(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except Exception:
        pass
    return -1


def peak(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except Exception:
        pass
    return -1


def threads(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("Threads:"):
                return int(line.split()[1])
    except Exception:
        pass
    return -1


def q(port, sql, timeout=180, user="esuyo"):
    c = W.pg_connect("127.0.0.1", port, user=user, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs]


def pg_server(port, auth="cleartext", extra=None, maxconn=700, env=None):
    argv = [NB, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", auth, "--max-connections", str(maxconn), "--repl-listen", "off"]
    if auth != "trust":
        argv += ["--password-file", pwfile(f"pg{port}")]
    if extra:
        argv += extra
    e = dict(os.environ)
    if env:
        e.update(env)
    # env is applied by the caller via WF5_* + start wrapper below.
    return start(argv, f"wf5-pg{port}")


def _conn_from(src, dest, port, timeout):
    """PgConn whose socket is bound to `src`, so the server sees that IP."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.bind((src, 0))
    s.connect((dest, port))
    c = W.PgConn.__new__(W.PgConn)
    c.sock = s
    c.backend_pid = None
    c.backend_secret = None
    c.buf = b""
    return c


def auth_one(host, port, user, password, mode="cleartext", timeout=90, src=None):
    t0 = time.time()
    try:
        if src is None:
            el, summary, ok = W.auth_attempt(host, port, user, password, mode, timeout=timeout)
            return el, summary, ok
        # Source-bound cleartext/md5 exchange (SCRAM source binding is not
        # needed here: brute-force probes use cleartext, correct-login probes
        # use the default source for the SCRAM doors).
        c = _conn_from(src, host, port, timeout)
        c.send(W.startup_packet({"user": user, "database": "postgres"}))
        first = c.read_msg(timeout)
        if not first or first[0] != "R":
            summary = W.err_summary([first]) if first else "EOF"
            c.close()
            return time.time() - t0, summary, False
        (atype,) = struct.unpack(">i", first[1][:4])
        if mode == "cleartext" and atype == 3:
            c.send(W.frame("p", W.cstr(password)))
        elif mode == "md5" and atype == 5:
            import hashlib
            salt = first[1][4:8]
            stage = hashlib.md5((password + user).encode()).hexdigest()
            resp = "md5" + hashlib.md5(stage.encode() + salt).hexdigest()
            c.send(W.frame("p", W.cstr(resp)))
        else:
            c.close()
            return time.time() - t0, f"mode {mode} vs type {atype}", False
        msgs = c.read_until_ready(timeout)
        summary = W.err_summary(msgs)
        ok = W._is_authed(msgs)
        c.close()
        return time.time() - t0, summary, ok
    except Exception as exc:
        return time.time() - t0, f"EXC {exc!r}", False


def code_of(summary):
    m = re.search(r"C=(\d{5})", summary)
    return m.group(1) if m else ""


# -------------------------------------------------------------- correct login
def run_correct():
    for n, stagger in ((40, 4), (400, 10), (4000, 8)):
        pg_server(20100, "cleartext", maxconn=2000)
        waitp(20100)

        def wrong(i):
            time.sleep(i * stagger / n)
            return auth_one("127.0.0.1", 20100, "esuyo", "definitely-wrong", "cleartext", 30)

        def wrong_other_user(i):
            time.sleep(i * stagger / n)
            return auth_one("127.0.0.1", 20100, "victim-" + str(i % 7), "wrong", "cleartext", 30)

        def wrong_other_ip(i):
            time.sleep(i * stagger / n)
            ip = "127.0.0.%d" % (2 + i % 5)
            return auth_one("127.0.0.1", 20100, "esuyo", "wrong", "cleartext", 30, src=ip)

        def legit(i, ip="127.0.0.1"):
            time.sleep(i * 0.5)
            return auth_one("127.0.0.1", 20100, "esuyo", PW, "cleartext", 90,
                            src=None if ip == "127.0.0.1" else ip)

        with ThreadPoolExecutor(max_workers=min(n, 256)) as ex:
            waves = [ex.submit(wrong, i) for i in range(n)]
            if n <= 400:
                waves += [ex.submit(wrong_other_user, i) for i in range(n // 4)]
                waves += [ex.submit(wrong_other_ip, i) for i in range(n // 4)]
            time.sleep(min(stagger / 2, 3))
            lgs = [ex.submit(legit, i).result() for i in range(3)]
            oth = [ex.submit(legit, i, "127.0.0.2").result() for i in range(2)]
            from concurrent.futures import wait as cfwait
            cfwait(waves, timeout=25)
            att = [f.result() if f.done() else (0, "PENDING", False) for f in waves]
        worst = max(x[0] for x in lgs + oth)
        okay = all(x[2] for x in lgs + oth)
        codes = {}
        for el, s, _ in att:
            c = code_of(s)
            codes[c] = codes.get(c, 0) + 1
        emit(f"correct-pg-cleartext-{n}", okay and worst < 1.0,
             f"legit_worst={worst:.3f}s all_ok={okay} "
             f"legit_details={[ (round(x[0],3), x[1][:90]) for x in lgs ]} "
             f"other_ip={[(round(x[0],3), x[2]) for x in oth]} "
             f"attack_codes={codes} N={n}")
        stopall()

    # Same shape on the SCRAM PG door (multi-round) - only 40/400.
    for n, stagger in ((40, 4), (400, 20)):
        pg_server(20101, "scram", maxconn=1200)
        waitp(20101)

        def wrong(i):
            time.sleep(i * stagger / n)
            return auth_one("127.0.0.1", 20101, "esuyo", "wrong", "scram", 40)

        def legit(i):
            time.sleep(i * 0.5)
            return auth_one("127.0.0.1", 20101, "esuyo", PW, "scram", 90)

        with ThreadPoolExecutor(max_workers=48) as ex:
            fs = [ex.submit(wrong, i) for i in range(n)]
            time.sleep(2)
            lgs = [ex.submit(legit, i).result() for i in range(3)]
            att = [f.result() for f in fs]
        codes = {}
        for el, s, _ in att:
            c = code_of(s)
            codes[c] = codes.get(c, 0) + 1
        emit(f"correct-pg-scram-{n}", all(x[2] for x in lgs) and max(x[0] for x in lgs) < 1.0,
             f"legit={[round(x[0],3) for x in lgs]} all_ok={all(x[2] for x in lgs)} "
             f"attack_codes={codes}")
        stopall()

    # Gateway door (SCRAM) with the configured right password.
    sf = secretfile()
    for n, stagger in ((40, 4), (400, 10), (4000, 8)):
        start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:20102", "--auth", "trust",
               "--role", "leader", "--repl-listen", "127.0.0.1:20103",
               "--cluster-secret-file", sf, "--max-connections", "2000"], "wf5-gwbe")
        waitp(20103)
        start([GW, "--listen", "127.0.0.1:20104", "--node", "127.0.0.1:20102@127.0.0.1:20103",
               "--auth", "scram", "--password-file", pwfile("gw5"),
               "--backend-auth", "trust", "--cluster-secret-file", sf,
               "--max-connections", "2000"], "wf5-gw")
        waitp(20104)

        def wrong(i):
            time.sleep(i * stagger / n)
            return auth_one("127.0.0.1", 20104, "esuyo", "wrong", "scram", 40)

        def legit(i):
            time.sleep(i * 0.5)
            return auth_one("127.0.0.1", 20104, "esuyo", PW, "scram", 90)

        with ThreadPoolExecutor(max_workers=min(n, 256)) as ex:
            fs = [ex.submit(wrong, i) for i in range(n)]
            time.sleep(2)
            lgs = [ex.submit(legit, i).result() for i in range(3)]
            from concurrent.futures import wait as cfwait
            cfwait(fs, timeout=25)
            att = [f.result() if f.done() else (0, "PENDING", False) for f in fs]
        codes = {}
        for el, s, _ in att:
            c = code_of(s)
            codes[c] = codes.get(c, 0) + 1
        emit(f"correct-gw-scram-{n}", all(x[2] for x in lgs) and max(x[0] for x in lgs) < 1.0,
             f"legit={[(round(x[0],3), x[1][:90]) for x in lgs]} all_ok={all(x[2] for x in lgs)} "
             f"attack_codes={codes}")
        stopall()

    # Replication: wrong HMAC burst, then a correct-secret handshake.
    sf = secretfile()
    for n, stagger in ((40, 4), (400, 20)):
        start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:20105", "--auth", "trust",
               "--role", "leader", "--repl-listen", "127.0.0.1:20106",
               "--cluster-secret-file", sf, "--max-connections", "1200"], "wf5-repl")
        waitp(20106)

        def wrong(i):
            time.sleep(i * stagger / n)
            t0 = time.time()
            try:
                s = W.connect_raw("127.0.0.1", 20106, timeout=40)
                ty, payload = W.repl_read_plain(s, 40)
                r = W.ReplReader(payload)
                _ = r.u32()
                ns = r.take(32)
                ts = r.u64()
                nd = r.string()
                nc = os.urandom(32)
                tr = W.repl_transcript(5, ns, nc, ts, 0, nd, "forged-" + str(i))
                hello = (W.w_u32(5) + nc + W.w_u64(0) + W.w_str("forged-" + str(i))
                         + W.w_bytes(b"\x00" * 32))
                W.repl_write_plain(s, 2, hello)
                W.repl_read_plain(s, 40)
                s.close()
                return time.time() - t0, "refused", False
            except Exception as exc:
                return time.time() - t0, f"EXC {type(exc).__name__}", False

        def legit():
            t0 = time.time()
            try:
                W.repl_handshake("127.0.0.1", 20106, secret=SECRET.encode())
                return time.time() - t0, "ok", True
            except Exception as exc:
                return time.time() - t0, f"EXC {type(exc).__name__}", False

        with ThreadPoolExecutor(max_workers=32) as ex:
            fs = [ex.submit(wrong, i) for i in range(n)]
            time.sleep(2)
            lgs = [ex.submit(legit).result() for _ in range(3)]
            att = [f.result() for f in fs]
        emit(f"correct-repl-{n}", all(x[2] for x in lgs) and max(x[0] for x in lgs) < 1.0,
             f"legit={[round(x[0],3) for x in lgs]} all_ok={all(x[2] for x in lgs)} "
             f"wrong_refused={sum(1 for _,_,o in att if not o)}/{n}")
        stopall()


# -------------------------------------------------------------- brute force
def brute_one(binary, label, ports, ips, attempts=120, accel=True):
    port = ports[0]
    env = {}
    if accel:
        # accelerate the backoff so a quantitative throughput can be
        # measured in seconds; the shape (0x5, doubling, caps, per-IP key)
        # is unchanged, only the time unit is smaller.
        env = {"ESUYO_AUTH_THROTTLE_BASE_MS": "10",
               "ESUYO_AUTH_THROTTLE_MAX_MS": "100",
               "ESUYO_AUTH_THROTTLE_USER_MAX_MS": "60"}
    old = dict(os.environ)
    try:
        for k, v in env.items():
            os.environ[k] = v
        p = start([binary, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
                   "--auth", "cleartext", "--password-file", pwfile("brute" + label),
                   "--max-connections", "400", "--repl-listen", "off"],
                  f"wf5-brute-{label}", timeout=600)
        waitp(port)

        def attempt(i):
            src = "127.0.0.%d" % (2 + i % ips)
            return auth_one("127.0.0.1", port, "victim", "guess-%d" % i, "cleartext", 30, src=src)

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=32) as ex:
            res = list(ex.map(attempt, range(attempts)))
        wall = time.time() - t0
        codes = {}
        for el, s, _ in res:
            c = code_of(s)
            codes[c] = codes.get(c, 0) + 1
        normal = sum(v for k, v in codes.items() if k not in ("53300", ""))
        emit(f"brute-{label}-{ips}-ips", True,
             f"elapsed={wall:.3f}s normal_28P01={normal} refused_53300={codes.get('53300',0)} "
             f"codes={codes} guesses_per_s={normal/wall:.1f} attempts={attempts}")
        stopall()
    finally:
        os.environ.clear()
        os.environ.update(old)


def run_brute(bins):
    # bins: list of "label=path" from argv[3:]
    for spec in bins:
        if "=" not in spec:
            continue
        label, path = spec.split("=", 1)
        for ips in (1, 10, 100):
            brute_one(path, label, [20110], ips)


# -------------------------------------------------------------- enumeration
def enum_one(port, user, password, mode, label):
    el, summary, ok = auth_one("127.0.0.1", port, user, password, mode, 40)
    emit(f"enum-{label}-{user}-{('right' if password==PW else 'wrong')}",
         True, f"t={el:.4f}s ok={ok} summary={summary[:250]}")


def run_enum():
    pg_server(20120, "scram", maxconn=200)
    waitp(20120)
    for u in ("esuyo", "no-such-user-xyz"):
        for pw in ("wrong", PW):
            enum_one(20120, u, pw, "scram", "pg-scram")
    stopall()

    pg_server(20121, "cleartext", maxconn=200)
    waitp(20121)
    for u in ("esuyo", "no-such-user-xyz"):
        for pw in ("wrong", PW):
            enum_one(20121, u, pw, "cleartext", "pg-cleartext")
    stopall()

    sf = secretfile()
    start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:20122", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:20123",
           "--cluster-secret-file", sf, "--max-connections", "200"], "wf5-enumbe")
    waitp(20123)
    start([GW, "--listen", "127.0.0.1:20124", "--node", "127.0.0.1:20122@127.0.0.1:20123",
           "--auth", "scram", "--password-file", pwfile("enumgw"), "--backend-auth", "trust",
           "--cluster-secret-file", sf, "--max-connections", "200"], "wf5-enumgw")
    waitp(20124)
    for u in ("esuyo", "no-such-user-xyz"):
        for pw in ("wrong", PW):
            enum_one(20124, u, pw, "scram", "gw-scram")
    stopall()

    start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:20125", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:20126",
           "--cluster-secret-file", sf, "--max-connections", "200"], "wf5-enumrepl")
    waitp(20126)
    for who, proof in (("bad-node", b"\x00" * 32), ("esuyo", None)):
        t0 = time.time()
        try:
            s, _, _, _ = W.repl_handshake("127.0.0.1", 20126,
                                          secret=SECRET.encode() if proof is None else None,
                                          proof_override=proof, node_id=who)
            s.close()
            detail = f"t={time.time()-t0:.4f}s accepted"
        except Exception as exc:
            detail = f"t={time.time()-t0:.4f}s {type(exc).__name__}: {str(exc)[:150]}"
        emit(f"enum-repl-{who}-{'right' if proof is None else 'wrong'}", True, detail)
    stopall()


# -------------------------------------------------------------- memory/locks
def run_mem():
    # 100k distinct (IP,user) keys with base delay 0 (no sleeping tasks),
    # so the map itself is the thing being measured.
    old = dict(os.environ)
    try:
        os.environ["ESUYO_AUTH_THROTTLE_BASE_MS"] = "0"
        os.environ["ESUYO_AUTH_THROTTLE_MAX_MS"] = "0"
        pg_server(20130, "cleartext", maxconn=64)
        waitp(20130)
        p = procs[-1]
        before = rss(srvpid(p))

        def hit(i):
            ip = "127.%d.%d.%d" % (1 + (i >> 16) & 255, (i >> 8) & 255, i & 255)
            return auth_one("127.0.0.1", 20130, "user" + str(i), "wrong", "cleartext", 20, src=ip)

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=32) as ex:
            list(ex.map(hit, range(100000)))
        emit("mem-100k-keys", p.poll() is None,
             f"elapsed={time.time()-t0:.1f}s rss={before}->{rss(srvpid(p))}kB peak={peak(srvpid(p))}kB "
             f"alive={p.poll() is None}")
        stopall()
    finally:
        os.environ.clear()
        os.environ.update(old)

    # 1 MB usernames: startup packet with a huge user value.
    pg_server(20131, "cleartext", maxconn=64)
    waitp(20131)
    p = procs[-1]
    before = rss(srvpid(p))
    t0 = time.time()
    try:
        for i in range(40):
            ip = "127.0.0.%d" % (2 + i)
            big = "u" * (1024 * 1024)
            el, summary, ok = auth_one("127.0.0.1", 20131, big, "wrong", "cleartext", 30, src=ip)
        emit("mem-1mb-usernames", p.poll() is None,
             f"n=40 t={time.time()-t0:.1f}s rss={before}->{rss(srvpid(p))}kB peak={peak(srvpid(p))}kB "
             f"last={summary[:120]}")
    except Exception as exc:
        emit("mem-1mb-usernames", p.poll() is None, f"EXC {exc!r} peak={peak(srvpid(p))}kB")
    stopall()

    # 10k parallel failures from 10 IPs (1k each) against one user, base 0 to
    # isolate mutex contention from sleeps.
    old = dict(os.environ)
    try:
        os.environ["ESUYO_AUTH_THROTTLE_BASE_MS"] = "0"
        os.environ["ESUYO_AUTH_THROTTLE_MAX_MS"] = "0"
        pg_server(20132, "cleartext", maxconn=600)
        waitp(20132)
        p = procs[-1]

        def hit(i):
            ip = "127.0.0.%d" % (2 + i % 10)
            return auth_one("127.0.0.1", 20132, "contended", "wrong", "cleartext", 30, src=ip)

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=100) as ex:
            res = list(ex.map(hit, range(10000)))
        emit("mem-10k-parallel-failures", p.poll() is None,
             f"elapsed={time.time()-t0:.1f}s codes_28P01={sum(1 for _,s,_ in res if '28P01' in s)} "
             f"rss={rss(srvpid(p))}kB peak={peak(srvpid(p))}kB threads={threads(srvpid(p))}")
        stopall()
    finally:
        os.environ.clear()
        os.environ.update(old)


# -------------------------------------------------------------- held sockets
def run_held():
    # 8 delayed failures per IP x 5 IPs. Defaults (threshold 5, base 1s,
    # max 30s) => permits sleep 1..30s. Check held tasks/threads and that a
    # sleeping socket survives past the 30 s frame deadline.
    pg_server(20140, "cleartext", maxconn=256)
    waitp(20140)
    p = procs[-1]
    t0 = time.time()

    def fail(i):
        ip = "127.0.0.%d" % (2 + i // 8)
        return auth_one("127.0.0.1", 20140, "held-user", "wrong", "cleartext", 60, src=ip)

    with ThreadPoolExecutor(max_workers=40) as ex:
        fs = [ex.submit(fail, i) for i in range(40)]
        time.sleep(3)
        mid = (threads(srvpid(p)), rss(srvpid(p)))
        time.sleep(35)
        after = (threads(srvpid(p)), rss(srvpid(p)))
        res = [f.result(timeout=60) for f in fs]
    emit("held-8x5-sleepers", p.poll() is None,
         f"threads_mid={mid[0]} threads_after={after[0]} rss_mid={mid[1]} rss_after={after[1]}kB "
         f"elapsed={time.time()-t0:.1f}s answered={sum(1 for _,s,_ in res if '28P01' in s)}/40 "
         f"codes_53300={sum(1 for _,s,_ in res if '53300' in s)}")
    stopall()


# -------------------------------------------------------------- reset
def run_reset():
    # Default knobs but base 20ms so the sequence is fast. An attacker with
    # one valid low-priv account on the same IP interleaves a successful
    # login to reset the IP counter while guessing a victim's password.
    old = dict(os.environ)
    try:
        os.environ["ESUYO_AUTH_THROTTLE_BASE_MS"] = "20"
        os.environ["ESUYO_AUTH_THROTTLE_MAX_MS"] = "200"
        os.environ["ESUYO_AUTH_THROTTLE_USER_MAX_MS"] = "100"
        pg_server(20141, "cleartext", maxconn=64)
        waitp(20141)

        def w(user="victim"):
            return auth_one("127.0.0.1", 20141, user, "wrong", "cleartext", 20)

        base = [round(w()[0], 4) for _ in range(12)]
        # reset with the valid configured user from the same IP
        good = auth_one("127.0.0.1", 20141, "esuyo", PW, "cleartext", 20)
        after = [round(w()[0], 4) for _ in range(8)]
        emit("reset-valid-account-clears-ip", good[2],
             f"before={base} good_ok={good[2]} after={after}")
        stopall()
    finally:
        os.environ.clear()
        os.environ.update(old)


# -------------------------------------------------------------- VALUES
def val_sql(n, shape):
    rows = ",".join(["(1)"] * n)
    if shape == "select":
        return "SELECT count(*) FROM (VALUES " + rows + ") AS v(a)"
    if shape == "cte":
        return "WITH v(a) AS (VALUES " + rows + ") SELECT count(*) FROM v"
    if shape == "union":
        return "SELECT 1 WHERE EXISTS (SELECT 1 FROM (VALUES " + rows + ") AS v(a))"
    if shape == "insert_select":
        return "CREATE TABLE IF NOT EXISTS dst5(a BIGINT); INSERT INTO dst5 SELECT a FROM (VALUES " + rows + ") AS v(a); SELECT count(*) FROM dst5"
    if shape == "copy":
        return "COPY (SELECT a FROM (VALUES " + rows + ") AS v(a)) TO STDOUT"
    return "SELECT count(*) FROM (VALUES " + rows + ") AS v(a)"


def vals_one(n, shape, extra, port, gateway_port=None, timeout=300):
    before = rss(srvpid(procs[-1]))
    t0 = time.time()
    try:
        codes, tags = q(gateway_port or port, val_sql(n, shape), timeout)
        emit(f"vals-{n}-{shape}" + ("-gw" if gateway_port else ""), True,
             f"codes={codes} tags={tags[:3]} t={time.time()-t0:.2f}s "
             f"rss={before}->{rss(srvpid(procs[-1]))}kB peak={peak(srvpid(procs[-1]))}kB")
    except Exception as exc:
        emit(f"vals-{n}-{shape}" + ("-gw" if gateway_port else ""), False,
             f"EXC {exc!r} t={time.time()-t0:.2f}s peak={peak(srvpid(procs[-1]))}kB")


def run_vals():
    # Wire shapes at defaults, standalone; fresh server per case.
    short = bool(os.environ.get("WF5_VALS_SHORT"))
    shapes = ("cte",) if short else ("select", "cte", "union", "insert_select", "copy")
    for n in ((1000000,) if short else (100000, 1000000, 1000001)):
        for shape in shapes:
            pg_server(20150, "trust", extra=["--statement-timeout-ms", "600000"], maxconn=20)
            waitp(20150)
            vals_one(n, shape, None, 20150)
            stopall()

    # Extended protocol 1M.
    pg_server(20150, "trust", extra=["--statement-timeout-ms", "600000"], maxconn=20)
    waitp(20150)
    sql = val_sql(1000000, "select")
    t0 = time.time()
    try:
        c = W.pg_connect("127.0.0.1", 20150, timeout=300)
        c.read_until_ready(300)
        for b in (W.parse_msg("s1", sql), W.bind_msg("p1", "s1"), W.exec_msg("p1"),
                  W.frame("S", b"")):
            c.send(b)
        msgs = c.read_until_ready(300)
        c.close()
        codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
        emit("vals-1000000-extended", True,
             f"codes={codes} t={time.time()-t0:.2f}s peak={peak(srvpid(procs[-1]))}kB")
    except Exception as exc:
        emit("vals-1000000-extended", False, f"EXC {exc!r}")
    stopall()

    # Gateway path, 1M CTE: backend RSS is what matters.
    sf = secretfile()
    start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:20151", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:20152",
           "--cluster-secret-file", sf, "--max-connections", "20",
           "--statement-timeout-ms", "600000"], "wf5-valbe")
    waitp(20152)
    start([GW, "--listen", "127.0.0.1:20153", "--node", "127.0.0.1:20151@127.0.0.1:20152",
           "--auth", "trust", "--backend-auth", "trust", "--cluster-secret-file", sf,
           "--max-connections", "20", "--max-frame-bytes", "67108864"], "wf5-valgw")
    waitp(20153)
    be = procs[-2]
    vals_one(1000000, "cte", None, 20153, gateway_port=20153)
    emit("vals-gw-backend-peak", be.poll() is None, f"backend_peak={peak(srvpid(be))}kB")
    stopall()

    # 1 MiB budget: must refuse with 53200 before allocating ~3.3 GB.
    pg_server(20154, "trust", extra=["--query-memory-limit-bytes", "1048576"], maxconn=20)
    waitp(20154)
    before = rss(srvpid(procs[-1]))
    vals_one(1000000, "cte", None, 20154)
    emit("vals-1mib-budget-peak", True, f"before={before} peak={peak(srvpid(procs[-1]))}kB")
    stopall()

    # Concurrent 1M x2 and x4 at defaults.
    for conc in (2, 4):
        pg_server(20155, "trust", extra=["--statement-timeout-ms", "600000"], maxconn=20)
        waitp(20155)
        p = procs[-1]
        sql = val_sql(1000000, "cte")
        sampler = {"stop": False, "peak": rss(srvpid(p))}

        def sample():
            while not sampler["stop"]:
                sampler["peak"] = max(sampler["peak"], rss(srvpid(p)))
                time.sleep(0.05)

        import threading
        th = threading.Thread(target=sample, daemon=True)
        th.start()

        def one():
            t0 = time.time()
            try:
                codes, _ = q(20155, sql, 300)
                return round(time.time() - t0, 2), codes
            except Exception as exc:
                return round(time.time() - t0, 2), [repr(exc)]

        with ThreadPoolExecutor(max_workers=conc) as ex:
            res = list(ex.map(lambda _: one(), range(conc)))
        sampler["stop"] = True
        th.join()
        emit(f"vals-concurrent-{conc}x1m", p.poll() is None,
             f"results={res} peak_rss={sampler['peak']}kB VmHWM={peak(srvpid(p))}kB alive={p.poll() is None}")
        stopall()

    # Big ordinary queries under the new default budget.
    pg_server(20156, "trust", extra=["--statement-timeout-ms", "600000"], maxconn=20)
    waitp(20156)
    for label, sql in (
        ("agg100m", "SELECT count(*),sum(v) FROM (SELECT generate_series(1,100000000) AS v) s"),
        ("groupby10m", "SELECT v%10000000 AS g,count(*) FROM (SELECT generate_series(1,10000000) AS v) s GROUP BY g"),
        ("orderby50m", "SELECT v FROM (SELECT generate_series(1,50000000) AS v) s ORDER BY v LIMIT 10"),
    ):
        t0 = time.time()
        try:
            codes, tags = q(20156, sql, 400)
            emit(f"vals-big-{label}", "53200" not in codes,
                 f"codes={codes} t={time.time()-t0:.2f}s peak={peak(srvpid(procs[-1]))}kB "
                 f"rss={rss(srvpid(procs[-1]))}kB")
        except Exception as exc:
            emit(f"vals-big-{label}", False, f"EXC {exc!r} t={time.time()-t0:.2f}s "
                 f"peak={peak(srvpid(procs[-1]))}kB")
    stopall()


MODES = {
    "correct": run_correct,
    "brute": lambda: run_brute(EXTRA),
    "enum": run_enum,
    "mem": run_mem,
    "held": run_held,
    "reset": run_reset,
    "vals": run_vals,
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
print("WF5_PROBE_DONE", flush=True)





