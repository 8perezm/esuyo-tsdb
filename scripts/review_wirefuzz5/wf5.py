#!/usr/bin/env python3
"""Independent verification harness for network hardening round 4.

Owner: review agent (read-only on src/). Self-starts loopback servers on
ports 20100-20149 and kills only its own PID groups. Uses the existing
wirefuzz protocol helpers (scripts/review_wirefuzz/wirefuzz.py).

Usage:
  wf5.py <new-server> <new-gateway> <old-server> <mode>
  modes: b1 b2 b3 all
"""
import base64
import json
import os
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

NEW_BIN, GW_BIN, OLD_BIN = sys.argv[1:4]
MODE = sys.argv[4] if len(sys.argv) > 4 else "all"
RUN = os.environ.get("WF5_RUN", "/dev/shm/wf5")
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "wf5.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []


def rec(case, ok, detail=""):
    row = {"case": case, "ok": bool(ok), "detail": str(detail)[:2000]}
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


def start(argv, name):
    log = open(os.path.join(RUN, name + ".log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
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


def pwfile(tag):
    f = os.path.join(RUN, f"pw-{tag}")
    open(f, "w").write(PW + "\n")
    return f


def secretfile():
    f = os.path.join(RUN, "cluster.secret")
    open(f, "w").write(SECRET)
    return f


def rss(pid):
    try:
        for l in open(f"/proc/{pid}/status"):
            if l.startswith("VmRSS:"):
                return int(l.split()[1])
            if l.startswith("VmHWM:"):
                pass
    except Exception:
        pass
    return -1


def peak(pid):
    try:
        for l in open(f"/proc/{pid}/status"):
            if l.startswith("VmHWM:"):
                return int(l.split()[1])
    except Exception:
        pass
    return -1


def q(port, sql, timeout=60):
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs]


# ------------------------------------------------------------------ helpers
def stall_binds(port, n=4, each=64 * 1024 * 1024, mid_header=False):
    socks = []
    for _ in range(n):
        s = socket.create_connection(("127.0.0.1", port), timeout=5)
        s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
        s.settimeout(2)
        data = b""
        try:
            while b"Z" not in data:
                ch = s.recv(4096)
                if not ch:
                    break
                data += ch
        except OSError:
            pass
        if mid_header:
            # send type byte + only 2 of the 4 length bytes, then stall:
            # no complete header, so no body is declared / budget charged.
            s.sendall(b"B" + struct.pack(">i", each)[:2])
        else:
            s.sendall(b"B" + struct.pack(">i", each))
        socks.append(s)
    return socks


def socks_open(socks, wait=0.7):
    open_ct = 0
    for s in socks:
        s.settimeout(wait)
        closed = False
        try:
            while True:
                ch = s.recv(4096)
                if ch == b"":
                    closed = True
                    break
        except (socket.timeout, TimeoutError):
            pass
        except OSError:
            closed = True
        open_ct += (not closed)
    return open_ct


def pg_server(port, extra=None, auth="trust"):
    argv = [NEW_BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", auth, "--max-connections", "400", "--repl-listen", "off",
            "--max-message-bytes", "67108864"]
    if extra:
        argv += extra
    return start(argv, f"wf5-{port}")


# ------------------------------------------------------------------- B1
def b1_pg_default():
    p = pg_server(20100)
    waitp(20100)
    socks = stall_binds(20100, 4)
    time.sleep(1.0)
    t0 = time.time()
    try:
        codes, _ = q(20100, "SELECT 1", 10)
        rec("b1-pg-default-fifth-during", codes == [], f"codes={codes} t={time.time()-t0:.2f}s")
    except Exception as e:
        rec("b1-pg-default-fifth-during", False, f"EXC {e!r}")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()
    time.sleep(0.3)


def b1_pg_deadline():
    p = pg_server(20101, ["--frame-read-timeout-secs", "3"])
    waitp(20101)
    t0 = time.time()
    socks = stall_binds(20101, 4)
    time.sleep(1.0)
    try:
        codes, _ = q(20101, "SELECT 1", 10)
        rec("b1-pg-deadline3-fifth-during", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-pg-deadline3-fifth-during", False, f"EXC {e!r}")
    time.sleep(3.5)
    open_ct = socks_open(socks)
    try:
        codes, _ = q(20101, "SELECT 1", 10)
        rec("b1-pg-deadline3-after", codes == [] and open_ct == 0,
            f"codes={codes} stalls-open={open_ct}/4 t={time.time()-t0:.1f}s")
    except Exception as e:
        rec("b1-pg-deadline3-after", False, f"EXC {e!r} stalls-open={open_ct}/4")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()
    time.sleep(0.3)


def b1_pg_midheader():
    # Stall inside the header (no body declared). Should not charge the
    # frame budget, so a fifth client works; with a short deadline the
    # mid-header connection is NOT covered by the mid-frame deadline,
    # but it also holds no budget charge.
    p = pg_server(20102, ["--frame-read-timeout-secs", "3"])
    waitp(20102)
    socks = stall_binds(20102, 4, mid_header=True)
    time.sleep(1.0)
    try:
        codes, _ = q(20102, "SELECT 1", 10)
        rec("b1-pg-midheader-fifth-during", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-pg-midheader-fifth-during", False, f"EXC {e!r}")
    time.sleep(3.5)
    open_ct = socks_open(socks)
    rec("b1-pg-midheader-4s-open", True, f"stalls-open={open_ct}/4 (no frame declared -> no deadline)")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()
    time.sleep(0.3)


def b1_pg_many1m():
    # 260 connections each declaring a 1 MiB frame with max-connections
    # high. Per-connection cap (64 MiB) does not bite at 1 MiB; the
    # global large-frame limit (256 MiB - 4 MiB reserve) does. A small
    # 5th query must still work; a second 1 MiB declaration may not.
    p = pg_server(20103)
    waitp(20103)
    socks = stall_binds(20103, 260, each=1024 * 1024)
    time.sleep(1.0)
    try:
        codes, _ = q(20103, "SELECT 1", 10)
        rec("b1-pg-260x1m-small-fifth", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-pg-260x1m-small-fifth", False, f"EXC {e!r}")
    # A fresh large (1MiB) declaration should now be over the large limit.
    s = socket.create_connection(("127.0.0.1", 20103), timeout=5)
    s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
    s.settimeout(2)
    data = b""
    try:
        while b"Z" not in data:
            ch = s.recv(4096)
            if not ch: break
            data += ch
    except OSError:
        pass
    s.sendall(b"B" + struct.pack(">i", 1024 * 1024))
    s.settimeout(1.5)
    got = b""
    try:
        got = s.recv(4096)
    except OSError:
        pass
    rec("b1-pg-260x1m-large-refused", len(got) > 0,
        f"new-large-declare got={got[:40]!r} (error bytes = refused, '' = accepted)")
    s.close()
    for x in socks:
        try: x.close()
        except Exception: pass
    stopall()
    time.sleep(0.3)


def b1_slowloris():
    # 1 byte every 20 s inside a declared body. With a 5 s deadline the
    # connection must be reaped at ~5 s (well before more bytes arrive).
    p = pg_server(20104, ["--frame-read-timeout-secs", "5"])
    waitp(20104)
    s = socket.create_connection(("127.0.0.1", 20104), timeout=5)
    s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
    s.settimeout(2)
    data = b""
    try:
        while b"Z" not in data:
            ch = s.recv(4096)
            if not ch: break
            data += ch
    except OSError:
        pass
    s.sendall(b"B" + struct.pack(">i", 1024 * 1024))
    t0 = time.time()
    s.sendall(b"X")
    closed_at = None
    s.settimeout(12)
    try:
        while time.time() - t0 < 11:
            ch = s.recv(4096)
            if ch == b"":
                closed_at = time.time() - t0
                break
    except OSError:
        closed_at = time.time() - t0
    rec("b1-slowloris-1byte-20s", closed_at is not None and closed_at < 9,
        f"closed_at={None if closed_at is None else round(closed_at,2)}s")
    s.close()
    stopall()
    time.sleep(0.3)


def b1_slow_honest(total_s, label, expect_alive):
    # 20 MiB Bind body in 40 chunks over total_s seconds. Deadline is the
    # 30 s default. Detect a premature server close while still uploading.
    p = pg_server(20105)
    waitp(20105)
    s = socket.create_connection(("127.0.0.1", 20105), timeout=5)
    s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
    s.settimeout(2)
    data = b""
    try:
        while b"Z" not in data:
            ch = s.recv(4096)
            if not ch: break
            data += ch
    except OSError:
        pass
    body = 20 * 1024 * 1024
    s.sendall(b"B" + struct.pack(">i", body + 4))
    chunk = body // 40
    gap = total_s / 40.0
    t0 = time.time()
    closed_early = False
    closed_at = None
    for i in range(40):
        if closed_early:
            break
        try:
            s.sendall(b"\x00" * chunk)
        except OSError:
            closed_early = True
            closed_at = time.time() - t0
            break
        s.settimeout(0.05)
        try:
            ch = s.recv(4096)
            if ch == b"":
                closed_early = True
                closed_at = time.time() - t0
                break
        except (socket.timeout, TimeoutError):
            pass
        except OSError:
            closed_early = True
            closed_at = time.time() - t0
            break
        time.sleep(gap)
    elapsed = time.time() - t0
    ok = (not closed_early) if expect_alive else closed_early
    rec(f"b1-slow-honest-{label}", ok,
        f"total_s={total_s} closed_early={closed_early} closed_at={None if closed_at is None else round(closed_at,1)} elapsed={elapsed:.1f}")
    s.close()
    # liveness via a fresh client
    codes, _ = q(20105, "SELECT 1", 10)
    rec(f"b1-slow-honest-{label}-live", codes == [], f"codes={codes}")
    stopall()
    time.sleep(0.3)


def b1_gw():
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20106",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:20107",
           "--cluster-secret-file", sf, "--max-connections", "400",
           "--frame-read-timeout-secs", "3"], "wf5-gw-be")
    waitp(20107)
    start([GW_BIN, "--listen", "127.0.0.1:20108", "--node", "127.0.0.1:20106@127.0.0.1:20107",
           "--auth", "trust", "--backend-auth", "trust",
           "--cluster-secret-file", sf, "--max-connections", "400",
           "--frame-read-timeout-secs", "3", "--max-frame-bytes", "67108864"], "wf5-gw")
    waitp(20108)
    try:
        codes, _ = q(20108, "SELECT 1", 10)
        rec("b1-gw-before", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-gw-before", False, f"EXC {e!r}")
    socks = stall_binds(20108, 4)
    time.sleep(1.0)
    try:
        codes, _ = q(20108, "SELECT 1", 10)
        rec("b1-gw-fifth-during", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-gw-fifth-during", False, f"EXC {e!r}")
    time.sleep(3.5)
    open_ct = socks_open(socks)
    try:
        codes, _ = q(20108, "SELECT 1", 10)
        rec("b1-gw-after-deadline", codes == [] and open_ct == 0,
            f"codes={codes} stalls-open={open_ct}/4")
    except Exception as e:
        rec("b1-gw-after-deadline", False, f"EXC {e!r} stalls-open={open_ct}/4")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()
    time.sleep(0.3)


def b1_repl():
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20109",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:20110",
           "--cluster-secret-file", sf, "--max-connections", "400",
           "--frame-read-timeout-secs", "3"], "wf5-repl")
    waitp(20110)
    try:
        s, c2s, s2c, w = W.repl_handshake("127.0.0.1", 20110, secret=SECRET.encode())
        # Handshake uses plain frames; secure frame header after welcome.
        # W.repl_handshake returns a socket plus keys; build a secure frame
        # declaring a big Entries body, then stall.
        length = 16 * 1024 * 1024 + 41
        head = struct.pack("<I", length) + struct.pack("<Q", 0) + bytes([5])
        t0 = time.time()
        s.sendall(head)
        s.settimeout(12)
        closed_at = None
        try:
            while time.time() - t0 < 11:
                ch = s.recv(4096)
                if not ch:
                    closed_at = time.time() - t0
                    break
        except OSError:
            closed_at = time.time() - t0
        rec("b1-repl-stalled-body-closed", closed_at is not None and closed_at < 9,
            f"closed_at={None if closed_at is None else round(closed_at,2)}s")
        s.close()
    except Exception as e:
        rec("b1-repl-stalled-body-closed", False, f"EXC {e!r}")
    stopall()
    time.sleep(0.3)


def b1():
    b1_pg_default()
    b1_pg_deadline()
    b1_pg_midheader()
    b1_pg_many1m()
    b1_slowloris()
    b1_slow_honest(25, "25s", True)
    b1_slow_honest(40, "40s", False)
    b1_gw()
    b1_repl()


# ------------------------------------------------------------------- B2
def val_sql(n, shape):
    rows = ",".join(["(1)"] * n)
    if shape == "select":
        return "SELECT * FROM (VALUES " + rows + ") AS v(a)"
    if shape == "cte":
        return "WITH v(a) AS (VALUES " + rows + ") SELECT count(*) FROM v"
    if shape == "union":
        return "SELECT 1 WHERE EXISTS (SELECT 1 FROM (VALUES " + rows + ") AS v(a))"
    if shape == "insert_select":
        return None  # handled separately
    if shape == "copy":
        return None
    return "SELECT count(*) FROM (VALUES " + rows + ") AS v(a)"


def b2_one(label, n, shape, extra=None, timeout=180, gateway=False):
    stopall()
    p = pg_server(20111, ["--statement-timeout-ms", "300000"] + (extra or []))
    waitp(20111)
    port = 20111
    gw = None
    if gateway:
        sf = secretfile()
        be = start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20112",
                    "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:20113",
                    "--cluster-secret-file", sf, "--max-connections", "400"], "wf5-b2-be")
        waitp(20113)
        gw = start([GW_BIN, "--listen", "127.0.0.1:20114", "--node", "127.0.0.1:20112@127.0.0.1:20113",
                    "--auth", "trust", "--backend-auth", "trust", "--cluster-secret-file", sf,
                    "--max-connections", "400", "--max-frame-bytes", "67108864"], "wf5-b2-gw")
        waitp(20114)
        port = 20114
    target = gw or p
    before = rss(target.pid)
    t0 = time.time()
    try:
        if shape == "insert_select":
            rows = ",".join(["(1)"] * n)
            sql = "CREATE TABLE IF NOT EXISTS dst(a BIGINT); INSERT INTO dst SELECT a FROM (VALUES " + rows + ") AS v(a); SELECT count(*) FROM dst"
            codes, tags = q(port, sql, timeout)
        elif shape == "copy":
            rows = ",".join(["(1)"] * n)
            sql = "COPY (SELECT a FROM (VALUES " + rows + ") AS v(a)) TO STDOUT"
            codes, tags = q(port, sql, timeout)
        elif shape == "extended":
            rows = ",".join(["(1)"] * n)
            sql = "SELECT count(*) FROM (VALUES " + rows + ") AS v(a)"
            c = W.pg_connect("127.0.0.1", port, timeout=timeout)
            c.read_until_ready(timeout)
            blobs = [W.parse_msg("s1", sql), W.bind_msg("p1", "s1"),
                     W.exec_msg("p1"), getattr(W, "SYNC", W.frame("S", b""))]
            for b in blobs:
                c.send(b)
            msgs = c.read_until_ready(timeout)
            c.close()
            codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
            tags = [t for t, _ in msgs]
        else:
            codes, tags = q(port, val_sql(n, shape), timeout)
        el = time.time() - t0
        after = rss(target.pid)
        pk = peak(target.pid)
        alive = target.poll() is None
        rec(f"b2-{label}-{shape}-{n}", alive,
            f"codes={codes} tags={tags[:3]} t={el:.2f}s rss={before}->{after}kB peak={pk}kB alive={alive}")
    except Exception as e:
        el = time.time() - t0
        rec(f"b2-{label}-{shape}-{n}", target.poll() is None,
            f"EXC {e!r} t={el:.2f}s rss={before}->{rss(target.pid)}kB alive={target.poll() is None}")
    stopall()
    time.sleep(0.3)


def b2_refuse_before_alloc():
    # Fresh server, 1,000,001 rows refused by the pre-parse token scan.
    p = pg_server(20116)
    waitp(20116)
    before = rss(p.pid)
    t0 = time.time()
    try:
        codes, tags = q(20116, val_sql(1000001, "cte"), 60)
        el = time.time() - t0
        after = rss(p.pid)
        rec("b2-refuse-1000001-rss", 1000001 > 0 and "54001" in codes and after - before < 100 * 1024,
            f"codes={codes} t={el:.2f}s rss={before}->{after}kB delta={after-before}kB (<100MB expected)")
    except Exception as e:
        rec("b2-refuse-1000001-rss", False, f"EXC {e!r}")
    stopall()
    time.sleep(0.3)


def b2_memlimit():
    p = pg_server(20117, ["--query-memory-limit-bytes", "1048576"])
    waitp(20117)
    try:
        codes, tags = q(20117, val_sql(100000, "cte"), 60)
        rec("b2-memlimit-53200", "53200" in codes, f"codes={codes} tags={tags[:3]}")
    except Exception as e:
        rec("b2-memlimit-53200", False, f"EXC {e!r}")
    stopall()
    time.sleep(0.3)


def b2_concurrent():
    p = pg_server(20118)
    waitp(20118)
    sql = val_sql(1000000, "cte")

    def run_one():
        t0 = time.time()
        try:
            codes, _ = q(20118, sql, 180)
            return time.time() - t0, codes
        except Exception as e:
            return time.time() - t0, [repr(e)]

    before = rss(p.pid)
    sampler = {"stop": False, "peak": before}

    def sample():
        while not sampler["stop"]:
            v = rss(p.pid)
            if v > sampler["peak"]:
                sampler["peak"] = v
            time.sleep(0.05)

    import threading
    th = threading.Thread(target=sample, daemon=True)
    th.start()
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=2) as ex:
        res = list(ex.map(lambda _: run_one(), range(2)))
    sampler["stop"] = True
    th.join()
    rec("b2-concurrent-2x1m", p.poll() is None,
        f"results={res} wall={time.time()-t0:.1f}s rss={before}->{sampler['peak']}kB alive={p.poll() is None}")
    stopall()
    time.sleep(0.3)


def b2():
    for n in (100000, 1000000):
        b2_one("new", n, "select")
    b2_one("new", 1000000, "cte")
    b2_one("new", 1000000, "union")
    b2_one("new", 1000000, "insert_select")
    b2_one("new", 1000000, "copy")
    b2_one("new", 1000000, "extended")
    b2_one("new", 1000000, "select", gateway=True)
    b2_refuse_before_alloc()
    b2_memlimit()
    b2_concurrent()


# ------------------------------------------------------------------- B3
def repl_wrong(port, timeout=20):
    t0 = time.time()
    try:
        s = W.connect_raw("127.0.0.1", port, timeout=timeout)
        ty, payload = W.repl_read_plain(s, timeout)
        r = W.ReplReader(payload)
        _proto = r.u32()
        nonce_s = r.take(32)
        term_s = r.u64()
        node_s = r.string()
        nonce_c = os.urandom(32)
        transcript = W.repl_transcript(5, nonce_s, nonce_c, term_s, 0, node_s, "forged-peer")
        hello = (W.w_u32(5) + nonce_c + W.w_u64(0) + W.w_str("forged-peer")
                 + W.w_bytes(b"\x00" * 32))
        W.repl_write_plain(s, 2, hello)
        ty2, _p2 = W.repl_read_plain(s, timeout)
        s.close()
        return time.time() - t0, "refused"
    except Exception as e:
        return time.time() - t0, type(e).__name__


def b3_pg(n, stagger_s):
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20120",
           "--auth", "scram", "--password-file", pwfile("b3pg"),
           "--max-connections", "700", "--repl-listen", "off"], "wf5-b3pg")
    waitp(20120)
    t0 = time.time()

    def attack(i):
        time.sleep(i * stagger_s / n)
        t = time.time()
        try:
            r = W.auth_attempt("127.0.0.1", 20120, "esuyo", "wrong", "scram", timeout=25)
            return r[0], r[2]
        except Exception as e:
            return time.time() - t, type(e).__name__

    def legit_login():
        lg0 = time.time()
        try:
            _e, _m, good = W.auth_attempt("127.0.0.1", 20120, "esuyo", PW, "scram", timeout=90)
            return time.time() - lg0, good
        except Exception:
            return time.time() - lg0, False

    with ThreadPoolExecutor(max_workers=n + 1) as ex:
        futures = [ex.submit(attack, i) for i in range(n)]
        time.sleep(min(stagger_s / 2, 3))
        legit_res = []
        for _ in range(3):
            legit_res.append(legit_login())
            time.sleep(0.5)
        res = [f.result() for f in futures]
    wall = time.time() - t0
    els = sorted(r[0] for r in res)
    worst = max(x for x, _ in legit_res)
    good = all(g for _, g in legit_res)
    rec(f"b3-pg-burst-{n}", good,
        f"wall={wall:.1f}s min={els[0]:.2f} med={els[n//2]:.2f} max={els[-1]:.2f} "
        f"legit_same_ip_worst={worst:.2f}s legit_all_ok={good} legit={[round(x,2) for x,_ in legit_res]}")
    stopall()
    time.sleep(0.3)


def b3_gw(n, stagger_s):
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20121",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:20122",
           "--cluster-secret-file", sf, "--max-connections", "700"], "wf5-b3gw-be")
    waitp(20122)
    start([GW_BIN, "--listen", "127.0.0.1:20123", "--node", "127.0.0.1:20121@127.0.0.1:20122",
           "--auth", "scram", "--password-file", pwfile("b3gw"),
           "--backend-auth", "trust", "--cluster-secret-file", sf,
           "--max-connections", "700"], "wf5-b3gw")
    waitp(20123)
    t0 = time.time()

    def attack(i):
        time.sleep(i * stagger_s / n)
        t = time.time()
        try:
            r = W.auth_attempt("127.0.0.1", 20123, "esuyo", "wrong", "scram", timeout=25)
            return r[0], r[2]
        except Exception as e:
            return time.time() - t, type(e).__name__

    def legit_login():
        lg0 = time.time()
        try:
            _e, _m, good = W.auth_attempt("127.0.0.1", 20123, "esuyo", PW, "scram", timeout=90)
            return time.time() - lg0, good
        except Exception:
            return time.time() - lg0, False

    with ThreadPoolExecutor(max_workers=n + 1) as ex:
        futures = [ex.submit(attack, i) for i in range(n)]
        time.sleep(min(stagger_s / 2, 3))
        legit_res = []
        for _ in range(3):
            legit_res.append(legit_login())
            time.sleep(0.5)
        res = [f.result() for f in futures]
    wall = time.time() - t0
    els = sorted(r[0] for r in res)
    worst = max(x for x, _ in legit_res)
    good = all(g for _, g in legit_res)
    rec(f"b3-gw-burst-{n}", good,
        f"wall={wall:.1f}s min={els[0]:.2f} med={els[n//2]:.2f} max={els[-1]:.2f} "
        f"legit_same_ip_worst={worst:.2f}s legit_all_ok={good} legit={[round(x,2) for x,_ in legit_res]}")
    stopall()
    time.sleep(0.3)


def b3_repl(n, stagger_s):
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:20124",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:20125",
           "--cluster-secret-file", sf, "--max-connections", "700"], "wf5-b3repl")
    waitp(20125)
    t0 = time.time()

    def attack(i):
        time.sleep(i * stagger_s / n)
        return repl_wrong(20125, 25)

    with ThreadPoolExecutor(max_workers=n) as ex:
        res = list(ex.map(attack, range(n)))
    wall = time.time() - t0
    els = sorted(r[0] for r in res)
    rec(f"b3-repl-burst-{n}", True,
        f"wall={wall:.1f}s min={els[0]:.2f} med={els[n//2]:.2f} max={els[-1]:.2f} "
        f"refused={sum(1 for _,o in res if o=='refused')}/{n}")
    stopall()
    time.sleep(0.3)


def b3():
    b3_pg(40, 4)
    b3_pg(400, 20)
    b3_gw(40, 4)
    b3_gw(400, 20)
    b3_repl(40, 4)
    b3_repl(400, 20)


try:
    if MODE in ("b1", "all"):
        b1()
    if MODE in ("b2", "all"):
        b2()
    if MODE in ("b3", "all"):
        b3()
finally:
    stopall()
print("wf5_DONE", flush=True)


