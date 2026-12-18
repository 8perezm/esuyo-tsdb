#!/usr/bin/env python3
import os, signal, socket, struct, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN, GW = sys.argv[1], sys.argv[2]
RUN = "/dev/shm/wf2/run/gwstall"
os.makedirs(RUN, exist_ok=True)
open(RUN+"/cluster.secret", "w").write("wirefuzz-cluster-secret-7f3a")
procs = []
def start(argv, name):
    log = open(f"/tmp/wf2-{name}.log", "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p); return p
def waitp(port):
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); return True
        except OSError: time.sleep(0.25)
    return False
def stopall():
    for p in procs:
        try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception: pass
    for p in procs:
        try: p.wait(timeout=5)
        except Exception:
            try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception: pass

def q(port, sql, timeout=10):
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    return [W.parse_error(b).get("C") for t, b in msgs if t == "E"], [t for t, _ in msgs]

try:
    start([BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19230", "--auth", "trust",
           "--role", "leader", "--repl-listen", "127.0.0.1:19231",
           "--cluster-secret-file", RUN+"/cluster.secret", "--max-connections", "100"], "gwstall-be")
    assert waitp(19230) and waitp(19231)
    gw = start([GW, "--listen", "127.0.0.1:19232", "--node", "127.0.0.1:19230@127.0.0.1:19231",
                "--auth", "trust", "--backend-auth", "trust",
                "--cluster-secret-file", RUN+"/cluster.secret", "--max-connections", "100"], "gwstall-gw")
    assert waitp(19232)
    print("legit-before", q(19232, "SELECT 1"), flush=True)
    # existing legit conn held open through gw
    held = W.pg_connect("127.0.0.1", 19232, timeout=10); held.read_until_ready(10)
    held.send(W.frame("Q", W.cstr("SELECT 1"))); print("held-before", [t for t,_ in held.read_until_ready(10)], flush=True)
    socks = []
    for i in range(6):
        s = socket.create_connection(("127.0.0.1", 19232), timeout=5)
        s.sendall(W.startup_packet({"user": "esuyo", "database": "postgres"}))
        s.settimeout(3)
        data = b""
        try:
            while b"Z" not in data:
                ch = s.recv(65536)
                if not ch: break
                data += ch
        except OSError: pass
        s.sendall(b"B" + struct.pack(">i", 64*1024*1024))  # declare ~64MiB Bind, stall
        socks.append(s)
    time.sleep(2)
    open_ct = 0
    for s in socks:
        s.settimeout(0.4)
        try:
            got = s.recv(64); open_ct += (got != b"")
        except (socket.timeout, TimeoutError): open_ct += 1
        except OSError: pass
    print(f"gw stalls still-open={open_ct}/6 gw-rss={[l.strip() for l in open(f'/proc/{gw.pid}/status') if 'VmRSS' in l]}", flush=True)
    try:
        print("legit-new-via-gw", q(19232, "SELECT 1"), flush=True)
    except Exception as e:
        print("legit-new-via-gw EXC", repr(e), flush=True)
    try:
        held.send(W.frame("Q", W.cstr("SELECT 1")))
        msgs = held.read_until_ready(10)
        print("held-existing-after-stall", [t for t,_ in msgs], [W.parse_error(b) for t,b in msgs if t=="E"], flush=True)
    except Exception as e:
        print("held-existing-after-stall EXC", repr(e), flush=True)
    for s in socks: s.close()
    time.sleep(2)
    try:
        print("legit-after-release", q(19232, "SELECT 1"), flush=True)
    except Exception as e:
        print("legit-after-release EXC", repr(e), flush=True)
finally:
    stopall()
