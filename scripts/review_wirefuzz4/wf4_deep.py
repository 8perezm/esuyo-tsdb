#!/usr/bin/env python3
"""Focused B2 probes: charge-vs-RSS, gateway backend RSS, 1M at cap with tiny budget."""
import os, socket, subprocess, signal, sys, time, json
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_wirefuzz"))
import wirefuzz as W

NB, GW = sys.argv[1], sys.argv[2]
RUN = "/dev/shm/wf4deep"; os.makedirs(RUN, exist_ok=True)
procs = []

def start(argv, name):
    log = open(os.path.join(RUN, name + ".log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p); return p

def waitp(port):
    for _ in range(100):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); return
        except OSError: time.sleep(0.2)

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

def rss(pid):
    for l in open(f"/proc/{pid}/status"):
        if l.startswith("VmRSS:") or l.startswith("VmHWM:"):
            return int(l.split()[1])
    return -1
def peak(pid):
    for l in open(f"/proc/{pid}/status"):
        if l.startswith("VmHWM:"): return int(l.split()[1])
    return -1

def q(port, sql, to=120):
    c = W.pg_connect("127.0.0.1", port, timeout=to)
    c.read_until_ready(to); c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(to); c.close()
    return [W.parse_error(b).get("C") for t,b in msgs if t=="E"]

def emit(name, ok, detail):
    print(json.dumps({"case":name,"ok":ok,"detail":detail}), flush=True)

def sql1m():
    return "WITH v(a) AS (VALUES " + ",".join(["(1)"]*1000000) + ") SELECT count(*) FROM v"

# 1M rows at the cap with a 1 MiB per-query budget: expect 53200, but does
# the parser still allocate ~3 GB before the planning charge fails?
stopall()
p = start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:19788", "--auth", "trust",
           "--repl-listen", "off", "--max-connections", "20", "--statement-timeout-ms", "300000",
           "--query-memory-limit-bytes", "1048576"], "tiny-1m")
waitp(19788); before = rss(p.pid); t0=time.time()
try:
    codes = q(19788, sql1m(), 120)
    emit("tiny-budget-1m", "53200" in codes,
         f"codes={codes} t={time.time()-t0:.1f}s rss={before}->{rss(p.pid)}kB peak={peak(p.pid)}kB")
except Exception as e:
    emit("tiny-budget-1m", False, f"EXC {e!r} peak={peak(p.pid)}kB")
stopall(); time.sleep(0.3)

# Gateway: measure the BACKEND RSS, not the proxy, for a 1M query.
sf = "/dev/shm/wf4deep/cluster.secret"; open(sf,"w").write("wirefuzz-cluster-secret-7f3a")
be = start([NB, "--data-dir", ":memory:", "--listen", "127.0.0.1:19789", "--auth", "trust",
            "--role", "leader", "--repl-listen", "127.0.0.1:19790",
            "--cluster-secret-file", sf, "--max-connections", "20",
            "--statement-timeout-ms", "300000"], "gw-be")
waitp(19790)
gw = start([GW, "--listen", "127.0.0.1:19791", "--node", "127.0.0.1:19789@127.0.0.1:19790",
            "--auth", "trust", "--backend-auth", "trust", "--cluster-secret-file", sf,
            "--max-connections", "20", "--max-frame-bytes", "67108864"], "gw")
waitp(19791)
b0 = rss(be.pid); g0 = rss(gw.pid); t0=time.time()
try:
    codes = q(19791, sql1m(), 150)
    emit("gateway-1m-backend-rss", be.poll() is None and gw.poll() is None,
         f"codes={codes} t={time.time()-t0:.1f}s backend_rss={b0}->{rss(be.pid)}kB peak={peak(be.pid)}kB gw_rss={g0}->{rss(gw.pid)}kB")
except Exception as e:
    emit("gateway-1m-backend-rss", False, f"EXC {e!r} backend_peak={peak(be.pid)}kB")
stopall()
print("DEEP_DONE", flush=True)
