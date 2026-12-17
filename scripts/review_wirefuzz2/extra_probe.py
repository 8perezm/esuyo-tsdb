#!/usr/bin/env python3
"""Extra break attempts for round 2 (run after timing phase; own PIDs).

Usage: extra_probe.py <esuyo-server-bin> [gateways-bin]
Cases: union boundary, tuple-IN 100k, INSERT..SELECT VALUES-50k,
gateway VALUES-50k, idle-timeout frame-budget recovery, SET-GUC
attempts, admin CLI vs insecure-loopback server, VALUES threshold
refinement (20k/30k/40k). Each crash-risk case gets a fresh server.
"""
import json, os, signal, socket, struct, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN = sys.argv[1]
GW = sys.argv[2] if len(sys.argv) > 2 else None
BASE = 19220
RUN = "/dev/shm/wf2/run/extra"
os.makedirs(RUN, exist_ok=True)

def rec(case, ok, detail=""):
    row = {"phase": "extra", "case": case, "ok": bool(ok), "detail": str(detail)[:1500]}
    print(json.dumps(row), flush=True)

def start(extra=None, port=BASE, secret=False):
    argv = [BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", "trust", "--max-connections", "50",
            "--statement-timeout-ms", "120000", "--max-message-bytes", "67108864",
            "--repl-listen", "off"]
    if secret:
        open(RUN + "/cluster.secret", "w").write("wirefuzz-cluster-secret-7f3a")
        argv += ["--cluster-secret-file", RUN + "/cluster.secret"]
    if extra:
        argv += extra
    log = open(f"/tmp/wf2-extra-{port}.log", "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    for _ in range(80):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); break
        except OSError:
            time.sleep(0.25)
    return p

def stop(p):
    if p is None: return
    try: os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception: pass
    try: p.wait(timeout=5)
    except Exception:
        try: os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception: pass

def q(port, sql, timeout=60):
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs]

def trial(label, sql, timeout=60):
    p = start()
    try:
        codes, tags = q(BASE, sql, timeout)
        alive = p.poll() is None
        tail = ""
        if alive:
            try: q(BASE, "SELECT 1", 10)
            except Exception as e: alive = False; tail = repr(e)
        rec(label, alive, f"codes={codes} tags={tags[:5]} alive={alive} rc={p.poll()} {tail}")
        return alive
    except Exception as e:
        time.sleep(0.5)
        logtail = ""
        try: logtail = open("/tmp/wf2-extra-19220.log").read()[-400:]
        except Exception: pass
        rec(label, p.poll() is None, f"EXC {e!r} alive={p.poll() is None} rc={p.poll()} log={logtail!r}")
        return p.poll() is None
    finally:
        stop(p)

# --- union boundary (legs 129..200): binary search first refused n
p = start()
try:
    lo, hi = 129, 200  # lo assumed ok-ish boundary probe below; search refused
    def union_ok(n):
        codes, _ = q(BASE, "SELECT 1" + " UNION ALL SELECT 1" * (n - 1))
        return codes, ("54001" not in codes)
    c129, ok129 = union_ok(129)
    c150, ok150 = union_ok(150)
    c200, ok200 = union_ok(200)
    rec("union-boundary-129-150-200", True,
        f"129: codes={c129} ok={ok129}; 150: codes={c150} ok={ok150}; 200: codes={c200} ok={ok200}")
    a, b = 129, 200
    while a < b:
        m = (a + b) // 2
        _, okm = union_ok(m)
        if okm: a = m + 1
        else: b = m
    rec("union-first-refused-legs", True, f"first refused at legs={a} alive={p.poll() is None}")
finally:
    stop(p)

# --- tuple-IN 100k on same server shape (fresh)
tuple_in = ("CREATE TABLE IF NOT EXISTS tt (x LONG, y LONG); "
            "SELECT 1 FROM tt WHERE (x, y) IN (" +
            ",".join(f"({i},{i})" for i in range(100000)) + ")")
trial("tuple-in-100k", tuple_in, timeout=120)

# --- INSERT .. SELECT FROM (VALUES 50k)
ins_values = ("CREATE TABLE t (ts TIMESTAMP, x LONG); "
              "INSERT INTO t SELECT '2026-12-11 10:00:00', a FROM (VALUES " +
              ",".join(["(1)"] * 50000) + ") AS v(a)")
trial("insert-select-values-50k", ins_values, timeout=120)

# --- VALUES threshold refinement (standalone shape)
for n in (20000, 30000, 40000):
    trial(f"values-standalone-{n}",
          "VALUES " + ",".join(["(1)"] * n), timeout=120)

# --- SET GUC attempts (should not enable anything server-side)
p = start()
try:
    for guc in ["SET esuyo_repl_insecure_loopback = on",
                "SET SESSION esuyo_repl_insecure_loopback = 'on'",
                "SET repl_insecure_loopback = on"]:
        try:
            codes, tags = q(BASE, guc)
            rec("set-guc", True, f"{guc!r} codes={codes} tags={tags[:4]}")
        except Exception as e:
            rec("set-guc", False, f"{guc!r} EXC {e!r}")
finally:
    stop(p)

# --- idle-timeout recovery from frame-budget starvation (PG)
p = start(extra=["--idle-timeout-secs", "3"])
try:
    socks = []
    for _ in range(6):
        s = socket.create_connection(("127.0.0.1", BASE), timeout=5)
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
    time.sleep(1)
    try:
        codes, _ = q(BASE, "SELECT 1", 10)
        starved = "54000" in codes
    except Exception as e:
        codes, starved = [repr(e)], False
    rec("idle3-starved-before-timeout", starved, f"codes={codes}")
    time.sleep(6)  # > idle timeout: stalls should be dropped, budget freed
    open_ct = 0
    for s in socks:
        s.settimeout(0.4)
        try:
            got = s.recv(64)
            open_ct += (got != b"")
        except (socket.timeout, TimeoutError): open_ct += 1
        except OSError: pass
    try:
        codes, tags = q(BASE, "SELECT 1", 10)
        rec("idle3-recovered-after-timeout", "54000" not in codes,
            f"codes={codes} tags={tags[:4]} still-open={open_ct}/6 alive={p.poll() is None}")
    except Exception as e:
        rec("idle3-recovered-after-timeout", False, f"EXC {e!r} still-open={open_ct}/6")
    for s in socks:
        try: s.close()
        except Exception: pass
finally:
    stop(p)

# --- admin CLI against insecure-loopback repl server
open(RUN + "/cluster.secret", "w").write("wirefuzz-cluster-secret-7f3a")
log = open("/tmp/wf2-extra-insecure.log", "wb")
srv = subprocess.Popen(
    [BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19221", "--auth", "trust",
     "--role", "leader", "--repl-listen", "127.0.0.1:19222",
     "--repl-insecure-loopback", "--max-connections", "20"],
    stdout=log, stderr=log, start_new_session=True)
try:
    for _ in range(80):
        try:
            s = socket.create_connection(("127.0.0.1", 19221), timeout=1); s.close(); break
        except OSError: time.sleep(0.25)
    for op in ["status", "promote", "demote", "compact", "snapshot"]:
        try:
            r = subprocess.run([BIN, "admin", "--addr", "127.0.0.1:19222", op],
                               capture_output=True, text=True, timeout=20)
            rec(f"admin-cli-{op}", True,
                f"exit={r.returncode} out={(r.stdout + r.stderr)[:400]!r} server-alive={srv.poll() is None}")
        except Exception as e:
            rec(f"admin-cli-{op}", False, f"EXC {e!r}")
finally:
    stop(srv)

# --- gateway VALUES-50k (fresh backend + gateway)
if GW:
    be = start(extra=[], port=19223, secret=True)
    # start() put repl-listen off; gateway needs repl addr only for node spec,
    # backend secret file passed via start(secret=True) but repl off is fine
    # for forwarding (backend-auth trust). Restart backend properly:
    stop(be)
    log = open("/tmp/wf2-extra-gwbe.log", "wb")
    be = subprocess.Popen(
        [BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19223", "--auth", "trust",
         "--role", "leader", "--repl-listen", "127.0.0.1:19224",
         "--cluster-secret-file", RUN + "/cluster.secret", "--max-connections", "50",
         "--statement-timeout-ms", "120000", "--max-message-bytes", "67108864"],
        stdout=log, stderr=log, start_new_session=True)
    gwlog = open("/tmp/wf2-extra-gw.log", "wb")
    gw = subprocess.Popen(
        [GW, "--listen", "127.0.0.1:19225", "--node", "127.0.0.1:19223@127.0.0.1:19224",
         "--auth", "trust", "--backend-auth", "trust",
         "--cluster-secret-file", RUN + "/cluster.secret", "--max-connections", "50"],
        stdout=gwlog, stderr=gwlog, start_new_session=True)
    try:
        for port in (19223, 19224, 19225):
            for _ in range(80):
                try:
                    s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); break
                except OSError: time.sleep(0.25)
        sql = "SELECT * FROM (VALUES " + ",".join(["(1)"] * 50000) + ") AS v(a)"
        try:
            codes, tags = q(19225, sql, timeout=60)
            rec("gw-values-50k", be.poll() is None and gw.poll() is None,
                f"codes={codes} tags={tags[:4]} backend-alive={be.poll() is None} gw-alive={gw.poll() is None}")
        except Exception as e:
            time.sleep(0.5)
            rec("gw-values-50k", be.poll() is None and gw.poll() is None,
                f"EXC {e!r} backend-alive={be.poll() is None} rc={be.poll()} gw-alive={gw.poll() is None}")
    finally:
        stop(gw); stop(be)
print("EXTRA DONE", flush=True)
