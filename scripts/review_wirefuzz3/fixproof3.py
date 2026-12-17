#!/usr/bin/env python3
"""Round-3 fix proofs (B1 frame budget, B3 throttle reserve, B2 VALUES
memory/RSS, bench). Ports 19500-19549. Self-starts loopback servers and
kills only its own PIDs.
Usage:
  fixproof3.py <new-server> <new-gateway> <old-server> b1|b3|b2|bench-all
"""
import base64, hashlib, json, os, signal, socket, struct, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

NEW_BIN, GW_BIN, OLD_BIN = sys.argv[1], sys.argv[2], sys.argv[3]
MODE = sys.argv[4] if len(sys.argv) > 4 else "all"
RUN = "/dev/shm/wf3fix"
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "fixproof.jsonl")
PW = "WireFuzzPW!42"
SECRET = "wirefuzz-cluster-secret-7f3a"
procs = []


def rec(case, ok, detail=""):
    row = {"case": case, "ok": bool(ok), "detail": str(detail)[:1500]}
    with open(OUT, "a") as fh:
        fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row


def waitp(port):
    for _ in range(120):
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
    except Exception:
        pass
    return -1


def q(port, sql, timeout=30):
    c = W.pg_connect("127.0.0.1", port, timeout=timeout)
    c.read_until_ready(timeout)
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs]


def stall_binds(port, n=4, each=64 * 1024 * 1024):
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
        s.sendall(b"B" + struct.pack(">i", each))
        socks.append(s)
    return socks


def socks_open(socks):
    # A socket counts as open only if the peer has NOT closed it:
    # drain any error/Ready bytes the server sent before closing and
    # require a genuine EOF (recv == b"") or reset to call it closed.
    # A bare recv() returning error bytes proved nothing (the FIN
    # follows those bytes immediately when the server then closes).
    open_ct = 0
    for s in socks:
        s.settimeout(0.7)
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
            closed = True  # reset counts as closed by the peer
        open_ct += (not closed)
    return open_ct


# ---------------------------------------------------------------- B1
def b1_pg():
    # Default-config server: fifth client must work during the stall
    # (small-frame reserve), even before the 30 s deadline.
    p = start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19500",
               "--auth", "trust", "--max-connections", "100", "--repl-listen", "off"],
              "b1-pg-default")
    waitp(19500)
    socks = stall_binds(19500, 4)
    time.sleep(1.5)
    try:
        codes, _ = q(19500, "SELECT 1", 10)
        rec("b1-pg-default-fifth-during", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-pg-default-fifth-during", False, f"EXC {e!r}")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()
    time.sleep(0.5)
    # 3 s frame-read deadline: stalls must be closed by ~4 s and the
    # budget must be free again.
    p = start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19500",
               "--auth", "trust", "--max-connections", "100", "--repl-listen", "off",
               "--frame-read-timeout-secs", "3"], "b1-pg-deadline3")
    waitp(19500)
    t0 = time.time()
    socks = stall_binds(19500, 4)
    time.sleep(1.0)
    try:
        codes, _ = q(19500, "SELECT 1", 10)
        rec("b1-pg-deadline3-fifth-during", codes == [], f"codes={codes} t={time.time()-t0:.1f}s")
    except Exception as e:
        rec("b1-pg-deadline3-fifth-during", False, f"EXC {e!r}")
    time.sleep(4.0)
    open_ct = socks_open(socks)
    try:
        codes, _ = q(19500, "SELECT 1", 10)
        rec("b1-pg-deadline3-after", codes == [] and open_ct == 0,
            f"codes={codes} stalls-open={open_ct}/4 t={time.time()-t0:.1f}s")
    except Exception as e:
        rec("b1-pg-deadline3-after", False, f"EXC {e!r} stalls-open={open_ct}/4")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()


def b1_gw():
    sf = secretfile()
    be = start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19510",
                "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:19511",
                "--cluster-secret-file", sf, "--max-connections", "100",
                "--frame-read-timeout-secs", "3"], "b1-gw-be")
    waitp(19511)
    gw = start([GW_BIN, "--listen", "127.0.0.1:19512", "--node", "127.0.0.1:19510@127.0.0.1:19511",
                "--auth", "trust", "--backend-auth", "trust",
                "--cluster-secret-file", sf, "--max-connections", "100",
                "--frame-read-timeout-secs", "3"], "b1-gw")
    waitp(19512)
    try:
        codes, _ = q(19512, "SELECT 1", 10)
        rec("b1-gw-before", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-gw-before", False, f"EXC {e!r}")
    socks = stall_binds(19512, 4)
    time.sleep(1.5)
    try:
        codes, _ = q(19512, "SELECT 1", 10)
        rec("b1-gw-fifth-during", codes == [], f"codes={codes}")
    except Exception as e:
        rec("b1-gw-fifth-during", False, f"EXC {e!r}")
    time.sleep(4.0)
    open_ct = socks_open(socks)
    try:
        codes, _ = q(19512, "SELECT 1", 10)
        rec("b1-gw-after-deadline", codes == [] and open_ct == 0,
            f"codes={codes} stalls-open={open_ct}/4")
    except Exception as e:
        rec("b1-gw-after-deadline", False, f"EXC {e!r} stalls-open={open_ct}/4")
    for s in socks:
        try: s.close()
        except Exception: pass
    stopall()


def b1_repl():
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19520",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:19521",
           "--cluster-secret-file", sf, "--max-connections", "100",
           "--frame-read-timeout-secs", "3"], "b1-repl")
    waitp(19521)
    try:
        s, c2s, _s2c, _w = W.repl_handshake("127.0.0.1", 19521, secret=SECRET.encode())
        # Declare a 16 MiB Entries (type 5, bulk) secure frame, seq 0,
        # then stall mid-body: the server must close at ~3 s.
        length = 16 * 1024 * 1024 + 41
        head = struct.pack("<I", length) + struct.pack("<Q", 0) + bytes([5])
        t0 = time.time()
        s.sendall(head)
        s.settimeout(15)
        closed_at = None
        try:
            while time.time() - t0 < 15:
                ch = s.recv(4096)
                if not ch:
                    closed_at = time.time() - t0
                    break
        except OSError:
            closed_at = time.time() - t0
        rec("b1-repl-stalled-body-closed", closed_at is not None and closed_at < 10,
            f"closed_at={closed_at if closed_at is None else round(closed_at,2)}s")
        s.close()
    except Exception as e:
        rec("b1-repl-stalled-body-closed", False, f"EXC {e!r}")
    stopall()


def b1():
    b1_pg()
    b1_gw()
    b1_repl()


# ---------------------------------------------------------------- B3
def repl_wrong_proof(timeout=20):
    """One wrong-proof repl handshake with a long client timeout."""
    t0 = time.time()
    try:
        s = W.connect_raw("127.0.0.1", 19523, timeout=timeout)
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
        return time.time() - t0, f"refused-ty={ty2}"
    except Exception as e:
        return time.time() - t0, type(e).__name__


def b3_repl():
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19522",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:19523",
           "--cluster-secret-file", sf, "--max-connections", "700"], "b3-repl")
    waitp(19523)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=40) as ex:
        res = list(ex.map(lambda i: repl_wrong_proof(20), range(40)))
    wall = time.time() - t0
    els = sorted(r[0] for r in res)
    refused = sum(1 for _e, o in res if o.startswith("refused"))
    refused_els = sorted(round(e, 2) for e, o in res if o.startswith("refused"))
    # With the pre-fix check-then-record delay all 40 would be
    # refused within ~1 s. Reserved slots stagger the waits
    # (0,0,0,0,0,1,3,7,15,31,...): only the early slots complete
    # inside the 20 s client timeout; the rest are still riding
    # their reserved delay when the client gives up.
    rec("b3-repl-burst-40", wall > 10 and refused <= 15,
        f"wall={wall:.2f}s min={els[0]:.2f} med={els[20]:.2f} max={els[-1]:.2f} "
        f"refused={refused}/40 refused_els={refused_els} "
        f"outcomes={sorted(set(o for _e, o in res))}")
    stopall()


def scram_attempt(port, timeout=15):
    t0 = time.time()
    try:
        c = W.PgConn("127.0.0.1", port, timeout)
        c.send(W.startup_packet({"user": "esuyo", "database": "postgres"}))
        first = c.read_msg(timeout)
        if first is None or first[0] != "R":
            c.close(); return time.time() - t0, "no-sasl"
        nonce = base64.b64encode(os.urandom(18)).decode()
        bare = f"n=esuyo,r={nonce}"
        c.send(W.frame("p", W.cstr("SCRAM-SHA-256") + struct.pack(">i", len(f"n,,{bare}")) + f"n,,{bare}".encode()))
        cont = c.read_msg(timeout)
        if cont is None or cont[0] != "R":
            c.close(); return time.time() - t0, "no-cont"
        final, _ = W.scram_final("wrong", bare, cont[1][4:], nonce)
        c.send(W.frame("p", final))
        msgs = c.read_until_ready(timeout)
        c.close()
        return time.time() - t0, W.err_summary(msgs)[:60]
    except Exception as e:
        return time.time() - t0, type(e).__name__


def b3_gw():
    sf = secretfile()
    start([NEW_BIN, "--data-dir", ":memory:", "--listen", "127.0.0.1:19524",
           "--auth", "trust", "--role", "leader", "--repl-listen", "127.0.0.1:19525",
           "--cluster-secret-file", sf, "--max-connections", "700"], "b3-gw-be")
    waitp(19525)
    start([GW_BIN, "--listen", "127.0.0.1:19526", "--node", "127.0.0.1:19524@127.0.0.1:19525",
           "--auth", "scram", "--password-file", pwfile("b3gw"),
           "--backend-auth", "trust", "--cluster-secret-file", sf,
           "--max-connections", "700"], "b3-gw")
    waitp(19526)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=40) as ex:
        res = list(ex.map(lambda i: scram_attempt(19526, 15), range(40)))
    wall = time.time() - t0
    els = sorted(r[0] for r in res)
    timeouts = sum(1 for _e, o in res if o == "TimeoutError")
    rec("b3-gateway-burst-40", wall > 10,
        f"wall={wall:.2f}s min={els[0]:.2f} med={els[20]:.2f} max={els[-1]:.2f} "
        f"client-timeouts={timeouts}/40")
    stopall()


def b3():
    b3_repl()
    b3_gw()


# ---------------------------------------------------------------- B2
def val_sql(n, shape):
    rows = ",".join(["(1)"] * n)
    if shape == "cte-count":
        return "WITH v(a) AS (VALUES " + rows + ") SELECT count(*) FROM v"
    return "SELECT * FROM (VALUES " + rows + ") AS v(a)"


def b2_one(binpath, label, n, shape, extra=None):
    stopall()
    argv = [binpath, "--data-dir", ":memory:", "--listen", "127.0.0.1:19530",
            "--auth", "trust", "--max-connections", "60",
            "--statement-timeout-ms", "300000", "--max-message-bytes", "67108864",
            "--repl-listen", "off"]
    if extra:
        argv += extra
    p = start(argv, f"b2-{label}-{n}")
    waitp(19530)
    before = rss(p.pid)
    t0 = time.time()
    sql = val_sql(n, shape)
    # Send in one simple Query; for select_from at 1M the result is
    # streamed rows which we must drain -- read_until_ready handles it.
    try:
        codes, tags = q(19530, sql, timeout=240)
        el = time.time() - t0
        after = rss(p.pid)
        alive = p.poll() is None
        rec(f"b2-{label}-{shape}-{n}", alive,
            f"codes={codes} tags={tags[:4]} t={el:.2f}s rss={before}->{after}kB alive={alive}")
    except Exception as e:
        el = time.time() - t0
        after = rss(p.pid)
        rec(f"b2-{label}-{shape}-{n}", p.poll() is None,
            f"EXC {e!r} t={el:.2f}s rss={before}->{after}kB alive={p.poll() is None}")
    stopall()
    time.sleep(0.3)


def b2():
    for binpath, label in [(OLD_BIN, "old"), (NEW_BIN, "new")]:
        b2_one(binpath, label, 100000, "cte-count")
    for binpath, label in [(OLD_BIN, "old"), (NEW_BIN, "new")]:
        b2_one(binpath, label, 1000000, "cte-count")
    for binpath, label in [(OLD_BIN, "old"), (NEW_BIN, "new")]:
        b2_one(binpath, label, 1000001, "cte-count")
    b2_one(NEW_BIN, "new", 1000000, "select_from")
    b2_one(NEW_BIN, "new", 1000001, "select_from")
    # Memory-limit charge: 1 MiB query budget refuses 100k rows (53200).
    b2_one(NEW_BIN, "new-limit1MiB", 100000, "cte-count",
           extra=["--query-memory-limit-bytes", "1048576"])


# ---------------------------------------------------------------- bench
def bench_one(binpath, mode):
    import psycopg
    stopall()
    p = start([binpath, "--data-dir", ":memory:", "--listen", "127.0.0.1:19540",
               "--auth", "trust", "--repl-listen", "off", "--max-connections", "20"],
              "bench-" + mode)
    waitp(19540)
    dsn = "host=127.0.0.1 port=19540 dbname=postgres user=esuyo"
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE bench (ts TIMESTAMP, x LONG)")
        t0 = time.time()
        if mode == "insert":
            for i in range(100000):
                cur.execute("INSERT INTO bench VALUES ('2026-12-11 10:00:00', %s)", (i,))
        else:
            with cur.copy("COPY bench FROM STDIN") as cp:
                chunk = []
                for i in range(5000000):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\n")
                    if len(chunk) == 100000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))
        el = time.time() - t0
    alive = p.poll() is None
    stopall()
    return el, alive


def bench():
    results = {"old-insert": [], "new-insert": [], "old-copy": [], "new-copy": []}
    for i in range(3):
        for label, binpath in [("old", OLD_BIN), ("new", NEW_BIN)]:
            el, alive = bench_one(binpath, "insert")
            results[f"{label}-insert"].append(round(el, 3))
            print(f"bench {label}-insert run{i} {el:.3f}s alive={alive}", flush=True)
        for label, binpath in [("old", OLD_BIN), ("new", NEW_BIN)]:
            el, alive = bench_one(binpath, "copy")
            results[f"{label}-copy"].append(round(el, 3))
            print(f"bench {label}-copy run{i} {el:.3f}s alive={alive}", flush=True)

    def med(xs):
        return sorted(xs)[len(xs) // 2]

    for mode in ["insert", "copy"]:
        o, n = med(results[f"old-{mode}"]), med(results[f"new-{mode}"])
        delta = (n - o) / o * 100 if o else 0
        rec(f"bench-{mode}", abs(delta) < 3,
            f"old={results[f'old-{mode}']} med={o:.3f} new={results[f'new-{mode}']} "
            f"med={n:.3f} delta={delta:+.1f}%")


try:
    if MODE in ("b1", "all"):
        b1()
    if MODE in ("b3", "all"):
        b3()
    if MODE in ("b2", "all"):
        b2()
    if MODE == "bench":
        bench()
finally:
    stopall()
print("FIXPROOF_DONE", flush=True)
