#!/usr/bin/env python3
"""Round-3 VALUES crash proof + deep nesting on the wire.

Self-starts loopback servers; ports 19420-19422. Kills only its own PIDs.
Usage: wf3_values.py <esuyo-server> <esuyo-gateway> [values|deep|all]
"""
import json, os, signal, socket, struct, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "review_wirefuzz"))
import wirefuzz as W

BIN = sys.argv[1]
GW = sys.argv[2] if len(sys.argv) > 2 else None
MODE = sys.argv[3] if len(sys.argv) > 3 else "all"
RUN = "/dev/shm/wf3/results"
os.makedirs(RUN, exist_ok=True)
OUT = os.path.join(RUN, "values.jsonl")
SECRET = "wirefuzz-cluster-secret-7f3a"

procs = []
def start_server(port, secret=False, repl=None, extra=None):
    argv = [BIN, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
            "--auth", "trust", "--max-connections", "60",
            "--statement-timeout-ms", "180000", "--max-message-bytes", "67108864"]
    if repl:
        argv += ["--role", "leader", "--repl-listen", f"127.0.0.1:{repl}"]
        sf = os.path.join(RUN, "cluster.secret")
        open(sf, "w").write(SECRET)
        argv += ["--cluster-secret-file", sf]
    else:
        argv += ["--repl-listen", "off"]
    if extra:
        argv += extra
    log = open(os.path.join(RUN, f"srv-{port}.log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p)
    waitp(port)
    return p

def start_gw(port, node, secret=False):
    argv = [GW, "--listen", f"127.0.0.1:{port}", "--node", node,
            "--auth", "trust", "--backend-auth", "trust", "--max-connections", "60"]
    if secret:
        sf = os.path.join(RUN, "cluster.secret")
        open(sf, "w").write(SECRET)
        argv += ["--cluster-secret-file", sf]
    log = open(os.path.join(RUN, f"gw-{port}.log"), "wb")
    p = subprocess.Popen(argv, stdout=log, stderr=log, start_new_session=True)
    procs.append(p)
    waitp(port)
    return p

def waitp(port):
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1); s.close(); return True
        except OSError:
            time.sleep(0.2)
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
    procs.clear()

def rss(pid):
    try:
        for l in open(f"/proc/{pid}/status"):
            if l.startswith("VmRSS:"): return int(l.split()[1])
    except Exception: pass
    return -1

def rec(case, ok, detail=""):
    row = {"phase": "wf3-values", "case": case, "ok": bool(ok), "detail": str(detail)[:1200]}
    with open(OUT, "a") as fh: fh.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)
    return row

def q(port, sql, timeout=180):
    c = W.pg_connect("127.0.0.1", port, timeout=min(timeout, 30))
    c.read_until_ready(30)
    t0 = time.time()
    c.send(W.frame("Q", W.cstr(sql)))
    msgs = c.read_until_ready(timeout)
    el = time.time() - t0
    c.close()
    codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
    return codes, [t for t, _ in msgs], el

def shapes(n):
    rows = ",".join(["(1)"] * n)
    return {
        "standalone": "VALUES " + rows,
        "select_from": "SELECT * FROM (VALUES " + rows + ") AS v(a)",
        "cte": "WITH v(a) AS (VALUES " + rows + ") SELECT count(*) FROM v",
        "union_operand": "SELECT 1 UNION ALL VALUES " + rows,
        "insert_select": "CREATE TABLE t(ts TIMESTAMP,x LONG); INSERT INTO t SELECT '2026-12-11 10:00:00',a FROM (VALUES " + rows + ") AS v(a)",
        "copy_select": "COPY (SELECT * FROM (VALUES " + rows + ") AS v(a)) TO STDOUT",
    }

def wire_values():
    for n in (30000, 100000, 1000000, 1000001):
        for name, sql in shapes(n).items():
            p = start_server(19420)
            before = rss(p.pid)
            try:
                codes, tags, el = q(19420, sql, timeout=180)
                after = rss(p.pid)
                alive = p.poll() is None
                if alive:
                    try:
                        c2, t2, _ = q(19420, "SELECT 1", timeout=15)
                        if c2: alive = False
                    except Exception as e:
                        alive = False
                rec(f"wire-{name}-{n}", alive,
                    f"codes={codes} tags={tags[:5]} t={el:.2f}s rss={before}->{after}kB alive={alive} rc={p.poll()}")
            except Exception as e:
                time.sleep(0.4)
                logtail = ""
                try: logtail = open(os.path.join(RUN, "srv-19420.log"), errors="replace").read()[-300:]
                except Exception: pass
                rec(f"wire-{name}-{n}", p.poll() is None,
                    f"EXC {e!r} alive={p.poll() is None} rc={p.poll()} log={logtail!r}")
            finally:
                stopall()
                time.sleep(0.2)

def gw_values():
    if not GW: return
    for n in (30000, 100000, 1000000, 1000001):
        sql = shapes(n)["select_from"]
        be = start_server(19421, secret=True, repl=19424)
        gw = start_gw(19422, "127.0.0.1:19421@127.0.0.1:19424", secret=True)
        try:
            codes, tags, el = q(19422, sql, timeout=180)
            rec(f"gw-{n}", be.poll() is None and gw.poll() is None,
                f"codes={codes} tags={tags[:5]} t={el:.2f}s backend-alive={be.poll() is None} gw-alive={gw.poll() is None}")
        except Exception as e:
            time.sleep(0.4)
            rec(f"gw-{n}", be.poll() is None and gw.poll() is None,
                f"EXC {e!r} backend-alive={be.poll() is None} rc={be.poll()} gw-alive={gw.poll() is None}")
        finally:
            stopall()
            time.sleep(0.2)

def ext_values():
    # Raw extended protocol Parse/Bind/Execute (what psycopg prepared uses).
    for n in (30000, 1000000, 1000001):
        sql = "SELECT count(*) FROM (VALUES " + ",".join(["(1)"] * n) + ") AS v(a)"
        p = start_server(19420)
        before = rss(p.pid)
        try:
            c = W.pg_connect("127.0.0.1", 19420, timeout=30)
            c.read_until_ready(30)
            t0 = time.time()
            c.send(W.parse_msg("stmt", sql) + W.bind_msg("p", "stmt") + W.exec_msg("p") + W.frame("S", b""))
            msgs = c.read_until_ready(180)
            el = time.time() - t0
            codes = [W.parse_error(b).get("C") for t, b in msgs if t == "E"]
            tags = [t for t, _ in msgs]
            c.close()
            alive = p.poll() is None
            after = rss(p.pid)
            rec(f"extended-{n}", alive, f"codes={codes} tags={tags[:6]} t={el:.2f}s rss={before}->{after}kB alive={alive}")
        except Exception as e:
            rec(f"extended-{n}", p.poll() is None, f"EXC {e!r} alive={p.poll() is None}")
        finally:
            stopall(); time.sleep(0.2)
    # psycopg explicit PREPARE/EXECUTE if available
    try:
        import psycopg
        for n in (1000000, 1000001):
            p = start_server(19420)
            before = rss(p.pid)
            try:
                with psycopg.connect("host=127.0.0.1 port=19420 dbname=postgres user=esuyo", autocommit=True) as conn:
                    cur = conn.cursor()
                    rows = ",".join(["(1)"] * n)
                    t0 = time.time()
                    cur.execute("PREPARE pv AS SELECT count(*) FROM (VALUES " + rows + ") AS v(a)")
                    cur.execute("EXECUTE pv")
                    val = cur.fetchone()
                    el = time.time() - t0
                after = rss(p.pid)
                rec(f"psycopg-prepared-{n}", p.poll() is None,
                    f"val={val} t={el:.2f}s rss={before}->{after}kB alive={p.poll() is None}")
            except Exception as e:
                rec(f"psycopg-prepared-{n}", p.poll() is None, f"EXC {e!r}")
            finally:
                stopall(); time.sleep(0.2)
    except ImportError as e:
        rec("psycopg-available", False, f"import failed: {e}")

def deep():
    kinds = {
        "subquery": lambda d: "SELECT " * 0 + _subq(d),
        "case": lambda d: "CASE " * d + "WHEN true THEN 1 END" + " END" * (d - 1) if d else "1",
        "paren": lambda d: "(" * d + "SELECT 1" + ")" * d,
        "array": lambda d: "ARRAY[" * d + "1" + "]" * d,
        "json": lambda d: _json(d),
        "not": lambda d: "NOT " * d + "true",
        "cast": lambda d: "CAST(" * d + "1" + " AS LONG)" * d,
    }
    for name, mk in kinds.items():
        for d in (128, 255, 256, 1000, 5000):
            p = start_server(19420)
            try:
                sql = "SELECT " + mk(d) if name != "paren" else mk(d)
                codes, tags, el = q(19420, sql, timeout=60)
                rec(f"deep-{name}-{d}", p.poll() is None,
                    f"codes={codes} tags={tags[:5]} t={el:.2f}s alive={p.poll() is None}")
            except Exception as e:
                rec(f"deep-{name}-{d}", p.poll() is None, f"EXC {e!r} alive={p.poll() is None}")
            finally:
                stopall(); time.sleep(0.1)

def _subq(d):
    if d == 0: return "1"
    return "SELECT * FROM (" + _subq(d - 1) + ")"

def _json(d):
    s = "1"
    for _ in range(d): s = '{"a":' + s + "}"
    return "'" + s + "'::json"

try:
    if MODE in ("values", "all"):
        wire_values(); gw_values(); ext_values()
    if MODE in ("deep", "all"):
        deep()
finally:
    stopall()
print("WF3_VALUES_DONE", flush=True)
