#!/usr/bin/env python3
"""Job 9 long soak: model-checked mixed workload on one node or a 3-node Raft cluster.

Run on the Linux bench host with PYTHONPATH=$HOME/bench/pyclient.
Every server this script starts is a child of THIS process and is killed by PID only.
"""
import argparse, json, os, pathlib, shutil, signal, subprocess, sys, threading, time
import random
import psycopg

BIN = os.environ.get("ESUYO_BIN", "")
WORK = None
LANE = ""
NODES = {}          # nid -> Node
NODE_ORDER = []     # restart/kill order
WRITE_NID = [None]
PWFILE = None
SECFILE = None
STOP = threading.Event()
PAUSE = threading.Event()
STATE_LOCK = threading.RLock()
WRITE_LOCK = threading.Lock()   # serialises UPDATE/DELETE/txn against the model
MODEL = {}           # id -> (qty, amt)
EVER = set()         # every id ever allocated (incl. ops whose ack was lost)
NEXT_ID = [1]
LAT = []             # (ts, op, seconds, ok)
ERRS = []            # (ts, op, text)
FINDINGS = []
RECORDS = []
CHECK_LOCK = threading.Lock()
BOOT_TS = time.time()
MINUTES = 150
CHECK_EVERY = 900
FAULT_EVERY = 1200
POWER_AT = 6000
ADMIN_ARGS = []

SYMS = ["AAPL", "MSFT", "NVDA", "AMZN", "META"]


def ts():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def finding(msg):
    line = f"{ts()} FINDING lane={LANE} {msg}"
    FINDINGS.append(line)
    print(line, flush=True)
    with open(WORK / "findings.jsonl", "a") as f:
        f.write(line + "\n")


def info(msg):
    print(f"{ts()} lane={LANE} {msg}", flush=True)


BOOTSTRAP_PW = "SoakPassw0rd!"


def dsn(port, user=None, password=None):
    s = f"host=127.0.0.1 port={port} dbname=esuyo connect_timeout=5"
    s += f" user={user or 'esuyo'}"
    if password is None and (user is None or user == "esuyo"):
        password = BOOTSTRAP_PW
    if password:
        s += f" password={password}"
    return s


def connect(port, user=None, password=None):
    c = psycopg.connect(dsn(port, user, password), autocommit=True)
    with c.cursor() as cur:
        cur.execute("SET statement_timeout = '30s'")
    return c


class Node:
    def __init__(self, nid, pg, data, extra, raft=False, metrics=None):
        self.nid, self.pg, self.data, self.extra = nid, pg, data, extra
        self.raft, self.metrics = raft, metrics
        self.proc = None
        self.log = WORK / f"node-{nid}.log"
        self.restarts = 0

    def argv(self):
        a = [str(BIN), "--data-dir", str(self.data), "--listen", f"127.0.0.1:{self.pg}",
             "--auth", "scram", "--password-file", str(PWFILE), "--user", "esuyo",
             "--wal-sync", "batch", "--statement-timeout-ms", "0"]
        if self.metrics:
            a += ["--metrics-listen", f"127.0.0.1:{self.metrics}"]
        if self.raft:
            a += ["--cluster-secret-file", str(SECFILE)]
        return a + list(self.extra)

    def start(self):
        if self.proc is not None and self.proc.poll() is None:
            return
        lf = open(self.log, "ab")
        self.proc = subprocess.Popen(self.argv(), stdout=lf, stderr=lf,
                                     stdin=subprocess.DEVNULL, start_new_session=False,
                                     close_fds=True, cwd=str(WORK))
        self.restarts += 1
        info(f"started node {self.nid} pg={self.pg} pid={self.proc.pid}")
        wait_up(self.pg, self.proc, 180)

    def kill9(self):
        p = self.proc
        if p is not None and p.poll() is None:
            p.kill()                      # SIGKILL our own child PID only
            try:
                p.wait(timeout=15)
            except Exception:
                pass
        self.proc = None

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def procstat(self):
        if not self.alive():
            return {"alive": False}
        pid = self.proc.pid
        try:
            txt = pathlib.Path(f"/proc/{pid}/status").read_text()
            d = {}
            for line in txt.splitlines():
                k, _, v = line.partition(":")
                if k in ("VmRSS", "Threads", "FDSize"):
                    d[k] = v.strip()
            return {"alive": True, "pid": pid, **d}
        except Exception as e:
            return {"alive": True, "pid": pid, "error": str(e)}


def wait_up(port, proc=None, timeout=180):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server on {port} exited rc={proc.returncode}")
        try:
            with connect(port) as c:
                c.execute("SELECT 1")
            return
        except Exception as e:
            last = e
            time.sleep(0.25)
    raise RuntimeError(f"server on {port} not up in {timeout}s: {last}")


def node_role(nid):
    n = NODES[nid]
    if not n.alive():
        return None
    try:
        with connect(n.pg) as c:
            r = c.execute("SHOW esuyo_role").fetchone()
            return r[0] if r else None
    except Exception:
        return None


def choose_writer():
    if LANE == "single":
        return 1 if NODES[1].alive() else None
    for nid in NODE_ORDER:
        if node_role(nid) == "leader":
            return nid
    return None


def wait_writer(timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout and not STOP.is_set():
        w = choose_writer()
        if w is not None:
            WRITE_NID[0] = w
            return w
        time.sleep(0.5)
    return None


def wp():
    w = WRITE_NID[0]
    if w is not None and not NODES[w].alive():
        WRITE_NID[0] = choose_writer()
        w = WRITE_NID[0]
    return NODES[w].pg if w is not None else None


def writer_monitor():
    """Keep WRITE_NID pointed at the current leader (Raft elects without us)."""
    while not STOP.is_set():
        try:
            w = choose_writer()
            if w is not None:
                WRITE_NID[0] = w
        except Exception:
            pass
        time.sleep(1)


def setup():
    """Create tables and the static side table on the leader; seed roles."""
    for attempt in range(120):
        w = wait_writer(10)
        if w is None:
            time.sleep(0.5)
            continue
        try:
            with connect(NODES[w].pg) as c:
                c.execute("CREATE TABLE IF NOT EXISTS m (ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, amt BIGINT)")
                c.execute("CREATE TABLE IF NOT EXISTS side (ts TIMESTAMP, sym SYMBOL, bid BIGINT, ask BIGINT)")
                n = c.execute("SELECT COUNT(*) FROM side").fetchone()[0]
                if n == 0:
                    rows = []
                    for s in SYMS:
                        for i in range(6):
                            rows.append((f"2026-12-11 09:{i:02d}:00", s, 10000 + i, 10002 + i))
                    vals = ",".join("('%s','%s',%d,%d)" % r for r in rows)
                    c.execute("INSERT INTO side VALUES " + vals)
                try:
                    c.execute("CREATE ROLE soaken LOGIN PASSWORD 'SoakPassw0rd!'")
                except psycopg.Error as e:
                    if "already exists" not in str(e).lower():
                        finding(f"role create failed: {e}")
                for t in ("m", "side"):
                    try:
                        c.execute(f"GRANT SELECT ON {t} TO soaken")
                    except psycopg.Error as e:
                        finding(f"grant select {t} failed: {e}")
            WRITE_NID[0] = w
            info(f"setup done writer={w} attempt={attempt}")
            return
        except Exception as e:
            msg = str(e)
            if any(x in msg for x in ("leader", "40001", "connection", "Leader", "25006")):
                time.sleep(0.5)
                continue
            raise
    raise RuntimeError("setup did not succeed in 120 attempts")


def alloc(n):
    with STATE_LOCK:
        ids = list(range(NEXT_ID[0], NEXT_ID[0] + n))
        NEXT_ID[0] += n
        EVER.update(ids)
        return ids


def row_for(i):
    return (f"2026-12-11 10:00:00", SYMS[i % len(SYMS)], float(i) + 0.5, i, i * 10)


def add_model(rows):
    with STATE_LOCK:
        for (i, qty, amt) in rows:
            MODEL[i] = (qty, amt)


def pick_existing():
    with STATE_LOCK:
        if not MODEL:
            return None
        return random.choice(list(MODEL.keys()))


def record(op, t0, ok, err=None):
    LAT.append((time.time(), op, time.time() - t0, ok))
    if not ok and err:
        ERRS.append((time.time(), op, str(err)[:300]))
        if len(ERRS) > 5000:
            del ERRS[:2500]


def do_insert(conn, n):
    ids = alloc(n)
    vals = []
    for i in ids:
        ts, sym, px, qty, amt = row_for(i)
        vals.append((ts, i, sym, px, qty, amt))
    if n == 1:
        conn.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", vals[0])
    else:
        ph = ",".join(["(%s,%s,%s,%s,%s,%s)"] * n)
        flat = [v for r in vals for v in r]
        conn.execute("INSERT INTO m VALUES " + ph, flat)
    add_model([(i, q, a) for (_, i, _, _, q, a) in vals])


def do_executemany(conn, n=12):
    ids = alloc(n)
    vals = [(row_for(i)[0], i, row_for(i)[1], row_for(i)[2], row_for(i)[3], row_for(i)[4]) for i in ids]
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", vals)
    add_model([(i, q, a) for (_, i, _, _, q, a) in vals])


def do_copy(conn, n=40):
    ids = alloc(n)
    vals = [(row_for(i)[0], i, row_for(i)[1], row_for(i)[2], row_for(i)[3], row_for(i)[4]) for i in ids]
    with conn.cursor() as cur:
        with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
            for v in vals:
                cp.write_row(v)
    add_model([(i, q, a) for (_, i, _, _, q, a) in vals])


def do_update(conn):
    with WRITE_LOCK:
        i = pick_existing()
        if i is None:
            return
        with STATE_LOCK:
            q, a = MODEL.get(i, (None, None))
        if q is None:
            return
        d = random.randint(1, 5)
        with conn.cursor() as cur:
            cur.execute("UPDATE m SET qty = %s, amt = %s WHERE id = %s", (q + d, a + d * 10, i))
            rc = cur.rowcount
        with STATE_LOCK:
            if rc:
                MODEL[i] = (q + d, a + d * 10)
            else:
                finding(f"UPDATE id={i} acked but rowcount=0 (model has it)")


def do_delete(conn):
    with WRITE_LOCK:
        i = pick_existing()
        if i is None:
            return
        with conn.cursor() as cur:
            cur.execute("DELETE FROM m WHERE id = %s", (i,))
            rc = cur.rowcount
        with STATE_LOCK:
            existed = MODEL.pop(i, None)
            if existed is not None and not rc:
                finding(f"DELETE id={i} acked but rowcount=0 (model had it)")


def do_txn(conn, rollback=False):
    with WRITE_LOCK:
        ids = alloc(3)
        vals = [(row_for(i)[0], i, row_for(i)[1], row_for(i)[2], row_for(i)[3], row_for(i)[4]) for i in ids]
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            for v in vals:
                cur.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", v)
            vi = vals[-1][1]
            cur.execute("UPDATE m SET qty=qty+1, amt=amt+10 WHERE id=%s", (vi,))
            cur.execute("ROLLBACK" if rollback else "COMMIT")
        if not rollback:
            upd = [(i, q, a) for (_, i, _, _, q, a) in vals]
            upd[-1] = (vi, upd[-1][1] + 1, upd[-1][2] + 10)
            add_model(upd)


READS = [
    "SELECT sym, COUNT(*), SUM(qty) FROM m GROUP BY sym ORDER BY sym",
    "SELECT ts, sym, AVG(px) FROM m SAMPLE BY 1m ORDER BY ts, sym LIMIT 50",
    "SELECT sym, ts, px FROM m LATEST ON ts PARTITION BY sym ORDER BY sym",
    "SELECT t.sym, t.ts, t.px, q.ask FROM m t ASOF JOIN side q ON (t.sym = q.sym) ORDER BY t.ts, t.sym LIMIT 100",
    "SELECT id, SUM(qty) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) FROM m ORDER BY id LIMIT 100",
    "SELECT id, qty, amt FROM m ORDER BY id DESC LIMIT 20",
]


def do_read(conn):
    q = random.choice(READS)
    with conn.cursor() as cur:
        cur.execute(q)
        cur.fetchall()


def do_role_read(port):
    with connect(port, "soaken", "SoakPassw0rd!") as c:
        with c.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM m")
            cur.fetchone()
        # negative privilege probe: a SELECT-only role must be refused a write
        try:
            with c.cursor() as cur:
                cur.execute("INSERT INTO m (ts,id,sym,px,qty,amt) VALUES ('2026-12-11 10:00:00', -999, 'AAPL', 1, 1, 1)")
            finding("role-restricted client was able to INSERT (expected 42501)")
        except psycopg.Error:
            pass


WRITE_OPS = ["single", "multi", "many", "copy", "update", "delete", "txn", "txnrb"]


def worker(wid):
    rng = random.Random(1000 + wid)
    conn = None
    conn_key = None
    while not STOP.is_set():
        if PAUSE.is_set():
            time.sleep(0.05)
            continue
        port = wp()
        if port is None:
            time.sleep(0.4)
            continue
        op = rng.choice(WRITE_OPS + ["read", "read", "read", "role"])
        t0 = time.time()
        ok = True
        err = None
        try:
            if op == "role":
                do_role_read(port)
            else:
                if conn is None or conn_key != (port, WRITE_NID[0]):
                    if conn is not None:
                        try: conn.close()
                        except Exception: pass
                    conn = connect(port)
                    conn_key = (port, WRITE_NID[0])
                if op == "single": do_insert(conn, 1)
                elif op == "multi": do_insert(conn, 5)
                elif op == "many": do_executemany(conn)
                elif op == "copy": do_copy(conn)
                elif op == "update": do_update(conn)
                elif op == "delete": do_delete(conn)
                elif op == "txn": do_txn(conn, False)
                elif op == "txnrb": do_txn(conn, True)
                elif op == "read": do_read(conn)
        except Exception as e:
            ok = False
            err = e
            if conn is not None:
                try: conn.close()
                except Exception: pass
                conn = None
            msg = str(e)
            expected = any(x in msg for x in (
                "connection", "Connection", "server closed", "EOF", "restart",
                "25006", "not the leader", "leader", "40001", "25P02", "23505",
                "42501", "timeout", "timed out", "broken pipe", "reset by peer",
                "57P01", "current transaction is aborted"))
            if not expected:
                finding(f"worker {wid} op={op} unexpected error: {msg[:200]}")
        dt = time.time() - t0
        record(op, t0, ok, err)
        if dt > 30:
            finding(f"worker {wid} op={op} took {dt:.1f}s (>30s hang threshold)")
        time.sleep(rng.uniform(0.001, 0.02))


def fetch_rows(port):
    out = {}
    with connect(port) as c:
        with c.cursor() as cur:
            cur.execute("SELECT id, qty, amt FROM m ORDER BY id")
            for i, q, a in cur:
                out[int(i)] = (int(q), int(a))
    return out


def proc_metrics(n):
    st = n.procstat()
    d = {}
    try:
        d["data_mb"] = round(sum(p.stat().st_size for p in n.data.rglob("*") if p.is_file()) / 1048576, 2)
    except Exception:
        d["data_mb"] = -1
    return {**st, **d}


def run_admin(args, timeout=600):
    try:
        p = subprocess.run([str(BIN), "admin"] + [str(a) for a in args],
                           capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()[-2000:]
    except subprocess.TimeoutExpired:
        return 124, "admin command timed out"


def check_interval(k):
    """Model comparison, verify-data, backup/restore/verify-data, metrics."""
    with CHECK_LOCK:
        info(f"check #{k} begin")
        w = wait_writer(180)
        if w is None:
            finding(f"check {k}: no writer available")
            return
        PAUSE.set()
        time.sleep(2)          # let in-flight statements finish before comparing
        port = NODES[w].pg
        rec = {"k": k, "elapsed": time.time() - BOOT_TS, "checks": {}}
        # 1. compare every node against the model
        for nid in NODE_ORDER:
            n = NODES[nid]
            if not n.alive():
                rec["checks"][f"node{nid}"] = {"alive": False}
                continue
            try:
                rows = fetch_rows(n.pg)
            except Exception as e:
                finding(f"check {k} node {nid} fetch failed: {e}")
                rec["checks"][f"node{nid}"] = {"fetch_error": str(e)[:200]}
                continue
            with STATE_LOCK:
                expected = dict(MODEL)
            missing = sorted(set(expected) - set(rows))[:20]   # ACKED row lost: hard finding
            all_extra = set(rows) - set(expected)
            extra = sorted(i for i in all_extra if i not in EVER)[:20]  # phantom: hard finding
            recovered = len(all_extra) - sum(1 for i in all_extra if i in EVER)
            wrong = []
            for i in expected:
                if i in rows and rows[i] != expected[i]:
                    wrong.append([i, expected[i], rows[i]])
                    if len(wrong) >= 20: break
            nbad = len(set(expected) - set(rows)) + len(extra) + len(wrong)
            if nbad:
                finding(f"check {k} node {nid} DIVERGENCE count={len(rows)} model={len(expected)} "
                        f"missing={missing} phantom={extra} wrong={wrong}")
            else:
                info(f"check {k} node {nid} OK count={len(rows)} sum_qty={sum(v[0] for v in rows.values())} "
                     f"sum_amt={sum(v[1] for v in rows.values())} recovered_unacked={recovered}")
            rc, out = run_admin(["verify-data", str(n.data)])
            rec["checks"][f"node{nid}"] = {
                "alive": True, "count": len(rows), "model": len(expected),
                "mismatches": nbad, "recovered_unacked": recovered,
                "verify-data-rc": rc, "verify-data": out[-500:],
                "proc": proc_metrics(n)}
            if rc != 0:
                finding(f"check {k} node {nid} admin verify-data rc={rc}: {out[-500:]}")
        # 2. online backup -> verify -> restore -> verify-data (scratch)
        dest = WORK / "backups" / f"bk-{k}"
        scratch = WORK / "restores" / f"rs-{k}"
        dest.parent.mkdir(exist_ok=True)
        scratch.parent.mkdir(exist_ok=True)
        rc, out = run_admin(["backup", "--online", str(dest), "--addr", f"127.0.0.1:{port}",
                             "--user", "esuyo", "--password-file", str(PWFILE)], timeout=900)
        brec = {"backup-rc": rc, "backup": out[-600:]}
        if rc == 0:
            rc2, out2 = run_admin(["verify", str(dest)])
            brec.update({"verify-rc": rc2, "verify": out2[-400:]})
            if rc2 != 0:
                finding(f"check {k} backup verify rc={rc2}: {out2[-400:]}")
            rc3, out3 = run_admin(["restore", str(dest), str(scratch)], timeout=900)
            brec.update({"restore-rc": rc3, "restore": out3[-400:]})
            if rc3 == 0:
                rc4, out4 = run_admin(["verify-data", str(scratch)])
                brec.update({"restore-verify-data-rc": rc4, "restore-verify-data": out4[-400:]})
                if rc4 != 0:
                    finding(f"check {k} restored verify-data rc={rc4}: {out4[-400:]}")
                try:
                    rr = fetch_rows_local(scratch)
                    with STATE_LOCK: expected = dict(MODEL)
                    if rr != expected:
                        finding(f"check {k} RESTORED TREE DIVERGED rows={len(rr)} model={len(expected)}")
                    else:
                        info(f"check {k} restored tree OK rows={len(rr)}")
                except Exception as e:
                    finding(f"check {k} restored tree fetch failed: {e}")
            else:
                finding(f"check {k} restore rc={rc3}: {out3[-400:]}")
        else:
            finding(f"check {k} online backup rc={rc}: {out[-600:]}")
        rec["backup"] = brec
        # 3. latency percentiles since previous check
        now = time.time()
        with STATE_LOCK:
            window = [x for x in LAT if x[0] > now - CHECK_EVERY]
        vals = sorted(x[2] for x in window)
        if vals:
            def pct(p): return round(vals[min(len(vals) - 1, int(p * len(vals)))], 4)
            rec["latency"] = {"n": len(vals), "p50": pct(.5), "p95": pct(.95),
                              "p99": pct(.99), "max": round(vals[-1], 3),
                              "errors": sum(1 for x in window if not x[3])}
        du = shutil.disk_usage(str(WORK))
        rec["disk_free_gb"] = round(du.free / 2**30, 2)
        # cleanup scratch to control disk
        shutil.rmtree(scratch, ignore_errors=True)
        RECORDS.append(rec)
        (WORK / "checks.jsonl").write_text("\n".join(json.dumps(r) for r in RECORDS) + "\n")
        info(f"check #{k} done: {json.dumps(rec.get('latency', {}))}")
        PAUSE.clear()


def fetch_rows_local(data):
    """Start a temporary server on a scratch tree, fetch rows, kill it by PID."""
    p = subprocess.Popen([str(BIN), "--data-dir", str(data), "--listen", "127.0.0.1:22649",
                          "--auth", "trust"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_up(22649, p, 120)
        return fetch_rows(22649)
    finally:
        if p.poll() is None:
            p.kill()
            try: p.wait(timeout=10)
            except Exception: pass


def fault(k):
    with CHECK_LOCK:
        info(f"fault #{k} begin elapsed={time.time()-BOOT_TS:.0f}s")
        if LANE == "single":
            n = NODES[1]
            n.kill9()
            time.sleep(3)
            try: n.start(); WRITE_NID[0] = 1
            except Exception as e: finding(f"fault {k} single restart failed: {e}")
        else:
            w = choose_writer()
            # alternate: follower, leader, follower
            if k % 3 == 0:
                target = next((x for x in NODE_ORDER if x != w and NODES[x].alive()), None)
            else:
                target = w
            if target is None:
                finding(f"fault {k} no target for kill")
                return
            NODES[target].kill9()
            time.sleep(3)
            try:
                NODES[target].start()
            except Exception as e:
                finding(f"fault {k} node {target} restart failed: {e}")
            nw = wait_writer(180)
            if nw is None:
                finding(f"fault {k} no leader after restart")
            else:
                WRITE_NID[0] = nw
        info(f"fault #{k} done writer={WRITE_NID[0]}")


def power_loss():
    with CHECK_LOCK:
        info("power-loss: SIGKILL all nodes")
        for nid in NODE_ORDER:
            NODES[nid].kill9()
        time.sleep(5)
        for nid in NODE_ORDER:
            try: NODES[nid].start()
            except Exception as e: finding(f"power-loss restart node {nid} failed: {e}")
        w = wait_writer(240)
        if w is None:
            finding("power-loss: no writer after restart")
        else:
            WRITE_NID[0] = w
            time.sleep(5)
            info(f"power-loss recovered writer={w}")


def negative_control():
    """Show that the comparison check FAILS on a deliberately wrong model."""
    port = wp()
    rows = fetch_rows(port)
    wrong = {}
    if rows:
        k = next(iter(rows))
        wrong = dict(rows)
        q, a = wrong[k]
        wrong[k] = (q + 999, a + 999)
    nbad = len(set(wrong) ^ set(rows)) + sum(1 for i in wrong if i in rows and wrong[i] != rows[i])
    info(f"negative-control model-vs-db examined N={len(rows)} injected=1 detected={nbad}")
    if nbad != 1:
        finding(f"NEGATIVE CONTROL FAILED: injected 1 discrepancy, detected {nbad}")
    # verify-data negative control: corrupt a byte in a stopped scratch copy
    nc = WORK / "negctl"
    shutil.rmtree(nc, ignore_errors=True)
    nc.mkdir(parents=True)
    d = nc / "data"
    p = subprocess.Popen([str(BIN), "--data-dir", str(d), "--listen", "127.0.0.1:22648",
                          "--auth", "trust"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_up(22648, p, 120)
        with connect(22648) as c:
            c.execute("CREATE TABLE nc (ts TIMESTAMP, id BIGINT, v BIGINT)")
            c.execute("INSERT INTO nc VALUES ('2026-12-11 10:00:00',1,12345),('2026-12-11 10:01:00',2,67890)")
    finally:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=20)
            except Exception:
                p.kill(); p.wait(timeout=10)
    cols = [p for p in d.rglob("v") if not p.is_dir()]
    sidecars = list(d.rglob(".checksums*"))
    corrupted = False
    if cols and sidecars:
        target = cols[0]
        b = bytearray(target.read_bytes())
        if len(b) > 8:
            b[0] ^= 0xFF
            target.write_bytes(b)
            corrupted = True
    if corrupted:
        rc, out = run_admin(["verify-data", str(d)])
        info(f"negative-control verify-data corrupted=1 sidecars={len(sidecars)} rc={rc} out={out[-300:]}")
        if rc == 0:
            finding("NEGATIVE CONTROL FAILED: verify-data accepted a bit-flipped column file")
    else:
        info(f"negative-control verify-data skipped cols={len(cols)} sidecars={len(sidecars)}")
    shutil.rmtree(nc, ignore_errors=True)


def watchdog():
    """Report unexpected child exits (crashes)."""
    while not STOP.is_set():
        for nid in NODE_ORDER:
            n = NODES[nid]
            p = n.proc
            if p is not None and p.poll() is not None:
                finding(f"node {nid} exited rc={p.returncode} unexpectedly (pid {p.pid})")
                n.proc = None
        time.sleep(5)


def main():
    global BIN, WORK, LANE, MINUTES, CHECK_EVERY, FAULT_EVERY, POWER_AT, PWFILE, SECFILE, ADMIN_ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--lane", choices=["single", "raft"], required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--bin", required=True)
    ap.add_argument("--minutes", type=int, default=150)
    ap.add_argument("--check-every", type=int, default=900)
    ap.add_argument("--fault-every", type=int, default=1200)
    ap.add_argument("--power-at", type=int, default=6000)
    ap.add_argument("--workers", type=int, default=5)
    a = ap.parse_args()
    LANE, WORK, BIN = a.lane, pathlib.Path(a.work).resolve(), pathlib.Path(a.bin)
    MINUTES, CHECK_EVERY, FAULT_EVERY, POWER_AT = a.minutes, a.check_every, a.fault_every, a.power_at
    WORK.mkdir(parents=True, exist_ok=True)
    (WORK / "backups").mkdir(exist_ok=True)
    (WORK / "restores").mkdir(exist_ok=True)
    PWFILE = WORK / "pw.txt"
    PWFILE.write_text("SoakPassw0rd!\n")
    SECFILE = WORK / "secret.txt"
    SECFILE.write_text("job9-cluster-secret-2026\n")
    os.chmod(PWFILE, 0o600)
    os.chmod(SECFILE, 0o600)
    if LANE == "single":
        NODES[1] = Node(1, 22600, WORK / "data-single", ["--metrics-listen", "127.0.0.1:22620"])
        NODE_ORDER.append(1)
    else:
        pgs = {1: 22601, 2: 22602, 3: 22603}
        ras = {1: 22611, 2: 22612, 3: 22613}
        mets = {1: 22621, 2: 22622, 3: 22623}
        peers = {nid: [f"{p}=127.0.0.1:{pgs[p]}@127.0.0.1:{ras[p]}" for p in (1, 2, 3)]
                 for nid in (1, 2, 3)}
        for nid in (1, 2, 3):
            extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{ras[nid]}",
                     "--metrics-listen", f"127.0.0.1:{mets[nid]}",
                     "--raft-election-timeout-ms", "500-1000"]
            for pr in peers[nid]:
                extra += ["--raft-peer", pr]
            NODES[nid] = Node(nid, pgs[nid], WORK / f"data-raft-{nid}", extra, raft=True)
            NODE_ORDER.append(nid)
    info(f"START lane={LANE} minutes={MINUTES} bin={BIN}")
    t_start = time.time()
    next_check = CHECK_EVERY
    next_fault = FAULT_EVERY
    did_power = False
    ci = 0
    fi = 0
    try:
        for nid in NODE_ORDER:
            NODES[nid].start()
        setup()
        # The model negative control is run separately once rows exist
        # (scripts/job9_soak/negctl.py); running it here at N=0 proves nothing.
        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(a.workers)]
        for t in threads: t.start()
        wt = threading.Thread(target=watchdog, daemon=True); wt.start()
        wm = threading.Thread(target=writer_monitor, daemon=True); wm.start()
        t_start = time.time()
        while not STOP.is_set() and time.time() - t_start < MINUTES * 60:
            time.sleep(2)
            el = time.time() - t_start
            if el >= POWER_AT and not did_power:
                did_power = True
                power_loss()
                next_check = el + CHECK_EVERY
                next_fault = el + FAULT_EVERY
            if el >= next_check:
                ci += 1
                check_interval(ci)
                next_check = el + CHECK_EVERY
            if el >= next_fault:
                fi += 1
                fault(fi)
                next_fault = el + FAULT_EVERY
    except Exception as e:
        PAUSE.clear()
        finding(f"harness fatal: {type(e).__name__}: {e}")
    finally:
        PAUSE.clear()
        STOP.set()
        time.sleep(1)
        elapsed = time.time() - BOOT_TS
        # final check
        try:
            check_interval(ci + 1)
        except Exception as e:
            finding(f"final check failed: {e}")
        vals = sorted(x[2] for x in LAT)
        summary = {
            "lane": LANE, "elapsed_s": elapsed, "planned_s": MINUTES * 60,
            "checks": ci + 1, "faults": fi, "power_loss": did_power,
            "ops": len(LAT), "errors": len(ERRS), "findings": FINDINGS,
            "model_rows": len(MODEL),
            "latency_p50": vals[len(vals)//2] if vals else None,
            "latency_p99": vals[int(len(vals)*.99)] if vals else None,
            "latency_max": vals[-1] if vals else None,
        }
        (WORK / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        (WORK / "errors.jsonl").write_text("\n".join(json.dumps(e) for e in ERRS[-2000:]) + "\n")
        info("SUMMARY " + json.dumps({k: v for k, v in summary.items() if k != "findings"}))
        for nid in NODE_ORDER:
            NODES[nid].kill9()
        info("cleanup: all own server PIDs killed")


if __name__ == "__main__":
    main()
