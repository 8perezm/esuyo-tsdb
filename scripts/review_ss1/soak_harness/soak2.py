#!/usr/bin/env python3
"""Soak2: Jepsen-style classified soak (fixes the job-9 harness flaws).

Job-9 flaws fixed here:
  1. Every op outcome is classified ACKED / DEFINITE-FAILED / INDETERMINATE
     (timeout, reset, 40001, leader change mid-commit, ...). The model is
     updated only under the matching transition; indeterminate ops land in
     the oracle's indeterminate categories, never silently in the model.
  2. Proper quiesce before each check: writers pause, then we wait until
     ALL in-flight statements returned (bounded by the 90 s client
     statement timeout; hard cap recorded), and report the wait.
  3. The final check runs BEFORE stopping workers (job-9's final check
     found "no writer available" because STOP was already set).
  4. fetch returns a raw row LIST so the oracle can detect duplicates.
  5. Stalls >30 s are recorded with op kind, error/sqlstate, recent
     fault/backup/check events and a metrics scrape.
  6. Load average / cpu MHz / steal sampled every 20 s.

Run on the Linux bench host with PYTHONPATH=$HOME/bench/pyclient.
Every server started here is a child of THIS process, killed by PID only.
"""
import argparse, json, os, pathlib, random, shutil, subprocess, sys, threading, time
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import oracle as oracle_mod  # noqa: E402
import psycopg

BIN = ""
WORK = None
LANE = ""
NODES = {}
NODE_ORDER = []
WRITE_NID = [None]
PWFILE = None
SECFILE = None
STOP = threading.Event()
PAUSE = threading.Event()
STATE_LOCK = threading.RLock()
WRITE_LOCK = threading.Lock()
COND = threading.Condition()
INFLIGHT = [0]
MAX_OP = [0.0]

# Oracle state (see oracle.py)
ACKED = {}            # id -> (qty, amt)
ACKED_DEL = set()
GROUPS = []           # indeterminate atomic statements
IND_INS = {}
IND_DEL = {}
IND_UPD = {}
NEVER = set()
NEXT_ID = [1]

LAT = []
ERRS = []
FINDINGS = []
RECORDS = []
STALLS = []
EVENTS = []
CHECK_LOCK = threading.Lock()
BOOT_TS = time.time()
MINUTES = 120
CHECK_EVERY = 900
FAULT_EVERY = 1200
POWER_AT = 6000
STMT_TIMEOUT = "90s"
QUIESCE_CAP = 600
FINDING_CAP = {}

SYMS = ["AAPL", "MSFT", "NVDA", "AMZN", "META"]
BOOTSTRAP_PW = "SoakPassw0rd!"


def ts():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def event(msg):
    EVENTS.append((ts(), msg))
    if len(EVENTS) > 500:
        del EVENTS[:250]


def finding(msg):
    line = f"{ts()} FINDING lane={LANE} {msg}"
    FINDINGS.append(line)
    print(line, flush=True)
    with open(WORK / "findings.jsonl", "a") as f:
        f.write(line + "\n")


def finding_capped(key, msg, cap=20):
    FINDING_CAP[key] = FINDING_CAP.get(key, 0) + 1
    if FINDING_CAP[key] <= cap:
        finding(msg)


def info(msg):
    print(f"{ts()} lane={LANE} {msg}", flush=True)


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
        cur.execute(f"SET statement_timeout = '{STMT_TIMEOUT}'")
    return c


def sqlstate(e):
    return getattr(e, "sqlstate", None) or getattr(e, "pgcode", None)


INDET_STRINGS = (
    "not leader", "not the leader", "leader lost quorum", "leader read",
    "quorum", "40001", "57014", "57p01", "outcome unknown",
    "schema changed", "changed during", "timed out", "timeout",
    "connection", "server closed", "reset by peer", "broken pipe",
    "eof", "current transaction is aborted", "restarting", "stale",
)


def is_indeterminate(e):
    """True if the statement may or may not have landed (conservative)."""
    if isinstance(e, (psycopg.OperationalError, psycopg.InterfaceError, TimeoutError)):
        return True
    code = sqlstate(e)
    if code:
        if code.startswith("08") or code in ("40001", "57014", "57P01", "40P01", "55000"):
            return True
        if code[0] in ("2", "4") and code != "40001":
            return False  # 22xxx/23xxx/42xxx/42501...: definite before effect
        return True
    msg = str(e).lower()
    return any(s in msg for s in INDET_STRINGS) or True  # unknown -> indeterminate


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
             "--wal-sync", "batch", "--statement-timeout-ms", "120000"]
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
        event(f"node {self.nid} start pid={self.proc.pid}")
        wait_up(self.pg, self.proc, 240)

    def kill9(self):
        p = self.proc
        if p is not None and p.poll() is None:
            p.kill()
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
            d = {}
            for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
                k, _, v = line.partition(":")
                if k in ("VmRSS", "Threads", "FDSize"):
                    d[k] = v.strip()
            return {"alive": True, "pid": pid, **d}
        except Exception as e:
            return {"alive": True, "pid": pid, "error": str(e)}


def wait_up(port, proc=None, timeout=240):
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


def wait_writer(timeout=240):
    t0 = time.time()
    while time.time() - t0 < timeout:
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
    while not STOP.is_set():
        try:
            w = choose_writer()
            if w is not None:
                WRITE_NID[0] = w
        except Exception:
            pass
        time.sleep(1)


def setup():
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
            if is_indeterminate(e):
                time.sleep(0.5)
                continue
            raise
    raise RuntimeError("setup did not succeed in 120 attempts")


def alloc(n):
    with STATE_LOCK:
        ids = list(range(NEXT_ID[0], NEXT_ID[0] + n))
        NEXT_ID[0] += n
        return ids


def row_for(i):
    return ("2026-12-11 10:00:00", SYMS[i % len(SYMS)], float(i) + 0.5, i, i * 10)


def vals_for(ids):
    return [(row_for(i)[0], i, row_for(i)[1], row_for(i)[2], row_for(i)[3], row_for(i)[4]) for i in ids]


def mark_acked(vals):
    with STATE_LOCK:
        for (_, i, _, _, q, a) in vals:
            ACKED[i] = (q, a)


def mark_never(ids):
    with STATE_LOCK:
        NEVER.update(ids)


def mark_group(ids, vals, rollback_only=False):
    with STATE_LOCK:
        GROUPS.append({
            "ids": list(ids),
            "values": {i: (q, a) for (_, i, _, _, q, a) in vals},
            "rollback_only": rollback_only,
        })


def mark_ind_insert(vals):
    with STATE_LOCK:
        for (_, i, _, _, q, a) in vals:
            IND_INS[i] = (q, a)


def do_insert(conn, n):
    ids = alloc(n)
    vals = vals_for(ids)
    try:
        if n == 1:
            conn.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", vals[0])
        else:
            ph = ",".join(["(%s,%s,%s,%s,%s,%s)"] * n)
            flat = [v for r in vals for v in r]
            conn.execute("INSERT INTO m VALUES " + ph, flat)
    except Exception as e:
        if is_indeterminate(e):
            mark_group(ids, vals)
        else:
            mark_never(ids)
        raise
    mark_acked(vals)


def do_executemany(conn, n=12):
    ids = alloc(n)
    vals = vals_for(ids)
    try:
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", vals)
    except Exception as e:
        # Per-statement outcomes unknown: each row may have landed alone.
        mark_ind_insert(vals)
        raise
    mark_acked(vals)


def do_copy(conn, n=40):
    ids = alloc(n)
    vals = vals_for(ids)
    try:
        with conn.cursor() as cur:
            with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
                for v in vals:
                    cp.write_row(v)
    except Exception as e:
        if is_indeterminate(e):
            mark_group(ids, vals)
        else:
            mark_never(ids)
        raise
    mark_acked(vals)


def pick_existing():
    with STATE_LOCK:
        if not ACKED:
            return None
        return random.choice(list(ACKED.keys()))


def do_update(conn):
    with WRITE_LOCK:
        i = pick_existing()
        if i is None:
            return
        with STATE_LOCK:
            old = ACKED.get(i)
        if old is None:
            return
        d = random.randint(1, 5)
        new = (old[0] + d, old[1] + d * 10)
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE m SET qty = %s, amt = %s WHERE id = %s", (new[0], new[1], i))
                rc = cur.rowcount
        except Exception as e:
            if is_indeterminate(e):
                with STATE_LOCK:
                    ACKED.pop(i, None)
                    IND_UPD[i] = (old, new)
            raise
        with STATE_LOCK:
            if rc:
                if i in ACKED:
                    ACKED[i] = new
            else:
                finding(f"UPDATE id={i} acked but rowcount=0 (model has it)")


def do_delete(conn):
    with WRITE_LOCK:
        i = pick_existing()
        if i is None:
            return
        with STATE_LOCK:
            old = ACKED.get(i)
        if old is None:
            return
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM m WHERE id = %s", (i,))
                rc = cur.rowcount
        except Exception as e:
            if is_indeterminate(e):
                with STATE_LOCK:
                    ACKED.pop(i, None)
                    IND_DEL[i] = old
            raise
        with STATE_LOCK:
            if rc:
                ACKED.pop(i, None)
                ACKED_DEL.add(i)
            elif i in ACKED:
                finding(f"DELETE id={i} acked but rowcount=0 (model had it)")


def do_txn(conn, rollback=False):
    with WRITE_LOCK:
        ids = alloc(3)
        vals = vals_for(ids)
        # The txn also updates its own last row (+1/+10), like job9: the
        # INSERTs use the original values, the UPDATE adds +1, so the
        # MODEL values for the last id are the adjusted ones.
        vi = vals[-1][1]
        model_vals = list(vals)
        lv = vals[-1]
        model_vals[-1] = (lv[0], vi, lv[2], lv[3], lv[4] + 1, lv[5] + 10)
        committed = False
        try:
            with conn.cursor() as cur:
                cur.execute("BEGIN")
                for v in vals:
                    cur.execute("INSERT INTO m VALUES (%s,%s,%s,%s,%s,%s)", v)
                cur.execute("UPDATE m SET qty=qty+1, amt=amt+10 WHERE id=%s", (vi,))
                if rollback:
                    cur.execute("ROLLBACK")
                else:
                    cur.execute("COMMIT")
                    committed = True
        except Exception as e:
            if committed:
                raise
            if rollback:
                # Rollback-mode txn: a clean ROLLBACK proves the ids never
                # landed; if even that fails, the group must still be
                # absent (rollback_only) — anything present is a finding.
                try:
                    conn.execute("ROLLBACK")
                    mark_never(ids)
                except Exception:
                    mark_group(ids, model_vals, rollback_only=True)
            elif is_indeterminate(e):
                # Failure may be at COMMIT (outcome truly unknown) or
                # mid-transaction with a lost connection. Stay
                # indeterminate: oracle allows all-present or all-absent.
                mark_group(ids, model_vals)
            else:
                # Definite pre-commit statement error: a clean ROLLBACK
                # proves nothing landed.
                try:
                    conn.execute("ROLLBACK")
                    mark_never(ids)
                except Exception:
                    mark_group(ids, model_vals)
            raise
        if rollback:
            mark_never(ids)
        else:
            mark_acked(model_vals)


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
        try:
            with c.cursor() as cur:
                cur.execute("INSERT INTO m (ts,id,sym,px,qty,amt) VALUES ('2026-12-11 10:00:00', -999, 'AAPL', 1, 1, 1)")
            finding("role-restricted client was able to INSERT (expected 42501)")
        except psycopg.Error:
            pass


WRITE_OPS = ["single", "multi", "many", "copy", "update", "delete", "txn", "txnrb"]


def scrape_metrics():
    out = {}
    for nid, node in NODES.items():
        if not node.metrics or not node.alive():
            continue
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{node.metrics}/metrics", timeout=3) as r:
                lines = r.read().decode("utf-8", "replace").splitlines()
            keep = [ln for ln in lines if ln.startswith("esuyo_statements_total")
                    or ln.startswith("esuyo_statement_latency_seconds_bucket{le=\"30\"")
                    or ln.startswith("esuyo_statement_latency_seconds_bucket{le=\"+Inf\"")
                    or ln.startswith("esuyo_connections_current")
                    or ln.startswith("esuyo_replication_lag")]
            out[str(nid)] = keep[:60]
        except Exception as e:
            out[str(nid)] = [f"metrics scrape failed: {e}"]
    return out


def record_stall(op, wid, dt, err):
    rec = {
        "ts": ts(), "op": op, "worker": wid, "dt_s": round(dt, 3),
        "error": (str(err)[:300] if err else None),
        "sqlstate": (sqlstate(err) if err is not None else None),
        "writer_node": WRITE_NID[0],
        "events_tail": EVENTS[-8:],
        "metrics": scrape_metrics(),
    }
    STALLS.append(rec)
    with open(WORK / "stalls.jsonl", "a") as f:
        f.write(json.dumps(rec) + "\n")
    finding(f"worker {wid} op={op} took {dt:.1f}s (>30s stall) err={rec['error']}")


def note_error(op, e):
    code = sqlstate(e)
    msg = str(e)
    ERRS.append((time.time(), op, code, msg[:300]))
    if len(ERRS) > 5000:
        del ERRS[:2500]
    low = msg.lower()
    if "corrupt column file" in low:
        finding_capped("corrupt", f"op={op} sqlstate={code} CORRUPT COLUMN FILE: {msg[:250]}")
    elif "schema changed" in low or "changed during" in low:
        finding_capped(f"schema:{op}", f"op={op} sqlstate={code} SCHEMA CHANGED: {msg[:250]}")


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
        with COND:
            INFLIGHT[0] += 1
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
            note_error(op, e)
            if not is_indeterminate(e):
                finding_capped(f"err:{op}:{sqlstate(e)}",
                               f"worker {wid} op={op} definite error sqlstate={sqlstate(e)}: {str(e)[:200]}")
        dt = time.time() - t0
        with COND:
            INFLIGHT[0] -= 1
            if dt > MAX_OP[0]:
                MAX_OP[0] = dt
            COND.notify_all()
        LAT.append((t0, op, dt, ok))
        if len(LAT) > 600000:
            del LAT[:200000]
        if dt > 30:
            record_stall(op, wid, dt, err)
        time.sleep(rng.uniform(0.001, 0.02))


def fetch_rows_list(port):
    rows = []
    with connect(port) as c:
        with c.cursor() as cur:
            cur.execute("SELECT id, qty, amt FROM m ORDER BY id")
            for i, q, a in cur:
                rows.append((int(i), int(q), int(a)))
    return rows


def count_rows(port):
    with connect(port) as c:
        r = c.execute("SELECT COUNT(*) FROM m").fetchone()
        return int(r[0]) if r else -1


def state_snapshot():
    with STATE_LOCK:
        return {
            "acked": dict(ACKED),
            "acked_deleted": set(ACKED_DEL),
            "groups": [dict(g) for g in GROUPS],
            "ind_insert": dict(IND_INS),
            "ind_delete": dict(IND_DEL),
            "ind_update": dict(IND_UPD),
            "never": set(NEVER),
        }


def promote(observed):
    """Resolve indeterminate state from a clean quiesced leader check."""
    with STATE_LOCK:
        for g in list(GROUPS):
            outcomes = {observed.get(i) for i in g["ids"]}
            if outcomes == {"landed"}:
                for i in g["ids"]:
                    ACKED[i] = tuple(g["values"][i])
                    IND_INS.pop(i, None)
                GROUPS.remove(g)
            elif outcomes == {"absent"}:
                NEVER.update(g["ids"])
                GROUPS.remove(g)
        for i, st in list(IND_INS.items()):
            if observed.get(i) == "landed":
                ACKED[i] = st
                del IND_INS[i]
            elif observed.get(i) == "absent":
                NEVER.add(i)
                del IND_INS[i]
        for i, st in list(IND_DEL.items()):
            if observed.get(i) == "landed":
                ACKED[i] = st
                del IND_DEL[i]
            elif observed.get(i) == "absent":
                ACKED_DEL.add(i)
                del IND_DEL[i]
        for i, (old, new) in list(IND_UPD.items()):
            if observed.get(i) == "old":
                ACKED[i] = old
                del IND_UPD[i]
            elif observed.get(i) == "new":
                ACKED[i] = new
                del IND_UPD[i]


def quiesce(cap=QUIESCE_CAP):
    PAUSE.set()
    t0 = time.time()
    with COND:
        while INFLIGHT[0] > 0 and time.time() - t0 < cap:
            COND.wait(timeout=5)
    waited = time.time() - t0
    info(f"quiesce waited {waited:.1f}s inflight={INFLIGHT[0]} max_op={MAX_OP[0]:.1f}s")
    return waited, INFLIGHT[0]


def proc_metrics(n):
    st = n.procstat()
    d = {}
    try:
        d["data_mb"] = round(sum(p.stat().st_size for p in n.data.rglob("*") if p.is_file()) / 1048576, 2)
    except Exception:
        d["data_mb"] = -1
    return {**st, **d}


def run_admin(args, timeout=900):
    try:
        p = subprocess.run([str(BIN), "admin"] + [str(a) for a in args],
                           capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()[-2000:]
    except subprocess.TimeoutExpired:
        return 124, "admin command timed out"


SCRATCH_PORT = [23549]


def fetch_rows_local(data):
    port = SCRATCH_PORT[0]
    p = subprocess.Popen([str(BIN), "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
                          "--auth", "trust"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_up(port, p, 180)
        return fetch_rows_list(port)
    finally:
        if p.poll() is None:
            p.kill()
            try: p.wait(timeout=10)
            except Exception: pass


def check_interval(k):
    with CHECK_LOCK:
        info(f"check #{k} begin")
        event(f"check {k} begin")
        w = wait_writer(240)
        if w is None:
            finding(f"check {k}: no writer available")
            event(f"check {k} no writer")
            return {"k": k, "writer": None}
        waited, remaining = quiesce()
        if remaining:
            finding(f"check {k}: quiesce cap hit, {remaining} ops still in flight")
        port = NODES[w].pg
        snap = state_snapshot()
        rec = {"k": k, "elapsed": round(time.time() - BOOT_TS, 1), "writer": w,
               "quiesce_wait_s": round(waited, 2), "quiesce_remaining": remaining,
               "checks": {}}
        leader_rows = None
        for nid in NODE_ORDER:
            n = NODES[nid]
            if not n.alive():
                rec["checks"][f"node{nid}"] = {"alive": False}
                continue
            try:
                if nid != w:
                    # Wait (bounded) for follower replication convergence.
                    t0 = time.time()
                    want = None
                    while time.time() - t0 < 90:
                        try:
                            c1 = count_rows(n.pg)
                        except Exception:
                            c1 = -1
                        if want is None and leader_rows is not None:
                            want = len(leader_rows)
                        if want is not None and c1 == want:
                            break
                        time.sleep(2)
                    rec["checks"][f"node{nid}-converge-wait"] = round(time.time() - t0, 1)
                rows = fetch_rows_list(n.pg)
            except Exception as e:
                finding(f"check {k} node {nid} fetch failed: {e}")
                rec["checks"][f"node{nid}"] = {"fetch_error": str(e)[:200]}
                continue
            if nid == w:
                leader_rows = rows
            findings, observed, n_examined = oracle_mod.compare(snap, rows)
            nbad = len(findings)
            for f in findings[:50]:
                finding(f"check {k} node {nid} ORACLE {f}")
            if nbad > 50:
                finding(f"check {k} node {nid} ORACLE ... and {nbad - 50} more")
            if nid == w and not findings:
                promote(observed)
                info(f"check {k} node {nid} leader OK N={n_examined} rows={len(rows)} (indeterminate promoted)")
            elif not findings:
                info(f"check {k} node {nid} OK N={n_examined} rows={len(rows)}")
            rc, out = run_admin(["verify-data", str(n.data)])
            rec["checks"][f"node{nid}"] = {
                "alive": True, "rows": len(rows), "n_examined": n_examined,
                "oracle_findings": nbad, "oracle_sample": findings[:5],
                "verify-data-rc": rc, "verify-data": out[-400:],
                "proc": proc_metrics(n)}
            if rc != 0:
                finding(f"check {k} node {nid} admin verify-data rc={rc}: {out[-400:]}")
        # Online backup -> verify -> restore -> verify-data (still quiesced).
        dest = WORK / "backups" / f"bk-{k}"
        scratch = WORK / "restores" / f"rs-{k}"
        dest.parent.mkdir(exist_ok=True)
        scratch.parent.mkdir(exist_ok=True)
        event(f"check {k} backup begin")
        rc, out = run_admin(["backup", "--online", str(dest), "--addr", f"127.0.0.1:{port}",
                             "--user", "esuyo", "--password-file", str(PWFILE)], timeout=900)
        brec = {"backup-rc": rc, "backup": out[-600:]}
        event(f"check {k} backup done rc={rc}")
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
                    rfindings, _, rn = oracle_mod.compare(snap, rr)
                    brec.update({"restore-rows": len(rr), "restore-n-examined": rn,
                                 "restore-oracle-findings": len(rfindings),
                                 "restore-oracle-sample": rfindings[:5],
                                 "restore-equals-leader": (rr == leader_rows)})
                    for f in rfindings[:50]:
                        finding(f"check {k} RESTORED ORACLE {f}")
                    if not rfindings:
                        info(f"check {k} restored tree OK rows={len(rr)} N={rn}")
                except Exception as e:
                    finding(f"check {k} restored tree fetch failed: {e}")
            else:
                finding(f"check {k} restore rc={rc3}: {out3[-400:]}")
        else:
            finding(f"check {k} online backup rc={rc}: {out[-600:]}")
        rec["backup"] = brec
        now = time.time()
        window = [x for x in LAT if x[0] > now - CHECK_EVERY]
        vals = sorted(x[2] for x in window)
        if vals:
            def pct(p): return round(vals[min(len(vals) - 1, int(p * len(vals)))], 4)
            rec["latency"] = {"n": len(vals), "p50": pct(.5), "p95": pct(.95),
                              "p99": pct(.99), "max": round(vals[-1], 3),
                              "errors": sum(1 for x in window if not x[3])}
        try:
            rec["disk_free_gb"] = round(shutil.disk_usage(str(WORK)).free / 2**30, 2)
        except Exception:
            pass
        rec["state_sizes"] = {"acked": len(ACKED), "acked_del": len(ACKED_DEL),
                              "groups": len(GROUPS), "ind_ins": len(IND_INS),
                              "ind_del": len(IND_DEL), "ind_upd": len(IND_UPD),
                              "never": len(NEVER), "stalls": len(STALLS)}
        shutil.rmtree(scratch, ignore_errors=True)
        RECORDS.append(rec)
        (WORK / "checks.jsonl").write_text("\n".join(json.dumps(r) for r in RECORDS) + "\n")
        info(f"check #{k} done latency={json.dumps(rec.get('latency', {}))}")
        event(f"check {k} done")
        PAUSE.clear()
        return rec


def fault(k):
    with CHECK_LOCK:
        info(f"fault #{k} begin elapsed={time.time()-BOOT_TS:.0f}s")
        event(f"fault {k} begin")
        if LANE == "single":
            n = NODES[1]
            n.kill9()
            time.sleep(3)
            try: n.start(); WRITE_NID[0] = 1
            except Exception as e: finding(f"fault {k} single restart failed: {e}")
        else:
            w = choose_writer()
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
            nw = wait_writer(240)
            if nw is None:
                finding(f"fault {k} no leader after restart")
            else:
                WRITE_NID[0] = nw
        info(f"fault #{k} done writer={WRITE_NID[0]}")
        event(f"fault {k} done writer={WRITE_NID[0]}")


def power_loss():
    with CHECK_LOCK:
        info("power-loss: SIGKILL all nodes")
        event("power-loss begin")
        for nid in NODE_ORDER:
            NODES[nid].kill9()
        time.sleep(5)
        for nid in NODE_ORDER:
            try: NODES[nid].start()
            except Exception as e: finding(f"power-loss restart node {nid} failed: {e}")
        w = wait_writer(300)
        if w is None:
            finding("power-loss: no writer after restart")
        else:
            WRITE_NID[0] = w
            time.sleep(5)
            info(f"power-loss recovered writer={w}")
        event(f"power-loss done writer={WRITE_NID[0]}")


def watchdog():
    while not STOP.is_set():
        for nid in NODE_ORDER:
            n = NODES[nid]
            p = n.proc
            if p is not None and p.poll() is not None:
                finding(f"node {nid} exited rc={p.returncode} unexpectedly (pid {p.pid})")
                event(f"node {nid} exited rc={p.returncode}")
                n.proc = None
        time.sleep(5)


def load_sampler():
    prev_cpu = None
    prev_t = None
    while not STOP.is_set():
        try:
            load = pathlib.Path("/proc/loadavg").read_text().split()
            mhz = []
            for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
                if line.startswith("cpu MHz"):
                    try: mhz.append(float(line.split(":", 1)[1]))
                    except Exception: pass
            steal = None
            parts = pathlib.Path("/proc/stat").read_text().splitlines()[0].split()[1:]
            vals = [int(x) for x in parts]
            total = sum(vals)
            s = vals[7] if len(vals) > 7 else 0  # steal is field 9 after "cpu"
            now = time.time()
            if prev_cpu is not None and prev_t:
                dt = now - prev_t
                steal = round(100.0 * (s - prev_cpu[1]) / max(1, (total - prev_cpu[0])), 3) if dt > 0 else None
            prev_cpu = (total, s)
            prev_t = now
            rec = {"ts": ts(), "load1": float(load[0]), "load5": float(load[1]),
                   "load15": float(load[2]),
                   "mhz_avg": round(sum(mhz) / len(mhz), 1) if mhz else None,
                   "mhz_min": round(min(mhz), 1) if mhz else None,
                   "steal_pct": steal}
            with open(WORK / "samples.jsonl", "a") as f:
                f.write(json.dumps(rec) + "\n")
        except Exception:
            pass
        time.sleep(20)


def main():
    global BIN, WORK, LANE, MINUTES, CHECK_EVERY, FAULT_EVERY, POWER_AT, PWFILE, SECFILE
    ap = argparse.ArgumentParser()
    ap.add_argument("--lane", choices=["single", "raft"], required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--bin", required=True)
    ap.add_argument("--minutes", type=int, default=120)
    ap.add_argument("--check-every", type=int, default=900)
    ap.add_argument("--fault-every", type=int, default=1200)
    ap.add_argument("--power-at", type=int, default=6000)
    ap.add_argument("--workers", type=int, default=3)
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
    SCRATCH_PORT[0] = 23549 if LANE == "single" else 23559
    if LANE == "single":
        NODES[1] = Node(1, 23500, WORK / "data-single", [], metrics=23520)
        NODE_ORDER.append(1)
    else:
        pgs = {1: 23501, 2: 23502, 3: 23503}
        ras = {1: 23511, 2: 23512, 3: 23513}
        mets = {1: 23521, 2: 23522, 3: 23523}
        peers = {nid: [f"{p}=127.0.0.1:{pgs[p]}@127.0.0.1:{ras[p]}" for p in (1, 2, 3)]
                 for nid in (1, 2, 3)}
        for nid in (1, 2, 3):
            extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{ras[nid]}",
                     "--raft-election-timeout-ms", "500-1000"]
            for pr in peers[nid]:
                extra += ["--raft-peer", pr]
            NODES[nid] = Node(nid, pgs[nid], WORK / f"data-raft-{nid}", extra, raft=True, metrics=mets[nid])
            NODE_ORDER.append(nid)
    info(f"START soak2 lane={LANE} minutes={MINUTES} bin={BIN}")
    event("start")
    ci = 0
    fi = 0
    did_power = False
    st = {}
    final_rec = None
    try:
        for nid in NODE_ORDER:
            NODES[nid].start()
        setup()
        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(a.workers)]
        for t in threads: t.start()
        threading.Thread(target=watchdog, daemon=True).start()
        threading.Thread(target=writer_monitor, daemon=True).start()
        threading.Thread(target=load_sampler, daemon=True).start()
        t_start = time.time()
        next_check = CHECK_EVERY
        next_fault = FAULT_EVERY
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
        # Final check runs with workers still alive but quiesced (the
        # job-9 "no writer available" bug came from setting STOP first).
        ci += 1
        final_rec = check_interval(ci)
        with STATE_LOCK:
            st = {"acked": len(ACKED), "acked_del": len(ACKED_DEL), "groups": len(GROUPS),
                  "ind_ins": len(IND_INS), "ind_del": len(IND_DEL), "ind_upd": len(IND_UPD),
                  "never": len(NEVER)}
    except Exception as e:
        PAUSE.clear()
        finding(f"harness fatal: {type(e).__name__}: {e}")
        final_rec = None
        with STATE_LOCK:
            st = {"acked": len(ACKED), "acked_del": len(ACKED_DEL), "groups": len(GROUPS),
                  "ind_ins": len(IND_INS), "ind_del": len(IND_DEL), "ind_upd": len(IND_UPD),
                  "never": len(NEVER)}
    finally:
        STOP.set()
        PAUSE.clear()
        time.sleep(1)
        elapsed = time.time() - BOOT_TS
        vals = sorted(x[2] for x in LAT)
        summary = {
            "lane": LANE, "elapsed_s": round(elapsed, 1), "planned_s": MINUTES * 60,
            "checks": ci, "faults": fi, "power_loss": did_power,
            "ops": len(LAT), "errors": len(ERRS), "findings_count": len(FINDINGS),
            "state": st,
            "stalls_over_30s": len(STALLS),
            "latency_p50": vals[len(vals)//2] if vals else None,
            "latency_p99": vals[int(len(vals)*.99)] if vals else None,
            "latency_max": vals[-1] if vals else None,
            "final_check_writer": (final_rec or {}).get("writer"),
        }
        (WORK / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        (WORK / "errors.jsonl").write_text(
            "\n".join(json.dumps({"ts": x[0], "op": x[1], "sqlstate": x[2], "error": x[3]}) for x in ERRS[-2000:]) + "\n")
        info("SUMMARY " + json.dumps(summary))
        for nid in NODE_ORDER:
            NODES[nid].kill9()
        info("cleanup: all own server PIDs killed")


if __name__ == "__main__":
    main()
