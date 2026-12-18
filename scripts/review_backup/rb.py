#!/usr/bin/env python3
"""Independent review harness for ONLINE BACKUP / RESTORE / PITR.

Run on the Linux benchmark laptop:
  PYTHONPATH=$HOME/bench/pyclient ESUYO_BIN=.../target/debug/esuyo-server \
  RB_ROOT=$HOME/bench/wt-review-backup/run python3 rb.py <phase> [args]

Phases: underload, kill9, failures, incremental, pitr, cluster, perf, securityprobe
Every case prints:  RESULT <phase> <case> PASS|FAIL|INFO <detail>
"""
import json, os, re, shutil, signal, socket, struct, subprocess, sys, threading, time

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg  # noqa: E402

BIN = os.environ["ESUYO_BIN"]
ROOT = os.path.abspath(os.environ.get("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run")))
PORT0 = int(os.environ.get("RB_PORT0", "19700"))

RESULTS = []
LOCK = threading.Lock()
_used_ports = set()

def next_port():
    with LOCK:
        for p in range(PORT0 + 1, PORT0 + 50):
            if p not in _used_ports:
                _used_ports.add(p); return p
        raise RuntimeError("port pool exhausted")

def release_port(p):
    with LOCK:
        _used_ports.discard(p)

def report(phase, case, status, detail=""):
    line = f"RESULT {phase} {case} {status} {detail}".rstrip()
    print(line, flush=True)
    with LOCK:
        RESULTS.append({"phase": phase, "case": case, "status": status, "detail": detail})

def run_cli(args, timeout=120, env=None, cwd=None):
    e = dict(os.environ)
    if env: e.update(env)
    t0 = time.time()
    try:
        p = subprocess.run([BIN, "admin"] + args, capture_output=True, text=True,
                           timeout=timeout, env=e, cwd=cwd)
        return p.returncode, (p.stdout + p.stderr).strip(), time.time() - t0
    except subprocess.TimeoutExpired as ex:
        return -99, f"TIMEOUT after {timeout}s: {ex}", time.time() - t0

def cli_verify(path, deep=False, timeout=180):
    args = ["verify", path] + (["--deep"] if deep else [])
    rc, out, _ = run_cli(args, timeout=timeout)
    return rc == 0, out

def cli_restore(src, dest, timeout=180, extra=None):
    args = ["restore", src, dest] + (extra or [])
    rc, out, _ = run_cli(args, timeout=timeout)
    return rc == 0, out

class Server:
    def __init__(self, name, data_dir=None, extra=None, user="esuyo", auth="trust",
                 cwd=None, env_extra=None, password=None):
        self.name = name
        self.port = next_port()
        self.dir = os.path.join(ROOT, name)
        os.makedirs(self.dir, exist_ok=True)
        self.data = data_dir or os.path.join(self.dir, "data")
        self.user = user
        self.proc = None
        self.extra = extra or []
        self.auth = auth
        self.cwd = cwd or self.dir
        self.env_extra = env_extra or {}
        self.password = password
        self.logpath = os.path.join(self.dir, "server.log")
    def start(self, timeout=30):
        os.makedirs(self.data, exist_ok=True)
        args = [BIN, "--data-dir", self.data, "--listen", f"127.0.0.1:{self.port}",
                "--user", self.user, "--auth", self.auth, "--wal-sync", "none"] + self.extra
        env = dict(os.environ); env.update(self.env_extra)
        if self.password is not None:
            pf = os.path.join(self.dir, "pw.txt")
            with open(pf, "w") as f: f.write(self.password)
            args += ["--password-file", pf]
        self.logf = open(self.logpath, "ab")
        self.proc = subprocess.Popen(args, stdout=self.logf, stderr=subprocess.STDOUT,
                                     cwd=self.cwd, env=env)
        t0 = time.time()
        while time.time() - t0 < timeout:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server {self.name} exited rc={self.proc.returncode}; log=\n{self.read_log()[-2000:]}")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=1):
                    return self
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"server {self.name} not listening; log=\n{self.read_log()[-2000:]}")
    def read_log(self):
        try:
            with open(self.logpath) as f: return f.read()
        except OSError: return ""
    def conn(self, user=None, db="esuyo", autocommit=True):
        kw = dict(host="127.0.0.1", port=self.port, user=user or self.user, dbname=db,
                  autocommit=autocommit, connect_timeout=10)
        if self.auth != "trust" and self.password is not None:
            kw["password"] = self.password
        return psycopg.connect(**kw)
    def stop(self, sig=signal.SIGTERM, timeout=15):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            try: self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill(); self.proc.wait(timeout=5)
        if getattr(self, "logf", None):
            try: self.logf.close()
            except Exception: pass
        release_port(self.port)
    def alive(self):
        return self.proc is not None and self.proc.poll() is None

def sql1(cur, sql):
    cur.execute(sql)
    return cur.fetchall() if cur.description else []

def applied_seq(cur):
    rows = sql1(cur, "SHOW esuyo_status")
    m = re.search(r"applied_seq=(\d+)", rows[0][0])
    return int(m.group(1)) if m else None

def status_text(cur):
    return sql1(cur, "SHOW esuyo_status")[0][0]

def norm(v):
    if v is None: return None
    if isinstance(v, float):
        return ("f", v.hex() if v == v and abs(v) != float("inf") else repr(v))
    return str(v)

def dump_table(cur, table):
    rows = sql1(cur, f"SELECT * FROM {table}")
    return sorted((tuple(norm(v) for v in r) for r in rows), key=lambda r: repr(r))

def dump_tables(cur, tables):
    out = {}
    for t in tables:
        try: out[t] = dump_table(cur, t)
        except Exception as e: out[t] = f"<error {e}>"
    return out

def table_exists(cur, table):
    rows = sql1(cur, "SELECT count(*) FROM information_schema.tables "
                     "WHERE table_name = %s", ) if False else None
    try:
        cur.execute("SELECT count(*) FROM pg_tables WHERE tablename=%s", (table,))
        return cur.fetchone()[0] > 0
    except Exception:
        try:
            sql1(cur, f"SELECT * FROM {table} LIMIT 0"); return True
        except Exception: return False

def columns_of(cur, table):
    try:
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name=%s ORDER BY ordinal_position", (table,))
        return [r[0] for r in cur.fetchall()]
    except Exception:
        return None

def manifest_of(backup):
    path = os.path.join(backup, ".esuyo-backup-manifest")
    info = {"exists": os.path.isfile(path)}
    if info["exists"]:
        info["text"] = open(path).read()
        info["lines"] = info["text"].splitlines()
    return info

def manifest_field(info, key):
    for ln in info.get("lines", []):
        f = ln.split("\t")
        if f and f[0] == key and len(f) >= 2: return f[1]
    return None

def classify_backup(path, deep=True):
    """VALID / REFUSED / ABSENT / VALID-NODEEP (verify ok but deep fails)."""
    if not os.path.exists(path): return "ABSENT"
    if not os.path.isdir(path): return "NOT-A-DIR"
    ok, out = cli_verify(path, deep=False)
    if not ok: return f"REFUSED({out[:120]})"
    if deep:
        ok2, out2 = cli_verify(path, deep=True)
        if not ok2: return f"VALID-NODEEP({out2[:160]})"
    return "VALID"

def start_restored(name, restored_dir, extra=None):
    s = Server(name, data_dir=restored_dir, extra=extra)
    s.start()
    return s

def wait_server_rows(server, table, expect_min=0, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            c = server.conn(); cur = c.cursor()
            n = sql1(cur, f"SELECT count(*) FROM {table}")[0][0]
            if n >= expect_min: return True
        except Exception: pass
        time.sleep(0.2)
    return False

# ---- raw simple-query pgwire client (trust auth) ---------------------------
class RawSimple:
    def __init__(self, port, user="esuyo", db="esuyo"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=15)
        self.buf = b""
        params = [("user", user), ("database", db)]
        body = struct.pack("!I", 196608)
        for k, v in params: body += k.encode() + b"\0" + v.encode() + b"\0"
        body += b"\0"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        self._read_until_ready()
    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk: raise ConnectionError("eof")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out
    def _msgs(self):
        while True:
            hdr = self._read_exact(5)
            typ = chr(hdr[0]); ln = struct.unpack("!I", hdr[1:5])[0]
            payload = self._read_exact(ln - 4)
            yield typ, payload
            if typ == "Z": return
    def _read_until_ready(self):
        self.err = None; self.rows = []; self.tags = []
        for typ, p in self._msgs():
            if typ == "E":
                fields = {}
                for part in p.rstrip(b"\0").split(b"\0"):
                    if len(part) >= 2: fields[chr(part[0])] = part[1:].decode("utf-8", "replace")
                self.err = fields
            elif typ == "T":
                ncol = struct.unpack("!H", p[:2])[0]; self.cols = []; off = 2
                for _ in range(ncol):
                    end = p.index(b"\0", off); self.cols.append(p[off:end].decode()); off = end + 1 + 18
            elif typ == "D":
                ncol = struct.unpack("!H", p[:2])[0]; off = 2; row = []
                for _ in range(ncol):
                    ln = struct.unpack("!i", p[off:off+4])[0]; off += 4
                    row.append(None if ln < 0 else p[off:off+ln].decode("utf-8", "replace"))
                    if ln >= 0: off += ln
                self.rows.append(row)
            elif typ == "C":
                self.tags.append(p.rstrip(b"\0").decode())
    def close(self):
        try: self.sock.close()
        except Exception: pass
    def simple(self, sql):
        payload = sql.encode() + b"\0"
        msg = b"Q" + struct.pack("!I", len(payload) + 4) + payload
        self.sock.sendall(msg)
        self._read_until_ready()
        e = self.err
        return {"error": e, "rows": self.rows, "tags": self.tags}

CREATE_T = "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)"

def ins_t(cur, qty, sym=None, px=None):
    sym = sym if sym is not None else f"S{qty % 7}"
    px = float(qty) if px is None else px
    cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', %s, %s, %s)",
                (sym, px, qty))

# ---- phase: underload -------------------------------------------------------
def check_restored_coherence(cur, round_no, expect_before_qty, expect_after_qty):
    """Returns list of problems (strings)."""
    problems = []
    rows = sql1(cur, "SELECT id, sym, px, qty FROM t")
    ids = [r[0] for r in rows]
    if len(ids) != len(set(ids)):
        problems.append(f"t: duplicate serial ids ({len(ids)} rows, {len(set(ids))} unique)")
    for (_id, sym, px, qty) in rows:
        if px != float(qty):
            problems.append(f"t: torn row id={_id} sym={sym} px={px} qty={qty} (px != qty)")
            break
    qtys = {r[3] for r in rows}
    if expect_before_qty in qtys and _COUNT.get("before_present") is None:
        pass
    if expect_before_qty is not None and expect_before_qty not in qtys:
        problems.append(f"t: BEFORE sentinel qty={expect_before_qty} missing in restored")
    if expect_after_qty in qtys:
        problems.append(f"t: AFTER sentinel qty={expect_after_qty} leaked into restored")
    # keyed table coherence: v == id*10
    try:
        krows = sql1(cur, "SELECT id, v FROM k")
        bad = [r for r in krows if r[1] != r[0] * 10]
        if bad: problems.append(f"k: incoherent rows {bad[:3]}")
        kids = [r[0] for r in krows]
        if len(kids) != len(set(kids)): problems.append("k: duplicate keys")
    except Exception as e:
        problems.append(f"k: unreadable: {e}")
    # cross-table tx atomicity
    try:
        am = {r[0] for r in sql1(cur, "SELECT id FROM a")}
        bm = {r[0] for r in sql1(cur, "SELECT id FROM b")}
        if am != bm:
            problems.append(f"cross-tx: a-only={sorted(am-bm)[:5]} b-only={sorted(bm-am)[:5]}")
    except Exception as e:
        problems.append(f"a/b unreadable: {e}")
    # ddl scratch table coherence
    try:
        srows = sql1(cur, "SELECT id, v FROM scr")
        bad = [r for r in srows if r[1] != r[0] + 5]
        if bad: problems.append(f"scr: incoherent {bad[:3]}")
    except Exception as e:
        problems.append(f"scr missing/unreadable (churn writer owns it, may be mid-DROP): {e}")
    # ddl table: optional extra column must be fully populated when present
    cols = columns_of(cur, "ddl")
    if cols and "extra" in cols:
        try:
            vals = {r[0] for r in sql1(cur, "SELECT extra FROM ddl")}
            if vals != {77} and vals - {77, None}:
                problems.append(f"ddl.extra: unexpected values {sorted(v for v in vals if v is not None)[:5]}")
            if None in vals:
                problems.append("ddl.extra: NULLs present (half-applied ADD COLUMN?)")
        except Exception as e:
            problems.append(f"ddl.extra unreadable while column listed: {e}")
    elif cols is None:
        problems.append("ddl: information_schema unavailable")
    return problems

_COUNT = {}
_SEQ_NOTED = False

def phase_underload(rounds=30, time_cap=1500):
    ph = "underload"
    base = os.path.join(ROOT, "underload"); shutil.rmtree(base, ignore_errors=True)
    srv = Server("ul-srv", data_dir=os.path.join(base, "data")).start()
    stop = threading.Event()
    errors = []
    def writer(fn_name):
        try:
            c = srv.conn(); cur = c.cursor()
            n = 0
            while not stop.is_set():
                n += 1
                fn_name(cur, n)
        except Exception as e:
            if not stop.is_set(): errors.append(f"{fn_name.__name__}: {e!r}")
    def w_single(cur, n):
        ins_t(cur, 1_000_000 + n)
    def w_multi(cur, n):
        vals = ", ".join(f"('2026-12-11 11:00:00', 'S{(n*10+i)%7}', {float(2_000_000+n*10+i)}, {2_000_000+n*10+i})" for i in range(10))
        cur.execute(f"INSERT INTO t (ts, sym, px, qty) VALUES {vals}")
    def w_copy(cur, n):
        import io
        buf = io.StringIO()
        for i in range(30):
            q = 3_000_000 + n * 30 + i
            buf.write(f"2026-12-11 12:00:00\tS{q%7}\t{float(q)}\t{q}\n")
        buf.seek(0)
        with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
            while chunk := buf.read(8192):
                cp.write(chunk.encode())
    def w_upsert(cur, n):
        kid = (n % 500) + 1
        cur.execute("INSERT INTO k VALUES (%s, %s) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", (kid, kid * 10))
    def w_update(cur, n):
        cur.execute("UPDATE t SET px = qty WHERE qty = %s", (1_000_000 + n,))
    def w_delete(cur, n):
        ins_t(cur, -(500_000 + n), sym="TMP")
        cur.execute("DELETE FROM t WHERE qty = %s", (-(500_000 + n),))
    def w_tx(cur, n):  # explicit cross-table tx, staged then committed
        cur.execute("BEGIN")
        cur.execute("INSERT INTO a VALUES (%s, %s)", (n, n))
        cur.execute("INSERT INTO b VALUES (%s, %s)", (n, n))
        time.sleep(0.003)
        cur.execute("COMMIT")
    def w_ddl(cur, n):
        try: cur.execute("TRUNCATE scr")
        except Exception: pass
        cur.execute("INSERT INTO scr VALUES (%s, %s), (%s, %s)", (n, n + 5, n + 100000, n + 100005))
        if n % 3 == 0:
            try: cur.execute("ALTER TABLE ddl ADD COLUMN extra LONG DEFAULT 77")
            except Exception: pass
            try:
                cur.execute("UPDATE ddl SET extra = 77")
            except Exception: pass
        if n % 3 == 1:
            try: cur.execute("ALTER TABLE ddl DROP COLUMN extra")
            except Exception: pass
    def w_seal(cur, n):
        try: cur.execute("SEAL TABLE t")
        except Exception: pass
        try: cur.execute("VACUUM t")
        except Exception: pass
        try: cur.execute("COMPRESS TABLE t")
        except Exception: pass
        time.sleep(0.05)
    c = srv.conn(); cur = c.cursor()
    for sql in [CREATE_T,
                "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
                "CREATE TABLE a (id LONG, v LONG)",
                "CREATE TABLE b (id LONG, v LONG)",
                "CREATE TABLE scr (id LONG, v LONG)",
                "CREATE TABLE ddl (id LONG, v LONG)",
                "INSERT INTO ddl VALUES (1, 1), (2, 2)"]:
        cur.execute(sql)
    writers = [w_single, w_multi, w_copy, w_upsert, w_update, w_delete, w_tx, w_ddl, w_seal]
    threads = [threading.Thread(target=writer, args=(w,), daemon=True) for w in writers]
    for t in threads: t.start()
    time.sleep(0.5)
    completed = 0; failures = []
    t_start = time.time()
    try:
        for rnd in range(1, rounds + 1):
            if time.time() - t_start > time_cap:
                report(ph, f"round{rnd}", "INFO", "time cap reached"); break
            before_qty = -(900_000 + rnd)
            after_qty = -(800_000 + rnd)
            admin = srv.conn(); acur = admin.cursor()
            ins_t(acur, before_qty)
            dest = os.path.join(base, f"bk{rnd}")
            t0 = time.time()
            try:
                rows = sql1(acur, f"BACKUP TO '{dest}'")
                wal_seq = rows[0][1]; bdur = time.time() - t0
            except Exception as e:
                # record failed-dest state, then retry once (fresh dest) to keep oracle coverage
                cls_e = classify_backup(dest, deep=False) if os.path.exists(dest) else "ABSENT"
                staging_left = [x for x in os.listdir(base) if "staging" in x]
                report(ph, f"round{rnd}-backup-attempt1", "FAIL",
                       f"BACKUP error {str(e).splitlines()[0][:160]} dest-after-error={cls_e} staging_leftovers={staging_left[:3]}")
                failures.append(f"round {rnd}: first BACKUP attempt failed: {e} (dest={cls_e})")
                dest = os.path.join(base, f"bk{rnd}r")
                try:
                    rows = sql1(acur, f"BACKUP TO '{dest}'")
                    wal_seq = rows[0][1]; bdur = time.time() - t0
                except Exception as e2:
                    report(ph, f"round{rnd}", "FAIL", f"BACKUP retry also failed: {e2}"); continue
            ins_t(acur, after_qty)  # must NOT be in backup
            ok, out = cli_verify(dest, deep=True)
            if not ok:
                failures.append(f"round {rnd}: verify --deep failed: {out[:200]}")
                report(ph, f"round{rnd}", "FAIL", f"deep verify: {out[:200]}"); continue
            rdir = os.path.join(base, f"rest{rnd}")
            ok, out = cli_restore(dest, rdir)
            if not ok:
                failures.append(f"round {rnd}: restore failed: {out[:200]}")
                report(ph, f"round{rnd}", "FAIL", f"restore: {out[:200]}"); continue
            rs = None
            try:
                rs = start_restored(f"ul-rest{rnd}", rdir)
                rc = rs.conn().cursor()
                problems = check_restored_coherence(rc, rnd, before_qty, after_qty)
                rseq = applied_seq(rc)
                if rseq != wal_seq:
                    global _SEQ_NOTED
                    if not _SEQ_NOTED:
                        _SEQ_NOTED = True
                        report(ph, "restored-applied-seq", "INFO",
                               f"restored applied_seq={rseq} != manifest wal_seq={wal_seq} (online backups ship no .repl_state/WAL)")
                # note: seq mismatch tracked separately above, not a coherence failure
                if problems:
                    failures.append(f"round {rnd}: " + "; ".join(problems))
                    report(ph, f"round{rnd}", "FAIL", "; ".join(problems)[:300])
                else:
                    completed += 1
                    if rnd <= 3 or rnd % 10 == 0:
                        report(ph, f"round{rnd}", "PASS", f"wal_seq={wal_seq} backup={bdur:.2f}s")
            except Exception as e:
                failures.append(f"round {rnd}: restored open/check failed: {e}")
                report(ph, f"round{rnd}", "FAIL", f"restored open: {e}")
            finally:
                if rs: rs.stop()
                admin.close()
    finally:
        stop.set()
        for t in threads: t.join(timeout=10)
        srv.stop()
    report(ph, "summary", "PASS" if not failures else "FAIL",
           f"completed={completed}/{rounds} writer_errors={errors[:3]} failures={failures[:5]}")

# ---- phase: kill9 -----------------------------------------------------------
def make_bulk_rows(srv, table_create, nrows, qty0=0):
    c = srv.conn(); cur = c.cursor()
    cur.execute(table_create)
    import io
    buf = io.StringIO()
    for i in range(nrows):
        q = qty0 + i
        buf.write(f"2026-12-11 10:{(i//60)%60:02d}:{i%60:02d}\tS{q%1000}\t{float(q)}\t{q}\tpayload-{q}-aaaaaaaaaaaaaaaaaaaa\n")
    buf.seek(0)
    with cur.copy(f"COPY {table_create.split('(')[0].split()[-1]} (ts, sym, px, qty, body) FROM STDIN") as cp:
        while chunk := buf.read(1 << 20):
            cp.write(chunk.encode())
    return nrows

def settle_dest(dest, timeout=40):
    """Wait until no staging dir remains next to dest and manifest state stable."""
    parent = os.path.dirname(dest) or "."
    name = os.path.basename(dest)
    t0 = time.time()
    while time.time() - t0 < timeout:
        staging = [e for e in os.listdir(parent) if e.startswith(f".{name}.staging-")]
        if not staging: return
        time.sleep(0.3)

def phase_kill9(n_server=25, n_client=25, n_manifest=40):
    ph = "kill9"
    base = os.path.join(ROOT, "kill9"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    # --- server kill during rate-limited backup ---
    counts = {"VALID": 0, "REFUSED": 0, "ABSENT": 0, "OTHER": 0}
    problems = []
    srv_holder = {}
    def fresh_server(tag):
        s = Server(f"k9-{tag}", data_dir=os.path.join(base, "data")).start()
        srv_holder['s'] = s
        return s
    srv = fresh_server("a0")
    nrows = make_bulk_rows(srv, "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, body TEXT)", 200_000)
    srv.stop()
    import random
    rng = random.Random(20261216)
    for i in range(n_server):
        srv = fresh_server(f"a{i}")
        dest = os.path.join(base, f"bk-srv{i}")
        cli = subprocess.Popen([BIN, "admin", "backup", "--online", dest,
                                "--addr", f"127.0.0.1:{srv.port}", "--user", "esuyo",
                                "--rate-limit-mb-s", "4"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        delay = rng.uniform(0.05, 5.0)
        time.sleep(delay)
        srv.proc.send_signal(signal.SIGKILL)
        srv.proc.wait(timeout=10)
        try:
            cout, _ = cli.communicate(timeout=30); crc = cli.returncode
        except subprocess.TimeoutExpired:
            cli.kill(); cout, _ = cli.communicate(); crc = -98
        cls = classify_backup(dest, deep=True)
        key = "VALID" if cls == "VALID" else ("ABSENT" if cls == "ABSENT" else ("REFUSED" if cls.startswith("REFUSED") else "OTHER"))
        counts[key] += 1
        if key in ("OTHER",) or "VALID-NODEEP" in cls:
            problems.append(f"server-kill iter{i} delay={delay:.2f} cls={cls} cli_rc={crc} out={cout[:120]}")
        srv = fresh_server(f"a{i}r")
        try:
            c = srv.conn(); cur = c.cursor()
            n = sql1(cur, "SELECT count(*) FROM big")[0][0]
            sent = sql1(cur, "SELECT count(*) FROM big WHERE px = qty")[0][0]
            if n != nrows or sent != nrows:
                problems.append(f"server-kill iter{i}: after restart rows={n} coherent={sent} expected={nrows}")
        except Exception as e:
            problems.append(f"server-kill iter{i}: restart/check failed {e}")
        srv.stop()
    report(ph, "server-kill9", "PASS" if not problems else "FAIL",
           f"n={n_server} {counts} problems={problems[:4]}")
    # --- client kill during rate-limited backup ---
    counts = {"VALID": 0, "REFUSED": 0, "ABSENT": 0, "OTHER": 0}; problems = []
    srv = fresh_server("c0")
    for i in range(n_client):
        dest = os.path.join(base, f"bk-cli{i}")
        cli = subprocess.Popen([BIN, "admin", "backup", "--online", dest,
                                "--addr", f"127.0.0.1:{srv.port}", "--user", "esuyo",
                                "--rate-limit-mb-s", "4"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        delay = rng.uniform(0.05, 5.0)
        time.sleep(delay)
        cli.send_signal(signal.SIGKILL)
        cli.wait(timeout=10)
        settle_dest(dest, timeout=30)
        cls = classify_backup(dest, deep=True)
        key = "VALID" if cls == "VALID" else ("ABSENT" if cls == "ABSENT" else ("REFUSED" if cls.startswith("REFUSED") else "OTHER"))
        counts[key] += 1
        if key == "OTHER" or "VALID-NODEEP" in cls:
            problems.append(f"client-kill iter{i} delay={delay:.2f} cls={cls}")
        # server unharmed?
        try:
            c = srv.conn(); cur = c.cursor()
            n = sql1(cur, "SELECT count(*) FROM big")[0][0]
            if n != nrows: problems.append(f"client-kill iter{i}: live rows={n} != {nrows}")
            ins_t2 = sql1(cur, "INSERT INTO big (ts, sym, px, qty, body) VALUES ('2026-12-12 10:00:00','Z', 1.0, -1, 'alive')")
            cur.execute("DELETE FROM big WHERE qty = -1")
        except Exception as e:
            problems.append(f"client-kill iter{i}: server check failed {e}")
    srv.stop()
    report(ph, "client-kill9", "PASS" if not problems else "FAIL",
           f"n={n_client} {counts} problems={problems[:4]}")
    # --- manifest-window kills: tiny data, no rate limit, micro delays ---
    counts = {"VALID": 0, "REFUSED": 0, "ABSENT": 0, "OTHER": 0}; problems = []
    srv = fresh_server("m0")
    c = srv.conn(); cur = c.cursor()
    cur.execute("CREATE TABLE sm (id LONG, v LONG)")
    cur.execute("INSERT INTO sm VALUES (1, 1), (2, 2)")
    for i in range(n_manifest):
        dest = os.path.join(base, f"bk-m{i}")
        cli = subprocess.Popen([BIN, "admin", "backup", "--online", dest,
                                "--addr", f"127.0.0.1:{srv.port}", "--user", "esuyo"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        delay = rng.uniform(0.0, 0.35)
        time.sleep(delay)
        if cli.poll() is None:
            cli.send_signal(signal.SIGKILL)
        cli.wait(timeout=10)
        settle_dest(dest, timeout=20)
        cls = classify_backup(dest, deep=True)
        key = "VALID" if cls == "VALID" else ("ABSENT" if cls == "ABSENT" else ("REFUSED" if cls.startswith("REFUSED") else "OTHER"))
        counts[key] += 1
        if key == "OTHER" or "VALID-NODEEP" in cls:
            problems.append(f"manifest-kill iter{i} delay={delay:.3f} cls={cls}")
    # staging leftovers?
    leftovers = [e for e in os.listdir(base) if "staging" in e]
    srv.stop()
    report(ph, "manifest-window-kill9", "PASS" if not problems and not leftovers else "FAIL",
           f"n={n_manifest} {counts} staging_leftovers={leftovers[:5]} problems={problems[:4]}")

# ---- phase: failures ---------------------------------------------------------
def sql_escape(s):
    return s.replace("'", "''")

def try_backup(cur, dest_sql_args):
    try:
        rows = sql1(cur, f"BACKUP TO {dest_sql_args}")
        return ("OK", rows)
    except Exception as e:
        return ("ERR", str(getattr(e, "sqlstate", "?")) + " " + str(e).splitlines()[0][:200])

def phase_failures():
    ph = "failures"
    base = os.path.join(ROOT, "failures"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    cwd = os.path.join(base, "cwd"); os.makedirs(cwd)
    srv = Server("fail-srv", data_dir=os.path.join(base, "data"), cwd=cwd).start()
    data = srv.data
    c = srv.conn(); cur = c.cursor()
    cur.execute(CREATE_T)
    cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,10), ('2026-12-11 11:00:00','B',2.0,20)")
    def case(name, destpath, expect, check=None):
        st, res = try_backup(cur, f"'{sql_escape(destpath)}'")
        cls = classify_backup(destpath) if os.path.exists(destpath) else "ABSENT"
        extra = check() if check else ""
        verdict = "PASS"
        if expect == "refuse" and st == "OK": verdict = "FAIL"
        if expect == "success" and st != "OK": verdict = "FAIL"
        if expect == "success" and cls != "VALID": verdict = "FAIL"
        report(ph, name, verdict, f"sql={st} {res!s:.120} classify={cls} {extra}")
        return st, res
    case("dest-inside-data", os.path.join(data, "bk-inside"), "refuse")
    case("dest-inside-data-missing-parents", os.path.join(data, "nope", "sub", "bk"), "refuse")
    linkdir = os.path.join(base, "linkdir"); os.symlink(data, linkdir)
    case("dest-via-symlink-into-data", os.path.join(linkdir, "bk"), "refuse")
    case("dest-eq-data-dir", data, "refuse")
    case("dest-parent-of-data", base, "refuse")
    fpath = os.path.join(base, "afile"); open(fpath, "w").write("sentinel")
    case("dest-is-file", fpath, "refuse", lambda: "content-intact=" + str(open(fpath).read() == "sentinel"))
    nonempty = os.path.join(base, "nonemptydir"); os.makedirs(nonempty); open(os.path.join(nonempty, "keep.txt"), "w").write("keep")
    case("dest-nonempty-dir", nonempty, "refuse", lambda: "keep-intact=" + str(os.path.isfile(os.path.join(nonempty, "keep.txt"))))
    emptydir = os.path.join(base, "emptydir"); os.makedirs(emptydir)
    case("dest-empty-dir", emptydir, "success")
    realempty = os.path.join(base, "realempty"); os.makedirs(realempty)
    dlink = os.path.join(base, "destlink"); os.symlink(realempty, dlink)
    case("dest-symlink-to-empty-outside", dlink, "success")
    case("dest-parent-is-file", os.path.join(fpath, "bk"), "refuse")
    case("dest-empty-string", "", "refuse")
    case("dest-root-slash", "/", "refuse")
    case("dest-relative", "relbk1", "any")
    relpath = os.path.join(cwd, "relbk1")
    report(ph, "dest-relative-landed", "INFO", f"cwd/relbk1 exists={os.path.exists(relpath)} classify={classify_backup(relpath) if os.path.exists(relpath) else 'ABSENT'}")
    case("dest-relative-traversal", "../relbk-trav", "any")
    trav = os.path.join(base, "relbk-trav")
    report(ph, "dest-relative-traversal-landed", "INFO", f"base/relbk-trav exists={os.path.exists(trav)} classify={classify_backup(trav) if os.path.exists(trav) else 'ABSENT'}")
    case("dest-quote-in-name", os.path.join(base, "bk'q"), "success")
    case("dest-newline-in-name", os.path.join(base, "bk\nnl"), "any")
    case("dest-trailing-slash", os.path.join(base, "bkslash") + "/", "any")
    inj = os.path.join(base, "inj'; DROP TABLE t; --")
    st, res = try_backup(cur, f"'{sql_escape(inj)}'")
    try:
        n = sql1(cur, "SELECT count(*) FROM t")[0][0]; tintact = (n == 2)
    except Exception as e: tintact = f"ERR {e}"
    report(ph, "dest-injection-string", "INFO", f"sql={st} t-intact={tintact} classify={classify_backup(inj) if os.path.exists(inj) else 'ABSENT'}")
    case("dest-deep-missing-parents", os.path.join(base, "a", "b", "c", "bk"), "any")
    # syntax / rate-limit variants
    for name, args in [("rate-limit-0", f"'{base}/bk-rl0' RATE LIMIT 0"),
                       ("rate-limit-negative", f"'{base}/bk-rlneg' RATE LIMIT -1"),
                       ("rate-limit-huge", f"'{base}/bk-rlhuge' RATE LIMIT 100000000"),
                       ("incr-from-nonexistent", f"'{base}/bk-inc' INCREMENTAL FROM '/nonexistent-rbbk-parent'"),
                       ("bare-backup", ""),
                       ("backup-to-number", "42")]:
        st, res = try_backup(cur, args) if args else ("ERR", "skipped")
        if not args:
            try: cur.execute("BACKUP"); st, res = "OK", "executed"
            except Exception as e: st, res = "ERR", str(e).splitlines()[0][:150]
        report(ph, name, "INFO", f"sql={st} {res!s:.160}")
    # --- non-admin funnel attacks ---
    ac = srv.conn(user="alice"); acur = ac.cursor()
    variants = [
        ("plain", "BACKUP TO '{d}'"),
        ("multi-stmt", "SELECT 1; BACKUP TO '{d}'"),
        ("block-comment", "/*c*/ BACKUP TO '{d}'"),
        ("line-comment", "-- c\nBACKUP TO '{d}'"),
        ("leading-space", "   BACKUP TO '{d}'"),
        ("leading-newline", "\nBACKUP TO '{d}'"),
        ("paren", "(BACKUP TO '{d}')"),
        ("inner-comment", "BACKUP/*c*/TO '{d}'"),
        ("lowercase", "backup to '{d}'"),
        ("newline-mid", "BACKUP\nTO '{d}'"),
        ("semicolon-first", "; BACKUP TO '{d}'"),
    ]
    for vname, tmpl in variants:
        dest = os.path.join(base, f"bk-alice-{vname}")
        sql = tmpl.format(d=sql_escape(dest))
        try:
            raw = RawSimple(srv.port, user="alice")
            r = raw.simple(sql); raw.close()
        except Exception as e:
            created0 = os.path.exists(dest)
            report(ph, f"alice-simple-{vname}", "FAIL" if created0 else "INFO",
                   f"raw client/conn error: {e!r:.150} dest_exists={created0}")
            continue
        created = os.path.exists(dest)
        cls = classify_backup(dest, deep=False) if created else "ABSENT"
        bad = created and (cls == "VALID" or cls.startswith("VALID"))
        e = r["error"] or {}
        report(ph, f"alice-simple-{vname}", "FAIL" if bad else "PASS",
               f"sqlstate={e.get('S')} msg={(e.get('M') or '')[:90]} tags={r['tags']} dest={cls}")
    # extended protocol + prepared as alice
    try:
        acur.execute(f"BACKUP TO '{base}/bk-alice-ext'")
        report(ph, "alice-extended", "FAIL", "executed!")
    except Exception as e:
        report(ph, "alice-extended", "PASS" if getattr(e, "sqlstate", "") == "42501" else "INFO",
               f"sqlstate={getattr(e,'sqlstate','?')} {str(e).splitlines()[0][:120]}")
    try:
        acur.execute(f"BACKUP TO '{base}/bk-alice-prep'", prepare=True)
        report(ph, "alice-prepared", "FAIL", "executed!")
    except Exception as e:
        report(ph, "alice-prepared", "PASS" if getattr(e, "sqlstate", "") == "42501" else "INFO",
               f"sqlstate={getattr(e,'sqlstate','?')} {str(e).splitlines()[0][:120]}")
    # control: admin single + multi-statement simple query
    dest0 = os.path.join(base, "bk-admin-single")
    raw = RawSimple(srv.port, user="esuyo")
    r0 = raw.simple(f"BACKUP TO '{sql_escape(dest0)}'"); raw.close()
    report(ph, "admin-single-control", "INFO",
           f"error={r0['error']} tags={r0['tags']} dest={classify_backup(dest0, deep=False) if os.path.exists(dest0) else 'ABSENT'}")
    dest = os.path.join(base, "bk-admin-multi")
    raw = RawSimple(srv.port, user="esuyo")
    r = raw.simple(f"SELECT 1; BACKUP TO '{sql_escape(dest)}'"); raw.close()
    report(ph, "admin-multi-control", "INFO",
           f"error={r['error']} tags={r['tags']} dest={classify_backup(dest, deep=False) if os.path.exists(dest) else 'ABSENT'}")
    # --- BACKUP inside explicit transaction with staged writes ---
    tc = srv.conn(autocommit=False); tcur = tc.cursor()
    tcur.execute("BEGIN")
    tcur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00','ST', 99.0, 990)")
    st, res = try_backup(tcur, f"'{base}/bk-intx'")
    # commit may itself fail if backup put tx in error state; record either way
    try: tc.commit(); commitnote = "committed"
    except Exception as e: commitnote = f"commit-failed: {e}"; 
    try: tc.rollback()
    except Exception: pass
    cls = classify_backup(os.path.join(base, "bk-intx"))
    leaked = "?"
    if cls == "VALID":
        rdir = os.path.join(base, "rest-intx")
        ok, out = cli_restore(os.path.join(base, "bk-intx"), rdir)
        if ok:
            rs = start_restored("fail-intx", rdir)
            try:
                rc = rs.conn().cursor()
                leaked = sql1(rc, "SELECT count(*) FROM t WHERE qty = 990")[0][0]
            finally: rs.stop()
    report(ph, "backup-in-explicit-tx-staged", "FAIL" if leaked == 1 else "PASS",
           f"backup_sql={st} commit={commitnote} classify={cls} staged-row-in-backup={leaked}")
    tc.close()
    # abort variant: staged row must NOT appear even though tx later aborts
    tc = srv.conn(autocommit=False); tcur = tc.cursor()
    tcur.execute("BEGIN")
    tcur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00','AB', 98.0, 980)")
    st2, res2 = try_backup(tcur, f"'{base}/bk-intx-abort'")
    try: tc.rollback()
    except Exception: pass
    tc.close()
    cls2 = classify_backup(os.path.join(base, "bk-intx-abort"))
    leaked2 = "?"
    if cls2 == "VALID":
        rdir = os.path.join(base, "rest-intx-abort")
        ok, out = cli_restore(os.path.join(base, "bk-intx-abort"), rdir)
        if ok:
            rs = start_restored("fail-intx-abort", rdir)
            try:
                rc = rs.conn().cursor()
                leaked2 = sql1(rc, "SELECT count(*) FROM t WHERE qty = 980")[0][0]
            finally: rs.stop()
    report(ph, "backup-in-explicit-tx-aborted-row", "FAIL" if leaked2 == 1 else "PASS",
           f"backup_sql={st2} classify={cls2} aborted-row-in-backup={leaked2} res={res2!s:.120}")
    # --- concurrent backups ---
    srv2data_note = ""
    results = []
    def conc(dest):
        try:
            cc = srv.conn(); rows = sql1(cc.cursor(), f"BACKUP TO '{sql_escape(dest)}'")
            results.append(("OK", rows[0][1] if rows else None))
        except Exception as e:
            results.append(("ERR", getattr(e, "sqlstate", "?") + " " + str(e).splitlines()[0][:120]))
    for trial in range(6):
        dest = os.path.join(base, f"bk-conc{trial}")
        results.clear()
        ths = [threading.Thread(target=conc, args=(dest,)) for _ in range(3)]
        for t in ths: t.start()
        for t in ths: t.join(timeout=60)
        cls = classify_backup(dest, deep=True)
        oks = [r for r in results if r[0] == "OK"]
        bad = (len(oks) >= 1 and cls != "VALID") or (cls == "VALID" and len(oks) == 0)
        report(ph, f"concurrent-same-dest-{trial}", "FAIL" if bad else "PASS",
               f"results={results} classify={cls}")
    # concurrent different dests
    results.clear()
    dests = [os.path.join(base, f"bk-diff{i}") for i in range(3)]
    ths = [threading.Thread(target=conc, args=(d,)) for d in dests]
    for t in ths: t.start()
    for t in ths: t.join(timeout=60)
    clss = [classify_backup(d, deep=True) for d in dests]
    report(ph, "concurrent-diff-dest", "PASS" if all(c == "VALID" for c in clss) else "FAIL",
           f"results={results} classify={clss}")
    srv.stop()
    # --- ENOSPC on /dev/shm ---
    phase_enospc(base)
    # --- RLIMIT_FSIZE offline backup (server stopped) ---
    phase_rlimit(base)
    phase_eio(base)

def phase_enospc(base):
    ph = "failures"
    shm = "/dev/shm"
    if not os.path.isdir(shm):
        report(ph, "enospc-shm", "INFO", "/dev/shm absent"); return
    st = os.statvfs(shm)
    free = st.f_bavail * st.f_frsize
    keep_free = 4 * 1024 * 1024
    filler_len = free - keep_free
    if filler_len < 10 * 1024 * 1024:
        report(ph, "enospc-shm", "INFO", f"only {free} free, skip"); return
    srv = Server("enospc-srv", data_dir=os.path.join(base, "enospc-data")).start()
    c = srv.conn(); cur = c.cursor()
    # ~200k rows with body -> backup well over keep_free
    make_bulk_rows(srv, "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, body TEXT)", 200_000)
    parent = os.path.join(shm, f"rb-enospc-{os.getpid()}")
    os.makedirs(parent, exist_ok=True)
    filler = os.path.join(parent, "filler")
    with open(filler, "wb") as f:
        remaining = filler_len
        while remaining > 0:
            chunk = b"x" * min(1 << 20, remaining)
            f.write(chunk); remaining -= len(chunk)
    dest = os.path.join(parent, "bk")
    stt, res = try_backup(cur, f"'{dest}'")
    time.sleep(0.5)
    leftovers = [e for e in os.listdir(parent) if "staging" in e]
    cls = classify_backup(dest, deep=False) if os.path.exists(dest) else "ABSENT"
    alive_ok = False
    try:
        n = sql1(cur, "SELECT count(*) FROM big")[0][0]
        cur.execute("DELETE FROM big WHERE qty = 0"); alive_ok = (n == 200000)
    except Exception: pass
    srv.stop()
    try: os.remove(filler)
    except Exception: pass
    shutil.rmtree(parent, ignore_errors=True)
    verdict = "FAIL" if stt == "OK" else ("PASS" if (cls == "ABSENT" or cls.startswith("REFUSED")) and alive_ok else "FAIL")
    report(ph, "enospc-dev-shm", verdict,
           f"backup_sql={stt} {res!s:.140} classify={cls} staging_leftovers={leftovers} server_ok={alive_ok}")

def phase_rlimit(base):
    ph = "failures"
    import resource
    def preexec():
        resource.setrlimit(resource.RLIMIT_FSIZE, (2 * 1024 * 1024, 2 * 1024 * 1024))
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    dest = os.path.join(base, "bk-rlimit")
    try:
        p = subprocess.run([BIN, "admin", "backup", os.path.join(base, "enospc-data"), dest],
                           capture_output=True, text=True, timeout=120, preexec_fn=preexec)
        rc, out = p.returncode, (p.stdout + p.stderr)
    except Exception as e:
        report(ph, "rlimit-fsize-offline", "INFO", f"runner error {e}"); return
    cls = classify_backup(dest, deep=False) if os.path.exists(dest) else "ABSENT"
    verdict = "PASS" if (rc != 0 and (cls == "ABSENT" or cls.startswith("REFUSED"))) else "FAIL"
    report(ph, "rlimit-fsize-offline", verdict, f"rc={rc} out={out.strip()[:160]} classify={cls}")

# ---- CRC32C + collision patch (for incremental attack) -----------------------
_CRC_TABLE = []
for i in range(256):
    c = i
    for _ in range(8):
        c = (c >> 1) ^ (0x82F63B78 if c & 1 else 0)
    _CRC_TABLE.append(c)

def crc32c(data, crc=0):
    c = crc ^ 0xFFFFFFFF
    for b in data:
        c = _CRC_TABLE[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF

def crc_patch_last4(data, target=None):
    """Return data copy with last 4 bytes replaced so CRC32C == target
    (default: unchanged). To create a same-CRC/different-content file,
    flip a damage byte elsewhere first, then patch the last 4 bytes."""
    if target is None: target = crc32c(data)
    off = len(data) - 4
    base = bytearray(data); base[off:off+4] = b"\0\0\0\0"
    base_crc = crc32c(bytes(base))
    deltas = []
    for bit in range(32):
        m = bytearray(base)
        m[off + bit // 8] |= (1 << (bit % 8))
        deltas.append(crc32c(bytes(m)) ^ base_crc)
    need = target ^ base_crc
    # Gaussian elimination over GF(2): variables x[32], equations from bits of need
    rows = []
    for eq in range(32):
        mask = 0
        for v in range(32):
            if (deltas[v] >> eq) & 1: mask |= (1 << v)
        rows.append([mask, (need >> eq) & 1])
    pivots = []
    r = 0
    for col in range(32):
        piv = None
        for i in range(r, 32):
            if (rows[i][0] >> col) & 1: piv = i; break
        if piv is None: continue
        rows[r], rows[piv] = rows[piv], rows[r]
        for i in range(32):
            if i != r and ((rows[i][0] >> col) & 1):
                rows[i][0] ^= rows[r][0]; rows[i][1] ^= rows[r][1]
        pivots.append(col); r += 1
    x = [0] * 32
    for i, col in enumerate(pivots):
        x[col] = rows[i][1]
    patched = bytearray(base)
    for bit in range(32):
        if x[bit]: patched[off + bit // 8] |= (1 << (bit % 8))
    assert crc32c(bytes(patched)) == target, "patch failed"
    assert bytes(patched[:off]) == data[:off]
    return bytes(patched)

def crc_collide(data):
    """Same size, same CRC32C, different content: damage byte 0, then
    patch the last 4 bytes to restore the original CRC."""
    damaged = bytearray(data); damaged[0] ^= 0xFF
    patched = crc_patch_last4(bytes(damaged), target=crc32c(data))
    assert patched != data and crc32c(patched) == crc32c(data)
    return patched

def manifest_fix_crc(path):
    text = open(path).read()
    lines = text.splitlines()
    body = [ln for ln in lines if not ln.startswith("end\t")]
    crc = crc32c(("\n".join(body) + "\n").encode())
    end = [ln for ln in lines if ln.startswith("end\t")][0].split("\t")
    end[3] = f"{crc:08x}"
    open(path, "w").write("\n".join(body + ["\t".join(end)]) + "\n")

# ---- phase: incremental ------------------------------------------------------
def phase_incremental():
    ph = "incremental"
    base = os.path.join(ROOT, "incr"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    srv = Server("incr-srv", data_dir=os.path.join(base, "data")).start()
    c = srv.conn(); cur = c.cursor()
    def rows_sql(vals):
        return ", ".join(f"('2026-12-11 10:{(v//60)%60:02d}:{v%60:02d}', 'S{v%7}', {float(v)}, {v})" for v in vals)
    def capture():
        d = {"t": dump_table(cur, "t"), "k": dump_table(cur, "k")}
        d["_cols_t"] = columns_of(cur, "t")
        return d
    links = []; dumps = []
    def link(i, parent=None):
        dest = os.path.join(base, f"link{i}")
        if parent:
            sql = f"BACKUP TO '{dest}' INCREMENTAL FROM '{parent}'"
        else:
            sql = f"BACKUP TO '{dest}'"
        rows = sql1(cur, sql)
        links.append(dest); dumps.append(capture())
        return dest
    cur.execute(CREATE_T)
    cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")
    cur.execute(f"INSERT INTO t (ts, sym, px, qty) VALUES {rows_sql(range(100))}")
    for i in range(1, 21):
        cur.execute("INSERT INTO k VALUES (%s, %s) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", (i, i * 10))
    cur.execute("SEAL TABLE t")
    link(0)
    cur.execute(f"INSERT INTO t (ts, sym, px, qty) VALUES {rows_sql(range(100, 150))}")
    link(1, links[0])
    cur.execute("DELETE FROM t WHERE qty < 20")
    cur.execute("VACUUM t")
    link(2, links[1])
    cur.execute("TRUNCATE k")
    for i in range(1000, 1010):
        cur.execute("INSERT INTO k VALUES (%s, %s)", (i, i * 10))
    link(3, links[2])
    cur.execute("DROP TABLE t"); cur.execute(CREATE_T)
    cur.execute(f"INSERT INTO t (ts, sym, px, qty) VALUES {rows_sql(range(5000, 5030))}")
    link(4, links[3])
    cur.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77")
    # WORKAROUND (harness): BACKUP TO fails deterministically after ALTER on a
    # clustered table until restart (see probe6/probe7). Restart to continue
    # testing the chain; the failure itself is a report finding.
    srv.stop()
    srv = Server("incr-srv2", data_dir=os.path.join(base, "data")).start()
    c = srv.conn(); cur = c.cursor()
    link(5, links[4])
    cur.execute("SEAL TABLE t"); cur.execute("COMPRESS TABLE t")
    link(6, links[5])
    vals = ", ".join(f"('2026-12-12 10:00:00', 'S{v%7}', {float(v)}, {v}, 55)" for v in range(6000, 6010))
    cur.execute(f"INSERT INTO t (ts, sym, px, qty, extra) VALUES {vals}")
    link(7, links[6])
    cur.execute("CREATE INDEX ix_t_qty ON t (qty)")
    cur.execute("CREATE FUNCTION incr_dbl(x LONG) RETURNS LONG AS $$ SELECT x * 2 $$")
    link(8, links[7])
    cur.execute("DROP INDEX ix_t_qty")
    cur.execute("DELETE FROM t WHERE qty < 5010")
    cur.execute("INSERT INTO k VALUES (2000, 20000) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v")
    link(9, links[8])
    srv.stop()
    # verify + deep every link; restore spot links and compare dumps
    allok = True
    for i, lp in enumerate(links):
        ok, out = cli_verify(lp, deep=True)
        if not ok: allok = False
        report(ph, f"link{i}-deepverify", "PASS" if ok else "FAIL", out[:150])
    for idx in (1, 4, 7, 9):
        rdir = os.path.join(base, f"rest{idx}")
        ok, out = cli_restore(links[idx], rdir)
        if not ok:
            report(ph, f"link{idx}-restore", "FAIL", out[:200]); continue
        rs = start_restored(f"incr-rest{idx}", rdir)
        try:
            rc = rs.conn().cursor()
            got = {"t": dump_table(rc, "t"), "k": dump_table(rc, "k")}
            got["_cols_t"] = columns_of(rc, "t")
            same = got == dumps[idx]
            report(ph, f"link{idx}-dump-equals-live", "PASS" if same else "FAIL",
                   "" if same else f"cols got={got['_cols_t']} exp={dumps[idx]['_cols_t']} trows got={len(got['t'])} exp={len(dumps[idx]['t'])} krows got={len(got['k'])} exp={len(dumps[idx]['k'])}")
            if idx == 8: pass
            if idx == 9:
                # function from link8 mutation still present? function created before link8, not dropped
                try:
                    v = sql1(rc, "SELECT incr_dbl(21)")[0][0]
                    report(ph, "link9-function-survives", "PASS" if v == 42 else "FAIL", f"incr_dbl(21)={v}")
                except Exception as e:
                    report(ph, "link9-function-survives", "FAIL", str(e)[:150])
        finally: rs.stop()
    # ---- attacks on copies ----
    atk = os.path.join(base, "atk"); os.makedirs(atk)
    def copylink(src_name, dst_name):
        dst = os.path.join(atk, dst_name)
        shutil.copytree(src_name, dst)
        return dst
    # A: parent deleted after child
    p9 = copylink(links[9], "p9a"); p8 = copylink(links[8], os.path.join("p9a-parent", "link8")) if False else None
    # build isolated pair: copy link8/link9 with original basenames; incr_from absolute path points to ORIGINAL link8 (absolute) -> sibling fallback needs same-dir. Move both to atk/sub.
    sub = os.path.join(atk, "sub"); os.makedirs(sub)
    shutil.copytree(links[8], os.path.join(sub, "link8"))
    shutil.copytree(links[9], os.path.join(sub, "link9"))
    # hide the ORIGINAL parent too (incr_from is an absolute path; sibling
    # fallback must not find a same-named dir next to the child either)
    orig_hidden = links[8] + ".hidden-restore-me"
    os.rename(links[8], orig_hidden)
    shutil.rmtree(os.path.join(sub, "link8"))
    try:
        ok, out = cli_verify(os.path.join(sub, "link9"), deep=False)
        tgt = os.path.join(atk, "rest-missing-parent")
        ok2, out2 = cli_restore(os.path.join(sub, "link9"), tgt)
        report(ph, "parent-deleted-refused", "PASS" if (not ok and not ok2 and not os.path.exists(tgt)) else "FAIL",
               f"verify_ok={ok} restore_ok={ok2} target_exists={os.path.exists(tgt)} out={out[:120]}")
    finally:
        os.rename(orig_hidden, links[8])
    # restore pair intact in sub (copy link8 back) -> sibling relocation works?
    shutil.copytree(links[8], os.path.join(sub, "link8"))
    ok, out = cli_verify(os.path.join(sub, "link9"), deep=False)
    report(ph, "sibling-relocated-chain", "PASS" if ok else "FAIL", out[:150])
    # Point the copied child's incr_from at the copied parent (absolute
    # path in the manifest otherwise resolves to the pristine original).
    child9 = os.path.join(sub, "link9")
    mpath9 = os.path.join(child9, ".esuyo-backup-manifest")
    lines9 = open(mpath9).read().splitlines()
    lines9 = [ln if not ln.startswith("incr_from\t")
              else f"incr_from\t{os.path.join(sub, 'link8')}\t{ln.split(chr(9))[2]}" for ln in lines9]
    open(mpath9, "w").write("\n".join(lines9) + "\n")
    manifest_fix_crc(mpath9)
    ok_pre, out_pre = cli_verify(child9, deep=False)
    report(ph, "copied-chain-repointed-sane", "PASS" if ok_pre else "FAIL", out_pre[:130])
    # B: parent file byte-flip (same size). Victim must be a LIVE leaf file
    # (in link9's effective set), held by link8 (reffile) or link9 itself;
    # prefer a column file so logical content actually depends on it.
    man = manifest_of(os.path.join(sub, "link8"))
    man9 = manifest_of(child9)
    leaf_rels = {}
    for ln in man9["lines"]:
        f = ln.split("\t")
        if f[0] in ("file", "reffile"): leaf_rels[f[4]] = int(f[2])
    victim_rel = None
    # candidates: leaf reffile entries (bytes live in an ancestor) with a
    # copy present in sub/link8/data, size>=64; prefer /qty column files.
    ref_rels = []
    for ln in man9["lines"]:
        f = ln.split("\t")
        if f[0] == "reffile" and int(f[2]) >= 64: ref_rels.append((int(f[2]), f[4]))
    cand = [(sz, rel) for sz, rel in ref_rels if os.path.isfile(os.path.join(sub, "link8", "data", rel))]
    qty_cand = [(sz, rel) for sz, rel in cand if rel.endswith("/qty")]
    if qty_cand: victim_rel = max(qty_cand)[1]
    elif cand: victim_rel = max(cand)[1]
    if victim_rel is None:  # fallback: largest leaf file present in link8 data
        cand2 = [(sz, rel) for rel, sz in leaf_rels.items() if sz >= 64 and os.path.isfile(os.path.join(sub, "link8", "data", rel))]
        if cand2: victim_rel = max(cand2)[1]
    if victim_rel:
        vp = os.path.join(sub, "link8", "data", victim_rel)
        data_b = bytearray(open(vp, "rb").read()); data_b[0] ^= 0xFF
        open(vp, "wb").write(bytes(data_b))
        ok, out = cli_verify(os.path.join(sub, "link9"), deep=False)
        report(ph, "parent-byteflip-refused", "PASS" if not ok else "FAIL", f"victim={victim_rel} verify_ok={ok} {out[:120]}")
        # C: CRC32C collision on a LIVE leaf data file (child's own shipped
        # qty column, so restored logical content depends on these bytes).
        shutil.rmtree(os.path.join(sub, "link8")); shutil.copytree(links[8], os.path.join(sub, "link8"))
        victim2 = None; mtime_ms = None
        cands2 = []
        for ln in man9["lines"]:
            f = ln.split("\t")
            if f[0] == "file" and f[4].endswith("/qty") and int(f[2]) >= 64:
                p2 = os.path.join(child9, "data", f[4])
                if os.path.isfile(p2): cands2.append((int(f[2]), f[4], int(f[3])))
        if cands2:
            _sz, victim2, mtime_ms = max(cands2)
        if victim2:
            vp = os.path.join(child9, "data", victim2)
            orig = open(vp, "rb").read()
            patched = crc_collide(orig)
            open(vp, "wb").write(patched)
            if mtime_ms: os.utime(vp, ns=(mtime_ms * 1_000_000, mtime_ms * 1_000_000))
            victim_rel = victim2
        else:
            report(ph, "crc-collision-live-file", "INFO", "no live /qty leaf file found; skipped")
            orig = b""
        if victim2:
            okp, outp = cli_verify(os.path.join(sub, "link9"), deep=False)
            okd, outd = cli_verify(os.path.join(sub, "link9"), deep=True)
        else:
            okp = okd = False; outp = outd = "skipped-no-victim"
        rdir = os.path.join(atk, "rest-collided")
        okr, outr = (False, "skipped") if not victim2 else cli_restore(os.path.join(sub, "link9"), rdir)
        dumpdiff = "n/a"
        if okr:
            rs = start_restored("incr-collided", rdir)
            try:
                rc = rs.conn().cursor()
                got = dump_table(rc, "t")
                dumpdiff = f"t-equal={got == dumps[9]['t']} rows got={len(got)} exp={len(dumps[9]['t'])}"
            except Exception as e: dumpdiff = f"open/dump failed: {e}"
            finally: rs.stop()
        report(ph, "parent-crc-collision", "INFO",
               f"victim={victim_rel} size={len(orig)} plain_verify_ok={okp} deep_verify_ok={okd} restore_ok={okr} {dumpdiff} deep_out={outd[:120]}")
    else:
        report(ph, "parent-byteflip-refused", "INFO", "no victim file >4096")
    # D: cycle craft (child incr_from = itself, manifest CRC fixed)
    cyc = copylink(links[9], os.path.join(atk, "cyc9"))
    cycdir = os.path.join(atk, "chaindir"); os.makedirs(cycdir, exist_ok=True)
    shutil.rmtree(os.path.join(cycdir, "link9"), ignore_errors=True)
    shutil.move(cyc, os.path.join(cycdir, "link9"))
    cyc = os.path.join(cycdir, "link9")
    mpath = os.path.join(cyc, ".esuyo-backup-manifest")
    lines = open(mpath).read().splitlines()
    lines = [ln if not ln.startswith("incr_from\t") else f"incr_from\t{cyc}\t{ln.split(chr(9))[2]}" for ln in lines]
    open(mpath, "w").write("\n".join(lines) + "\n")
    manifest_fix_crc(mpath)
    rc, out, _ = run_cli(["verify", cyc], timeout=30)
    report(ph, "chain-cycle-refused", "PASS" if rc != 0 else "FAIL", f"rc={rc} out={out[:160]}")
    # E: parent swapped for a different backup with same basename
    esrv = Server("incr-other", data_dir=os.path.join(base, "other-data")).start()
    oc = esrv.conn(); ocur = oc.cursor()
    ocur.execute(CREATE_T)
    ocur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','X',1.0,1)")
    otherpar = os.path.join(base, "othsub", "link8"); os.makedirs(os.path.dirname(otherpar), exist_ok=True)
    sql1(ocur, f"BACKUP TO '{otherpar}'")
    esrv.stop()
    swapdir = os.path.join(atk, "swap"); os.makedirs(swapdir)
    shutil.copytree(otherpar, os.path.join(swapdir, "link8"))
    shutil.copytree(links[9], os.path.join(swapdir, "link9"))
    orig_hidden2 = links[8] + ".hidden-restore-me2"
    os.rename(links[8], orig_hidden2)
    try:
        ok, out = cli_verify(os.path.join(swapdir, "link9"), deep=False)
    finally:
        os.rename(orig_hidden2, links[8])
    report(ph, "parent-swapped-diff-backup", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:150]}")

def phase_eio(base):
    ph = "failures"
    cc = shutil.which("gcc") or shutil.which("cc")
    if not cc:
        report(ph, "eio-shim", "INFO", "no gcc/cc on laptop; EIO injection not run"); return
    src = os.path.join(os.path.dirname(os.path.abspath(__file__)), "eio_shim.c")
    so = os.path.join(ROOT, "eio_shim.so")
    r = subprocess.run([cc, "-shared", "-fPIC", "-O2", "-o", so, src, "-ldl"],
                       capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        report(ph, "eio-shim-compile", "INFO", r.stderr[-300:]); return
    data = os.path.join(base, "eio-data")
    srv = Server("eio-load", data_dir=data).start()
    make_bulk_rows(srv, "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, body TEXT)", 100_000)
    srv.stop()
    parent = os.path.join(base, "eio-dests"); os.makedirs(parent, exist_ok=True)
    for name, mode, after in [("control", "write", 1 << 62), ("write-eio", "write", 200_000),
                              ("rename-eio", "rename", 0), ("fsync-eio", "fsync", 0)]:
        env = {"LD_PRELOAD": so, "RB_FAIL_PREFIX": parent + "/", "RB_FAIL_MODE": mode,
               "RB_FAIL_AFTER_BYTES": str(after)}
        s2 = Server(f"eio-{name}", data_dir=data, env_extra=env).start()
        dest = os.path.join(parent, f"bk-{name}")
        st, res = try_backup(s2.conn().cursor(), f"'{dest}'")
        time.sleep(0.3)
        cls = classify_backup(dest, deep=False) if os.path.exists(dest) else "ABSENT"
        leftovers = [e for e in os.listdir(parent) if "staging" in e]
        alive_ok = False
        try:
            cc2 = s2.conn().cursor()
            sql1(cc2, "INSERT INTO big (ts, sym, px, qty, body) VALUES ('2026-12-12 10:00:00','Z',1.0,-5,'alive')")
            cc2.execute("DELETE FROM big WHERE qty = -5"); alive_ok = True
        except Exception: pass
        s2.stop()
        if name == "control":
            verdict = "PASS" if st == "OK" and cls == "VALID" else "FAIL"
            report(ph, "eio-shim-control", verdict, f"sql={st} classify={cls} {res!s:.100}")
        else:
            verdict = "PASS" if (st == "ERR" and cls in ("ABSENT",) or cls.startswith("REFUSED")) and alive_ok and not leftovers else "FAIL"
            report(ph, f"eio-{name}", verdict, f"sql={st} {res!s:.140} classify={cls} leftovers={leftovers} alive={alive_ok}")

# ---- phase: PITR --------------------------------------------------------------
def wait_archive_settled(wal_dir, archive_dir, timeout=20):
    t0 = time.time()
    def sizes(d):
        out = {}
        if os.path.isdir(d):
            for e in sorted(os.listdir(d)):
                if e.endswith(".seg"): out[e] = os.path.getsize(os.path.join(d, e))
        return out
    while time.time() - t0 < timeout:
        time.sleep(1.2)
        if sizes(wal_dir) == sizes(archive_dir) and sizes(wal_dir): return True
    return sizes(wal_dir) == sizes(archive_dir)

def phase_pitr():
    ph = "pitr"
    base = os.path.join(ROOT, "pitr"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    archive = os.path.join(base, "archive")
    srv = Server("pitr-srv", data_dir=os.path.join(base, "data"),
                 extra=["--archive-wal", archive, "--wal-segment-bytes", "16384"]).start()
    c = srv.conn(); cur = c.cursor()
    TABLES = ["t", "k", "a", "b"]
    def capture():
        d = dump_tables(cur, TABLES)
        d["_cols_t"] = columns_of(cur, "t")
        return d
    for sql in [CREATE_T,
                "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
                "CREATE TABLE a (id LONG, v LONG)",
                "CREATE TABLE b (id LONG, v LONG)",
                "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,1), ('2026-12-11 11:00:00','B',2.0,2)",
                "INSERT INTO k VALUES (1, 10)"]:
        cur.execute(sql)
    base_dest = os.path.join(base, "base")
    rows = sql1(cur, f"BACKUP TO '{base_dest}'")
    base_seq = rows[0][1]
    checkpoints = {}   # seq_after -> dump
    checkpoints[base_seq] = capture()
    special = {}
    def op(name, fn):
        fn()
        s = applied_seq(cur)
        checkpoints[s] = capture()
        special[name] = s
        return s
    def ins_qty(q):
        return lambda: ins_t(cur, q)
    # 200 single-row inserts (qty 1000..1199), specials interleaved
    for i in range(200):
        q = 1000 + i
        op(f"ins{q}", ins_qty(q))
        if i == 24:
            op("update", lambda: cur.execute("UPDATE t SET px = 424242.0 WHERE qty = 1005"))
            # NOTE: px-coherence intentionally broken for this row thereafter (model captures from live)
        if i == 49:
            op("delete", lambda: cur.execute("DELETE FROM t WHERE qty = 1010"))
        if i == 74:
            op("upsert", lambda: cur.execute("INSERT INTO k VALUES (2, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"))
        if i == 99:
            op("create-index", lambda: cur.execute("CREATE INDEX ix_pitr_qty ON t (qty)"))
        if i == 104:
            op("create-function", lambda: cur.execute("CREATE FUNCTION pitr_dbl(x LONG) RETURNS LONG AS $$ SELECT x * 2 $$"))
        if i == 109:
            def txop():
                cur2 = srv.conn(autocommit=False).cursor()
                cur2.execute("BEGIN")
                cur2.execute("INSERT INTO a VALUES (7, 70)")
                cur2.execute("INSERT INTO b VALUES (7, 70)")
                cur2.execute("COMMIT")
            op("explicit-tx", txop)
        if i == 119:
            def copyop():
                import io
                buf = io.StringIO()
                for j in range(50):
                    q2 = 5000 + j
                    buf.write(f"2026-12-11 13:00:00\tS{q2%7}\t{float(q2)}\t{q2}\n")
                buf.seek(0)
                with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp:
                    while chunk := buf.read(8192): cp.write(chunk.encode())
            op("copy-batch", copyop)
        if i == 129:
            op("alter-addcol", lambda: cur.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77"))
        if i == 139:
            op("seal", lambda: cur.execute("SEAL TABLE t"))
        if i == 144:
            op("vacuum", lambda: cur.execute("VACUUM t"))
        if i == 149:
            def truncop():
                cur.execute("TRUNCATE k")
                cur.execute("INSERT INTO k VALUES (9, 90)")
            op("truncate-k", truncop)
        if i == 159:
            op("drop-index", lambda: cur.execute("DROP INDEX ix_pitr_qty"))
        if i == 169:
            op("drop-function", lambda: cur.execute("DROP FUNCTION pitr_dbl"))
            op("create-function2", lambda: cur.execute("CREATE FUNCTION pitr_dbl2(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$"))
    final_seq = applied_seq(cur)
    final_dump = capture()
    wal_dir = os.path.join(srv.data, "wal")
    settled = wait_archive_settled(wal_dir, archive)
    srv.stop()
    report(ph, "archive-settled", "PASS" if settled else "INFO",
           f"wal={sorted(os.listdir(wal_dir)) if os.path.isdir(wal_dir) else '?'} archive={sorted(os.listdir(archive)) if os.path.isdir(archive) else '?'}")
    # expected dump for any seq: last checkpoint with seq_after <= s
    cps = sorted(checkpoints.items())
    def expected(s):
        curbest = cps[0][1]
        for cs, cp in cps:
            if cs <= s: curbest = cp
            else: break
        return curbest
    # corrected archive: copy source WAL segments after graceful stop
    # (archiver-produced archive is itself under test in the sweep above)
    archive_fixed = os.path.join(base, "archive-fixed")
    os.makedirs(archive_fixed, exist_ok=True)
    for e in os.listdir(wal_dir):
        if e.endswith(".seg"): shutil.copyfile(os.path.join(wal_dir, e), os.path.join(archive_fixed, e))
    def pitr_dump(until, tag, arch=None):
        tgt = os.path.join(base, f"pitr-{tag}")
        ok, out = cli_restore(base_dest, tgt, extra=["--until", str(until), "--wal-dir", arch or archive])
        if not ok: return False, out, None
        rs = start_restored(f"pitr-{tag}", tgt)
        try:
            rc = rs.conn().cursor()
            d = dump_tables(rc, TABLES); d["_cols_t"] = columns_of(rc, "t")
            return True, "", (rs, d)
        except Exception as e:
            rs.stop(); return False, str(e), None
    # role check at base
    ok0, _, res0 = pitr_dump(base_seq, "base")
    role_note = "?"
    if ok0:
        rs, _d = res0
        try: role_note = sql1(rs.conn().cursor(), "SHOW esuyo_role")[0][0]
        finally: rs.stop()
    report(ph, "pitr-base-standalone-role", "INFO", f"role={role_note}")
    # full boundary sweep
    mismatches = []; n_ok = 0; total = 0
    t0 = time.time()
    for s in range(base_seq, final_seq + 1):
        total += 1
        ok, out, res = pitr_dump(s, f"s{s}")
        if not ok:
            mismatches.append(f"seq {s}: restore failed {out[:140]}"); continue
        rs, got = res
        try:
            exp = expected(s)
            if got != exp:
                mismatches.append(f"seq {s}: dump mismatch (t got={len(got['t']) if isinstance(got['t'],list) else got['t']} exp={len(exp['t']) if isinstance(exp['t'],list) else exp['t']}; k got={got['k']} exp={exp['k']}; a got={got['a']} exp={exp['a']})")
            else: n_ok += 1
        finally: rs.stop()
        shutil.rmtree(os.path.join(base, f"pitr-s{s}"), ignore_errors=True)
    report(ph, "boundary-sweep", "PASS" if not mismatches else "FAIL",
           f"seqs {base_seq}..{final_seq} total={total} ok={n_ok} mismatches={mismatches[:6]} dur={time.time()-t0:.0f}s")
    # kind-specific probes at checkpoints
    def probe_at(seq, tag, fn):
        ok, out, res = pitr_dump(seq, tag, arch=archive_fixed)
        if not ok:
            report(ph, tag, "FAIL", f"pitr failed {out[:140]}"); return
        rs, _ = res
        try: report(ph, tag, *fn(rs.conn().cursor()))
        finally: rs.stop()
    def fn_present(cur):
        try: return ("PASS" if sql1(cur, "SELECT pitr_dbl(21)")[0][0] == 42 else "FAIL", "pitr_dbl(21) works")
        except Exception as e: return ("FAIL", str(e)[:140])
    def fn_absent(cur):
        try: sql1(cur, "SELECT pitr_dbl(21)"); return ("FAIL", "pitr_dbl still callable after DROP replay")
        except Exception as e: return ("PASS", f"pitr_dbl gone: {str(e)[:100]}")
    def fn2_present(cur):
        try: return ("PASS" if sql1(cur, "SELECT pitr_dbl2(41)")[0][0] == 42 else "FAIL", "pitr_dbl2 works")
        except Exception as e: return ("FAIL", str(e)[:140])
    def idx_probe(name, want):
        def f(cur):
            try:
                cur.execute("SELECT indexname FROM pg_indexes WHERE tablename='t'")
                names = [r[0] for r in cur.fetchall()]
            except Exception as e: return ("INFO", f"pg_indexes unavailable: {e}")
            return ("PASS" if (name in names) == want else "FAIL", f"pg_indexes(t)={names}")
        return f
    if "create-function" in special: probe_at(special["create-function"], "kind-create-function-29", fn_present)
    if "drop-function" in special: probe_at(special["drop-function"], "kind-drop-function-30", fn_absent)
    if "create-function2" in special: probe_at(special["create-function2"], "kind-create-function2", fn2_present)
    if "create-index" in special: probe_at(special["create-index"], "kind-create-index-31", idx_probe("ix_pitr_qty", True))
    if "drop-index" in special: probe_at(special["drop-index"], "kind-drop-index-32", idx_probe("ix_pitr_qty", False))
    # archive attacks (copies)
    def pitr_with(arch, until, tag):
        tgt = os.path.join(base, f"atk-{tag}")
        ok, out = cli_restore(base_dest, tgt, extra=["--until", str(until), "--wal-dir", arch])
        exists = os.path.exists(tgt)
        return ok, out, exists, tgt
    segs = sorted(e for e in os.listdir(archive_fixed) if e.endswith(".seg"))
    def copy_archive(name):
        d = os.path.join(base, name); shutil.copytree(archive_fixed, d); return d
    if len(segs) >= 2:
        a1 = copy_archive("arch-missing"); os.remove(os.path.join(a1, segs[1]))
        ok, out, exists, _t = pitr_with(a1, final_seq, "missing-final")
        ok2, out2, exists2, t2 = pitr_with(a1, base_seq + 1, "missing-early")
        report(ph, "archive-missing-segment", "PASS" if (not ok and not exists) else "FAIL",
               f"final: ok={ok} target_left={exists} out={out[:130]} | early(until=base+1): ok={ok2} out={out2[:100]}")
        if exists2: shutil.rmtree(t2, ignore_errors=True)
        a2 = copy_archive("arch-corrupt")
        vp = os.path.join(a2, segs[1]); b = bytearray(open(vp, "rb").read())
        b[len(b)//2] ^= 0xFF; open(vp, "wb").write(bytes(b))
        ok, out, exists, _t = pitr_with(a2, final_seq, "corrupt-final")
        report(ph, "archive-corrupt-segment", "PASS" if (not ok and not exists) else "FAIL",
               f"ok={ok} target_left={exists} out={out[:160]}")
        a3 = copy_archive("arch-trunc")
        vp = os.path.join(a3, segs[-1]); b = open(vp, "rb").read()
        open(vp, "wb").write(b[:max(1, len(b)//2)])
        ok, out, exists, _t = pitr_with(a3, final_seq, "trunc-final")
        report(ph, "archive-truncated-last", "PASS" if (not ok and not exists) else "FAIL",
               f"ok={ok} target_left={exists} out={out[:160]}")
        a4 = copy_archive("arch-dup")
        shutil.copyfile(os.path.join(a4, segs[0]), os.path.join(a4, segs[1]))
        ok, out, exists, tgt = pitr_with(a4, final_seq, "dup-final")
        detail = f"ok={ok} out={out[:140]}"
        if ok and exists:
            rs = start_restored("pitr-dup", tgt)
            try:
                rc = rs.conn().cursor(); d = dump_tables(rc, TABLES)
                detail += f" dump==final:{d == {k: final_dump[k] for k in TABLES}} trows={len(d['t'])}"
            except Exception as e: detail += f" open failed {e}"
            finally: rs.stop()
        report(ph, "archive-duplicate-segment", "PASS" if not ok else "FAIL", detail)
        a5 = copy_archive("arch-garbage")
        open(os.path.join(a5, "999999.seg"), "wb").write(b"garbage" * 100)
        ok, out, exists, tgt = pitr_with(a5, final_seq, "garbage-final")
        report(ph, "archive-extra-garbage-seg", "INFO", f"ok={ok} out={out[:140]}")
        if exists: shutil.rmtree(tgt, ignore_errors=True)
    else:
        report(ph, "archive-segment-attacks", "INFO", f"only {len(segs)} segs, skip")
    # until edge cases
    ok, out, exists, _t = pitr_with(archive, base_seq - 1, "early")
    report(ph, "until-before-base", "PASS" if (not ok and not exists) else "FAIL", f"ok={ok} left={exists} {out[:120]}")
    ok, out, exists, _t = pitr_with(archive, final_seq + 5000, "future")
    report(ph, "until-beyond-archive", "PASS" if (not ok and not exists) else "FAIL", f"ok={ok} left={exists} {out[:120]}")
    ok, out, exists, tgt = pitr_with(os.path.join(base, "no-such-arch"), base_seq + 1, "noarch")
    report(ph, "until-missing-archive-dir", "PASS" if (not ok and not exists) else "FAIL", f"ok={ok} left={exists} {out[:140]}")
    ok, out, exists, tgt = pitr_with(os.path.join(base, "no-such-arch"), base_seq, "noarch-base")
    report(ph, "until-eq-base-missing-archive", "INFO", f"ok={ok} out={out[:120]}")
    if exists: shutil.rmtree(tgt, ignore_errors=True)
    # foreign timeline
    bsrv = Server("pitr-foreign", data_dir=os.path.join(base, "foreign-data"),
                  extra=["--archive-wal", os.path.join(base, "foreign-archive")]).start()
    bc = bsrv.conn(); bcur = bc.cursor()
    for sql in [CREATE_T, "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
                "CREATE TABLE a (id LONG, v LONG)", "CREATE TABLE b (id LONG, v LONG)"]:
        bcur.execute(sql)
    for i in range(10):
        q = 777000 + i
        bcur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','F', %s, %s)", (float(q), q))
    farc = os.path.join(base, "foreign-archive")
    wait_archive_settled(os.path.join(bsrv.data, "wal"), farc, timeout=10)
    bsrv.stop()
    tgt = os.path.join(base, "atk-foreign")
    ok, out = cli_restore(base_dest, tgt, extra=["--until", str(base_seq + 6), "--wal-dir", farc])
    detail = f"ok={ok} out={out[:160]}"
    if ok:
        rs = start_restored("pitr-foreign-rest", tgt)
        try:
            rc = rs.conn().cursor()
            nforeign = sql1(rc, "SELECT count(*) FROM t WHERE qty >= 777000")[0][0]
            detail += f" foreign_rows_applied={nforeign}"
            if nforeign: detail = "SILENT-FOREIGN-REPLAY " + detail
        except Exception as e: detail += f" open-check failed {e}"
        finally: rs.stop()
    report(ph, "foreign-timeline-archive", "PASS" if not ok else "FAIL", detail)

# ---- phase: cluster ------------------------------------------------------------
def wait_count(srv, table, expect, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            c = srv.conn(); cur = c.cursor()
            if sql1(cur, f"SELECT count(*) FROM {table}")[0][0] >= expect: return True
        except Exception: pass
        time.sleep(0.25)
    return False

def wait_dump_equal(srv, table, expected, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            c = srv.conn(); cur = c.cursor()
            if dump_table(cur, table) == expected: return True
        except Exception: pass
        time.sleep(0.25)
    return False

def raft_status(srv):
    try:
        c = srv.conn(); cur = c.cursor()
        return status_text(cur)
    except Exception as e: return f"<err {e}>"

def phase_cluster():
    ph = "cluster"
    base = os.path.join(ROOT, "cluster"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    secret = os.path.join(base, "secret.txt")
    open(secret, "w").write("review-backup-cluster-secret-" + "x" * 32 + "\n")
    # ---------- manual leader/follower ----------
    lrepl = next_port(); frepl = next_port(); f2repl = next_port()
    L = Server("man-leader", data_dir=os.path.join(base, "leader"),
               extra=["--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
                      "--cluster-secret-file", secret, "--node-id", "L1"]).start()
    lc = L.conn(); lcur = lc.cursor()
    lcur.execute(CREATE_T)
    F = Server("man-follower", data_dir=os.path.join(base, "follower"),
               extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                      "--repl-listen", f"127.0.0.1:{frepl}",
                      "--cluster-secret-file", secret, "--node-id", "F1"]).start()
    for i in range(50):
        ins_t(lcur, 1000 + i)
    okf = wait_count(F, "t", 50, timeout=30)
    report(ph, "manual-follower-catches-up", "PASS" if okf else "FAIL", "")
    # backup FROM follower (direct SQL) while leader keeps writing
    stopw = threading.Event(); werr = []
    def writer():
        try:
            cc = L.conn(); cur = cc.cursor(); n = 0
            while not stopw.is_set():
                n += 1; ins_t(cur, 5000 + n); time.sleep(0.005)
        except Exception as e:
            if not stopw.is_set(): werr.append(repr(e))
    wt = threading.Thread(target=writer, daemon=True); wt.start()
    time.sleep(0.3)
    d1 = os.path.join(base, "bk-follower-sql")
    st, res = try_backup(F.conn().cursor(), f"'{d1}'")
    cls1 = classify_backup(d1, deep=True) if st == "OK" else "ERR"
    report(ph, "backup-from-follower-sql", "PASS" if cls1 == "VALID" else "FAIL", f"sql={st} {res!s:.120} classify={cls1}")
    # CLI --online --prefer-follower against follower pg
    d2 = os.path.join(base, "bk-follower-cli")
    rc, out, _ = run_cli(["backup", "--online", d2, "--addr", f"127.0.0.1:{F.port}",
                         "--user", "esuyo", "--prefer-follower"], timeout=120)
    cls2 = classify_backup(d2, deep=True) if rc == 0 else "ERR"
    report(ph, "backup-from-follower-cli-prefer", "PASS" if rc == 0 and cls2 == "VALID" else "FAIL",
           f"rc={rc} out={out[:160]} classify={cls2}")
    # restore follower backup into NEW follower dir, converge
    stopw.set(); wt.join(timeout=10); time.sleep(1.0)
    final_dump = dump_table(lcur, "t")
    wait_dump_equal(F, "t", final_dump, timeout=30)
    rdir = os.path.join(base, "follower2")
    ok, out = cli_restore(d1, rdir)
    verdict = "FAIL"
    if ok:
        F2 = Server("man-f2", data_dir=rdir,
                    extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                           "--repl-listen", f"127.0.0.1:{f2repl}",
                           "--cluster-secret-file", secret, "--node-id", "F2"]).start()
        try:
            conv = wait_dump_equal(F2, "t", final_dump, timeout=60)
            verdict = "PASS" if conv else "FAIL"
            report(ph, "follower-backup-into-new-follower-converges", verdict,
                   f"leader_rows={len(final_dump)} status={raft_status(F2)[:120]}")
        finally: F2.stop()
    else:
        report(ph, "follower-backup-into-new-follower-converges", "FAIL", f"restore {out[:150]}")
    # restore onto the follower node itself while leader runs
    F.stop()
    fdir = F.data
    shutil.rmtree(fdir)
    ok, out = cli_restore(d2, fdir)
    if ok:
        F = Server("man-follower", data_dir=fdir,
                   extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                          "--repl-listen", f"127.0.0.1:{frepl}",
                          "--cluster-secret-file", secret, "--node-id", "F1"]).start()
        conv = wait_dump_equal(F, "t", final_dump, timeout=60)
        report(ph, "restore-onto-live-cluster-node", "PASS" if conv else "FAIL",
               f"converged={conv} status={raft_status(F)[:120]}")
        F.stop()
    else:
        report(ph, "restore-onto-live-cluster-node", "FAIL", f"restore {out[:150]}")
    L.stop()
    # ---------- Raft 3-node ----------
    phase_raft(base, secret)
    # ---------- Raft 2-node (replicas=1 standby) ----------
    phase_raft_pair(base, secret)

def raft_nodes(base, tag, ids):
    nodes = []
    ports = {}
    for nid in ids:
        pg = next_port(); rf = next_port(); ports[nid] = (pg, rf)
    peers = []
    for nid, (pg, rf) in ports.items():
        peers += ["--raft-peer", f"{nid}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
    secret = os.path.join(base, "secret.txt")
    for nid in ids:
        pg, rf = ports[nid]
        extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{rf}"] + peers + \
                ["--cluster-secret-file", secret, "--raft-election-timeout-ms", "400-800",
                 "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
        s = Server(f"{tag}-{nid}", data_dir=os.path.join(base, f"{tag}-node{nid}"), extra=extra).start()
        nodes.append((nid, s))
    return nodes

def wait_raft_leader(nodes, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for nid, s in nodes:
            st = raft_status(s)
            if "raft_state=leader" in st: return nid, s
        time.sleep(0.3)
    return None, None

def phase_raft(base, secret):
    ph = "cluster"
    nodes = raft_nodes(base, "raft3", [1, 2, 3])
    lid, leader = wait_raft_leader(nodes)
    if not leader:
        report(ph, "raft3-elects-leader", "FAIL", "; ".join(f"{n}:{raft_status(s)[:80]}" for n, s in nodes))
        for _, s in nodes: s.stop()
        return
    report(ph, "raft3-elects-leader", "PASS", f"leader={lid}")
    lc = leader.conn(); lcur = lc.cursor()
    # raft refuses SERIAL DDL/ingest per docs; use plain table
    lcur.execute("CREATE TABLE rt (id LONG, v LONG)")
    for i in range(30):
        lcur.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 3))
    dumps = {}
    for nid, s in nodes:
        wait_count(s, "rt", 30, timeout=30)
        dumps[nid] = dump_table(s.conn().cursor(), "rt")
    conv = len(set(repr(d) for d in dumps.values())) == 1 and len(next(iter(dumps.values()))) == 30
    report(ph, "raft3-converged-writes", "PASS" if conv else "FAIL", f"{ {k: len(v) for k, v in dumps.items()} }")
    # backup from a follower while writes continue
    follower = next(s for n, s in nodes if n != lid)
    fid = next(n for n, s in nodes if s is follower)
    stopw = threading.Event()
    def writer():
        try:
            cc = leader.conn(); cur = cc.cursor(); n = 100
            while not stopw.is_set():
                cur.execute("INSERT INTO rt VALUES (%s, %s)", (n, n * 3)); n += 1; time.sleep(0.01)
        except Exception: pass
    wt = threading.Thread(target=writer, daemon=True); wt.start(); time.sleep(0.3)
    dest = os.path.join(base, "bk-raft-follower")
    st, res = try_backup(follower.conn().cursor(), f"'{dest}'")
    cls = classify_backup(dest, deep=True) if st == "OK" else "ERR"
    report(ph, "raft-backup-from-follower-sql", "PASS" if cls == "VALID" else "FAIL",
           f"sql={st} {res!s:.120} classify={cls} follower={fid} leader={lid}")
    stopw.set(); wt.join(timeout=10); time.sleep(1.5)
    final_dump = dump_table(lcur, "rt")
    # wipe node3, restore follower backup there, restart, converge
    n3 = next(s for n, s in nodes if n == 3)
    n3.stop(); shutil.rmtree(n3.data)
    ok, out = cli_restore(dest, n3.data)
    if not ok:
        report(ph, "raft-restore-onto-node3", "FAIL", out[:180])
        for _, s in nodes: s.stop()
        return
    n3b_extra = n3.extra
    n3_new = Server("raft3-3r", data_dir=n3.data, extra=n3b_extra).start()
    nodes = [(n, n3_new if n == 3 else s) for n, s in nodes]
    conv = wait_dump_equal(n3_new, "rt", final_dump, timeout=90)
    report(ph, "raft-restored-node3-converges", "PASS" if conv else "FAIL",
           f"converged={conv} node3_status={raft_status(n3_new)[:160]}")
    # NEW raft cluster from backup: fresh ids, node21 dir = restored tree
    for _, s in nodes: s.stop()
    newdir_base = os.path.join(base, "raft-new"); os.makedirs(newdir_base)
    ndir21 = os.path.join(newdir_base, "node21")
    ok, out = cli_restore(dest, ndir21)
    if not ok:
        report(ph, "raft-new-cluster-from-backup", "FAIL", f"restore {out[:150]}"); return
    ports = {}
    for nid in (21, 22, 23): ports[nid] = (next_port(), next_port())
    peers = []
    for nid, (pg, rf) in ports.items(): peers += ["--raft-peer", f"{nid}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
    newnodes = []
    try:
        for nid in (21, 22, 23):
            pg, rf = ports[nid]
            d = ndir21 if nid == 21 else os.path.join(newdir_base, f"node{nid}")
            extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{rf}"] + peers + \
                    ["--cluster-secret-file", secret, "--raft-election-timeout-ms", "400-800",
                     "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
            newnodes.append((nid, Server(f"raftnew-{nid}", data_dir=d, extra=extra).start()))
        lid2, leader2 = wait_raft_leader(newnodes, timeout=45)
        if not leader2:
            report(ph, "raft-new-cluster-from-backup", "FAIL",
                   "; ".join(f"{n}:{raft_status(s)[:90]}" for n, s in newnodes))
        else:
            # wait for rt data to be visible on leader (restored state) then write
            has = wait_count(leader2, "rt", 30, timeout=30)
            lc2 = leader2.conn().cursor()
            wnote = "?"
            try:
                lc2.execute("INSERT INTO rt VALUES (9999, 42)"); wnote = "write ok"
            except Exception as e: wnote = f"write failed: {e}"
            # all nodes must converge to 45 rows (44 restored + 1 new write)
            allconv = True; counts = {}
            for n, s in newnodes:
                okc = wait_count(s, "rt", 45, timeout=60)
                try: counts[n] = sql1(s.conn().cursor(), "SELECT count(*) FROM rt")[0][0]
                except Exception as e: counts[n] = str(e)[:60]
                allconv = allconv and okc and counts[n] == 45
            report(ph, "raft-new-cluster-from-backup", "PASS" if (has and wnote == "write ok" and allconv) else "FAIL",
                   f"leader={lid2} restored-rows-visible={has} {wnote} allconverged45={allconv} counts={counts}")
    except Exception as e:
        report(ph, "raft-new-cluster-from-backup", "FAIL", f"exception {e}")
    finally:
        for _, s in newnodes: s.stop()

def phase_raft_pair(base, secret):
    ph = "cluster"
    nodes = raft_nodes(base, "raft2", [1, 2])
    lid, leader = wait_raft_leader(nodes, timeout=45)
    if not leader:
        report(ph, "raft2-pair", "FAIL", "no leader")
        for _, s in nodes: s.stop()
        return
    lc = leader.conn().cursor()
    lc.execute("CREATE TABLE pt (id LONG, v LONG)")
    for i in range(10): lc.execute("INSERT INTO pt VALUES (%s, %s)", (i, i))
    other = next(s for n, s in nodes if s is not leader)
    time.sleep(1.0)
    dest = os.path.join(base, "bk-raft2")
    st, res = try_backup(other.conn().cursor(), f"'{dest}'")
    final_dump = dump_table(lc, "pt")
    other.stop(); shutil.rmtree(other.data)
    ok, out = cli_restore(dest, other.data)
    if ok:
        o2 = Server("raft2-rest", data_dir=other.data, extra=other.extra).start()
        conv = wait_dump_equal(o2, "pt", final_dump, timeout=60)
        report(ph, "raft2-restore-converges", "PASS" if conv else "FAIL", f"st={st} conv={conv} {raft_status(o2)[:120]}")
        o2.stop()
    else:
        report(ph, "raft2-restore-converges", "FAIL", out[:150])
    leader.stop()

# ---- phase: perf ---------------------------------------------------------------
def pct(sorted_vals, p):
    if not sorted_vals: return None
    k = min(len(sorted_vals) - 1, max(0, int(round(p / 100.0 * (len(sorted_vals) - 1)))))
    return sorted_vals[k]

def measure_inserts(srv, n=250):
    c = srv.conn(); cur = c.cursor()
    lats = []
    for i in range(n):
        t0 = time.perf_counter()
        cur.execute("INSERT INTO perf_t VALUES (%s, %s)", (i, i))
        lats.append((time.perf_counter() - t0) * 1000.0)
    lats.sort()
    return {"n": n, "p50": pct(lats, 50), "p99": pct(lats, 99), "max": lats[-1],
            "mean": sum(lats) / len(lats)}

def phase_perf(nrows=1_000_000):
    ph = "perf"
    base = os.path.join(ROOT, "perf"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    quiet = os.environ.get("RB_QUIET", "0")
    srv = Server("perf-srv", data_dir=os.path.join(base, "data")).start()
    t_load0 = time.time()
    make_bulk_rows(srv, "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, body TEXT)", nrows)
    load_s = time.time() - t_load0
    c = srv.conn(); cur = c.cursor()
    cur.execute("CREATE TABLE perf_t (id LONG, v LONG)")
    size_mb = 0
    for r, _, fs in os.walk(srv.data):
        for f in fs: size_mb += os.path.getsize(os.path.join(r, f))
    report(ph, "load", "INFO", f"rows={nrows} load={load_s:.1f}s data={size_mb/1e6:.1f}MB quiet={quiet}")
    seq = []
    for trial in range(3):
        idle = measure_inserts(srv)
        dest = os.path.join(base, f"bk{trial}")
        result = {}
        def dobackup():
            try:
                cc = srv.conn(); rows = sql1(cc.cursor(), f"BACKUP TO '{dest}' RATE LIMIT 25")
                result["ok"] = rows
            except Exception as e: result["err"] = str(e)
        bt = threading.Thread(target=dobackup); bt.start()
        time.sleep(0.2)
        during = measure_inserts(srv)
        bt.join(timeout=300)
        seq.append((idle, during, result))
        report(ph, f"ab-trial{trial}", "INFO",
               f"idle p50={idle['p50']:.2f}ms p99={idle['p99']:.2f} max={idle['max']:.2f} | "
               f"during p50={during['p50']:.2f} p99={during['p99']:.2f} max={during['max']:.2f} | backup={'ok' if 'ok' in result else result.get('err','?')}")
    srv.stop()
    # old binary idle baseline (no backup feature needed)
    oldbin = os.path.expanduser(os.environ.get("RB_OLD_BIN", "~/bench/review-int14/esuyo-server"))
    if os.path.isfile(oldbin):
        global BIN
        saved = BIN; BIN = oldbin
        try:
            osrv = Server("perf-old", data_dir=os.path.join(base, "old-data")).start()
            oc = osrv.conn().cursor()
            oc.execute("CREATE TABLE perf_t (id LONG, v LONG)")
            base_m = measure_inserts(osrv)
            report(ph, "old-binary-idle-baseline", "INFO",
                   f"p50={base_m['p50']:.2f}ms p99={base_m['p99']:.2f} max={base_m['max']:.2f} mean={base_m['mean']:.2f}")
            osrv.stop()
        except Exception as e:
            report(ph, "old-binary-idle-baseline", "INFO", f"old binary failed: {e}")
        finally: BIN = saved
    else:
        report(ph, "old-binary-idle-baseline", "INFO", f"old binary missing at {oldbin}")

# ---- phase: security probe -------------------------------------------------------
def phase_securityprobe():
    ph = "security"
    base = os.path.join(ROOT, "sec"); shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    for umask_v, tag in [(0o022, "u022"), (0o077, "u077")]:
        old = os.umask(umask_v)
        try:
            srv = Server(f"sec-{tag}", data_dir=os.path.join(base, f"data-{tag}")).start()
            c = srv.conn(); cur = c.cursor()
            cur.execute(CREATE_T)
            cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,10)")
            # a cluster-secret-looking file placed INSIDE the data dir
            secret_in_data = os.path.join(srv.data, "cluster-secret.txt")
            open(secret_in_data, "w").write("TOP-SECRET-MARKER-12345\n")
            dest = os.path.join(base, f"bk-{tag}")
            sql1(cur, f"BACKUP TO '{dest}'")
            srv.stop()
        finally:
            os.umask(old)
        def mode(p):
            try: return oct(os.stat(p).st_mode & 0o777)
            except OSError: return "?"
        man = os.path.join(dest, ".esuyo-backup-manifest")
        first = None
        for r, ds, fs in os.walk(os.path.join(dest, "data")):
            for f in fs: first = os.path.join(r, f); break
            if first: break
        shipped_secret = os.path.isfile(os.path.join(dest, "data", "cluster-secret.txt"))
        secret_content = ""
        if shipped_secret:
            secret_content = open(os.path.join(dest, "data", "cluster-secret.txt")).read().strip()
        report(ph, f"modes-umask-{tag}", "INFO",
               f"dest={mode(dest)} manifest={mode(man)} datafile={mode(first) if first else '?'} "
               f"secret-file-in-data-shipped={shipped_secret} content={secret_content[:20]!r}")
    # password material in backup? scram server with password file outside data dir
    PW = "ReviewPW!secret-98765"
    srv = Server("sec-scram", data_dir=os.path.join(base, "data-scram"),
                 auth="scram", user="esuyo", password=PW).start()
    c = srv.conn(); cur = c.cursor()
    cur.execute(CREATE_T)
    cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,10)")
    dest = os.path.join(base, "bk-scram")
    sql1(cur, f"BACKUP TO '{dest}'")
    srv.stop()
    hits = []
    for r, ds, fs in os.walk(dest):
        for f in fs:
            p = os.path.join(r, f)
            try: data = open(p, "rb").read()
            except OSError: continue
            if PW.encode() in data: hits.append(("plaintext-pw", p.replace(dest, "")))
            # scram stored key markers
            if b"SCRAM" in data or b"stored" in data.lower() and b"key" in data.lower():
                hits.append(("possible-scram-material", p.replace(dest, "")))
    repl_state = None
    for cand in [os.path.join(dest, "data", ".repl_state")]:
        if os.path.isfile(cand): repl_state = open(cand, "rb").read()[:400]
    report(ph, "password-material-in-backup", "INFO",
           f"hits={hits[:5]} repl_state_in_backup={repl_state!r}")
    # what is in .repl_state of a live data dir?
    live = os.path.join(base, "data-scram", ".repl_state")
    if os.path.isfile(live):
        report(ph, "repl-state-content", "INFO", repr(open(live, "rb").read()[:400]))

# ---- main -------------------------------------------------------------------------
PHASES = {
    "underload": lambda a: phase_underload(rounds=int(a[0]) if a else 30),
    "kill9": lambda a: phase_kill9(n_server=int(a[0]) if len(a) > 0 else 25,
                                   n_client=int(a[1]) if len(a) > 1 else 25,
                                   n_manifest=int(a[2]) if len(a) > 2 else 40),
    "failures": lambda a: phase_failures(),
    "incremental": lambda a: phase_incremental(),
    "pitr": lambda a: phase_pitr(),
    "cluster": lambda a: phase_cluster(),
    "perf": lambda a: phase_perf(nrows=int(a[0]) if a else 1_000_000),
    "securityprobe": lambda a: phase_securityprobe(),
}

if __name__ == "__main__":
    phase = sys.argv[1] if len(sys.argv) > 1 else "help"
    if phase not in PHASES:
        print("usage: rb.py <" + "|".join(PHASES) + "> [args]"); sys.exit(2)
    t0 = time.time()
    try:
        PHASES[phase](sys.argv[2:])
    except Exception as e:
        import traceback; traceback.print_exc()
        report(phase, "harness-exception", "FAIL", repr(e))
    out = os.path.join(ROOT, f"summary-{phase}.json")
    with open(out, "w") as f:
        json.dump({"phase": phase, "dur_s": time.time() - t0, "results": RESULTS}, f, indent=1, default=str)
    fails = [r for r in RESULTS if r["status"] == "FAIL"]
    print(f"PHASE-DONE {phase} dur={time.time()-t0:.0f}s results={len(RESULTS)} fails={len(fails)} summary={out}", flush=True)






